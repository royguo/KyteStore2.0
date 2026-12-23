#include "bucket/recovery.h"

#include <cassert>

#include "bucket/blob_fs/filesystem.h"
#include "protection.h"
#include "suites.h"

namespace kytestore::kitecache::tests {
static void TestRecoverySignals() {
  BucketRecovery state;
  assert(!state.Pending() && !state.Replacing());
  state.CompactionFailed();
  // A foreground write may repeat RocksDB's sticky background corruption.
  state.Quarantine();
  assert(state.Pending() && state.BeginRecheck());
  assert(state.Rechecking() && state.Pending() && !state.Replacing());
  // A timeout while opening the published head must preserve the original recovery decision.
  assert(!state.BeginRecheck() && state.Rechecking() && state.Pending());
  // The newly opened DB may start compaction before its handle has been installed.
  state.CompactionFailed();
  state.Restored();
  assert(state.Pending() && state.BeginRecheck() && state.Rechecking());
  state.Restored();
  assert(!state.Pending() && !state.Rechecking());

  state.Quarantine();
  assert(state.Pending() && !state.BeginRecheck() && state.Replacing());
  // Failure to publish an empty replacement keeps the affected bucket quarantined.
  assert(!state.BeginRecheck() && state.Pending() && state.Replacing());
  state.Restored();
  assert(!state.Pending());
}

void RecoveryTests() {
  TestRecoverySignals();
  static_assert(kControlReplicas == 3 && kDefaultDataReplicas == 1);
  Sdk sdk;
  for (auto type : {ReplicaType::Replica, ReplicaType::EcAw, ReplicaType::EcUaw}) {
    auto data = ControlOptions(7);
    data.replica_type = type;
    data.replica_count = type == ReplicaType::Replica ? 2 : 0;
    if (type != ReplicaType::Replica) data.ec = {2, 1, 131072};
    BlobFileSystem fs(sdk, data, "bucket/");
    const auto policy = fs.Layout(true);
    assert(policy.namespace_id == 7 && policy.replica_type == ReplicaType::Replica && policy.replica_count == 3);
    assert(!policy.ec.data_units && !policy.ec.parity_units && !policy.ec.stripe_size_bytes);
    assert(fs.Layout(false).replica_type == type && fs.Layout(false).replica_count == data.replica_count);
    assert(fs.StoredLength(85, true) == 85);
    assert(fs.StoredLength(85, false) == (type == ReplicaType::EcAw ? 131072 : 85));
    assert(fs.ObjectPath("7.sst", {86, 85, true}) == "bucket/sst/policy/86");
    assert(fs.ObjectPath("7.sst", {86, 85, false}) == "bucket/sst/data/86");
    assert(fs.ObjectPath("7.blob", {86, 85, false}) == "bucket/blob/86");
  }
  for (auto code : {KYTESTORE_CHUNK_DELETED, KYTESTORE_CHUNK_BROKEN, KYTESTORE_CRC_FAILED, KYTESTORE_INVALID_PAGE,
                    KYTESTORE_READ_PAST_END, KYTESTORE_CORRUPTION}) {
    assert(ConfirmedFileLoss({code}));
    assert(!RetryRestore({code}));
    assert(ConfirmedFileLoss({KYTESTORE_UNAVAILABLE, "", code}));
    for (auto cause : {KYTESTORE_UNAVAILABLE, KYTESTORE_IO_TIMEOUT, KYTESTORE_DEADLINE_EXCEEDED, KYTESTORE_BUSY,
                       KYTESTORE_IO_ERROR}) {
      assert(RetryRestore({cause}));
      assert(!ConfirmedFileLoss({code, "", cause}));
      // A failed map refresh leaves the source error first. Retry only this bucket on activation.
      assert(RetryRestore({code, "", cause}));
      assert(!FileStatus({code, "", cause}).IsCorruption());
    }
  }
  assert(!RetryRestore({KYTESTORE_CONFLICT}) && !RetryRestore({KYTESTORE_OUTCOME_UNKNOWN}));
  assert(!RetryRestore({KYTESTORE_CONFLICT, "", KYTESTORE_BUSY}));
  assert(!RetryRestore({KYTESTORE_OUTCOME_UNKNOWN, "", KYTESTORE_DEADLINE_EXCEEDED}));
  assert(RetryRestore({KYTESTORE_NOT_FOUND, "", KYTESTORE_UNAVAILABLE}));
  assert(!ConfirmedFileLoss({KYTESTORE_NOT_FOUND, "", KYTESTORE_UNAVAILABLE}));
  assert(ConfirmedFileLoss({KYTESTORE_NOT_FOUND}));
  assert(!ConfirmedFileLoss({KYTESTORE_UNAVAILABLE, "", KYTESTORE_NOT_FOUND}));
  for (auto code : {KYTESTORE_BUSY, KYTESTORE_UNAVAILABLE, KYTESTORE_IO_TIMEOUT, KYTESTORE_IO_ERROR, KYTESTORE_NO_SPACE,
                    KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_CONFLICT, KYTESTORE_CLOSED, KYTESTORE_OUT_OF_MEMORY,
                    KYTESTORE_DEADLINE_EXCEEDED}) {
    assert(!ConfirmedFileLoss({code}));
    auto error = FileStatus({code});
    assert(!error.ok() && !error.IsCorruption());
    auto pending = Unpublished({KYTESTORE_OUTCOME_UNKNOWN, "", code});
    assert(!pending.ok() && !ConfirmedFileLoss(pending));
  }
  // A timeout on the replacement directory precedes the lease-head switch. Preserve the
  // original head and report a retryable activation failure, never confirmed data loss.
  const auto timeout = Unpublished({KYTESTORE_OUTCOME_UNKNOWN, "", KYTESTORE_IO_TIMEOUT});
  assert(timeout.code == KYTESTORE_UNAVAILABLE && timeout.cause_code == KYTESTORE_IO_TIMEOUT);
  assert(RetryRestore(timeout) && !ConfirmedFileLoss(timeout));
  assert(FileStatus({KYTESTORE_BUSY}).IsBusy());
  assert(FileStatus({KYTESTORE_NO_SPACE}).IsNoSpace());
  assert(FileStatus({KYTESTORE_UNAVAILABLE}).IsTimedOut());
  assert(FileStatus({KYTESTORE_DEADLINE_EXCEEDED}).IsTimedOut());
  for (auto code : {KYTESTORE_CHUNK_BROKEN, KYTESTORE_CRC_FAILED, KYTESTORE_NOT_FOUND})
    assert(!FileStatus(Unpublished({code})).IsCorruption());
}
}  // namespace kytestore::kitecache::tests
