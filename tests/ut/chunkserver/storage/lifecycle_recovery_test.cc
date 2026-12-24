#include <fcntl.h>
#include <linux/falloc.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cassert>
#include <iostream>
#include <map>
#include <new>
#include <string>
#include <string_view>
#include <vector>

#include "chunkserver/chunk_recovery.h"
#include "chunkserver/file_chunk_fs.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "common/fault_injection.h"
#include "service/maintenance_types.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"
namespace kytestore::tests::lifecycle_recovery {
using namespace kyte::v2::local;
void Check(const Result& r) {
  if (!r.ok()) {
    std::cerr << r.message << '\n';
    std::abort();
  }
}
void Yield() { photon::thread_usleep(1); }
class RaceFS final : public ChunkFS {
 public:
  std::map<uint64_t, Page> pages;
  bool pause_read = false, read_started = false, release_read = false;
  Code read_error = Code::kOk;
  unsigned deletes = 0;
  bool fail_delete = false;
  bool fail_write = false, apply_failed_write = false;
  unsigned trims = 0, seals = 0;
  bool pause_trim = false;  // Hold backend completion after the drain until the test releases it.
  Result Create(ChunkObjectKey, ChunkCreateProfile, uint64_t) override { return {}; }
  Result SyncCreated(ChunkObjectKey) override { return {}; }
  Result Seal(ChunkObjectKey, uint64_t, uint64_t, uint64_t) override {
    ++seals;
    return {};
  }
  Result InspectChunk(uint64_t, ChunkState& state, RecoveryStats&, bool&, ChunkInspection) override {
    assert(state.status == ChunkStatus::Sealed);
    read_started = true;
    while (pause_read && !release_read) Yield();
    return {};
  }
  Result Delete(ChunkObjectKey) override {
    ++deletes;
    return fail_delete ? Result{Code::kIoError, "injected unlink failure"} : Result{};
  }
  Result Trim(ChunkObjectKey, std::uint64_t offset, std::uint64_t length) override {
    assert(offset == 0 && length == kPageBytes);
    ++trims;
    while (pause_trim) Yield();
    return {};
  }
  Result ReadPage(ChunkObjectKey, std::uint64_t index, Page& output, IoTrace* = nullptr) override {
    read_started = true;
    while (pause_read && !release_read) Yield();
    if (read_error != Code::kOk) return {read_error, "injected read failure"};
    output = pages.at(index);
    return {};
  }
  Result WritePage(ChunkObjectKey, std::uint64_t index, const Page& input, IoTrace* = nullptr) override {
    if (!fail_write || apply_failed_write) pages[index] = input;
    return fail_write ? Result{Code::kIoTimeout, "ambiguous device reply"} : Result{};
  }
};
class RaceJournal final : public ChunkLifecycle {
 public:
  std::vector<ChunkStatus> persisted;
  ChunkStatus paused = ChunkStatus::Sealed;
  bool entered = false, release = false, fail = false, throw_after_persist = false;
  size_t physical_deletes = 0;
  Result PhysicalDelete(uint64_t, uint64_t logical_sn) override {
    assert(logical_sn && logical_sn <= persisted.size());
    ++physical_deletes;
    return {};
  }
  Result Persist(std::uint64_t, ChunkState& state) override {
    if (fail) return {Code::kIoError, "injected journal sync error"};
    if (state.status == paused) {
      entered = true;
      while (!release) Yield();
    }
    persisted.push_back(state.status);
    state.chunk_journal_sn = persisted.size();
    if (throw_after_persist) throw std::bad_alloc();
    return {};
  }
};
void TestFreezeEvidence() {
  constexpr uint64_t id = 71;
  constexpr ChunkFreezeToken token{5, 92};
  for (bool applied : {false, true}) {
    RaceFS fs;
    RaceJournal journal;
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    journal.release = true;
    Check(store.Create(id));
    const auto uid = ObservedUid(store, id);
    Check(store.Append(id, uid, 0, "base"));
    fs.fail_write = true;
    fs.apply_failed_write = applied;
    assert(store.Append(id, uid, 4, "tail").code == Code::kOutcomeUnknown);
    fs.fail_write = false;
    ChunkInfo proof;
    fs.read_error = Code::kIoTimeout;
    auto result = store.FreezeChunk(id, uid, token, proof);
    assert(result.code == Code::kOutcomeUnknown && result.cause == Code::kIoTimeout && !proof.unique_id);
    Check(store.GetInfo(id, proof));
    assert(proof.freeze == token && proof.disposition == ChunkStatus::Frozen && proof.length == 4 &&
           (proof.recovery_flags & client::kWriteRecoveryRequired));
    assert(store.Delete(id, uid).code == Code::kChunkFrozen);
    assert(store.Append(id, uid, 4, "late").code == Code::kChunkFrozen);
    fs.read_error = Code::kOk;
    result = store.FreezeChunk(id, uid, token, proof);
    uint64_t eof = 0;
    if (applied) {
      Check(result);
      assert(proof.length == 8 && proof.disposition == ChunkStatus::Frozen);
      Check(store.FinalizeSeal(id, uid, {3, 8, 99}, eof, token));
      assert(eof == 8 && fs.seals == 1);
    } else {
      assert(result.code == Code::kOutcomeUnknown && !proof.unique_id);
      Check(store.GetInfo(id, proof));
      assert(proof.disposition == ChunkStatus::Frozen && proof.freeze == token &&
             (proof.recovery_flags & client::kWriteRecoveryRequired) && proof.readable_end == 4);
      const auto sn = proof.chunk_journal_sn;
      assert(store.FreezeChunk(id, uid, token, proof).code == Code::kOutcomeUnknown && !proof.unique_id);
      Check(store.GetInfo(id, proof));
      assert(proof.chunk_journal_sn == sn);
      assert(store.FinalizeSeal(id, uid, {3, 8, 99}, eof, token).code == Code::kSealNeedsRepair);
      Check(store.GetInfo(id, proof));
      assert(eof == 4 && !fs.seals && proof.final_size == 8 && proof.seal_revision == 3 &&
             (proof.damage_reasons & MissingSuffix) && proof.readable_end == 4);
    }
    std::string out;
    Check(store.Read(id, 0, applied ? 8 : 4, out));
    assert(out == (applied ? "basetail" : "base"));
    assert(store.Delete(id, uid ^ 1).code == Code::kConflict);
    Check(store.Delete(id, uid));
    Check(store.Delete(id, uid));
    Check(store.GetInfo(id, proof));
    assert(proof.disposition == ChunkStatus::LogicalDeleted);
  }
  for (bool threw_after_persist : {false, true}) {
    RaceFS fs;
    RaceJournal journal;
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    Check(store.Create(id));
    const auto uid = ObservedUid(store, id);
    journal.fail = !threw_after_persist;
    journal.throw_after_persist = threw_after_persist;
    ChunkInfo proof;
    const auto result = store.FreezeChunk(id, uid, token, proof);
    const auto cause = threw_after_persist ? Code::kOutOfMemory : Code::kIoError;
    assert(result.code == Code::kOutcomeUnknown && result.cause == cause && !proof.unique_id);
    assert(store.IsFenced() && store.Append(id, uid, 0, "late").code == Code::kJournalUnavailable && !fs.seals);
  }
}
void TestDamageDuringFreezePublication() {
  constexpr ChunkFreezeToken token{5, 93};
  constexpr uint64_t id = 72;
  RaceFS fs;
  RaceJournal journal;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  store.SetLifecycle(&journal);
  store.SetCooperativeYield(&Yield);
  journal.paused = ChunkStatus::Frozen;
  Check(store.Create(id));
  const auto uid = ObservedUid(store, id);
  Check(store.Append(id, uid, 0, std::string(2 * kPayloadBytes, 'v')));
  Result frozen, read;
  ChunkInfo observation;
  auto* barrier = photon::thread_enable_join(
      photon::thread_create11([&] { frozen = store.FreezeChunk(id, uid, token, observation); }));
  while (!journal.entered) Yield();
  ChunkState checkpoint;
  Check(kv.Get(id, checkpoint));
  assert(checkpoint.status == ChunkStatus::Writable && checkpoint.freeze.Empty());
  assert(store.Append(id, uid, checkpoint.length, "late").code == Code::kBusy);
  fs.pages[0].back() ^= std::byte{1};
  auto* reader = photon::thread_enable_join(photon::thread_create11([&] {
    std::string out;
    read = store.Read(id, 0, 1, out);
  }));
  ChunkInfo view;
  do {
    Yield();
    Check(store.GetInfo(id, view));
  } while (view.disposition.health != ReplicaHealth::BrokenReadOnly);
  journal.release = true;
  photon::thread_join(barrier);
  photon::thread_join(reader);
  Check(frozen);
  assert(read.code == Code::kCrcFailed && observation.freeze == token);
  Check(store.GetInfo(id, view));
  assert(view.disposition.phase == ChunkPhase::Frozen && view.disposition.health == ReplicaHealth::BrokenReadOnly &&
         view.freeze == token && view.damage_range_count == 1 && view.damaged_pages[0].first == 0);
  Check(kv.Get(id, checkpoint));
  assert(!checkpoint.ReadyForRepair());
  std::string out;
  Check(store.Read(id, kPayloadBytes, 1, out));
  assert(out == "v");
}
void TestSealAndDamagePublication(bool seal_waits_for_journal) {
  RaceFS fs;
  RaceJournal journal;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  store.SetCooperativeYield(&Yield);
  store.SetLifecycle(&journal);
  constexpr uint64_t id = 19;
  Check(store.Create(id));
  Check(store.Append(id, kytestore::tests::ObservedUid(store, id), 0, std::string(kPayloadBytes, 'c')));
  photon::join_handle* creating = nullptr;
  if (seal_waits_for_journal) {
    // Hold the journal for another chunk until the target's damage is visible.
    journal.paused = ChunkStatus::Writable;
    creating = photon::thread_enable_join(photon::thread_create11([&] { Check(store.Create(id + 1)); }));
    while (!journal.entered) Yield();
  }
  Result seal, read;
  auto* sealing = photon::thread_enable_join(
      photon::thread_create11([&] { seal = store.Seal(id, kytestore::tests::ObservedUid(store, id), 0); }));
  while (!fs.seals || !journal.entered) Yield();
  fs.read_error = Code::kCrcFailed;
  auto* reading = photon::thread_enable_join(photon::thread_create11([&] {
    std::string out;
    read = store.Read(id, 0, 1, out);
  }));
  ChunkInfo info;
  do {
    Yield();
    Check(store.GetInfo(id, info));
  } while (info.Status() != uint32_t(ChunkStatus::BrokenReadOnly));
  journal.release = true;
  if (creating) photon::thread_join(creating);
  photon::thread_join(sealing);
  photon::thread_join(reading);
  assert(seal.code == Code::kChunkBroken && read.code == Code::kCrcFailed);
  ChunkState state;
  Check(store.ReplicaInfo(id, state));
  assert(state.status == ChunkStatus::BrokenReadOnly && state.WasSealed() == !seal_waits_for_journal &&
         !state.seal_time);
  const auto second_record = seal_waits_for_journal ? ChunkStatus::Writable : ChunkStatus::Sealed;
  assert(journal.persisted ==
         std::vector<ChunkStatus>({ChunkStatus::Writable, second_record, ChunkStatus::BrokenReadOnly}));
}
void TestRecoveryPublication() {
  RaceFS fs;
  RaceJournal journal;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  store.SetCooperativeYield(&Yield);
  store.SetLifecycle(&journal);
  ChunkState state{11, ChunkStatus::Sealed, 123};
  state.SetStatus(ChunkStatus::BrokenReadOnly);
  state.recheck_pending = true;
  state.options.capacity = 4096;
  state.unique_id = 7;
  auto escalated = state;
  escalated.ObserveTransition(ChunkStatus::BrokenNotAvailable);
  escalated.recheck_pending = false;
  const auto checkpoint = escalated.JournaledState();
  assert(checkpoint.status == ChunkStatus::BrokenReadOnly && checkpoint.recheck_pending &&
         checkpoint.status.HealthyStatus() == ChunkStatus::Sealed);
  Check(kv.Put(7, state));
  fs.pause_read = true;
  Result retried;
  auto* task = photon::thread_enable_join(photon::thread_create11([&] { retried = store.RetryRecovery(7); }));
  while (!fs.read_started) Yield();
  std::string bytes;
  Check(store.Read(7, 0, 0, bytes));
  assert(bytes.empty());
  assert(store.Delete(7, ObservedUid(store, 7)).code == Code::kBusy && !fs.deletes);
  assert(store.RetryRecovery(7).code == Code::kBusy);
  fs.release_read = true;
  while (!journal.entered) Yield();
  ChunkInfo info;
  Check(store.GetInfo(7, info));
  assert(info.Status() == 2 && info.recovery_flags == kytestore::client::kRecoveryRetryPending);
  assert(kv.Metadata().recovery_pending == 1 && store.Delete(7, ObservedUid(store, 7)).code == Code::kBusy);
  journal.release = true;
  photon::thread_join(task);
  Check(retried);
  Check(store.GetInfo(7, info));
  assert(info.Status() == 1 && !info.recovery_flags && info.length == 11 && info.seal_time == 123 &&
         info.chunk_journal_sn == 1);
  assert(kv.Metadata().recovery_pending == 0 && store.RetryRecovery(7).ok() && journal.persisted.size() == 1);
}
#ifdef KYTE_ENABLE_FAULT_INJECTION
void TestFileSealRecoveryBarrier(const std::string& parent) {
  const auto path = parent + "/retry-seal-sync";
  assert(::mkdir(path.c_str(), 0700) == 0);
  {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "payload"));
    Check(store.Create(2));
    Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, "healthy"));
    kytestore::fault::Configure(1, {{"file.sync_data", 1000000, 0, 1, Code::kIoError}});
    assert(store.Seal(1, kytestore::tests::ObservedUid(store, 1), 123).code == Code::kIoError &&
           journal.LastChunkJournalSn() == 2);
    kytestore::fault::Reset();
  }
  for (unsigned restart = 1; restart <= 2; ++restart) {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    kytestore::fault::Configure(1, {{"file.sync_data", 1000000, 0, 4, Code::kIoError}});
    Check(RecoverChunks(path, fs, journal, kv, stats, generation));
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    ChunkInfo info;
    std::string bytes;
    if (restart == 1) {
      assert(stats.io_retries == 2 && stats.deferred_chunks == 1 && stats.recovered_seals == 0);
      ChunkState state;
      Check(kv.Get(1, state));
      assert(state.status == ChunkStatus::BrokenReadOnly && state.recheck_pending &&
             state.status.HealthyStatus() == ChunkStatus::Writable && state.chunk_journal_sn == 3);
      // A delayed seal decision must not journal a second pending recheck before the existing one finishes.
      uint64_t observed = 0;
      assert(store.FinalizeSeal(1, state.unique_id, {1, 7, 123}, observed).code == Code::kBusy);
      Check(kv.Get(1, state));
      assert(state.recheck_pending && !state.target.revision && journal.LastChunkJournalSn() == 3);
      assert(store.Seal(1, kytestore::tests::ObservedUid(store, 1), 123).code == Code::kChunkBroken &&
             store.Read(1, 0, 7, bytes).code == Code::kReadPastEnd);
      Check(store.Read(2, 0, 7, bytes));
      assert(bytes == "healthy");
      assert(store.RetryRecovery(1).code == Code::kIoError && journal.LastChunkJournalSn() == 3);
      assert(kytestore::fault::Snapshot().front().hits == 4);
      kytestore::fault::Reset();
      Check(store.RetryRecovery(1));
    } else {
      assert(!stats.recovered_seals && !stats.io_retries && !kytestore::fault::Snapshot().front().hits);
      kytestore::fault::Reset();
    }
    Check(store.GetInfo(1, info));
    assert(info.Status() == 1 && info.length == 7 && info.seal_time == 123 && info.chunk_journal_sn == 4);
    Check(store.Seal(1, kytestore::tests::ObservedUid(store, 1), 123));
    Check(store.Read(1, 0, 7, bytes));
    assert(bytes == "payload");
    assert(journal.LastChunkJournalSn() == 4);
  }
}
void TestFileRecoveryReadRetry(const std::string& parent) {
  const auto path = parent + "/retry-read";
  assert(::mkdir(path.c_str(), 0700) == 0);
  {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "payload"));
    ChunkState before_seal;
    Check(store.Stat(1, before_seal));
    Check(fs.Seal(1, 7, 123, before_seal.unique_id));
  }
  for (unsigned phase = 0; phase < 3; ++phase) {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    if (phase < 2)
      kytestore::fault::Configure(
          1, {{"file.recovery_read", 1000000, 0, 3, phase == 0 ? Code::kOutOfMemory : Code::kIoTimeout}});
    auto result = RecoverChunks(path, fs, journal, kv, stats, generation);
    kytestore::fault::Reset();
    if (phase == 0) {
      assert(result.code == Code::kOutOfMemory && !stats.io_retries && !stats.deferred_chunks &&
             journal.LastChunkJournalSn() == 1);
      continue;
    }
    Check(result);
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    if (phase == 1) {
      ChunkState state;
      Check(kv.Get(1, state));
      assert(stats.io_retries == 2 && stats.deferred_chunks == 1 && !stats.damaged_files);
      assert(state.status == ChunkStatus::BrokenReadOnly && state.recheck_pending &&
             state.status.HealthyStatus() == ChunkStatus::Writable && state.chunk_journal_sn == 2);
      kytestore::fault::Configure(2, {{"file.sync_created", 1000000, 0, 1, Code::kIoTimeout}});
      assert(store.RetryRecovery(1).code == Code::kIoTimeout);
      kytestore::fault::Reset();
      Check(kv.Get(1, state));
      assert(state.recheck_pending && state.status.HealthyStatus() == ChunkStatus::Writable &&
             state.status == ChunkStatus::BrokenReadOnly && journal.LastChunkJournalSn() == 2);
      Check(store.RetryRecovery(1));  // A valid footer wins over the old Writable state.
    }
    ChunkInfo info;
    Check(store.GetInfo(1, info));
    assert(info.Status() == 1 && info.seal_time == 123 && info.chunk_journal_sn == 3 && !(info.recovery_flags & 8));
    std::string out;
    Check(store.Read(1, 0, 7, out));
    assert(out == "payload");
  }
}
#endif
struct RaceOp {
  LocalChunkStore* store;  // Store on which the concurrent operation runs.
  bool remove;             // Select the deletion case.
  Result result;           // Observed operation result.
  bool done = false;       // Worker coroutine has finished.
  void Run() {
    std::string output;
    result = remove ? store->Delete(1, ObservedUid(*store, 1)) : store->Read(1, 0, 1, output);
    done = true;
  }
};
photon::join_handle* StartRace(RaceOp& op) {
  return photon::thread_enable_join(photon::thread_create11(&RaceOp::Run, &op));
}
void WaitRace(const bool& value) {
  unsigned tries = 0;
  while (!value && ++tries < 100000) Yield();
  assert(value);
}
void TestDeleteFencesLateReadError() {
  RaceFS fs;
  RaceJournal journal;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  store.SetCooperativeYield(&Yield);
  store.SetLifecycle(&journal);
  Check(store.Create(1));
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(kPayloadBytes, 'x')));
  fs.pause_read = true;
  fs.read_error = Code::kCrcFailed;
  RaceOp reader{&store, false};
  auto* r = StartRace(reader);
  WaitRace(fs.read_started);
  journal.paused = ChunkStatus::LogicalDeleted;
  RaceOp deleter{&store, true};
  auto* d = StartRace(deleter);
  WaitRace(journal.entered);
  fs.release_read = true;
  WaitRace(reader.done);
  assert(reader.result.code == Code::kCrcFailed && fs.deletes == 0);
  journal.release = true;
  photon::thread_join(r);
  photon::thread_join(d);
  Check(deleter.result);
  assert(journal.persisted.size() == 2 && journal.persisted.back() == ChunkStatus::LogicalDeleted && !fs.deletes);
  ChunkState state;
  Check(kv.Get(1, state));
  assert(state.status == ChunkStatus::LogicalDeleted);
}
struct TrimRace {
  LocalChunkStore* store;  // Store under concurrent trim.
  Result result;           // Result returned by trim.
  bool done = false;       // Trim worker has finished.
  void Run() {
    result = store->Trim(1, ObservedUid(*store, 1), 0, kPayloadBytes);
    done = true;
  }
};
void TestTrimDrainsReaders() {
  RaceFS fs;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  store.SetCooperativeYield(&Yield);
  Check(store.Create(1));
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(2 * kPayloadBytes, 'x')));
  ChunkState sealed;
  Check(kv.Get(1, sealed));
  sealed.status = ChunkStatus::Sealed;
  Check(kv.Put(1, sealed));
  assert(store.Trim(1, sealed.unique_id, 1, kPayloadBytes).code == Code::kInvalidArgument);
  assert(!store.GetTrimReadMetrics().guards);
  fs.pause_read = true;
  fs.pause_trim = true;
  RaceOp reader{&store, false};
  auto* r = StartRace(reader);
  WaitRace(fs.read_started);
  TrimRace trim{&store};
  auto* t = photon::thread_enable_join(photon::thread_create11(&TrimRace::Run, &trim));
  for (int i = 0; !store.GetTrimReadMetrics().oldest_us && i < 100000; ++i) Yield();
  const auto draining = store.GetTrimReadMetrics();
  assert(draining.active == 1 && draining.oldest_us && !draining.guards && !draining.blocked_ranges);
  assert(!trim.done && fs.trims == 0);
  std::string out;
  assert(store.Read(1, 0, 1, out).code == Code::kBusy);
  assert(store.Append(1, kytestore::tests::ObservedUid(store, 1), 2 * kPayloadBytes, "x").code == Code::kBusy);
  assert(store.Trim(1, sealed.unique_id, 0, kPayloadBytes).code == Code::kBusy);
  assert(store.GetTrimReadMetrics().blocked_ranges == 1);
  fs.release_read = true;
  photon::thread_join(r);
  for (int i = 0; !fs.trims && i < 100000; ++i) Yield();
  assert(fs.trims == 1 && !trim.done);
  // The second page is outside the discard. The whole-Chunk exclusion still applies.
  assert(store.Read(1, kPayloadBytes, 1, out).code == Code::kBusy);
  const auto backend = store.GetTrimReadMetrics();
  assert(backend.active == 1 && backend.blocked_ranges == 2 && !backend.contended.count);
  fs.pause_trim = false;
  photon::thread_join(t);
  Check(reader.result);
  Check(trim.result);
  assert(fs.trims == 1);
  const auto done = store.GetTrimReadMetrics();
  assert(done.guards == 1 && !done.active && !done.oldest_us && done.blocked_ranges == 2);
  assert(done.contended.count == 1 && done.contended.sum_us == done.guard_us);
  assert(done.drain_us >= draining.oldest_us && done.drain_us <= backend.oldest_us &&
         done.guard_us >= backend.oldest_us);
  Check(store.Read(1, kPayloadBytes, 1, out));
  Check(store.Trim(1, sealed.unique_id, 0, kPayloadBytes));
  const auto quiet = store.GetTrimReadMetrics();
  assert(quiet.guards == 2 && quiet.contended.count == 1 && quiet.blocked_ranges == 2);
  assert(quiet.drain_us == done.drain_us && quiet.contended.sum_us == done.guard_us);
}
static void RecentReclaimHints() {
  RecoverySchedule schedule;
  assert(schedule.FullSweepDue(123));
  assert(!schedule.FullSweepDue(123 + MaintenanceSchedule::kRetryUs - 1));
  assert(schedule.FullSweepDue(123 + MaintenanceSchedule::kRetryUs));
  ReclaimQueue ring;
  for (uint64_t i = 0; i < ReclaimQueue::kCapacity + 1; ++i) ring.Push({i, i + 1, i + 2});
  assert(ring.Size() == ReclaimQueue::kCapacity);
  ReclaimQueue::Hint hint;
  assert(ring.Pop(hint) && hint.id == 0);
  ring.Push({700, 701, 702});
  for (uint64_t i = 1; i < ReclaimQueue::kCapacity; ++i) assert(ring.Pop(hint) && hint.id == i);
  assert(ring.Pop(hint) && hint.sn == 702 && !ring.Pop(hint));

  RaceFS fs;
  RaceJournal journal;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  store.SetLifecycle(&journal);
  store.SetCooperativeYield(&Yield);
  RecoveryWorkStats stats;
  std::atomic<bool> stop{true};
  const auto retire = [&](uint64_t id) {
    Check(store.Create(id));
    const auto uid = ObservedUid(store, id);
    Check(store.Append(id, uid, 0, "ab"));
    Check(store.Delete(id, uid));
    Check(store.Delete(id, uid));
  };
  const auto recent = [&] { return ChunkRecovery::ReclaimRecent(store, kv, stop, stats); };
  retire(1);
  Check(recent());
  assert(!fs.deletes && kv.Metadata().reclaim_bytes == 2);
  stop = false;
  fs.fail_delete = true;
  assert(recent().code == Code::kIoError);
  Check(recent());
  assert(fs.deletes == 1 && stats.reclaim.recent == 1 && stats.reclaim.failures == 1 && stats.reclaim.bytes == 0);
  fs.fail_delete = false;
  Check(ChunkRecovery::RetryPending(store, kv, stop, &stats));
  assert(stats.reclaim.bytes == 2 && stats.reclaim.successes == 1 && !kv.HasPendingRecovery());

  // An explicit retry can remove and recreate a Chunk before a delayed hint runs.
  retire(2);
  Check(store.RetryRecovery(2));
  Check(store.Create(2));
  const auto uid = ObservedUid(store, 2);
  Check(recent());
  assert(fs.deletes == 3 && ObservedUid(store, 2) == uid);
  Check(store.Delete(2, uid));
  ChunkState state;
  Check(kv.Get(2, state));
  ++state.chunk_journal_sn;
  Check(kv.Put(2, state));
  Check(recent());
  assert(fs.deletes == 3 && stats.reclaim.recent == 1);
  --state.chunk_journal_sn;
  Check(kv.Put(2, state));
  Check(ChunkRecovery::RetryPending(store, kv, stop, &stats));

  constexpr size_t n = ReclaimQueue::kCapacity + 5;
  for (uint64_t i = 0; i < n; ++i) retire(100 + i);
  assert(kv.Metadata().reclaim_bytes == 2 * n);
  Check(recent());
  assert(stats.reclaim.recent > 1 && stats.reclaim.recent <= 1 + ReclaimQueue::kBatch);
  for (size_t i = 0; i < n; ++i) Check(recent());
  assert(stats.reclaim.recent == ReclaimQueue::kCapacity + 1 && kv.Metadata().reclaim_pending == 5);
  Check(ChunkRecovery::RetryPending(store, kv, stop, &stats));
  assert(!kv.HasPendingRecovery() && !kv.Metadata().reclaim_bytes);
  assert(stats.reclaim.bytes == 2 * (n + 1) && stats.reclaim.attempts == n + 3);
}

void TestDeleteRetriesPhysicalReclamation() {
  RaceFS fs;
  RaceJournal journal;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  store.SetCooperativeYield(&Yield);
  store.SetLifecycle(&journal);
  Check(store.Create(1));
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "data"));
  fs.fail_delete = true;
  const auto uid = ObservedUid(store, 1);
  Check(store.Delete(1, uid));
  Check(store.Delete(1, uid));
  ChunkState state;
  Check(kv.Get(1, state));
  assert(state.NeedsReclaim());
  assert(journal.persisted.size() == 2 && fs.deletes == 0 && kv.Metadata().logical_used_bytes == 0);
  assert(store.Create(1).code == Code::kBusy);
  std::string output = "stale";
  assert(store.Read(1, 0, 1, output).code == Code::kChunkDeleted && output.empty());
  assert(kv.HasPendingRecovery() && kv.Metadata().reclaim_pending == 1 && kv.Metadata().reclaim_bytes == 4);
  assert(store.RetryRecovery(1).code == Code::kIoError && journal.physical_deletes == 0);
  fs.fail_delete = false;
  Check(store.RetryRecovery(1));
  assert(fs.deletes == 2 && journal.physical_deletes == 1 && !kv.HasPendingRecovery());
  assert(kv.Metadata().reclaim_bytes == 0);
  assert(store.Delete(1, uid).code == Code::kNotFound);
}
void TestChunkMetaCheckpointCannotSeeUnjournaledBroken() {
  RaceFS fs;
  RaceJournal journal;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  store.SetCooperativeYield(&Yield);
  store.SetLifecycle(&journal);
  Check(store.Create(1));
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(kPayloadBytes, 'x')));
  fs.read_error = Code::kCrcFailed;
  journal.paused = ChunkStatus::BrokenReadOnly;
  RaceOp reader{&store, false};
  auto* r = StartRace(reader);
  WaitRace(journal.entered);
  ChunkState state;
  Check(kv.Get(1, state));
  assert(state.status == ChunkStatus::Writable && state.chunk_journal_sn == 1);
  std::size_t cursor = 0;
  std::vector<KVRecord> snapshot;
  Check(kv.CopyBatch(cursor, kv.SnapshotLimit(), 256, snapshot));
  assert(snapshot.size() == 1 && snapshot[0].state.status == ChunkStatus::Writable &&
         snapshot[0].state.chunk_journal_sn == 1);
  std::string output;
  assert(store.Read(1, 0, 1, output).code == Code::kCrcFailed);
  journal.release = true;
  photon::thread_join(r);
  assert(reader.result.code == Code::kCrcFailed);
  Check(kv.Get(1, state));
  assert(state.status == ChunkStatus::BrokenReadOnly && state.chunk_journal_sn == 2);
}
void TestJournalFailureFencesInflightRead() {
  RaceFS fs;
  RaceJournal journal;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  store.SetCooperativeYield(&Yield);
  store.SetLifecycle(&journal);
  Check(store.Create(1));
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(kPayloadBytes, 'x')));
  Check(store.Create(3));
  Check(store.Delete(3, ObservedUid(store, 3)));
  fs.pause_read = true;
  RaceOp reader{&store, false};
  auto* r = StartRace(reader);
  WaitRace(fs.read_started);
  ChunkInfo info;
  Check(store.GetInfo(1, info));
  assert(info.length == kPayloadBytes);
  RaceOp deleting{&store, true};
  auto* d = StartRace(deleting);
  ChunkState state;
  do {
    Yield();
    Check(kv.Get(1, state));
  } while (state.status != ChunkStatus::LogicalDeleted);
  journal.fail = true;
  assert(store.Create(2).code == Code::kIoError);
  assert(store.GetInfo(1, info).code == Code::kJournalUnavailable && !info.id && !info.length);
  assert(store.GetInfo(2, info).code == Code::kJournalUnavailable);
  for (const uint64_t id : {1, 3, 4}) assert(store.Delete(id, 1).code == Code::kJournalUnavailable);
  WaitRace(deleting.done);
  photon::thread_join(d);
  assert(deleting.result.ok() && fs.deletes == 0);
  fs.release_read = true;
  photon::thread_join(r);
  assert(reader.result.code == Code::kJournalUnavailable);
  std::string output = "stale";
  assert(store.Read(1, 0, 1, output).code == Code::kJournalUnavailable && output.empty());
  assert(store.Append(1, 1, kPayloadBytes, "z").code == Code::kJournalUnavailable);
}
void TestAllocatedZerosAreCorrupt(const std::string& path) {
  for (bool hole : {false, true}) {
    const auto sub = path + (hole ? "/unexpected-hole" : "/allocated-zero");
    assert(::mkdir(sub.c_str(), 0700) == 0);
    for (unsigned restart = 0; restart < 2; ++restart) {
      PhotonFileChunkFS fs(sub);
      Check(fs.Ready());
      MemoryLocalKV kv;
      PhotonChunkJournal journal(sub, fs.disk_id());
      Check(journal.Ready());
      if (restart) {
        RecoveryStats stats;
        uint64_t generation = 0;
        Check(RecoverChunks(sub, fs, journal, kv, stats, generation));
      }
      LocalChunkStore store(kv, fs);
      store.SetLifecycle(&journal);
      store.SetCooperativeYield(&Yield);
      if (!restart) {
        Check(store.Create(1));
        Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(2 * kPayloadBytes, 'x')));
        int fd = ::open((sub + "/1.chunk").c_str(), O_RDWR);
        assert(fd >= 0);
        if (hole)
          assert(::fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, kPageBytes, kPageBytes) == 0);
        else {
          Page zeros{};
          assert(::pwrite(fd, zeros.data(), zeros.size(), kPageBytes) == ssize_t(zeros.size()));
        }
        assert(::fsync(fd) == 0);
        ::close(fd);
      }
      std::string out = "stale";
      assert(store.Read(1, 0, kPayloadBytes, out).code == Code::kCrcFailed && out.empty());
      Check(store.Read(1, kPayloadBytes, kPayloadBytes, out));
      assert(out == std::string(kPayloadBytes, 'x'));
    }
  }
}
void TestChunkMetaCheckpointCannotHideInvalidHistory(const std::string& path) {
  const std::string sub = path + "/invalid-transition";
  // Make this only after the parent store journal has already been initialized.
  assert(::mkdir(sub.c_str(), 0700) == 0);
  {
    PhotonFileChunkFS fs(sub);
    Check(fs.Ready());
    PhotonChunkJournal journal(sub, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    store.SetCooperativeYield(&Yield);
    Check(store.Create(1));
    ChunkState state;
    Check(kv.Get(1, state));
    state.status = ChunkStatus::BrokenReadOnly;
    Check(journal.Persist(1, state));
    state.status = ChunkStatus::Sealed;
    state.seal_time = 42;
    Check(journal.Persist(1, state));
    Check(kv.Put(1, state));
    PhotonChunkMetaCheckpoint chunk_meta_checkpoint(sub, fs.disk_id());
    Check(chunk_meta_checkpoint.Dump(kv, 1));
  }
  {
    PhotonFileChunkFS fs(sub);
    Check(fs.Ready());
    PhotonChunkJournal journal(sub, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats stats;
    std::uint64_t generation = 0;
    assert(RecoverChunks(sub, fs, journal, kv, stats, generation).code == Code::kCorruption);
  }
}
void Test(const std::string& path) {
  constexpr std::string_view kNewChunkPayload = "written after the snapshot";
  std::uint64_t saved_chunk_journal_sn = 0;
  {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    store.SetCooperativeYield(&Yield);
    Check(store.Create(1));
    saved_chunk_journal_sn = journal.LastChunkJournalSn();
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(2048, 'a')));
    std::string out;
    Check(store.Read(1, 0, 2048, out));
    assert(out == std::string(2048, 'a'));
    assert(journal.LastChunkJournalSn() == saved_chunk_journal_sn);  // data IO is never journaled
    Check(store.Create(2));
    Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, "sealed data"));
    Check(store.Create(3));
    Check(store.Append(3, kytestore::tests::ObservedUid(store, 3), 0, "deleted data"));
    Check(store.Create(4));
    Check(store.Append(4, kytestore::tests::ObservedUid(store, 4), 0, "pending seal"));
    PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path, fs.disk_id());
    Check(chunk_meta_checkpoint.Dump(kv, 1));
    // State changes after chunk_meta_checkpoint must be recovered solely from lifecycle log.
    Check(store.Seal(2, kytestore::tests::ObservedUid(store, 2), 123456));
    Check(store.Delete(3, ObservedUid(store, 3)));
    Check(store.Create(5));
    Check(store.Append(5, kytestore::tests::ObservedUid(store, 5), 0, kNewChunkPayload));
    // Simulate crash after durable footer, before durable SEAL record.
    ChunkState before_seal;
    Check(store.Stat(4, before_seal));
    Check(fs.Seal(4, 12, 987654, before_seal.unique_id));
    // Physical orphan created before ADD commit is not an authoritative chunk.
    Check(fs.Create(99));
    Check(fs.SyncCreated(99));
    saved_chunk_journal_sn = journal.LastChunkJournalSn();
  }
  {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats stats;
    std::uint64_t generation = 0;
    Check(RecoverChunks(path, fs, journal, kv, stats, generation));
    assert(generation == 1);
    ChunkState state;
    Check(kv.Get(1, state));
    assert(state.status == ChunkStatus::Writable && state.length == 2048);
    Check(kv.Get(2, state));
    assert(state.status == ChunkStatus::Sealed && state.length == 11 && state.seal_time == 123456);
    Check(kv.Get(3, state));
    assert(state.status == ChunkStatus::LogicalDeleted);
    Check(kv.Get(4, state));
    assert(state.status == ChunkStatus::Sealed && state.length == 12 && state.seal_time == 987654);
    Check(kv.Get(5, state));
    assert(state.status == ChunkStatus::Writable && state.length == kNewChunkPayload.size());
    assert(kv.Get(99, state).code == Code::kNotFound);
    assert(::access((path + "/99.chunk").c_str(), F_OK) == 0);  // orphan evidence preserved
    assert(stats.recovered_seals == 1 && journal.LastChunkJournalSn() == saved_chunk_journal_sn + 1);
    saved_chunk_journal_sn = journal.LastChunkJournalSn();
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    store.SetCooperativeYield(&Yield);
    std::string out;
    Check(store.Read(2, 0, 11, out));
    assert(out == "sealed data");
    assert(store.Append(2, kytestore::tests::ObservedUid(store, 2), 11, "x").code == Code::kChunkSealed);
    assert(store.Read(3, 0, 1, out).code == Code::kChunkDeleted);
    assert(store.Create(3).code == Code::kBusy);
    Check(store.ReclaimDeleted(3));
    Check(store.Create(3));
    Check(store.Append(3, ObservedUid(store, 3), 0, "new"));
    assert(store.Create(3).code == Code::kAlreadyExists);
    Check(store.Read(4, 0, 12, out));
    assert(out == "pending seal");
    assert(store.Append(4, kytestore::tests::ObservedUid(store, 4), 12, "late").code == Code::kChunkSealed);
    // No durable ACK reconstruction is claimed: resume at observed valid prefix.
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 2048, std::string(3000, 'b')));
    Check(store.Read(1, 0, 5048, out));
    assert(out == std::string(2048, 'a') + std::string(3000, 'b'));
    Check(store.Read(5, 0, kNewChunkPayload.size(), out));
    assert(out == kNewChunkPayload);
    // Validate lifecycle opcodes through the actual same-owner TCP SDK path.
    PhotonChunkServer server(store);
    Check(server.Start());
    PhotonChunkClient client{RpcRequestSource::Internal};
    Check(client.Connect("127.0.0.1", server.port()));
    Check(client.Create(6));
    Check(client.Append(6, kytestore::tests::ObservedUid(client, 6), 0, "rpc lifecycle"));
    kytestore_seal_info_t seal{13, 1, 111222, UINT64_MAX, ObservedUid(client, 6)};
    // A matching EOF cannot authorize a lifecycle request for a different incarnation.
    const uint64_t stale_uid = seal.unique_id == 1 ? 2 : 1;
    auto stale_seal = seal;
    stale_seal.unique_id = stale_uid;
    const auto before_stale = journal.LastChunkJournalSn();
    assert(client.Seal(6, stale_seal).code == Code::kConflict);
    assert(client.SyncChunk(6, stale_uid, seal.final_size).code == Code::kConflict);
    Check(client.SyncChunk(6, seal.unique_id, seal.final_size));
    assert(journal.LastChunkJournalSn() == before_stale);
    Check(client.Seal(6, seal));
    Check(client.Read(6, 0, 13, out));
    assert(out == "rpc lifecycle");
    assert(client.Append(6, kytestore::tests::ObservedUid(client, 6), 13, "x").code == Code::kChunkSealed);
    Check(client.Delete(6, ObservedUid(client, 6)));
    assert(client.Read(6, 0, 1, out).code == Code::kChunkDeleted);
    Check(client.Delete(6, ObservedUid(client, 6)));  // Repeated logical deletion leaves the file in place.
    assert(::access((path + "/6.chunk").c_str(), F_OK) == 0);
    Check(store.ReclaimDeleted(6));
    assert(::access((path + "/6.chunk").c_str(), F_OK) != 0);
    Check(client.Create(7));
    const std::string trim_data(3 * kPayloadBytes + 17, 't');
    Check(client.Append(7, kytestore::tests::ObservedUid(client, 7), 0, trim_data));
    seal = {trim_data.size(), 1, 123, UINT64_MAX, ObservedUid(client, 7)};
    Check(client.Seal(7, seal));
    struct stat blocks_before {
    }, blocks_after{};
    assert(::stat((path + "/7.chunk").c_str(), &blocks_before) == 0);
    const auto before_trim_chunk_journal_sn = journal.LastChunkJournalSn();
    Check(client.Trim(7, ObservedUid(client, 7), kPayloadBytes, kPayloadBytes));
    assert(journal.LastChunkJournalSn() == before_trim_chunk_journal_sn);  // discard has no application metadata
    assert(::stat((path + "/7.chunk").c_str(), &blocks_after) == 0);
    assert(blocks_before.st_size == blocks_after.st_size && blocks_after.st_blocks < blocks_before.st_blocks);
    int extent_fd = ::open((path + "/7.chunk").c_str(), O_RDONLY);
    assert(extent_fd >= 0);
    assert(::lseek(extent_fd, 2 * kPageBytes, SEEK_HOLE) == off_t(2 * kPageBytes));
    assert(::lseek(extent_fd, 2 * kPageBytes, SEEK_DATA) == off_t(3 * kPageBytes));
    ::close(extent_fd);
    assert(client.Read(7, 0, trim_data.size(), out).code == Code::kCrcFailed && out.empty());
    Check(client.Read(7, 2 * kPayloadBytes, kPayloadBytes + 17, out));
    assert(out == std::string(kPayloadBytes + 17, 't'));
    Check(store.Stat(7, state));
    assert(state.length == trim_data.size());
    assert(client.Trim(7, ObservedUid(client, 7), 1, kPayloadBytes).code == Code::kInvalidArgument);
    assert(client.Trim(7, ObservedUid(client, 7), 3 * kPayloadBytes, kPayloadBytes).code == Code::kOutOfRange);
    assert(client.Trim(7, ObservedUid(client, 7), 0, 0).code == Code::kInvalidArgument);
    Check(client.Trim(7, ObservedUid(client, 7), kPayloadBytes, kPayloadBytes));  // idempotent
    assert(client.Append(7, kytestore::tests::ObservedUid(client, 7), trim_data.size(), "after trim").code ==
           Code::kChunkSealed);
    client.Close();
    server.Stop();
    saved_chunk_journal_sn += 10;  // Includes both seal decisions, their completions and two physical deletions.
    // Reading already Broken must not append an unbounded number of log entries.
    assert(journal.LastChunkJournalSn() <= saved_chunk_journal_sn + 1);
    saved_chunk_journal_sn = journal.LastChunkJournalSn();
  }
  {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats stats;
    std::uint64_t generation = 0;
    Check(RecoverChunks(path, fs, journal, kv, stats, generation));
    ChunkState state;
    Check(kv.Get(1, state));
    assert(state.length == 5048 && state.status == ChunkStatus::Writable);
    Check(kv.Get(3, state));
    assert(state.status == ChunkStatus::Writable && state.length == 3 && !state.seal_time);
    Check(kv.Get(4, state));
    assert(state.status == ChunkStatus::Sealed && state.length == 12 && state.seal_time == 987654);
    assert(journal.LastChunkJournalSn() == saved_chunk_journal_sn);  // repeated recovery is idempotent
    Check(kv.Get(7, state));
    assert(state.status == ChunkStatus::Sealed && state.length == 3 * kPayloadBytes + 17);
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    store.SetCooperativeYield(&Yield);
    std::string out;
    assert(store.Read(7, 0, state.length, out).code == Code::kCrcFailed && out.empty());
    Check(store.Read(7, 2 * kPayloadBytes, kPayloadBytes + 17, out));
    assert(out == std::string(kPayloadBytes + 17, 't'));
  }
}
int Entry(int argc, char** argv) {
  assert(argc == 2);
  assert(photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  TestSealAndDamagePublication(false);
  TestSealAndDamagePublication(true);
  TestFreezeEvidence();
  TestDamageDuringFreezePublication();
  TestTrimDrainsReaders();
  TestDeleteRetriesPhysicalReclamation();
  RecentReclaimHints();
  TestDeleteFencesLateReadError();
  TestChunkMetaCheckpointCannotSeeUnjournaledBroken();
  TestJournalFailureFencesInflightRead();
  Test(argv[1]);
  TestAllocatedZerosAreCorrupt(argv[1]);
  TestChunkMetaCheckpointCannotHideInvalidHistory(argv[1]);
  TestRecoveryPublication();
#ifdef KYTE_ENABLE_FAULT_INJECTION
  TestFileRecoveryReadRetry(argv[1]);
  TestFileSealRecoveryBarrier(argv[1]);
#endif
  photon::fini();
  std::cout << "PASS lifecycle chunk_meta_checkpoint replay, footer, tombstone, observed append, orphan isolation\n";
  return 0;
}
}  // namespace kytestore::tests::lifecycle_recovery
