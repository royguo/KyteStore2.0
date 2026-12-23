#include "file_faults.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "kytestore/c/blob.h"
#include "kytestore/c/lease.h"
#include "kytestore/c/peer.h"
#include "kytestore/c/topology.h"

enum class Fault {
  None,
  CheckUnavailable,
  LoseCleanupReply,
  CrashBefore,
  CrashAfter,
  LoseReply,
  SlowSync,
  BlockSync,
  ReadTimeout,
  ReadUnavailable,
  ReadBusy,
  LostChunkBlock,
  LostChunkThenBlock,
  LostChunkOnce,
  LostChunk,
  BrokenChunk,
  BadCrc,
  BlockPeer,
  BlockPeerReply,
  ReaderDelete,
  BadAge,
  LostPeer,
  FailRenew,
  LoseSecond,
  RevokeZero,
  BlockRenewal,
  BusySecond,
  Full,
  Unavailable,
  ArmDirectoryRead,
  DirectoryRefreshTimeout,
  Busy,
  RepeatedBusy,
  LostAppend,
  TimeoutReplacement,
  LostSecondAppend
};
static std::atomic<Fault> fault{Fault::None};

static std::mutex gate;
static std::condition_variable changed;
static bool blocked = false;

bool WaitForBlockedSync() {
  std::unique_lock lock(gate);
  return changed.wait_for(lock, std::chrono::seconds(6), [] { return blocked; });
}

void ResumeSync() {
  std::lock_guard lock(gate);
  blocked = false;
  changed.notify_all();
}

static bool WaitForResume() {
  std::unique_lock lock(gate);
  blocked = true;
  changed.notify_all();
  return changed.wait_for(lock, std::chrono::seconds(8), [] { return !blocked; });
}

bool ArmFileFault(std::string_view name) {
  if (name == "deny-check")
    fault = Fault::CheckUnavailable;
  else if (name == "lost-cleanup")
    fault = Fault::LoseCleanupReply;
  else if (name == "resume-check")
    fault = Fault::None;
  else if (name == "before")
    fault = Fault::CrashBefore;
  else if (name == "after")
    fault = Fault::CrashAfter;
  else if (name == "lost")
    fault = Fault::LoseReply;
  else if (name == "slow")
    fault = Fault::SlowSync;
  else if (name == "read-timeout")
    fault = Fault::ReadTimeout;
  else if (name == "read-unavailable")
    fault = Fault::ReadUnavailable;
  else if (name == "read-busy")
    fault = Fault::ReadBusy;
  else if (name == "lost-chunk-block")
    fault = Fault::LostChunkBlock;
  else if (name == "lost-chunk-once")
    fault = Fault::LostChunkOnce;
  else if (name == "lost-chunk")
    fault = Fault::LostChunk;
  else if (name == "broken-chunk")
    fault = Fault::BrokenChunk;
  else if (name == "bad-crc")
    fault = Fault::BadCrc;
  else if (name == "block-peer")
    fault = Fault::BlockPeer;
  else if (name == "block-peer-reply")
    fault = Fault::BlockPeerReply;
  else if (name == "bad-age")
    fault = Fault::BadAge;
  else if (name == "reader-delete")
    fault = Fault::ReaderDelete;
  else if (name == "lost-peer")
    fault = Fault::LostPeer;
  else if (name == "revoke-zero")
    fault = Fault::RevokeZero;
  else if (name == "block-renewal")
    fault = Fault::BlockRenewal;
  else if (name == "busy-second")
    fault = Fault::BusySecond;
  else if (name == "lose-second")
    fault = Fault::LoseSecond;
  else if (name == "fail-renew")
    fault = Fault::FailRenew;
  else if (name == "block")
    fault = Fault::BlockSync;
  else if (name == "full")
    fault = Fault::Full;
  else if (name == "busy")
    fault = Fault::Busy;
  else if (name == "busy-twice")
    fault = Fault::RepeatedBusy;
  else if (name == "lost-second-append")
    fault = Fault::LostSecondAppend;
  else if (name == "timeout-replacement")
    fault = Fault::TimeoutReplacement;
  else if (name == "lost-append")
    fault = Fault::LostAppend;
  else if (name == "directory-refresh-timeout")
    fault = Fault::ArmDirectoryRead;
  else if (name == "unavailable")
    fault = Fault::Unavailable;
  else
    return false;
  return true;
}
// Only the test executable wraps the installed public ABI. The real MS and Blob IO remain on the path.
static std::atomic<uint64_t> read_bytes{0}, appends{0}, syncs{0};
Transfers TransferCounters() { return {read_bytes.load(), appends.load(), syncs.load()}; }
static thread_local ForegroundIo io;
ForegroundIo TakeForegroundIo() { return std::exchange(io, {}); }

static std::atomic<uint64_t> peer_calls{0};
uint64_t PeerCalls() { return peer_calls.load(); }
static thread_local uint64_t last_peer = 0;
uint64_t LastPeer() { return last_peer; }

extern "C" decltype(kytestore_blob_peer_call_into) __real_kytestore_blob_peer_call_into;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_peer_call_into(kytestore_peer_t* client, uint64_t dest,
                                                                        kytestore_blob_string_view_t req,
                                                                        kytestore_peer_sink_t reply) {
  last_peer = dest;
  ++peer_calls;
  Fault mode = Fault::BlockPeer;
  if (fault.compare_exchange_strong(mode, Fault::None) && !WaitForResume()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  std::string changed;
  mode = Fault::BadAge;
  if (fault.compare_exchange_strong(mode, Fault::None)) {
    changed.assign(req.data, req.size);
    if (!changed.starts_with("KCV3") || changed.size() < 30 || changed[5] != 1) return {KYTESTORE_INTERNAL, 0};
    changed[5] = 2;
    req = {changed.data(), changed.size()};
  }
  mode = Fault::ReaderDelete;
  if (fault.compare_exchange_strong(mode, Fault::None)) {
    // Send a structurally valid KCV3 Delete from a reader. The owner must check the source role.
    changed.assign(req.data, req.size);
    if (!changed.starts_with("KCV3") || changed.size() < 30 || changed[4] != 2) return {KYTESTORE_PROTOCOL_ERROR, 0};
    changed[4] = 3;
    req = {changed.data(), changed.size()};
  }
  auto s = __real_kytestore_blob_peer_call_into(client, dest, req, reply);
  mode = Fault::LostPeer;
  if (!s.code && fault.compare_exchange_strong(mode, Fault::None)) {
    return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_DEADLINE_EXCEEDED};
  }
  return s;
}

extern "C" decltype(kytestore_blob_peer_reply_take) __real_kytestore_blob_peer_reply_take;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_peer_reply_take(kytestore_peer_reply_t* reply,
                                                                         kytestore_blob_string_view_t bytes,
                                                                         void (*release)(void*), void* context) {
  Fault mode = Fault::BlockPeerReply;
  if (fault.compare_exchange_strong(mode, Fault::None) && !WaitForResume()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  return __real_kytestore_blob_peer_reply_take(reply, bytes, release, context);
}

extern "C" decltype(kytestore_blob_topology_list) __real_kytestore_blob_topology_list;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_topology_list(kytestore_blob_client_t* client,
                                                                       kytestore_topology_scope_t scope,
                                                                       kytestore_topology_snapshot_t* snapshot) {
  ++io.lists;
  return __real_kytestore_blob_topology_list(client, scope, snapshot);
}

extern "C" decltype(kytestore_blob_unlink_by_prefix) __real_kytestore_blob_unlink_by_prefix;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_unlink_by_prefix(
    kytestore_blob_client_t* client, uint16_t ns, kytestore_blob_string_view_t prefix,
    const kytestore_blob_unlink_options_t* options, kytestore_blob_unlink_result_t* result) {
  auto s = __real_kytestore_blob_unlink_by_prefix(client, ns, prefix, options, result);
  Fault mode = Fault::LoseCleanupReply;
  if (!s.code && result->unlinked == 1 && result->has_more && fault.compare_exchange_strong(mode, Fault::None)) {
    // MS removed the first name but the caller received no decision or cursor for that page.
    *result = {};
    result->failed = result->has_more = 1;
    return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_TIMEOUT};
  }
  return s;
}

static std::atomic<uint64_t> head_batches{0}, inspected_slots{0};
HeadIo HeadCounters() { return {head_batches.load(), inspected_slots.load()}; }
extern "C" decltype(kytestore_blob_inspect_lease_heads) __real_kytestore_blob_inspect_lease_heads;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_inspect_lease_heads(kytestore_blob_client_t* client,
                                                                             uint16_t ns,
                                                                             kytestore_blob_string_view_t directory,
                                                                             const uint64_t* ids, size_t count,
                                                                             kytestore_blob_id_t* result) {
  ++io.inspections;
  ++head_batches;
  inspected_slots += count;
  return __real_kytestore_blob_inspect_lease_heads(client, ns, directory, ids, count, result);
}
extern "C" decltype(kytestore_blob_inspect_lease) __real_kytestore_blob_inspect_lease;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_inspect_lease(kytestore_blob_client_t* client, uint16_t ns,
                                                                       kytestore_blob_string_view_t resource,
                                                                       kytestore_lease_state_t* result) {
  ++io.inspections;
  if (fault == Fault::CheckUnavailable) return {KYTESTORE_UNAVAILABLE, 0};
  return __real_kytestore_blob_inspect_lease(client, ns, resource, result);
}
extern "C" decltype(kytestore_blob_append_with_timeout) __real_kytestore_blob_append_with_timeout;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_append_with_timeout(kytestore_blob_handle_t* handle,
                                                                             const void* data, size_t length,
                                                                             kytestore_blob_append_result_t* result,
                                                                             uint32_t timeout,
                                                                             kytestore_blob_completion_t done) {
  ++io.appends;
  ++appends;
  // Lose a successful Append response, so replay on the original handle would duplicate real data.
  auto s = __real_kytestore_blob_append_with_timeout(handle, data, length, result, timeout, done);
  if (!s.code) {
    Fault mode = Fault::RepeatedBusy;
    if (fault.compare_exchange_strong(mode, Fault::Busy)) return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_BUSY};
    mode = Fault::Busy;
    if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_BUSY};
    mode = Fault::LostSecondAppend;
    if (result->offset && fault.compare_exchange_strong(mode, Fault::None))
      return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_ERROR};
    mode = Fault::TimeoutReplacement;
    if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_TIMEOUT};
    mode = Fault::LostAppend;
    if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_ERROR};
  }
  return s;
}

// Arm before opening the DB for input faults or while Sync is blocked for output faults. Match
// only the selected Blob on each fresh open, so other buckets and replacement files stay readable.
static std::atomic<uint64_t> failed_blob{0}, read_errors{0};
static std::atomic<kytestore_blob_handle_t*> fault_reader{nullptr};
static std::atomic<BlobReadFault> read_fault{BlobReadFault::kOutputCrc};
void FailBlobReads(uint64_t blob_low, BlobReadFault mode) {
  read_fault = mode;
  failed_blob = blob_low;
}
uint64_t BlobReadErrors() { return read_errors.load(); }

static std::atomic<uint64_t> lookups{0}, stats{0}, opens{0};
ReaderIo ReaderCounters() { return {lookups.load(), stats.load(), opens.load()}; }

extern "C" decltype(kytestore_blob_lookup_id_in_namespace) __real_kytestore_blob_lookup_id_in_namespace;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_lookup_id_in_namespace(kytestore_blob_client_t* client,
                                                                                uint16_t ns,
                                                                                kytestore_blob_string_view_t name,
                                                                                kytestore_blob_id_t* id) {
  ++lookups;
  return __real_kytestore_blob_lookup_id_in_namespace(client, ns, name, id);
}

extern "C" decltype(kytestore_blob_open) __real_kytestore_blob_open;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_open(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                              uint32_t mode, kytestore_blob_handle_t** out) {
  if (mode == KYTESTORE_BLOB_READ_ONLY) ++opens;
  auto s = __real_kytestore_blob_open(client, id, mode, out);
  if (!s.code && mode == KYTESTORE_BLOB_READ_ONLY && id.low == failed_blob) fault_reader = *out;
  return s;
}

extern "C" decltype(kytestore_blob_handle_release) __real_kytestore_blob_handle_release;
extern "C" void __wrap_kytestore_blob_handle_release(kytestore_blob_handle_t* handle) {
  // Clear the fault before a new reader can reuse this address.
  auto* expected = handle;
  if (handle) fault_reader.compare_exchange_strong(expected, nullptr);
  __real_kytestore_blob_handle_release(handle);
}

extern "C" decltype(kytestore_blob_pread_with_timeout) __real_kytestore_blob_pread_with_timeout;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_pread_with_timeout(kytestore_blob_handle_t* handle,
                                                                            uint64_t offset, void* buf, size_t length,
                                                                            size_t* bytes, uint32_t timeout,
                                                                            kytestore_blob_completion_t done) {
  ++io.reads;
  read_bytes += length;
  if (handle && handle == fault_reader && !done.done) {
    if (read_fault == BlobReadFault::kMixedDirectory) {
      // One replica is damaged and another timed out. Pause the third attempt before the
      // successful read so the driver can check isolation while the original head is unavailable.
      if (read_errors < 2) {
        ++read_errors;
        *bytes = 0;
        return {KYTESTORE_UNAVAILABLE, KYTESTORE_IO_TIMEOUT};
      }
      failed_blob = 0;
      fault_reader = nullptr;
      if (!WaitForResume()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
      return __real_kytestore_blob_pread_with_timeout(handle, offset, buf, length, bytes, timeout, done);
    }
    if (read_fault == BlobReadFault::kOutputBytes) {
      auto status = __real_kytestore_blob_pread_with_timeout(handle, offset, buf, length, bytes, timeout, done);
      if (!status.code && *bytes) {
        static_cast<char*>(buf)[*bytes - 1] ^= 1;  // RocksDB detects the malformed footer itself.
        ++read_errors;
      }
      return status;
    }
    if (read_fault == BlobReadFault::kOutputCrc || length >= (128u << 10)) {
      *bytes = 0;
      // Leave metadata reads alone on cold open. Fail both compaction reads, then time out the
      // first probe of the published input. Only the next two independent probes confirm damage.
      if (++read_errors == 3 && read_fault == BlobReadFault::kInputCrc) return {KYTESTORE_IO_TIMEOUT, 0};
      return {KYTESTORE_CRC_FAILED, 0};
    }
  }
  // The directory's first read fails on a source, then the attempt to refresh its map times out.
  Fault mode = Fault::DirectoryRefreshTimeout;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_CHUNK_BROKEN, KYTESTORE_DEADLINE_EXCEEDED};
  // Other read faults target a physical input after the directory and both CFs have been opened.
  mode = Fault::ReadTimeout;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  mode = Fault::ReadUnavailable;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_UNAVAILABLE, 0};
  mode = Fault::ReadBusy;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_BUSY, 0};
  mode = Fault::LostChunkBlock;
  if (fault.compare_exchange_strong(mode, Fault::LostChunkThenBlock)) return {KYTESTORE_CHUNK_DELETED, 0};
  mode = Fault::LostChunkThenBlock;
  if (fault.compare_exchange_strong(mode, Fault::BlockSync)) return {KYTESTORE_CHUNK_DELETED, 0};
  mode = Fault::LostChunk;
  if (fault.compare_exchange_strong(mode, Fault::LostChunkOnce)) return {KYTESTORE_CHUNK_DELETED, 0};
  mode = Fault::BrokenChunk;
  if (fault.compare_exchange_strong(mode, Fault::LostChunkOnce)) return {KYTESTORE_CHUNK_BROKEN, 0};
  mode = Fault::BadCrc;
  if (fault.compare_exchange_strong(mode, Fault::LostChunkOnce)) return {KYTESTORE_CRC_FAILED, 0};
  mode = Fault::LostChunkOnce;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_CHUNK_DELETED, 0};
  return __real_kytestore_blob_pread_with_timeout(handle, offset, buf, length, bytes, timeout, done);
}
static std::atomic<uint64_t> grants{0}, renewals{0}, bindings{0}, releases{0};
ShardIo ShardCounters() { return {grants.load(), renewals.load(), bindings.load(), releases.load()}; }

extern "C" decltype(kytestore_blob_change_lease_heads) __real_kytestore_blob_change_lease_heads;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_change_lease_heads(
    kytestore_blob_client_t* client, uint16_t ns, kytestore_blob_string_view_t parent, uint64_t owner, uint64_t fence,
    kytestore_blob_string_view_t directory, const uint64_t* ids, size_t count, kytestore_blob_id_t head,
    kytestore_blob_id_t* results) {
  ++io.mutations;
  if (!head.low) ++bindings;
  auto s =
      __real_kytestore_blob_change_lease_heads(client, ns, parent, owner, fence, directory, ids, count, head, results);
  if (s.code || head.low) return s;
  Fault mode = Fault::LoseSecond;
  if (bindings.load() == 2 && fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_OUTCOME_UNKNOWN, 0};
  return s;
}
extern "C" decltype(kytestore_blob_batch_renew_leases) __real_kytestore_blob_batch_renew_leases;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_batch_renew_leases(
    kytestore_blob_client_t* client, uint16_t ns, const kytestore_lease_renewal_t* requests, size_t count, uint32_t ttl,
    uint32_t timeout, kytestore_lease_renewal_result_t* results) {
  ++io.mutations;
  ++renewals;
  Fault mode = Fault::FailRenew;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_UNAVAILABLE, 0};
  mode = Fault::RevokeZero;
  if (fault.compare_exchange_strong(mode, Fault::None)) {
    // Ask MS to reject one actual fence while renewing every other resource in the same transaction.
    std::vector<kytestore_lease_renewal_t> stale(requests, requests + count);
    ++stale.front().fence;
    return __real_kytestore_blob_batch_renew_leases(client, ns, stale.data(), count, ttl, timeout, results);
  }
  auto s = __real_kytestore_blob_batch_renew_leases(client, ns, requests, count, ttl, timeout, results);
  mode = Fault::BlockRenewal;
  if (!s.code && fault.compare_exchange_strong(mode, Fault::None)) WaitForResume();
  return s;
}
extern "C" decltype(kytestore_blob_change_lease) __real_kytestore_blob_change_lease;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_change_lease(kytestore_blob_client_t* client, uint16_t ns,
                                                                      kytestore_blob_string_view_t resource,
                                                                      kytestore_lease_action_t action, uint64_t owner,
                                                                      uint64_t fence, uint32_t ttl,
                                                                      kytestore_blob_id_t head,
                                                                      kytestore_lease_state_t* out) {
  ++io.mutations;
  const auto name = std::string_view(resource.data, resource.size);
  const bool shard = name.starts_with("kitecache-shard/") || name.starts_with("kitecache-bucket/");
  if (shard) {
    if (action == KYTESTORE_LEASE_ACQUIRE) ++grants;
    if (action == KYTESTORE_LEASE_RENEW) ++renewals;
    if (action == KYTESTORE_LEASE_RELEASE) ++releases;
  }
  Fault mode = Fault::BusySecond;
  if (shard && name.ends_with("/1") && action == KYTESTORE_LEASE_ACQUIRE &&
      fault.compare_exchange_strong(mode, Fault::None))
    return {KYTESTORE_BUSY, 0};
  mode = Fault::None;
  if (action == KYTESTORE_LEASE_PUBLISH && shard) mode = fault.exchange(Fault::None);
  if (mode == Fault::CrashBefore) std::_Exit(74);
  auto s = __real_kytestore_blob_change_lease(client, ns, resource, action, owner, fence, ttl, head, out);
  if (s.code == KYTESTORE_OK && mode == Fault::CrashAfter) std::_Exit(75);
  if (s.code == KYTESTORE_OK && mode == Fault::LoseReply) return {KYTESTORE_OUTCOME_UNKNOWN, 0};
  return s;
}
extern "C" decltype(kytestore_blob_sync_meta) __real_kytestore_blob_sync_meta;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_sync_meta(kytestore_blob_handle_t* handle, uint64_t* end) {
  ++io.syncs;
  ++syncs;
  Fault mode = Fault::BlockSync;
  if (fault.compare_exchange_strong(mode, Fault::None)) {
    if (!WaitForResume()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  }
  // A paused native job can fail this exact Sync after the test inspects its private output.
  mode = Fault::Full;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_NO_SPACE, 0};
  mode = Fault::SlowSync;
  if (fault.compare_exchange_strong(mode, Fault::None)) std::this_thread::sleep_for(std::chrono::milliseconds(1400));
  return __real_kytestore_blob_sync_meta(handle, end);
}
extern "C" decltype(kytestore_blob_stat) __real_kytestore_blob_stat;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_stat(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                              kytestore_blob_stat_t* stat) {
  ++stats;
  Fault mode = Fault::Unavailable;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_UNAVAILABLE, 0};
  auto result = __real_kytestore_blob_stat(client, id, stat);
  mode = Fault::ArmDirectoryRead;
  if (result.code == KYTESTORE_OK) fault.compare_exchange_strong(mode, Fault::DirectoryRefreshTimeout);
  return result;
}
