// Link this adapter only into neofs_isolation_nm. MS decides the row
// result in a real transaction. Never modify the stored grant or NM state.
#include <atomic>
#include <cstdio>
#include <fstream>
#include <map>
#include <mutex>
#include <string_view>
#include <vector>

#include "kytestore/c/lease.h"

extern "C" decltype(kytestore_blob_batch_renew_leases) __real_kytestore_blob_batch_renew_leases;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_batch_renew_leases(
    kytestore_blob_client_t* client, uint16_t ns, const kytestore_lease_renewal_t* rows, size_t count, uint32_t ttl_ms,
    uint32_t timeout_ms, kytestore_lease_renewal_result_t* results) {
  constexpr auto marker = "isolate.request";
  std::string target;
  std::ifstream(marker) >> target;
  if (target == "batch") {
    std::remove(marker);
    std::fprintf(stderr, "NeoFS chaos renewal batch timeout rows=%zu\n", count);
    return {KYTESTORE_IO_TIMEOUT, KYTESTORE_OK};
  }
  auto renew = [&](auto* requests) {
    return __real_kytestore_blob_batch_renew_leases(client, ns, requests, count, ttl_ms, timeout_ms, results);
  };
  if (target.empty()) return renew(rows);
  for (size_t i = 0; i < count; ++i) {
    auto key = rows[i].resource;
    if (std::string_view(key.data, key.size) != target) continue;
    std::vector<kytestore_lease_renewal_t> copy(rows, rows + count);
    ++copy[i].fence;
    auto status = renew(copy.data());
    if (!status.code && results[i].code == KYTESTORE_CONFLICT) {
      size_t ok = 0;
      for (size_t j = 0; j < count; ++j)
        if (!results[j].code && rows[j].fence == results[j].state.fence && rows[j].owner == results[j].state.owner)
          ++ok;
      std::fprintf(stderr, "NeoFS chaos MS conflict resource=%s rows=%zu renewed=%zu\n", target.c_str(), count, ok);
      std::remove(marker);
    }
    return status;
  }
  return renew(rows);
}

// Shard 1 only. Identify the current WAL from the confirmed MS head,
// never by the order of calls from unrelated maintenance coroutines.
namespace {
std::atomic<uint64_t> replay_head{0}, committed_head{0};
std::mutex writers_mu;
std::map<kytestore_blob_handle_t*, uint64_t> writers;
using Result = kytestore_blob_status_t;
}  // namespace

extern "C" decltype(kytestore_blob_change_lease) __real_kytestore_blob_change_lease;
extern "C" Result __wrap_kytestore_blob_change_lease(kytestore_blob_client_t* client, uint16_t ns,
                                                     kytestore_blob_string_view_t name, kytestore_lease_action_t op,
                                                     uint64_t owner, uint64_t fence, uint32_t ttl,
                                                     kytestore_blob_id_t head, kytestore_lease_state_t* state) {
  auto s = __real_kytestore_blob_change_lease(client, ns, name, op, owner, fence, ttl, head, state);
  if (!s.code && std::string_view(name.data, name.size) == "neofs.shard.1") {
    if (op == KYTESTORE_LEASE_PUBLISH) committed_head = head.low;
    if (op == KYTESTORE_LEASE_ACQUIRE && state && !std::remove("fail-replay")) replay_head = state->head.low;
  }
  return s;
}

extern "C" decltype(kytestore_blob_stat) __real_kytestore_blob_stat;
extern "C" Result __wrap_kytestore_blob_stat(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                             kytestore_blob_stat_t* out) {
  auto s = __real_kytestore_blob_stat(client, id, out);
  if (!s.code && id.low && replay_head == id.low) {
    replay_head = 0;
    std::fprintf(stderr, "NeoFS chaos checkpoint CRC shard=1 blob=%lu\n", id.low);
    return {KYTESTORE_CRC_FAILED, KYTESTORE_OK};
  }
  return s;
}

extern "C" decltype(kytestore_blob_open) __real_kytestore_blob_open;
extern "C" Result __wrap_kytestore_blob_open(kytestore_blob_client_t* client, kytestore_blob_id_t id, uint32_t mode,
                                             kytestore_blob_handle_t** handle) {
  auto s = __real_kytestore_blob_open(client, id, mode, handle);
  if (!s.code && mode == KYTESTORE_BLOB_APPEND) {
    std::lock_guard lock(writers_mu);
    writers[*handle] = id.low;
  }
  return s;
}

extern "C" decltype(kytestore_blob_sync_meta) __real_kytestore_blob_sync_meta;
extern "C" Result __wrap_kytestore_blob_sync_meta(kytestore_blob_handle_t* handle, uint64_t* end) {
  auto s = __real_kytestore_blob_sync_meta(handle, end);
  if (s.code || !end || !*end) return s;
  std::lock_guard lock(writers_mu);
  auto writer = writers.find(handle);
  if (writer != writers.end() && writer->second == committed_head && !std::remove("wrong-end")) {
    std::fprintf(stderr, "NeoFS chaos WAL receipt shard=1 blob=%lu end=%lu\n", writer->second, *end);
    --*end;  // The actual WAL is durable. Only the receipt is inconsistent.
  }
  return s;
}
