#include "shard/ownership.h"

#include <cassert>
#include <cstdio>
#include <future>

#include "suites.h"

namespace kytestore::kitecache::tests {
// Model more grants than fit in one MS request, including empty shards. Only the lease and
// membership ABI are replaced. The normal ownership thread and deadline checks drive every call.
struct RenewalTest {
  size_t acquired = 0;           // Grants opened under this test's writer.
  size_t batches = 0;            // RPC count on the heartbeat thread, including transient failures.
  size_t released = 0;           // Fences released at explicit teardown.
  std::promise<void> withdrawn;  // Notification from the peer heartbeat stop call.
};

static RenewalTest* current = nullptr;  // Installed before thread creation and cleared after join.

extern "C" decltype(kytestore_blob_peer_cached_writers) __real_kytestore_blob_peer_cached_writers;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_peer_cached_writers(kytestore_peer_t* peer, uint16_t first,
                                                                             uint64_t* ids, size_t count) {
  if (!current) return __real_kytestore_blob_peer_cached_writers(peer, first, ids, count);
  assert(count == 1);
  *ids = 17;
  return {};
}

extern "C" decltype(kytestore_blob_change_lease) __real_kytestore_blob_change_lease;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_change_lease(
    kytestore_blob_client_t* client, uint16_t ns, kytestore_blob_string_view_t name, kytestore_lease_action_t action,
    uint64_t owner, uint64_t fence, uint32_t ttl, kytestore_blob_id_t head, kytestore_lease_state_t* out) {
  if (!current) return __real_kytestore_blob_change_lease(client, ns, name, action, owner, fence, ttl, head, out);
  assert(owner == 17 && ns == 9);
  if (action == KYTESTORE_LEASE_ACQUIRE) {
    assert(!fence);
    *out = {owner, ++current->acquired, 1, {}};
  } else {
    assert(action == KYTESTORE_LEASE_RELEASE && fence == current->released + 1);
    ++current->released;
  }
  return {};
}

extern "C" decltype(kytestore_blob_batch_renew_leases) __real_kytestore_blob_batch_renew_leases;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_batch_renew_leases(
    kytestore_blob_client_t* client, uint16_t ns, const kytestore_lease_renewal_t* items, size_t count, uint32_t ttl,
    uint32_t timeout, kytestore_lease_renewal_result_t* results) {
  if (!current) return __real_kytestore_blob_batch_renew_leases(client, ns, items, count, ttl, timeout, results);
  assert(ns == 9 && timeout && timeout <= ttl / 3);
  const auto attempt = ++current->batches;
  if (attempt <= 2) {
    assert(count == KYTESTORE_LEASE_RENEW_BATCH_MAX);
    if (attempt == 1) return {KYTESTORE_UNAVAILABLE, 0};
    for (size_t i = 0; i < count; ++i) {
      assert(items[i].owner == 17 && items[i].fence == i + 1);
      results[i] = {KYTESTORE_OK, {17, items[i].fence, 2, {}}};
    }
  } else {
    assert(attempt == 3 && count == 1 && items[0].fence == KYTESTORE_LEASE_RENEW_BATCH_MAX + 1);
    results[0] = {KYTESTORE_CONFLICT, {}};
  }
  return {};
}

extern "C" decltype(kytestore_blob_peer_stop_heartbeat) __real_kytestore_blob_peer_stop_heartbeat;
extern "C" void __wrap_kytestore_blob_peer_stop_heartbeat(kytestore_peer_t* peer) {
  if (!current) return __real_kytestore_blob_peer_stop_heartbeat(peer);
  current->withdrawn.set_value();
}

void OwnershipTests() {
  LeaseWindow window(9000);
  window.Begin(1000);
  assert(window.Budget(4000, 3000) == 3000 && window.Budget(8999, 3000) == 1);
  assert(!window.Budget(9000, 3000) && !window.Extend(4000, 9450));
  assert(!window.Live(9451) && !window.Extend(9500, 9501));

  auto* log = std::tmpfile();
  assert(log);
  RenewalTest test;
  auto stopped = test.withdrawn.get_future();
  current = &test;
  Sdk sdk;
  PeerConnection peer;
  Metrics metrics(log);
  metrics.Identify(9, 17, 0);
  KiteCacheOptions options;
  options.namespace_id = 9;
  options.shard_count = KYTESTORE_LEASE_RENEW_BATCH_MAX + 1;
  options.peer.lease_ms = 1200;
  Ownership::Holdings grants;
  for (uint16_t i = 0; i < options.shard_count; ++i) grants.try_emplace(i);
  Ownership owner(sdk, peer, options, "queue", metrics);
  assert(owner.Acquire(17, grants).ok());
  assert(stopped.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  assert(!owner.AllLive() && !owner.LiveShard(0) && !owner.LiveShard(options.shard_count - 1));
  owner.Release();
  current = nullptr;
  assert(test.acquired == options.shard_count && test.batches == 3 && test.released == test.acquired);
  std::rewind(log);
  char bytes[1024];
  const std::string text(bytes, std::fread(bytes, 1, sizeof(bytes), log));
  std::fclose(log);
  assert(text.find("event=kitecache_renew_failed") != std::string::npos);
  assert(text.find("event=kitecache_writer_stopped namespace_id=9 sdk_id=17 shard_id=256 fence=257") !=
         std::string::npos);
  assert(text.find("shard_count=257 reason=ms_renewal code=4") != std::string::npos);
  assert(text.find("status=conflict cause=0 cause_status=ok lease_ms=1200") != std::string::npos);
  assert(text.find("last_confirmed_send_age_ms=") != std::string::npos);
  assert(text.find("last_step=ms_renewal") != std::string::npos);
  assert(text.find("coordinator_heartbeat=stopped action=restart_writer") != std::string::npos);
}
}  // namespace kytestore::kitecache::tests
