#include "resources.h"

#include <sched.h>
#include <sys/mman.h>
#include <sys/resource.h>

#include <future>
#include <thread>

#include "../check.h"
#include "protocol.h"
#include "sdk/io/batch.h"
#include "sdk/io/rename.h"
#include "server/sizing.h"

namespace neofs::test {
static void ExtentCacheBudget() {
  constexpr auto gib = 1024 * kMiB;
  Options o;
  Resources r;
  o.resources = {8, 16 * gib};
  ResourceLimits host{8, 8 * gib};
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.extent_cache_capacity_bytes == gib && r.client.resources.memory_bytes == 8 * gib);
  CHECK(r.work_bytes == 4 * gib);
  kytestore::SdkOptions blob;
  auto within_budget = [&] {
    r.ConfigureBlob(blob);
    CHECK(r.work_bytes + r.work_bytes / 8 + blob.max_memory_bytes + r.client.extent_cache_capacity_bytes <= r.bytes);
    CHECK(blob.max_memory_bytes >= 16 * kMiB && r.work_bytes >= 32 * kMiB);
  };
  within_budget();
  o.extent_cache_capacity_bytes = 5 * gib;
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.extent_cache_capacity_bytes == 5 * gib && r.work_bytes < 4 * gib);
  within_budget();
  o.extent_cache_capacity_bytes = 8 * gib - 56 * kMiB;
  OK(SizeResources(o, host, false, r));
  CHECK(r.work_bytes == 32 * kMiB && r.client.max_reads_per_rpc == 64 && r.parallelism == 4);
  within_budget();
  ++o.extent_cache_capacity_bytes;
  auto over = SizeResources(o, host, false, r);
  CHECK(over.code == KYTESTORE_INVALID_ARGUMENT &&
        over.message.find("extent_cache_capacity_bytes") != std::string::npos);
  o.extent_cache_capacity_bytes = UINT64_MAX;
  CHECK(SizeResources(o, host, false, r).code == KYTESTORE_INVALID_ARGUMENT);
  o.cache_extents = false;
  OK(SizeResources(o, host, false, r));
  CHECK(!r.client.extent_cache_capacity_bytes && r.work_bytes == 4 * gib);
  within_budget();
  o.cache_extents = true;
  OK(SizeResources(o, host, true, r));
  CHECK(!r.client.extent_cache_capacity_bytes && r.work_bytes == 4 * gib);

  // At the minimum SDK size the default still leaves all IO limits intact.
  o.resources = {1, 64 * kMiB};
  o.extent_cache_capacity_bytes = 0;
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.extent_cache_capacity_bytes == 8 * kMiB);
  within_budget();
  o.extent_cache_capacity_bytes = 1;
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.extent_cache_capacity_bytes == 1 && r.work_bytes == 32 * kMiB);
  o.extent_cache_capacity_bytes = 8 * kMiB + 1;
  o.coordinator_endpoints = "127.0.0.1:1";
  Client client;
  CHECK(client.Open(o).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(!client.GetClientStats().settings.extent_cache_capacity_bytes);
}

static void Plans() {
  Options o;
  for (auto count : {0u, kMaxLookupRpcItems + 1}) {
    Client sdk;
    Options bad;
    bad.resources = {2, 128 * kMiB};
    bad.coordinator_endpoints = "127.0.0.1:1";
    bad.max_lookups_per_rpc = count;
    CHECK(sdk.Open(bad).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(!sdk.GetClientStats().peer_rpcs);
  }
  for (auto count : {0u, kMaxReadRpcItems + 1}) {
    Client sdk;
    Options bad;
    bad.resources = {2, 128 * kMiB};
    bad.coordinator_endpoints = "127.0.0.1:1";
    bad.max_reads_per_rpc = count;
    CHECK(sdk.Open(bad).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(!sdk.GetClientStats().peer_rpcs);
  }
  Resources r;
  ResourceLimits host{8, 4ull << 30};
  o.coordinator_endpoints = "127.0.0.1:1";
  for (auto missing : {ResourceLimits{}, ResourceLimits{1, 0}, ResourceLimits{0, 256 * kMiB}}) {
    o.resources = missing;
    Client client;
    auto invalid = client.Open(o);
    CHECK(invalid.code == KYTESTORE_INVALID_ARGUMENT && invalid.message.find("resources") != std::string::npos);
    CHECK(client.GetClientStats().settings.resources.memory_bytes == 0);
    CHECK(SizeResources(o, host, true, r).code == KYTESTORE_INVALID_ARGUMENT);
  }
  o.resources = {8, 128 * kMiB};
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.max_reads_per_rpc == 128 && r.client.max_lookups_per_rpc == 256);
  CHECK(r.client.async_read_depth == 512 && r.client.async_read_workers == 2);
  CHECK(r.client.ingest_rpc_bytes == kMaxIngestRpcBytes && r.client.ingest_rpc_files == kMaxIngestRpcFiles);
  auto manual = o;
  manual.async_read_depth = 37;
  manual.async_read_workers = 4;
  manual.max_reads_per_rpc = 3;
  manual.max_lookups_per_rpc = 77;
  manual.max_calls = 7;
  Resources overridden;
  OK(SizeResources(manual, host, false, overridden));
  CHECK(overridden.client.async_read_depth == 37 && overridden.client.async_read_workers == 4 &&
        overridden.client.max_reads_per_rpc == 3 && overridden.client.max_lookups_per_rpc == 77 &&
        overridden.max_calls == 7);
  manual.max_calls = 1;
  OK(SizeResources(manual, host, false, overridden));
  CHECK(overridden.client.async_read_workers == 1);
  manual.max_calls = 0;
  CHECK(SizeResources(manual, host, false, overridden).code == KYTESTORE_INVALID_ARGUMENT);
  manual.max_calls = 33;
  CHECK(SizeResources(manual, host, false, overridden).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(r.parallelism == 8 && r.work_bytes == 64 * kMiB && r.workers == 1);
  CHECK(16 * (kMiB + sdk::internal::kIngestItemBytes * kMaxIngestBatch) <= r.work_bytes);
  auto client = PeerConfig(o, true, r);
  CHECK(client.max_per_peer == r.max_calls + r.parallelism - 1 && client.max_outbound >= client.max_per_peer);
  CHECK(client.route_cache_ms == 0);
  o.resources = {1, 64 * kMiB};
  o.batch_parallelism = 16;
  OK(SizeResources(o, host, false, r));
  CHECK(r.client.max_reads_per_rpc == 64 && r.client.max_lookups_per_rpc == 128 && r.client.async_read_workers == 1 &&
        r.client.async_read_depth == 64);
  CHECK(r.client.ingest_rpc_bytes == 2 * kMiB && r.client.ingest_rpc_files == 128);
  CHECK(r.parallelism == 1 && r.max_calls == 16 && r.work_bytes == 32 * kMiB);
  CHECK(kMiB + sdk::internal::kRenameItemBytes * kMaxRenameBatch <= r.work_bytes);
  kytestore::SdkOptions b;
  r.ConfigureBlob(b);
  CHECK(b.read_timeout_ms == 1500 && 3 * b.read_timeout_ms < kTimeoutMs);
  CHECK(b.max_memory_bytes == 16 * kMiB && b.io_threads == 1 && b.max_inflight_rpcs == 32);
  o.resources.cpu_cores = 4;
  OK(SizeResources(o, host, false, r));
  r.ConfigureBlob(b);
  CHECK(b.max_memory_bytes == 16 * kMiB && b.io_threads == 1);
  o.resources.memory_bytes = 128 * kMiB;
  OK(SizeResources(o, host, false, r));
  r.ConfigureBlob(b);
  CHECK(b.max_memory_bytes == 32 * kMiB && b.io_threads == 2);
  CHECK(SizeResources(o, host, true, r).code == KYTESTORE_INVALID_ARGUMENT);
  o.resources = {6, 4ull << 30};
  OK(SizeResources(o, {2, 512 * kMiB}, true, r));
  CHECK(r.parallelism == 2 && r.workers == 8 && r.bytes == 512 * kMiB);
  auto peer = PeerConfig(o, false, r);
  CHECK(peer.workers == 8 && peer.max_inbound >= peer.workers && peer.max_outbound >= peer.max_per_peer);
  o.batch_parallelism = 17;
  CHECK(SizeResources(o, host, false, r).code == KYTESTORE_INVALID_ARGUMENT);
}

static void Owner() {
  Config c;
  const ResourceLimits host{8, 4096 * kMiB};
  Resources r;
  CHECK(!SizeServer(c, {}, host, r).ok());
  for (auto mib : {256u, 511u}) {
    c.options.resources = {1, mib * kMiB};
    auto low = SizeServer(c, {}, host, r);
    CHECK(low.code == KYTESTORE_INVALID_ARGUMENT && low.message.find("512 MiB") != std::string::npos);
  }
  c.options.resources = {1, 512 * kMiB};
  OK(SizeServer(c, {}, host, r));
  CHECK(r.workers == 4 && c.cache_pages == 8192 && c.read_window == 32 && c.read_parallelism == 1);
  CHECK(c.read_group_items == 128 && c.commit_items == 256 && c.commit_bytes == 2 * kMiB);
  c.options.resources = {32, 8192 * kMiB};
  OK(SizeServer(c, {}, host, r));
  CHECK(r.cores == 8 && r.bytes == 4096 * kMiB && c.cache_pages == 65536 && c.read_parallelism == 4);
  CHECK(c.read_group_items == kMaxReadGroupItems && c.commit_bytes == kMaxIngestRpcBytes);
  ServerTuning t{0, 7, 6, 3, 20, 128, 524288};
  OK(SizeServer(c, t, host, r));
  CHECK(r.workers == 7 && c.cache_pages == 0 && c.read_window == 3 && c.read_parallelism == 6);
  CHECK(c.read_group_items == 20 && c.commit_items == 128 && c.commit_bytes == 524288);
  t.cache_pages = 131073;
  CHECK(!SizeServer(c, t, host, r).ok());
  t.cache_pages = 131072;
  OK(SizeServer(c, t, host, r));
  t.peer_workers = 0;
  CHECK(!SizeServer(c, t, host, r).ok());
  t.peer_workers = 16;
  t.read_parallelism = 9;
  CHECK(!SizeServer(c, t, host, r).ok());
  CHECK(!SizeServer(c, {}, {1, 511 * kMiB}, r).ok());
  c.options.resources = {UINT32_MAX, UINT64_MAX};
  OK(SizeServer(c, {}, {UINT32_MAX, UINT64_MAX}, r));
  CHECK(c.cache_pages == UINT32_MAX && r.workers == 16);
}

static void Process() {
  // This is a dedicated executable. Never change the invoking test runner's limits.
  CHECK(SetProcessLimits({0, 1}).code == KYTESTORE_INVALID_ARGUMENT);
  auto initial = AvailableResources();
  {
    std::promise<void> stop;
    std::thread t([&] { stop.get_future().wait(); });
    CHECK(SetProcessLimits({1, 0}).code == KYTESTORE_BUSY);
    stop.set_value();
    t.join();
  }
  CHECK(AvailableResources().cpu_cores == initial.cpu_cores);
  // A just-exited kernel task may still be visible in /proc.
  Status s;
  for (int i = 0; i < 100; ++i) {
    s = SetProcessLimits({1, 1024 * kMiB});
    if (s.code != KYTESTORE_BUSY) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  OK(s);
  struct rlimit space {};
  CHECK(getrlimit(RLIMIT_AS, &space) == 0 && space.rlim_cur <= 1024 * kMiB && space.rlim_max == space.rlim_cur);
  CHECK(mmap(nullptr, 1025 * kMiB, PROT_NONE, MAP_ANONYMOUS | MAP_PRIVATE, -1, 0) == MAP_FAILED && errno == ENOMEM);
  OK(SetProcessLimits({2, 2048 * kMiB}));
  CHECK(AvailableResources().memory_bytes <= 1024 * kMiB);
  std::thread t([] {
    cpu_set_t cpus;
    CHECK(sched_getaffinity(0, sizeof(cpus), &cpus) == 0 && CPU_COUNT(&cpus) == 1);
  });
  t.join();
}
}  // namespace neofs::test

int main() {
  neofs::test::ExtentCacheBudget();
  neofs::test::Plans();
  neofs::test::Owner();
  neofs::test::Process();
  std::puts("Resource sizing, process limits and thread inheritance passed");
}
