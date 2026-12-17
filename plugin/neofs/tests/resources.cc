#include "resources.h"

#include <sched.h>
#include <sys/mman.h>
#include <sys/resource.h>

#include <future>
#include <thread>

#include "check.h"
#include "client/batch.h"
#include "client/rename.h"
#include "protocol.h"

namespace neofs::test {
static void Plans() {
  Options o;
  for (auto count : {0u, kMaxLookupRpcItems + 1}) {
    Sdk sdk;
    Options bad;
    bad.coordinator_endpoints = "127.0.0.1:1";
    bad.max_lookups_per_rpc = count;
    CHECK(sdk.Open(bad).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(!sdk.GetClientStats().peer_rpcs);
  }
  for (auto count : {0u, kMaxReadRpcItems + 1}) {
    Sdk sdk;
    Options bad;
    bad.coordinator_endpoints = "127.0.0.1:1";
    bad.max_reads_per_rpc = count;
    CHECK(sdk.Open(bad).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(!sdk.GetClientStats().peer_rpcs);
  }
  Resources r;
  ResourceLimits host{8, 4ull << 30};
  OK(SizeResources(o, host, false, r));
  CHECK(r.parallelism == 8 && r.work_bytes == 64 * kMiB && r.workers == 1);
  CHECK(16 * (kMiB + client::kIngestItemBytes * kMaxIngestBatch) <= r.work_bytes);
  auto client = PeerConfig(o, true, r);
  CHECK(client.max_per_peer == r.max_calls + r.parallelism - 1 && client.max_outbound >= client.max_per_peer);
  CHECK(client.route_cache_ms == 3000);
  o.resources = {1, 64 * kMiB};
  o.batch_parallelism = 16;
  OK(SizeResources(o, host, false, r));
  CHECK(r.parallelism == 1 && r.max_calls == 16 && r.work_bytes == 32 * kMiB);
  CHECK(kMiB + client::kRenameItemBytes * kMaxRenameBatch <= r.work_bytes);
  kytestore::SdkOptions b;
  r.ConfigureBlob(b);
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
  neofs::test::Plans();
  neofs::test::Process();
  std::puts("Resource sizing, process limits and thread inheritance passed");
}
