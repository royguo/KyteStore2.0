#include "resources.h"

#include <rocksdb/advanced_cache.h>
#include <rocksdb/write_buffer_manager.h>

#include <barrier>
#include <cassert>
#include <thread>

#include "bucket/store.h"
#include "descriptor.h"
#include "registration.h"
#include "suites.h"

namespace kytestore::kitecache::tests {
static KiteCacheOptions Example() {
  KiteCacheOptions o;
  o.peer.advertise_ipv4 = 0x7f000001;
  o.shard_count = 2;
  o.shard_ids = {1, 0};
  o.bucket_count = 16;
  o.capacity_bytes = 1ULL << 40;
  o.resources = {8, 2048 * kMiB, 96};
  return o;
}

static Status Size(KiteCacheOptions& o, ResourcePlan& plan, const BlobSdkRuntime::Plan* blob = nullptr,
                   ResourceLimits host = {16, 8192 * kMiB, 0}) {
  TopologyScope scope{};
  auto s = Descriptor::Prepare(o, scope);
  return s.ok() ? SizeResources(o, host, blob, plan) : s;
}

static void Plans() {
  auto o = Example();
  ResourcePlan plan;
  assert(Size(o, plan).ok());
  assert(plan.limits.cpu_cores == 8 && plan.blob.io_threads == 3 && plan.compaction_threads == 2);
  assert(plan.blob.max_inflight_rpcs == 96 && plan.blob.max_memory_bytes == 512 * kMiB);
  assert(plan.rocksdb_bytes == 1280 * kMiB && plan.work_bytes == 256 * kMiB && plan.memtable_bytes == 128 * kMiB);
  assert(plan.peer.workers == 12 && plan.max_calls == 64 && plan.peer.max_per_peer == 24);
  assert(o.capacity_bytes == (1ULL << 40) && o.max_memory_bytes == plan.rocksdb_bytes);
  auto text = ConfigJson(Example(), o, plan);
  for (auto entry : {R"("name":"cpu-cores","value":"8")", R"("name":"max-memory-bytes","value":"1342177280")",
                     R"("name":"peer-max-per-peer","value":"24")", R"("name":"blob-io-threads","value":"3")",
                     R"("name":"memtable-bytes","value":"134217728")"})
    assert(text.find(entry) != text.npos);
  const auto first = text.find(R"("name":"blob-io-threads")");
  const auto row = text.substr(first, text.find('}', first) - first);
  assert(row.find(R"("source":"derived")") != row.npos);
  auto scaled = Example();
  scaled.shard_count = UINT16_MAX;
  scaled.bucket_count = 1 << 24;
  ResourcePlan again;
  assert(Size(scaled, again).ok() && plan.rocksdb_bytes == again.rocksdb_bytes);
  assert(again.blob.io_threads == plan.blob.io_threads && again.peer.workers == plan.peer.workers);

  auto small = Example();
  small.resources.max_inflight_rpcs = 1;
  assert(Size(small, plan, nullptr, {1, 64 * kMiB, 0}).ok());
  assert(plan.blob.io_threads == 1 && plan.peer.workers == 1 && plan.peer.max_outbound == 1 && plan.max_calls == 1);
  assert(plan.work_bytes == 8 * kMiB && plan.rocksdb_bytes == 24 * kMiB && plan.memtable_bytes == 6 * kMiB);
  assert(plan.blob.max_memory_bytes + plan.work_bytes + plan.rocksdb_bytes == plan.limits.memory_bytes);
  auto explicit_limits = Example();
  explicit_limits.max_memory_bytes = 128 * kMiB;
  explicit_limits.memtable_bytes = 64 * kMiB;
  explicit_limits.compaction_threads = 3;
  explicit_limits.peer.workers = 1;
  explicit_limits.peer.max_outbound = 7;
  explicit_limits.peer.max_per_peer = 4;
  assert(Size(explicit_limits, plan).ok());
  assert(plan.rocksdb_bytes == 128 * kMiB && plan.memtable_bytes == 64 * kMiB && plan.compaction_threads == 3);
  assert(plan.peer.max_outbound == 7 && plan.peer.max_per_peer == 4 && plan.peer.workers == 1);

  auto reader = Example();
  reader.run_as_read_follower = true;
  assert(Size(reader, plan).ok());
  assert(plan.peer.read_only && !plan.memtable_bytes && !plan.compaction_threads);
  BucketResources shared(reader.max_memory_bytes, reader.compaction_threads);
  assert(!shared.buffers && !shared.limiter && shared.blocks->GetCapacity() == plan.rocksdb_bytes);
}

static void BorrowedAndRejected() {
  auto options = Example();
  BlobSdkRuntime::Plan existing{};
  existing.io_threads = 4;
  existing.max_memory_bytes = 768 * kMiB;
  existing.max_inflight_rpcs = 24;
  ResourcePlan plan;
  assert(Size(options, plan, &existing).ok());
  assert(plan.limits.max_inflight_rpcs == 24 && plan.max_calls == 24);
  assert(plan.blob.max_memory_bytes == existing.max_memory_bytes && plan.rocksdb_bytes == 1024 * kMiB);
  assert(plan.peer.max_outbound == 24 && plan.peer.workers == 8);
  BucketResources writer(plan.rocksdb_bytes, plan.compaction_threads);
  assert(writer.limiter && writer.blocks->GetCapacity() == plan.rocksdb_bytes);
  assert(writer.buffers->buffer_size() == plan.rocksdb_bytes / 2);
  auto invalid = [&](auto change) {
    auto input = Example();
    change(input);
    assert(Size(input, plan, &existing).code == KYTESTORE_INVALID_ARGUMENT);
    assert(plan.rocksdb_bytes == 1024 * kMiB);
  };
  invalid([](auto& o) { o.resources.cpu_cores = 3; });
  invalid([](auto& o) { o.resources.memory_bytes = 63 * kMiB; });
  invalid([](auto& o) { o.resources.memory_bytes = 800 * kMiB; });
  invalid([](auto& o) { o.resources.max_inflight_rpcs = 23; });
  invalid([](auto& o) { o.resources.max_inflight_rpcs = UINT32_MAX; });
  invalid([](auto& o) { o.max_memory_bytes = 1024 * kMiB + 1; });
  invalid([](auto& o) { o.memtable_bytes = 512 * kMiB + 1; });
  invalid([](auto& o) { o.compaction_threads = 5; });
  invalid([](auto& o) { o.peer.workers = 9; });
  invalid([](auto& o) { o.peer.max_outbound = 25; });
  invalid([](auto& o) { o.peer.max_per_peer = 25; });
  auto o = Example();
  o.resources.max_inflight_rpcs = KYTESTORE_BLOB_MAX_INFLIGHT_RPCS + 1;
  assert(Size(o, plan).code == KYTESTORE_INVALID_ARGUMENT);
  o = Example();
  o.peer.max_message_bytes = 16 * kMiB;
  assert(Size(o, plan, nullptr, {4, 64 * kMiB, 0}).code == KYTESTORE_INVALID_ARGUMENT);
  auto busy = existing;
  busy.io_threads = 7;
  o = Example();
  assert(Size(o, plan, &busy).ok() && plan.compaction_threads == 1);
  o = Example();
  o.compaction_threads = 2;
  assert(Size(o, plan, &busy).code == KYTESTORE_INVALID_ARGUMENT);
  existing.max_memory_bytes = UINT64_MAX;
  o = Example();
  assert(Size(o, plan, &existing).code == KYTESTORE_INVALID_ARGUMENT);
  o = Example();
  o.resources.memory_bytes = 0;
  KiteCache closed;
  assert(closed.GetResourcePlan(plan).code == KYTESTORE_CLOSED);
  assert(KiteCache::PlanResources(o, plan).code == KYTESTORE_INVALID_ARGUMENT);
  assert(closed.Initialize("127.0.0.1:1", o).code == KYTESTORE_INVALID_ARGUMENT);
  assert(KiteCache::PlanResources(Example(), plan).ok());
}

static void Admission() {
  CallWindow window(4);
  std::barrier entered(5), release(5);
  std::vector<std::thread> tasks;
  for (int i = 0; i < 4; ++i)
    tasks.emplace_back([&] {
      CallWindow::Permit slot(window);
      assert(slot);
      entered.arrive_and_wait();
      release.arrive_and_wait();
    });
  entered.arrive_and_wait();
  for (int i = 0; i < 128; ++i) assert(!CallWindow::Permit(window));
  assert(!window.Available() && window.Rejected() == 128);
  release.arrive_and_wait();
  for (auto& task : tasks) task.join();
  assert(window.Available() == 4);
  for (int i = 0; i < 128; ++i) {
    CallWindow::Permit a(window), b(window), c(window), d(window), denied(window);
    assert(a && b && c && d && !denied);
  }
}

void ResourceTests() {
  Plans();
  BorrowedAndRejected();
  Admission();
}
}  // namespace kytestore::kitecache::tests
