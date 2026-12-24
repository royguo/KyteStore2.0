#include <cassert>
#include <filesystem>
#include <fstream>
#include <set>
#include <thread>

#include "chunkserver/disk_space.h"
#include "chunkserver/local_chunk.h"
#include "chunkserver/spdk_channel_budget.h"
#include "service/partition/layout.h"
#include "service/partition/metrics.h"

namespace kytestore::tests::disk_partition {
using namespace kyte::v2::local;
using namespace kytestore::wire;
namespace fs = std::filesystem;
static void PartitionSizing() {
  constexpr uint64_t gib = 1ULL << 30;
  const auto unit = ChunkServerConfig{}.partition_gib;
  assert(unit == 256);
  assert(DiskLayout::Derive(1, unit) == 1);
  assert(DiskLayout::Derive(512 * gib - 1, unit) == 1);
  assert(DiskLayout::Derive(512 * gib, unit) == 2);
  assert(DiskLayout::Derive(1788 * gib, unit) == 6);
  assert(DiskLayout::Derive(1792 * gib, unit) == 7);
  assert(DiskLayout::Derive(3072 * gib - 1, unit) == 11);
  assert(DiskLayout::Derive(3072 * gib, unit) == 12);
  assert(DiskLayout::Derive(8192 * gib, unit) == 12);
  assert(DiskLayout::Derive(2048 * gib, 512) == 4);
  assert(DiskLayout::Derive(2048 * gib, 1) == 8);
  assert(DiskLayout::Derive(UINT64_MAX, unit) == 12);
}
static void Routing() {
  RtcRoute r;
  assert(RtcRoute::Decode(RtcRoute{0, 0, 0}.Encode(), r) && !r.workers);
  for (auto bad : {RtcRoute{3, 0, 2}, RtcRoute{0, 0, 1}, RtcRoute{2, 2, 2}, RtcRoute{65, 3, 90}, RtcRoute{2, 1, 257}})
    assert(!RtcRoute::Decode(bad.Encode(), r));
  assert(!RtcRoute::Decode(0, r));
  assert(!RtcRoute::Decode(RtcRoute::kVersion ^ (1ULL << 33), r));
  for (unsigned w : {1, 2, 3, 4, 7}) {
    std::set<unsigned> seen;
    for (uint64_t i = 1; i < 2048; ++i) {
      auto id = (i << 24) | 7;
      auto p = RtcRoute::ForChunk(id, 7);
      assert(RtcRoute::Decode(RtcRoute{w, p % w, 7}.Encode(), r));
      assert(r.Partition(id) == p && r.Owner(Operation::Inventory, id) == 0);
      for (auto op : {Operation::Create, Operation::Read, Operation::Append, Operation::MultiReadChunk, Operation::Seal,
                      Operation::Sync, Operation::Delete, Operation::OpenReplica, Operation::Repair, Operation::Trim})
        assert(r.Owner(op, id) == p % w);
      seen.insert(p);
    }
    assert(seen.size() == 7);
  }
}
static void ChannelBudget() {
  // The original 128/16 defaults exhausted both iobuf pools on the fifth RTC.
  for (unsigned n = 1; n <= RtcRoute::kMaxWorkers; ++n) {
    const SpdkChannelBudget budget(n);
    assert(2 * n * budget.small <= SpdkChannelBudget::kSmall / 2);
    assert(2 * n * budget.large <= SpdkChannelBudget::kLarge / 2);
    assert(n * budget.io <= SpdkChannelBudget::kIo / 2 && budget.io > 0);
  }
  assert(SpdkChannelBudget(1).io == 64);
  assert(SpdkChannelBudget(6).small < 128 && SpdkChannelBudget(6).large < 16);
  assert(SpdkChannelBudget(64).large == 0);
}
static void Quota() {
  DiskSpace space;
  for (unsigned i = 0; i < 7; ++i) assert(space.Add({99, 99, 4096}, 100 * 4096));
  assert(space.Sample().total_units == 93);
  // One hot partition is allowed to consume almost the whole disk.
  assert(space.Reserve(80, 100));
  space.Reconcile(79, 0, 80);
  std::atomic<unsigned> admitted = 0;
  std::vector<std::thread> threads;
  for (unsigned i = 0; i < 8; ++i)
    threads.emplace_back([&] {
      while (space.Reserve(1, 100)) ++admitted;
    });
  for (auto& t : threads) t.join();
  assert(admitted == 14 && space.Sample().free_units == 0);
  space.Reconcile(0, 79);
  assert(space.Sample().free_units == 79);
  assert(!space.Reserve(70, 90));
  space.Reconcile(0, 0, 14);
  assert(space.Sample().free_units == 93);
  // Filesystem pressure and legacy allocations can each reduce the
  // admission budget, without falsifying the SPDK allocation counters.
  space.ObserveBacking(100 * 4096, 40 * 4096, UINT64_MAX);
  assert(space.Admission().free_units == 60 && space.Sample().free_units == 93);
  assert(space.Reserve(54, 90) && !space.Reserve(1, 90));
  space.Reconcile(54, 0, 54);
  space.ObserveBacking(100 * 4096, 61 * 4096, 4095);
  assert(!space.Reserve(1, 100));
  space.Reconcile(0, 54);
  space.ObserveBacking(100 * 4096, 110 * 4096, UINT64_MAX);
  assert(!space.Reserve(1, 100));
  space.BlockGrowth();
  assert(!space.Reserve(1, 100));
  space.ObserveBacking(100 * 4096, 7 * 4096, 200 * 4096);
  assert(space.Reserve(93, 100));
}
static void SharedMetadata() {
  MetadataOptions limits;
  limits.max_records = 3;
  MetadataBudget::Shared shared;
  MetadataBudget a(limits, &shared), b(limits, &shared);
  {
    MemoryLocalKV first(0, &a);
    for (auto id : {1, 2, 3}) assert(first.PrepareCreate(id).ok());
    {
      MemoryLocalKV second(0, &b);
      assert(second.PrepareCreate(4).code == Code::kMetadataLimitExceeded);
      assert(shared.records == 3 && !second.Metadata().preparing);
      first.CancelCreate(2);
      assert(second.PrepareCreate(4).ok());
      assert(second.PrepareCreate(4).code == Code::kBusy);
      assert(shared.records == 3 && shared.bytes == a.Snapshot().bytes + b.Snapshot().bytes);
      assert(!a.Charge(limits.max_bytes - a.Snapshot().bytes));
    }
    assert(!b.Snapshot().bytes && shared.records == 2 && first.PrepareCreate(5).ok());
  }
  assert(!shared.bytes && !shared.records);
}
static void Accounting() {
  RpcMetricsSnapshot first, second;
  first.resources.metadata.records = 3;
  first.resources.metadata.reclaim_bytes = UINT64_MAX - 3;
  first.mounted_reclaim.bytes = 101;
  second.mounted_reclaim.bytes = 102;
  second.mounted_reclaim.recent = 3;
  second.resources.metadata.reclaim_bytes = 10;
  first.resources.dma_capacity = 32;
  first.resources.handles.resident = 5;
  first.resources.io_pending.depth = 7;
  first.resources.io_pending.oldest_us = 15;
  second.resources.dma_capacity = 32;
  second.resources.metadata.records = 9;
  second.resources.handles.resident = 11;
  second.resources.io_pending.depth = 3;
  second.resources.io_pending.oldest_us = 12;
  first.io[0].sizes[size_t(IoSize::Request)].Observe(4096);
  second.io[0].sizes[size_t(IoSize::Request)].Observe(8192);
  second.io[0].sampled_requests = 1;
  second.io[0].stages[0].Observe(771);
  second.rtc[1].bytes = 9123;
  first.trim_reads = {.blocked_ranges = 3, .guards = 1, .guard_us = 20, .drain_us = 5, .active = 1, .oldest_us = 11};
  first.trim_reads.contended.Observe(20);
  second.trim_reads = {.blocked_ranges = 2, .guards = 2, .guard_us = 40, .drain_us = 7, .active = 1, .oldest_us = 9};
  second.trim_reads.contended.Observe(10);
  IoResourceMetrics third = second.resources;
  // The third partition shares the second worker's poller and DMA pool.
  partition::AddStore(second.resources, third);
  partition::AddTrimReads(second.trim_reads, {.guards = 1, .guard_us = 30, .active = 1, .oldest_us = 15});
  partition::AddWorker(first, second, 1);
  const auto& trim = first.trim_reads;
  assert(trim.blocked_ranges == 5 && trim.guards == 4 && trim.guard_us == 90 && trim.drain_us == 12);
  assert(trim.active == 3 && trim.oldest_us == 15);
  assert(trim.contended.count == 2 && trim.contended.sum_us == 30);
  assert(trim.contended.buckets[1] == 1 && trim.contended.buckets[2] == 1);
  assert(first.resources.metadata.reclaim_bytes == UINT64_MAX);
  assert(first.mounted_reclaim.bytes == 203 && first.mounted_reclaim.recent == 3);
  assert(first.resources.metadata.records == 21 && first.resources.handles.resident == 27);
  assert(first.resources.dma_capacity == 64 && first.resources.io_pending.depth == 10);
  assert(first.resources.io_pending.oldest_us == 15 && first.rtc[1].bytes == 9123);
  assert(first.io[0].sampled_requests == 1 && first.io[0].stages[0].sum_us == 771);
  assert(first.io[0].stages[0].buckets[3] == 1);
  const auto& size = first.io[0].sizes[size_t(IoSize::Request)];
  assert(size.count == 2 && size.sum_bytes == 12288 && size.buckets[3] == 1 && size.buckets[4] == 1);
}
static void Mount(const fs::path& dir) {
  ChunkServerConfig c;
  c.disk_meta_dir = dir / "meta";
  c.disk_data_dir = dir / "data";
  fs::create_directory(c.disk_meta_dir);
  fs::create_directory(c.disk_data_dir);
  c.spdk.address = dir / "data/device.img";
  std::ofstream(c.spdk.address).close();
  fs::resize_file(c.spdk.address, c.spdk.device_bytes);
  // A disk formatted above the automatic limit must retain its entire hash domain
  // across restarts, including a change in the number of active workers.
  constexpr unsigned count = 24;
  c.partitions = count;
  c.placement.rtc_workers = 3;
  c.spdk.format = true;
  DiskMetadataDirectory disk;
  assert(disk.Open(c.disk_meta_dir, "123456789abcdef0123456789abcdef0", true).ok());
  DiskLayout layout;
  assert(DiskLayout::Inspect(c).ok() && layout.Mount(c, disk).ok());
  std::set<std::string> ids;
  for (unsigned i = 0; i < count; ++i) {
    auto child = c;
    DiskMetadataDirectory d;
    assert(layout.Open(i, child, d).ok());
    assert(ids.insert(d.disk_id()).second);
    assert(fs::file_size(child.spdk.address) == c.spdk.device_bytes);
  }
  c.spdk.format = false;
  c.partitions = 0;
  c.placement.rtc_workers = 2;
  DiskLayout after;
  assert(DiskLayout::Inspect(c).ok() && c.partitions == count && after.Mount(c, disk).ok());
  c.partitions = 12;
  assert(DiskLayout::Inspect(c).code == Code::kConflict);
  c.partitions = count;
  c.placement.rtc_workers = count + 1;
  assert(!DiskLayout::Inspect(c).ok());
  c.placement.rtc_workers = 1;
  fs::resize_file(c.spdk.address + ".part-3", 4096);
  DiskMetadataDirectory bad;
  assert(after.Open(3, c, bad).code == Code::kCorruption);
  auto path = dir / "meta" / DiskLayout::kFile;
  std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
  file.seekp(5);
  file.put('X');
  file.close();
  assert(DiskLayout::Inspect(c).code == Code::kCorruption);
  fs::remove(path);
  assert(DiskLayout::Inspect(c).code == Code::kCorruption);
}
int Entry(int argc, char** argv) {
  assert(argc == 2);
  PartitionSizing();
  Routing();
  ChannelBudget();
  Quota();
  SharedMetadata();
  Accounting();
  Mount(argv[1]);
  return 0;
}
}  // namespace kytestore::tests::disk_partition
