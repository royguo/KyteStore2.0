#include "../bench/warmup.h"
#include "owner.h"
#include "sdk/rpc/space_query.h"
#include "server/telemetry.h"
#include "space/registry.h"

namespace neofs::test {
using space::Sample;
static void RpcLabels() {
  CHECK(Telemetry::Operation({}) == 0);
  CHECK(Telemetry::Operation("abcd") == 0);
  CHECK(Telemetry::Operation("abcd\xff") == 0);
  Request req{};
  for (const auto op : {Op::Lookup, Op::ReadRanges, Op::PublishData, Op::ReleaseData, Op::Symlink, Op::ReadLink}) {
    req.op = op;
    for (bool direct : {false, true}) {
      req.direct = direct;
      CHECK(Telemetry::Operation(EncodeRequest(req)) == static_cast<size_t>(op));
    }
  }
}
static void BenchmarkStartup() {
  unsigned calls = 0;
  auto sample = [&](SpaceUsage& usage) {
    usage.total_shards = 2;
    usage.reported_shards = ++calls == 1 ? 1 : 2;
    usage.stale_after_ms = 3000;
    return Status{};
  };
  int waits = 0;
  OK(bench::InitialSpaceReports(sample, [&] { return ++waits == 1; }));
  CHECK(calls == 2 && waits == 1);
  calls = 0;
  CHECK(bench::InitialSpaceReports(sample, [] { return false; }).code == KYTESTORE_UNAVAILABLE);
  CHECK(bench::InitialSpaceReports([](SpaceUsage&) { return Error(KYTESTORE_CORRUPTION); },
                                   [&] {
                                     ++waits;
                                     return true;
                                   })
            .code == KYTESTORE_CORRUPTION);
  CHECK(waits == 1);
}
static void WithdrawSample() {
  space::Registry registry(1, 0, 3000);
  Sample value = Sample::From(0, 5, 1, {});
  auto update = [&] { return registry.Update({&value, 1}, 10); };
  CHECK(update() && registry.Snapshot(10).Complete());
  std::array<Sample, 2> page;
  registry.ReadPage(0, page, 10);
  CHECK(page[0].fence == 5 && !page[1].fence);
  registry.Withdraw(0, 5);
  registry.ReadPage(0, page, 10);
  CHECK(!page[0].fence && !page[1].fence);
  CHECK(!registry.Snapshot(10).reported_shards);
  ++value.sequence;
  CHECK(!update() && !registry.Snapshot(11).Complete());
  value.fence = 6;
  value.sequence = 1;
  CHECK(update());
  registry.Withdraw(0, 5);
  CHECK(registry.Snapshot(12).Complete());
}

static void StorageTotals() {
  SpaceUsage u{.capacity_bytes = 100,
               .user_bytes = 1ull << 40,
               .meta_bytes = 100,
               .data_bytes = 4096,
               .meta_physical_bytes = 12288,
               .data_physical_bytes = 24576,
               .obsolete_data_bytes = 3072,
               .pending_gc_bytes = 8192,
               .stale_after_ms = 1000,
               .total_shards = 2,
               .reported_shards = 1};
  FilesystemUsage result{1, 2};
  CHECK(!space::OverCapacity(u));
  CHECK(space::Reachable(u, result).code == KYTESTORE_UNAVAILABLE);
  u.reported_shards = 2;
  u.oldest_report_ms = u.stale_after_ms;
  CHECK(space::Reachable(u, result).code == KYTESTORE_UNAVAILABLE);
  CHECK(!space::OverCapacity(u));
  CHECK(result.logical_bytes == 1 && result.physical_bytes == 2);
  u.oldest_report_ms = 0;
  OK(space::Reachable(u, result));
  CHECK(result.logical_bytes == 4196 && result.physical_bytes == 36864);
  CHECK(space::Backlog(u) == 11264 && space::OverCapacity(u));
  u.capacity_bytes = 0;
  CHECK(!space::OverCapacity(u));
  u.data_bytes = u.data_physical_bytes = u.pending_gc_bytes = UINT64_MAX;
  OK(space::Reachable(u, result));
  CHECK(result.logical_bytes == UINT64_MAX && result.physical_bytes == UINT64_MAX);
  CHECK(space::Backlog(u) == UINT64_MAX);
}

static void Reports() {
  space::Registry registry(2, 100, 3000);
  auto empty = registry.Snapshot(1);
  CHECK(!empty.Complete() && !empty.reported_shards && empty.capacity_bytes == 100);
  Stats stats;
  stats.file_count = 1;
  stats.user_bytes = 72;
  stats.data_storage_bytes = 35;
  stats.data_live_bytes = 27;
  stats.data_physical_bytes = 12288;
  Sample a = Sample::From(0, 3, 5, stats), b = Sample::From(1, 8, 1, stats);
  CHECK(registry.Update({&a, 1}, 5) == 1);
  CHECK(registry.Snapshot(10).reported_shards == 1 && !registry.Snapshot(10).Complete());
  CHECK(registry.Update({&b, 1}, 15) == 1);
  auto u = registry.Snapshot(20);
  CHECK(u.Complete() && u.user_bytes == 144 && u.file_count == 2 && u.data_physical_bytes == 24576 &&
        u.oldest_report_ms == 15 && u.obsolete_data_bytes == 16);
  // A duplicate, including a late one, cannot manufacture freshness.
  CHECK(!registry.Update({&a, 1}, 2900));
  CHECK(registry.Snapshot(3004).Complete());
  CHECK(!registry.Snapshot(3005).Complete() && registry.Snapshot(3005).stale_shards == 1);
  auto new_owner = Sample::From(0, 4, 1, Stats{});
  CHECK(registry.Update({&new_owner, 1}, 3006) == 1);
  a.sequence = 100000;
  CHECK(!registry.Update({&a, 1}, 3007));
  u = registry.Snapshot(3008);
  CHECK(u.Complete() && u.file_count == 1 && u.user_bytes == 72);
  CHECK(registry.Snapshot(3007).Complete());  // A concurrent caller sampled the clock earlier.
  std::array<Sample, 2> page;
  registry.ReadPage(0, page, 3015);
  CHECK(page[0].fence == 4 && !page[1].fence);
  registry.ReadPage(1, page, 3015);
  CHECK(!page[0].fence && !page[1].fence);
  CHECK(registry.Snapshot(3015).stale_shards == 1);
  CHECK(registry.Snapshot(6006).stale_shards == 2);
  b.sequence++;
  b.usage.user_bytes = UINT64_MAX;
  ++new_owner.sequence;
  new_owner.usage.user_bytes = 1;
  std::array<Sample, 2> batch{new_owner, b};
  CHECK(registry.Update(batch, 6007) == 2);
  CHECK(registry.Snapshot(6008).user_bytes == UINT64_MAX);
  auto encoded = space::Report(batch);
  std::vector<Sample> decoded;
  CHECK(space::ReadReport(encoded, 2, decoded) && space::Report(decoded) == encoded);
  for (size_t i = 0; i < encoded.size(); ++i)
    CHECK(!space::ReadReport(std::string_view(encoded).substr(0, i), 2, decoded));
  CHECK(!space::ReadReport(encoded + "x", 2, decoded));
  CHECK(!space::ReadReport(encoded, 1, decoded));
  batch[0] = b;
  CHECK(!space::ReadReport(space::Report(batch), 2, decoded));
  batch[0] = a;
  batch[0].fence = 0;
  CHECK(!space::ReadReport(space::Report(batch), 2, decoded));
  FilesystemInfo info;
  info.shard_count = 2;
  info.capacity_bytes = 100;
  auto reply = space::Answer(u);
  SpaceUsage copy;
  CHECK(space::ReadAnswer(reply, info, copy) && space::Answer(copy) == reply);
  for (size_t i = 0; i < reply.size(); ++i) CHECK(!space::ReadAnswer(std::string_view(reply).substr(0, i), info, copy));
  info.capacity_bytes++;
  CHECK(!space::ReadAnswer(reply, info, copy));
  CHECK(space::Answer(copy) == reply);
}

static void RetryQuery() {
  FilesystemInfo fs;
  fs.shard_count = 1;
  SpaceUsage out;
  uint64_t owner = 0;
  unsigned resolutions = 0, calls = 0, pauses = 0;
  auto resolve = [&](auto& member) {
    member.sdk_id = ++resolutions;
    member.capabilities = kSpaceReports;
    return Status{};
  };
  auto send = [&](uint64_t id, std::string_view request, std::string& reply) {
    CHECK(id == resolutions && request == space::Query(19));
    if (++calls == 1) return Error(KYTESTORE_UNAVAILABLE);
    reply = space::Answer({.user_bytes = 42, .stale_after_ms = 3000, .total_shards = 1, .reported_shards = 1});
    return Status{};
  };
  auto wait = [&](auto duration) {
    ++pauses;
    CHECK(duration.count() == 5);
  };
  OK(sdk::internal::QuerySpace(fs, 19, resolve, send, wait, owner, out));
  CHECK(calls == 2 && owner == 2 && pauses == 1 && out.Complete() && out.user_bytes == 42);
  auto vacant = [](auto&) { return Status{}; };
  CHECK(sdk::internal::QuerySpace(fs, 19, vacant, send, wait, owner, out).code == KYTESTORE_UNAVAILABLE);
  auto malformed = [](uint64_t, auto&, std::string& reply) {
    reply = "incorrect";
    return Status{};
  };
  CHECK(sdk::internal::QuerySpace(fs, 19, resolve, malformed, wait, owner, out).code == KYTESTORE_PROTOCOL_ERROR);
  CHECK(calls == 2 && pauses == 1 && resolutions == 3 && out.user_bytes == 42);
}
static Stats Snapshot(Owner& o) {
  Stats s;
  auto reads = o.disk.faults.reads;
  CHECK(DecodeStats(o.Call({Op::Stats}).data, s));
  CHECK(o.disk.faults.reads == reads);
  return s;
}
static void AccountFiles(bool verify) {
  Owner o;
  o.config.verify_on_open = verify;  // Check replay with and without a separate audit pass.
  o.Call({Op::Mkdir, kRoot, "d"});
  o.Call({Op::Create, kRoot, "a", 0, "abc"});
  o.Call({Op::Create, kRoot, "b"});
  o.Call({Op::Link, kRoot, "a", kRoot, "c"});
  auto s = Snapshot(o);
  CHECK(s.file_count == 2 && s.directory_count == 2 && s.user_bytes == 3);
  o.Call({Op::PWrite, kRoot, "c", 1ull << 32, "hi"});
  o.Restart();
  s = Snapshot(o);
  CHECK(s.file_count == 2 && s.user_bytes == (1ull << 32) + 2 && s.data_storage_bytes < s.user_bytes);
  o.Call({Op::Truncate, kRoot, "a", 2});
  o.Call({Op::Replace, kRoot, "a", kRoot, "b"});
  o.Call({Op::Unlink, kRoot, "c"});
  o.Call({Op::Rmdir, kRoot, "d"});
  o.Restart();
  s = Snapshot(o);
  CHECK(s.file_count == 1 && s.directory_count == 1 && s.user_bytes == 2);
  // The same unacknowledged mutation may be entirely absent or durable.
  // Totals must agree with the recovered inode in both cases.
  for (bool lost_reply : {false, true}) {
    o.disk.faults.fail_sync = !lost_reply;
    o.disk.faults.lose_sync = lost_reply;
    Reply out;
    Request write{Op::Write, kRoot, "b", 0, "abcde"};
    o.fs->Attach(write);
    OK(o.fs->Apply(write, out));
    CHECK(!o.fs->Commit(1).ok());
    o.disk.faults.lose_sync = o.disk.faults.fail_sync = false;
    o.Restart();
    CHECK(Snapshot(o).user_bytes == (lost_reply ? 5 : 2));
    CHECK(o.Stat("b").size == Snapshot(o).user_bytes);
  }
}
}  // namespace neofs::test

int main() {
  neofs::test::WithdrawSample();
  using namespace neofs::test;
  RpcLabels();
  BenchmarkStartup();
  StorageTotals();
  Reports();
  RetryQuery();
  AccountFiles(false);
  AccountFiles(true);
}
