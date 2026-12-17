#include <future>
#include <stdexcept>

#include "check.h"
#include "client/read_queue.h"
#include "protocol.h"

namespace neofs::test {
static void Closed() {
  Sdk sdk;
  CHECK(sdk.ReadFileAsync("/file").get().status.code == KYTESTORE_CLOSED);
  CHECK(sdk.PReadAsync("/", "file", 0, 1).get().status.code == KYTESTORE_CLOSED);
  CHECK(sdk.PReadAsync(FileHandle{}, 0, 1).get().status.code == KYTESTORE_CLOSED);
  CHECK(sdk.PReadAsync("/", {"a", "b"}).get().status.code == KYTESTORE_CLOSED);
  CHECK(sdk.MultiPReadAsync("/", {{"file", 0, 1}}).get().status.code == KYTESTORE_CLOSED);
  Options options;
  options.coordinator_endpoints = "invalid";
  for (auto depth : {0u, kMaxReadBatch + 1}) {
    options.async_read_depth = depth;
    CHECK(sdk.Open(options).code == KYTESTORE_INVALID_ARGUMENT);
  }
  options.async_read_depth = 1;
  options.async_read_workers = 17;
  CHECK(sdk.Open(options).code == KYTESTORE_INVALID_ARGUMENT);
}

// Hold the first path walk until every pending request is visible. No scheduling or timing assumptions.
static void Groups() {
  client::InodeClient ops;
  ClientStats limits;
  limits.parallelism = 1;
  limits.work_bytes = 64u << 20;
  Options options;
  options.async_read_depth = 14;
  options.max_reads_per_rpc = 3;
  std::promise<void> arrived, resume;
  std::vector<std::string> visits;
  std::vector<std::future<ReadResult>> reads;
  std::future<ReadBatchResult> files;
  {
    client::ReadQueue queue(ops, options, limits, 1, [&](DirectoryRef parent, Inode&) -> Status {
      visits.emplace_back(std::get<std::string_view>(parent));
      if (visits.size() == 1) {
        arrived.set_value();
        resume.get_future().wait();
      }
      if (visits.back() == "/throw") throw std::runtime_error("simulated resolver");
      return {KYTESTORE_NOT_FOUND, {}};
    });
    reads.push_back(queue.Point("/same", "active", 0, kMaxFileBytes, true));
    arrived.get_future().wait();
    CHECK(reads.front().wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    std::string path = "/same";
    for (int i = 0; i < 4; ++i) reads.push_back(queue.Point(path, "file", 0, kMaxFileBytes, true));
    path = "/other";
    reads.push_back(queue.Point(path, "file", 0, kMaxFileBytes, true));
    for (int i = 0; i < 3; ++i) reads.push_back(queue.Point(path, "file", i, 1, false));
    files = queue.Files(path, {"another"}, ReadOrder::kInput);
    reads.push_back(queue.Point(path, "file", 1, 1, false));
    reads.push_back(queue.Point("/throw", "file", 0, kMaxFileBytes, true));
    reads.push_back(queue.Point("/throw", "file", 0, kMaxFileBytes, true));
    reads.push_back(queue.Point("/last", "file", 0, kMaxFileBytes, true));
    auto rejected = queue.Point(path, "busy", 0, kMaxFileBytes, true);
    CHECK(rejected.get().status.code == KYTESTORE_BUSY);
    ClientStats stats;
    queue.Statistics(stats);
    CHECK(stats.queue_rejected == 1);
    resume.set_value();
    // Destruction must join the worker before releasing the resolver and must drain the FIFO.
  }
  CHECK(visits == std::vector<std::string>(
                      {"/same", "/same", "/same", "/other", "/other", "/other", "/other", "/throw", "/last"}));
  CHECK(files.get().status.code == KYTESTORE_NOT_FOUND);
  for (unsigned i = 0; i < reads.size(); ++i) {
    auto result = reads[i].get();
    CHECK(result.data.empty());
    CHECK(result.status.code == ((i == 10 || i == 11) ? KYTESTORE_INTERNAL : KYTESTORE_NOT_FOUND));
  }
}

// The first worker is stalled in a read for one shard. The second submission to
// that shard must not take the only worker that can service a healthy neighbor.
static void ShardIsolation() {
  client::InodeClient ops;
  ClientStats limits;
  limits.parallelism = 2;
  limits.work_bytes = 64u << 20;
  Options options;
  std::promise<void> entered, unblock;
  std::atomic<unsigned> seen{0};
  client::ReadQueue queue(ops, options, limits, 2, [&](DirectoryRef, Inode&) -> Status {
    if (seen++ == 0) {
      entered.set_value();
      unblock.get_future().wait();
    }
    return {KYTESTORE_NOT_FOUND, {}};
  });
  std::string stalled = "x", healthy = "y";
  while (Route(kRoot, stalled, 2) == Route(kRoot, healthy, 2)) healthy += "y";
  auto first = queue.Point("/", stalled, 0, 1, false);
  entered.get_future().wait();
  auto second = queue.Files("/", {stalled}, ReadOrder::kInput);
  auto third = queue.Point("/", healthy, 0, 1, false);
  CHECK(third.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
  CHECK(third.get().status.code == KYTESTORE_NOT_FOUND);
  CHECK(second.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
  unblock.set_value();
  CHECK(first.get().status.code == KYTESTORE_NOT_FOUND);
  CHECK(second.get().status.code == KYTESTORE_NOT_FOUND);
  CHECK(seen == 3);
}

// A completed submission immediately frees its slot, even when a worker does not yield.
static void DepthOne() {
  client::InodeClient ops;
  ClientStats limits;
  limits.parallelism = 2;
  limits.work_bytes = 64u << 20;
  Options options;
  options.async_read_depth = 1;
  client::ReadQueue queue(ops, options, limits, 2, [](DirectoryRef, Inode&) -> Status {
    return {KYTESTORE_NOT_FOUND, {}};
  });
  for (unsigned i = 0; i < 1000; ++i)
    CHECK(queue.Point("/", "name", 0, 1, false).get().status.code == KYTESTORE_NOT_FOUND);
}

static void Validation() {
  client::InodeClient ops;
  ClientStats limits;
  limits.parallelism = 1;
  limits.work_bytes = 8192;
  Options options;
  client::ReadQueue queue(ops, options, limits, 1, [](DirectoryRef, Inode&) -> Status { std::abort(); });
  CHECK(queue.Files("/", {}, ReadOrder::kInput).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Files("/", {"valid", "bad/name"}, ReadOrder::kInput).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Files("/", {"a", "b", "c", "d"}, ReadOrder::kInput).get().status.code == KYTESTORE_BUSY);
  CHECK(queue.Point("/../bad", "x", 0, 1, false).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Point("/", "name", UINT64_MAX, 0, false).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Point("/", "name", 0, kMaxRangeBytes + 1, false).get().status.code == KYTESTORE_REQUEST_TOO_LARGE);
  CHECK(queue.Handle({}, 0, 1).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Ranges("/", std::vector<RangeInput>(65, {"x", 0, kMaxRangeBytes})).get().status.code ==
        KYTESTORE_REQUEST_TOO_LARGE);
}
}  // namespace neofs::test
int main() {
  neofs::test::Closed();
  neofs::test::Groups();
  neofs::test::Validation();
  neofs::test::ShardIsolation();
  neofs::test::DepthOne();
}
