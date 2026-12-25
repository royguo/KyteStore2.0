#include <array>
#include <atomic>
#include <future>
#include <stdexcept>

#include "../check.h"
#include "protocol.h"
#include "runtime.h"
#include "sdk/io/read_queue.h"
#include "sdk/io/read_window.h"

namespace neofs::test {
static void Closed() {
  sdk::internal::InodeClient ops;
  Entry entry;
  sdk::InodeAttributes header;
  OpenToken reader;
  CHECK(ops.ResolveFile(kRoot, "file", {&entry, &header}).code == KYTESTORE_CLOSED);
  CHECK(ops.ResolveFile(kRoot, "file", {.reader = &reader}).code == KYTESTORE_CLOSED);
  CHECK(!entry.inode && !reader.token);
  Client sdk;
  CHECK(sdk.ReadFileAsync("/file").get().status.code == KYTESTORE_CLOSED);
  CHECK(sdk.PReadAsync("/", "file", 0, 1).get().status.code == KYTESTORE_CLOSED);
  CHECK(sdk.PReadAsync(FileHandle{}, 0, 1).get().status.code == KYTESTORE_CLOSED);
  CHECK(sdk.PReadAsync("/", {"a", "b"}).get().status.code == KYTESTORE_CLOSED);
  CHECK(sdk.MultiPReadAsync("/", {{"file", 0, 1}}).get().status.code == KYTESTORE_CLOSED);
  Options options;
  options.resources = {2, 128ull << 20};
  options.coordinator_endpoints = "invalid";
  for (auto depth : {0u, kMaxReadBatch + 1}) {
    options.async_read_depth = depth;
    CHECK(sdk.Open(options).code == KYTESTORE_INVALID_ARGUMENT);
  }
  options.async_read_depth = 1;
  options.async_read_workers = 33;
  CHECK(sdk.Open(options).code == KYTESTORE_INVALID_ARGUMENT);
}

static ClientStats QueueLimits(uint32_t workers, uint64_t bytes) {
  ClientStats limits;
  limits.max_calls = 32;
  limits.parallelism = limits.settings.async_read_workers = workers;
  limits.work_bytes = bytes;
  limits.settings.async_read_depth = 256;
  limits.settings.max_reads_per_rpc = 128;
  return limits;
}

static void DispatchLimits() {
  auto limits = QueueLimits(2, 64u << 20);
  limits.parallelism = 8;
  using sdk::internal::ReadQueue;
  CHECK(ReadQueue::InFlight(limits, 1) == 2);
  CHECK(ReadQueue::InFlight(limits, 2) == 3);
  CHECK(ReadQueue::InFlight(limits, 3) == 4);
  CHECK(ReadQueue::InFlight(limits, 64) == 4);
  limits.settings.async_read_workers = 6;
  CHECK(ReadQueue::InFlight(limits, 3) == 6);
  limits.settings.async_read_workers = 20;
  CHECK(ReadQueue::InFlight(limits, 4) == 20);
  limits.settings.async_read_workers = 1;
  limits.parallelism = 3;
  CHECK(ReadQueue::InFlight(limits, 4) == 3);
  limits.max_calls = 2;
  CHECK(ReadQueue::InFlight(limits, 4) == 2);
  limits.settings.async_read_depth = 1;
  CHECK(ReadQueue::InFlight(limits, 4) == 1);
}

// Hold the first path walk until every pending request is visible. No scheduling or timing assumptions.
static void Groups() {
  sdk::internal::InodeClient ops;
  auto limits = QueueLimits(1, 64u << 20);
  limits.settings.async_read_depth = 14;
  limits.settings.max_reads_per_rpc = 3;
  std::promise<void> arrived;
  kytestore::BlobSdkEvent resume;
  std::vector<std::string> visits;
  std::vector<std::future<ReadResult>> reads;
  std::future<ReadBatchResult> files;
  {
    sdk::internal::ReadQueue queue(OneWorker(), ops, limits, 1, [&](DirectoryRef parent, Inode&) -> Status {
      visits.emplace_back(std::get<std::string_view>(parent));
      if (visits.size() == 1) {
        arrived.set_value();
        CHECK(resume.WaitFor(std::chrono::seconds(5)).ok());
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
    CHECK(queue.WaitPoint(path, "busy", 0, 1, false).status.code == KYTESTORE_BUSY);
    resume.Signal();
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
  sdk::internal::InodeClient ops;
  auto limits = QueueLimits(2, 64u << 20);
  std::promise<void> entered;
  kytestore::BlobSdkEvent unblock;
  std::atomic<unsigned> seen{0};
  sdk::internal::ReadQueue queue(OneWorker(), ops, limits, 2, [&](DirectoryRef, Inode&) -> Status {
    if (seen++ == 0) {
      entered.set_value();
      CHECK(unblock.WaitFor(std::chrono::seconds(5)).ok());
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
  unblock.Signal();
  CHECK(first.get().status.code == KYTESTORE_NOT_FOUND);
  CHECK(second.get().status.code == KYTESTORE_NOT_FOUND);
  CHECK(seen == 3);
}

// A, B, A, B must gather by scheduling key. The first two requests
// per key fit together, then the per-RPC limit forces another pair.
static void Interleaved() {
  sdk::internal::InodeClient ops;
  auto limits = QueueLimits(1, 64u << 20);
  limits.settings.max_reads_per_rpc = 2;
  unsigned visits = 0;
  std::promise<void> entered;
  kytestore::BlobSdkEvent release;
  sdk::internal::ReadQueue queue(OneWorker(), ops, limits, 2, [&](DirectoryRef, Inode&) -> Status {
    if (++visits == 1) {
      entered.set_value();
      CHECK(release.WaitFor(std::chrono::seconds(5)).ok());
    }
    return {KYTESTORE_NOT_FOUND, {}};
  });
  std::string a = "x", b = "y";
  while (Route(kRoot, a, 2) == Route(kRoot, b, 2)) b += "y";
  auto blocker = queue.Point("/", a, 0, 1, false);
  entered.get_future().wait();
  std::vector<std::future<ReadResult>> pending;
  for (unsigned i = 0; i < 3; ++i) {
    pending.push_back(queue.Point("/", a, i, 1, false));
    pending.push_back(queue.Point("/", b, i, 1, false));
  }
  release.Signal();
  CHECK(blocker.get().status.code == KYTESTORE_NOT_FOUND);
  for (auto& future : pending) CHECK(future.get().status.code == KYTESTORE_NOT_FOUND);
  CHECK(visits == 5);
}

// A completed submission immediately frees its slot, even when a worker does not yield.
static void DepthOne() {
  sdk::internal::InodeClient ops;
  auto limits = QueueLimits(2, 64u << 20);
  limits.settings.async_read_depth = 1;
  sdk::internal::ReadQueue queue(OneWorker(), ops, limits, 2, [](DirectoryRef, Inode&) -> Status {
    return {KYTESTORE_NOT_FOUND, {}};
  });
  for (unsigned i = 0; i < 1000; ++i) {
    CHECK(queue.Point("/", "name", 0, 1, false).get().status.code == KYTESTORE_NOT_FOUND);
    CHECK(queue.WaitPoint("/", "name", 0, 1, false).status.code == KYTESTORE_NOT_FOUND);
  }
}

// A hot two-owner read must overlap Blob IO, including when one of
// the owners fails. No callback may outlive the caller's plan.
static void MappedWindow() {
  class Transport final : public sdk::internal::ReadTransport {
   public:
    mutable kytestore::BlobSdkEvent second;     // The second IO releases the first.
    mutable std::atomic<unsigned> finished{0};  // Drained slots before the first result callback.
    Status Start(sdk::internal::ReadRpc& rpc) const override {
      rpc.ticket = {1, true};
      rpc.Done({}, {});
      return {};
    }
    Status Finish(sdk::internal::ReadRpc& rpc, Reply& reply) const override {
      if (rpc.shard == 0)
        CHECK(second.WaitFor(std::chrono::seconds(3)).ok());
      else
        second.Signal();
      reply.data = std::to_string(rpc.shard);
      ++finished;
      return Error(rpc.shard == 0 ? KYTESTORE_CRC_FAILED : KYTESTORE_IO_TIMEOUT);
    }
  } transport;
  components::Fanout helpers(OneWorker());
  sdk::internal::ReadWindow window(2, &transport, helpers);
  sdk::internal::Plan plan;
  plan.Add(0, 0);
  plan.Add(1, 1);
  const auto caller = std::this_thread::get_id();
  unsigned seen = 0;
  auto result = window.Run(
      plan.Split(1), [](auto&) { return Request{Op::ReadRanges}; },
      [&](const auto& part, Request&, Status s, Reply& reply) {
        CHECK(std::this_thread::get_id() == caller && transport.finished == 2);
        CHECK(part.key == seen++ && reply.data == std::to_string(part.key));
        return s;
      });
  CHECK(seen == 2 && result.code == KYTESTORE_CRC_FAILED);
}

// Model the peer with an immediate rejection, a response before Start returns,
// and an older request that is still pending when its neighbor has completed.
static void Window() {
  class Transport final : public sdk::internal::ReadTransport {
   public:
    mutable sdk::internal::ReadRpc* held = nullptr;  // First outstanding RPC, borrowed until explicit completion.
    mutable unsigned started = 0;                    // Includes rejected submissions.
    Status Start(sdk::internal::ReadRpc& rpc) const override {
      ++started;
      if (rpc.shard == 0) {
        held = &rpc;
        return {};
      }
      if (rpc.shard == 1) return Error(KYTESTORE_BUSY);
      CHECK(rpc.shard == 2 && held);
      auto* delayed = std::exchange(held, nullptr);
      delayed->Done(Error(KYTESTORE_OUTCOME_UNKNOWN), {});
      rpc.Done({}, {});
      return {};
    }
    Status Finish(sdk::internal::ReadRpc& rpc, Reply&) const override { return rpc.status; }
  } transport;
  components::Fanout helpers(OneWorker());
  sdk::internal::ReadWindow window(2, &transport, helpers);
  sdk::internal::Plan plan;
  for (uint16_t s = 0; s < 3; ++s) plan.Add(s, s);
  auto parts = plan.Split(1);
  std::vector<uint16_t> order;
  auto build = [](auto&) { return Request{Op::Read}; };
  auto apply = [&](const auto& part, Request&, Status s, Reply&) {
    order.push_back(part.key);
    if (part.key == 1) CHECK(transport.started == 2 && s.code == KYTESTORE_BUSY);
    if (part.key == 2) CHECK(s.ok());
    return s;
  };
  auto status = window.Run(parts, build, apply);
  CHECK(status.code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(order.size() == 3 && order.front() == 1 && !transport.held);
  // A throwing producer must drain outstanding callbacks and release the
  // borrowed lane. Reusing the window then reaches the same parallelism.
  try {
    window.Run(
        parts,
        [&](const auto& part) {
          if (part.key == 1) {
            CHECK(transport.held);
            std::exchange(transport.held, nullptr)->Done({}, {});
            throw std::runtime_error("encode");
          }
          return build(part);
        },
        apply);
    CHECK(false);
  } catch (const std::runtime_error&) {
  }
  transport.started = 0;
  order.clear();
  CHECK(window.Run(parts, build, apply).code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(order.size() == 3 && order.front() == 1);
}

// One worker must be able to dispatch a healthy shard while a sibling waits
// on TCP. A suspended group retains its input credit and the last-key guard.
static void Suspend() {
  struct Task {
    std::optional<uint32_t> key;  // Shard scheduling key.
    uint64_t weight = 1;          // One byte in this synthetic budget.
    std::promise<void> done;      // Observed once, after admission is returned.
    bool paused = false;          // Only the first task suspends.
    void Publish() { done.set_value(); }
  };
  using Queue = components::BatchQueue<Task>;
  std::promise<std::function<void()>> resume;
  std::future<void> first, second;
  {
    Queue q(
        1, 3, 3, [](auto, auto) { return 1; },
        [&](auto& group) {
          auto& item = group.front();
          if (!item.paused && item.key == 0) {
            item.paused = true;
            q.Suspend(group, [&](auto ready) { resume.set_value(ready); });
          }
        },
        2);
    Task a{0, 1, {}, false}, b{0, 1, {}, true}, c{1, 1, {}, true};
    first = a.done.get_future();
    second = b.done.get_future();
    auto third = c.done.get_future();
    CHECK(q.Push(std::move(a)));
    auto release = resume.get_future().get();
    CHECK(q.Push(std::move(b)));
    CHECK(q.Push(std::move(c)));
    CHECK(third.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
    CHECK(second.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    CHECK(first.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    release();
  }
  first.get();
  second.get();
}

// Hold the only worker in name resolution until both owners have pending
// handles. A closed transport makes each dispatch fail deterministically.
static void HandleGroups() {
  sdk::internal::InodeClient ops;
  auto limits = QueueLimits(1, 64u << 20);
  limits.settings.max_reads_per_rpc = 5;
  std::promise<void> arrived;
  kytestore::BlobSdkEvent resume;
  sdk::internal::ReadQueue queue(OneWorker(), ops, limits, 2, [&](DirectoryRef, Inode&) -> Status {
    arrived.set_value();
    CHECK(resume.WaitFor(std::chrono::seconds(5)).ok());
    return Error(KYTESTORE_NOT_FOUND);
  });
  auto gate = queue.Point("/gate", "blocked", 0, 1, false);
  arrived.get_future().wait();
  std::vector<std::future<ReadResult>> pending;
  for (size_t i = 0; i < 7; ++i) {
    // Shard 0 splits at the byte limit (4 + 3), shard 1 at the item limit (5 + 2).
    pending.push_back(queue.Handle({65536, i + 1}, 0, kMaxRangeBytes));
    pending.push_back(queue.Handle({65537, i + 1}, i, 1));
  }
  resume.Signal();
  CHECK(gate.get().status.code == KYTESTORE_NOT_FOUND);
  for (auto& f : pending) {
    auto row = f.get();
    CHECK(row.status.code == KYTESTORE_CLOSED && row.data.empty());
  }
  ClientStats stats;
  queue.Statistics(stats);
  CHECK(stats.read_groups == 4 && stats.grouped_reads == 14);
  CHECK(queue.Handle({65536, 5}, 0, 0).get().status.code == KYTESTORE_CLOSED);
  queue.Statistics(stats);
  CHECK(stats.read_groups == 4 && stats.queue_rejected == 0);
}

// Fill the queue behind one suspended call. A rejected submission can
// complete inline. A failed callback must not prevent the next reply.
static void HandleCallbacks() {
  sdk::internal::InodeClient ops;
  auto limits = QueueLimits(1, 64u << 20);
  limits.settings.async_read_depth = 4;
  kytestore::BlobSdkEvent resume;
  std::promise<void> entered;
  std::atomic<unsigned> replies = 0;
  {
    sdk::internal::ReadQueue queue(OneWorker(), ops, limits, 1, [&](DirectoryRef, Inode&) -> Status {
      entered.set_value();
      CHECK(resume.WaitFor(std::chrono::seconds(5)).ok());
      return Error(KYTESTORE_NOT_FOUND);
    });
    auto gate = queue.Point("/gate", "blocked", 0, 1, false);
    entered.get_future().wait();
    for (unsigned n = 0; n < 3; ++n) {
      queue.Handle({65536, 1}, n * 4096, 4096, [&, n](ReadResult result) {
        CHECK(result.status.code == KYTESTORE_CLOSED && result.data.empty());
        CHECK(!(replies.fetch_or(1u << n) & (1u << n)));
        if (!n) throw std::runtime_error("callback");
      });
    }
    queue.Handle({65536, 1}, 0, 1, [&](ReadResult result) {
      CHECK(result.status.code == KYTESTORE_BUSY && result.data.empty());
      CHECK(replies.fetch_or(8) == 0);
    });
    CHECK(replies == 8);
    resume.Signal();
    CHECK(gate.get().status.code == KYTESTORE_NOT_FOUND);
    // No explicit wait here. Destruction must drain all accepted jobs.
  }
  CHECK(replies == 15);
}

static void SmallReadLimits() {
  using sdk::internal::SmallHandleBatch;
  auto settings = QueueLimits(3, 64u << 20).settings;
  CHECK(SmallHandleBatch(settings) == 128);
  settings.async_read_workers = 4;
  CHECK(SmallHandleBatch(settings) == 32);
  settings.async_read_depth = 95;
  CHECK(SmallHandleBatch(settings) == 23);
  settings.async_read_depth = 128;
  settings.async_read_workers = 8;
  CHECK(SmallHandleBatch(settings) == 16);
  settings.async_read_workers = 16;
  CHECK(SmallHandleBatch(settings) == 16);
  settings.async_read_depth = 512;
  CHECK(SmallHandleBatch(settings) == 32);
  settings.max_reads_per_rpc = 7;
  CHECK(SmallHandleBatch(settings) == 7);
  settings.max_reads_per_rpc = 1;
  CHECK(SmallHandleBatch(settings) == 1);
}

// Block every reader in a separate path walk. All 48 handle reads are then
// visible before any can run, even on a single Photon worker.
static void HandleWidth(uint32_t length, size_t expected) {
  sdk::internal::InodeClient ops;
  auto limits = QueueLimits(4, 64u << 20);
  limits.settings.async_read_depth = 64;
  std::array<std::promise<void>, 4> arrived;
  std::array<kytestore::BlobSdkEvent, 4> resume;
  size_t next = 0;
  sdk::internal::ReadQueue queue(OneWorker(), ops, limits, 1, [&](DirectoryRef, Inode&) -> Status {
    auto slot = next++;
    CHECK(slot < arrived.size());
    arrived[slot].set_value();
    CHECK(resume[slot].WaitFor(std::chrono::seconds(5)).ok());
    return Error(KYTESTORE_NOT_FOUND);
  });
  std::vector<std::future<ReadResult>> gates, pending;
  for (auto& ready : arrived) {
    gates.push_back(queue.Point("/gate", "pending", 0, 1, false));
    CHECK(ready.get_future().wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  }
  for (size_t i = 0; i < 48; ++i) pending.push_back(queue.Handle({65536, i + 1}, i, length));
  for (auto& event : resume) event.Signal();
  for (auto& gate : gates) CHECK(gate.get().status.code == KYTESTORE_NOT_FOUND);
  for (auto& f : pending) CHECK(f.get().status.code == KYTESTORE_CLOSED);
  ClientStats stats;
  queue.Statistics(stats);
  CHECK(stats.read_groups == expected && stats.grouped_reads == 48 && stats.queue_rejected == 0);
}

static void ReusedReadSlot() {
  sdk::internal::ReadRpc rpc;
  unsigned barriers = 0;
  auto flush = [&] {
    ++barriers;
    return Error(KYTESTORE_UNAVAILABLE);
  };
  for (bool batch : {false, true}) {
    // A previous cache hit is not evidence the next operation can be
    // dispatched. A publication failure is final, even if it is transient.
    rpc.prepared = rpc.single_only = rpc.ticket.hit = true;
    rpc.missing.rows.push_back(1);
    rpc.mapped.data = "stale";
    rpc.request.handle_ranges = batch;
    rpc.request.token = batch ? 0 : kSingleWriterToken;
    CHECK(rpc.Begin(flush).code == KYTESTORE_UNAVAILABLE);
    CHECK(!rpc.prepared && !rpc.single_only && !rpc.ticket.hit);
    CHECK(rpc.missing.rows.empty() && rpc.mapped.data.empty());
  }
  rpc.request = {};
  OK(rpc.Begin(flush));
  CHECK(barriers == 2);
}

static void LegacyOwner() {
  sdk::internal::ReadRpc rpc;
  uint64_t owner = 0;
  kytestore::TopologyMember member{};
  CHECK(rpc.HandleOwner(member, owner).code == KYTESTORE_NOT_FOUND && !rpc.single_only);
  member.sdk_id = 7;
  member.capabilities = kHandleRangesV1 | 0x80;
  OK(rpc.HandleOwner(member, owner));
  CHECK(owner == 7 && !rpc.single_only);
  member.sdk_id = 8;
  member.capabilities = 0x80;
  CHECK(rpc.HandleOwner(member, owner).code == KYTESTORE_UNSUPPORTED && rpc.single_only);

  struct Task {
    std::optional<uint32_t> key = 0;  // One owner.
    uint64_t weight = 1;              // One unit in the synthetic budget.
    bool single = false;              // The old owner accepts one read at a time.
    std::promise<void> done;          // Completed only on the single attempt.
    void Publish() { done.set_value(); }
  };
  using Queue = components::BatchQueue<Task>;
  std::promise<void> entered;
  kytestore::BlobSdkEvent resume;
  std::future<void> done;
  unsigned calls = 0;
  {
    Queue q(
        1, 1, 1, [](auto, auto) { return 1; },
        [&](auto& group) {
          ++calls;
          if (!group.front().single) {
            group.front().single = true;
            return q.Requeue(group);
          }
          entered.set_value();
          CHECK(resume.WaitFor(std::chrono::seconds(5)).ok());
        });
    Task task;
    done = task.done.get_future();
    CHECK(q.Push(std::move(task)));
    entered.get_future().wait();
    CHECK(!q.Push(Task{}));  // Retains the original admission until completion.
    CHECK(done.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    resume.Signal();
  }
  done.get();
  CHECK(calls == 2);
}

static void Validation() {
  sdk::internal::InodeClient ops;
  auto limits = QueueLimits(1, 8192);
  sdk::internal::ReadQueue queue(OneWorker(), ops, limits, 1, [](DirectoryRef, Inode&) -> Status { std::abort(); });
  CHECK(queue.Files("/", {}, ReadOrder::kInput).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Files("/", {"valid", "bad/name"}, ReadOrder::kInput).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Files("/", {"a", "b", "c", "d"}, ReadOrder::kInput).get().status.code == KYTESTORE_BUSY);
  CHECK(queue.WaitPoint("/../bad", "x", 0, 1, false).status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.WaitPoint("/", "bad/name", 0, 1, true).status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.WaitPoint("/", "name", 0, kMaxRangeBytes + 1, false).status.code == KYTESTORE_REQUEST_TOO_LARGE);
  CHECK(queue.Point("/../bad", "x", 0, 1, false).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Point("/", "name", UINT64_MAX, 0, false).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Point("/", "name", 0, kMaxRangeBytes + 1, false).get().status.code == KYTESTORE_REQUEST_TOO_LARGE);
  CHECK(queue.WaitHandle({}, 0, 1).status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.WaitHandle({65536, 1}, UINT64_MAX, 1).status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.WaitHandle({65536, 1}, 0, kMaxRangeBytes + 1).status.code == KYTESTORE_REQUEST_TOO_LARGE);
  CHECK(queue.Handle({}, 0, 1).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  for (auto bad : {OpenToken{kRoot, 1}, OpenToken{65536, 0}, OpenToken{65537, 1}, OpenToken{kStriped | 65536, 1}})
    CHECK(queue.Handle(bad, 0, 1).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Handle({65536, 1}, UINT64_MAX, 1).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(queue.Handle({65536, 1}, 0, kMaxRangeBytes + 1).get().status.code == KYTESTORE_REQUEST_TOO_LARGE);
  CHECK(queue.Ranges("/", std::vector<RangeInput>(65, {"x", 0, kMaxRangeBytes})).get().status.code ==
        KYTESTORE_REQUEST_TOO_LARGE);
}
}  // namespace neofs::test
int main() {
  neofs::test::DispatchLimits();
  neofs::test::Window();
  neofs::test::MappedWindow();
  neofs::test::Suspend();
  neofs::test::HandleGroups();
  neofs::test::HandleCallbacks();
  neofs::test::SmallReadLimits();
  neofs::test::HandleWidth(neofs::sdk::kMaxFileBytes, 3);
  neofs::test::HandleWidth(neofs::sdk::kMaxFileBytes + 1, 1);
  neofs::test::ReusedReadSlot();
  neofs::test::LegacyOwner();
  neofs::test::Closed();
  neofs::test::Groups();
  neofs::test::Validation();
  neofs::test::ShardIsolation();
  neofs::test::Interleaved();
  neofs::test::DepthOne();
}
