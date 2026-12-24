#include "sdk/io/read_queue.h"

#include <cstdio>

#include "components/batch_index.h"
#include "sdk/io/ranges.h"
#include "sdk/io/read_window.h"
#include "sdk/path/path.h"

namespace neofs::sdk::internal {
ReadQueue::ReadQueue(kytestore::BlobSdkRuntime runtime, const InodeClient& ops, const ClientStats& limits,
                     uint16_t shards, Resolve resolve)
    : runtime_(std::move(runtime)),
      ops_(ops),
      resolve_(std::move(resolve)),
      shards_(shards),
      small_batch_(SmallHandleBatch(limits.settings)),
      limit_(limits.settings.max_reads_per_rpc),
      queue_(
          limits.settings.async_read_workers, limits.settings.async_read_depth, limits.work_bytes / 8,
          [this](auto it, auto end) { return Select(it, end); }, [this](auto& jobs) { Run(jobs); },
          InFlight(limits, shards), components::KeyOrder::Parallel, QueueWorkers(runtime_)) {}

void ReadQueue::Statistics(ClientStats& out) const {
  out.grouped_reads = grouped_.load();
  out.read_groups = groups_.load();
  out.queue_rejected = rejected_.load();
}

void ReadQueue::Job::Finish(Status result, std::string bytes, std::vector<BatchResult> results) {
  status = std::move(result);
  data = std::move(bytes);
  rows = std::move(results);
}
void ReadQueue::Job::Publish() {
  if (auto* one = std::get_if<std::promise<ReadResult>>(&completion))
    one->set_value({std::move(status), std::move(data)});
  else if (auto* many = std::get_if<std::promise<ReadBatchResult>>(&completion))
    many->set_value({std::move(status), std::move(rows)});
  else if (auto* done = std::get_if<Client::ReadCallback>(&completion)) {
    // The queue released admission before publication. A throwing consumer
    // must not strand the rest of the completed batch.
    try {
      (*done)({std::move(status), std::move(data)});
    } catch (...) {
      std::fputs("NeoFS read callback threw an exception\n", stderr);
    }
  } else {
    auto* caller = std::get<Waiter*>(completion);
    std::lock_guard lock(caller->mutex);
    caller->row.emplace(ReadResult{std::move(status), std::move(data)});
    std::visit([](auto& wake) { wake.notify_all(); }, caller->wake);
  }
}

// Routing hints are purely local. An unresolved path or an explicit mixed batch can
// touch multiple owners and shares a separate scheduling key. Do not walk a path here.
uint32_t ReadQueue::SchedulingKey(const Job& job, DirectoryRef parent) const {
  if (job.kind == Kind::Handle) return static_cast<uint16_t>(job.handle.inode);
  Inode id = kRoot;
  if (auto path = std::get_if<std::string_view>(&parent)) {
    if (*path != "/") return shards_;
  } else if (!resolve_(parent, id).ok()) {
    return shards_;
  }
  if (!job.Batch()) return Route(id, job.point.name, shards_);
  const auto size = job.kind == Kind::Files ? job.names.size() : job.ranges.size();
  auto owner = [&](size_t i) {
    return Route(id, job.kind == Kind::Files ? job.names[i] : job.ranges[i].name, shards_);
  };
  auto first = owner(0);
  for (size_t i = 1; i < size; ++i)
    if (owner(i) != first) return shards_;
  return first;
}

template <typename Result>
std::future<Result> ReadQueue::Submit(Job&& job, DirectoryRef parent, uint64_t bytes) {
  auto future = job.completion.emplace<std::promise<Result>>().get_future();
  Enqueue(std::move(job), parent, bytes);
  return future;
}

void ReadQueue::Enqueue(Job&& job, DirectoryRef parent, uint64_t bytes) {
  job.weight = sizeof(Job) + 256 + bytes;  // List node, shared completion and allocator overhead.
  if (auto path = std::get_if<std::string_view>(&parent)) {
    if (!ValidPath(*path)) {
      job.Finish(Error(KYTESTORE_INVALID_ARGUMENT));
      return job.Publish();
    }
    job.parent = std::string(*path);
    job.weight += path->size();
  } else {
    job.parent = std::get<DirectoryHandle>(parent);
  }
  // Even on one shard, label synchronous handle reads so that the last
  // worker stays free for unrelated work. Pending callers then share
  // the next range RPC instead of splitting the same burst across workers.
  if (shards_ > 1 || (job.kind == Kind::Handle && std::holds_alternative<Waiter*>(job.completion)))
    job.key = SchedulingKey(job, parent);
  if (!queue_.Push(std::move(job))) {
    ++rejected_;
    job.Finish(Error(KYTESTORE_BUSY));
    job.Publish();
  }
}

ReadResult ReadQueue::WaitPoint(DirectoryRef parent, std::string_view name, uint64_t offset, uint32_t length,
                                bool whole) {
  if (!ValidName(name) || offset > INT64_MAX) return {Error(KYTESTORE_INVALID_ARGUMENT), {}};
  if (length > kMaxRangeBytes) return {Error(KYTESTORE_REQUEST_TOO_LARGE), {}};
  Job job(whole ? Kind::File : Kind::Range);
  job.point = {std::string(name), offset, length};
  return Wait(std::move(job), parent, name.size());
}

ReadResult ReadQueue::WaitHandle(OpenToken handle, uint64_t offset, uint32_t length) {
  if (!ValidHandle(handle, shards_) || offset > INT64_MAX) return {Error(KYTESTORE_INVALID_ARGUMENT), {}};
  if (length > kMaxRangeBytes) return {Error(KYTESTORE_REQUEST_TOO_LARGE), {}};
  Job job(Kind::Handle);
  job.handle = handle;
  job.point = {{}, offset, length};
  return Wait(std::move(job), DirectoryHandle{}, 0);
}

ReadResult ReadQueue::Wait(Job&& job, DirectoryRef parent, uint64_t bytes) {
  Waiter caller;
  if (runtime_.CurrentWorker() != kytestore::BlobSdkRuntime::kAnyWorker)
    caller.wake.emplace<kytestore::BlobSdkCondition>();
  job.completion = &caller;
  Enqueue(std::move(job), parent, bytes);
  std::unique_lock lock(caller.mutex);
  std::visit([&](auto& wake) { wake.wait(lock, [&] { return caller.row.has_value(); }); }, caller.wake);
  return std::move(*caller.row);
}

std::future<ReadResult> ReadQueue::Point(DirectoryRef parent, std::string_view name, uint64_t offset, uint32_t length,
                                         bool whole) {
  if (!ValidName(name) || offset > INT64_MAX) return Failure(KYTESTORE_INVALID_ARGUMENT);
  if (length > kMaxRangeBytes) return Failure(KYTESTORE_REQUEST_TOO_LARGE);
  Job job(whole ? Kind::File : Kind::Range);
  job.point = {std::string(name), offset, length};
  return Submit<ReadResult>(std::move(job), parent, name.size());
}
std::future<ReadResult> ReadQueue::Handle(OpenToken handle, uint64_t offset, uint32_t length) {
  if (!ValidHandle(handle, shards_) || offset > INT64_MAX) return Failure(KYTESTORE_INVALID_ARGUMENT);
  if (length > kMaxRangeBytes) return Failure(KYTESTORE_REQUEST_TOO_LARGE);
  Job job(Kind::Handle);
  job.handle = handle;
  job.point = {{}, offset, length};
  return Submit<ReadResult>(std::move(job), DirectoryHandle{}, 0);
}
void ReadQueue::Handle(OpenToken handle, uint64_t offset, uint32_t length, Client::ReadCallback done) {
  Job job(Kind::Handle);
  job.handle = handle;
  job.point = {{}, offset, length};
  job.completion = std::move(done);
  Enqueue(std::move(job), DirectoryHandle{}, 0);
}
std::future<ReadBatchResult> ReadQueue::Files(DirectoryRef parent, const std::vector<std::string>& names,
                                              ReadOrder order) {
  if (names.empty() || names.size() > kMaxReadBatch ||
      (order != ReadOrder::kInput && order != ReadOrder::kDirectoryHash))
    return Failure<ReadBatchResult>(KYTESTORE_INVALID_ARGUMENT);
  for (const auto& name : names)
    if (!ValidName(name)) return Failure<ReadBatchResult>(KYTESTORE_INVALID_ARGUMENT);
  Job job(Kind::Files);
  job.names = names;
  job.order = order;
  return Submit<ReadBatchResult>(std::move(job), parent, names.size() * (sizeof(std::string) + kNameLimit + 1));
}
std::future<ReadBatchResult> ReadQueue::Ranges(DirectoryRef parent, const std::vector<RangeInput>& ranges) {
  size_t bytes;
  auto s = RangeBudget(ranges, bytes);
  if (!s.ok()) return Failure<ReadBatchResult>(s.code);
  Job job(Kind::Ranges);
  job.ranges = ranges;
  return Submit<ReadBatchResult>(std::move(job), parent, ranges.size() * (sizeof(RangeInput) + kNameLimit + 1));
}

size_t ReadQueue::Select(Queue::Iterator it, Queue::Iterator end) const {
  const auto& first = *it;
  if (first.Batch() || first.single_only || limit_ == 1) return 1;
  size_t bytes = 0, count = 0;
  // Interleaved owners should not turn a random read burst into one RPC
  // per file. Bound the scan under the queue lock and preserve per-key FIFO.
  const bool small = first.kind == Kind::Handle && first.point.length <= kMaxFileBytes &&
                     !std::holds_alternative<Waiter*>(first.completion);
  const auto take = small ? small_batch_ : limit_;
  size_t scan = 4 * take;
  for (; it != end && count < take && scan; ++it, --scan) {
    const auto& job = *it;
    if (first.key != job.key) continue;
    if (job.single_only || first.kind != job.kind || first.parent != job.parent) break;
    if ((bytes += job.point.length) > kRangeReplyBytes) break;
    ++count;
  }
  return count;
}

void ReadQueue::Run(Queue::Group& jobs) {
  // A rejected path or failed worker must settle every outstanding promise. Never let an
  // exception in a read coroutine escape into std::terminate or abandon another caller.
  try {
    Execute(jobs);
    return;
  } catch (const std::bad_alloc&) {
    for (auto& job : jobs) job.Finish({KYTESTORE_OUT_OF_MEMORY, {}});
  } catch (...) {
    for (auto& job : jobs) job.Finish({KYTESTORE_INTERNAL, {}});
  }
}
void ReadQueue::Launch(Queue::Group& jobs, Request request, uint16_t shard, uint64_t bytes) {
  auto& rpc = jobs.front().rpc;
  rpc = std::make_unique<ReadRpc>();
  rpc->request = std::move(request);
  rpc->shard = shard;
  // Yield the worker only when an owner lookup was submitted. A hit
  // can start the Blob gather directly on the current coroutine.
  uint64_t owner = 0;
  rpc->status = ops_.PrepareRead(*rpc, bytes, owner);
  if (!rpc->status.ok() || rpc->ticket.hit) return Complete(jobs);
  queue_.Suspend(jobs, [&](auto notify) {
    rpc->ready = std::move(notify);
    auto s = ops_.StartRead(*rpc, owner);
    if (!s.ok()) rpc->Done(std::move(s), {});
    // Success may have already resumed and destroyed the group.
  });
}

void ReadQueue::LaunchHandles(Queue::Group& jobs) {
  auto& first = jobs.front();
  auto shard = static_cast<uint16_t>(first.handle.inode);
  if (jobs.size() == 1) {
    Request req{Op::PRead, first.handle.inode, "_", first.point.offset, {}, first.point.length};
    req.direct = true;
    req.token = first.handle.token;
    return Launch(jobs, std::move(req), shard, 0);
  }
  // No directory walk. Never deduplicate by inode, since two handles can
  // have different deadlines, even for identical byte ranges.
  Request req{Op::ReadRanges};
  req.direct = req.handle_ranges = true;
  req.batch.reserve(jobs.size());
  uint64_t bytes = 0;
  for (const auto& job : jobs) {
    req.batch.emplace_back(EncodeHandle(job.handle), RangeSpec(job.point.offset, job.point.length));
    bytes += job.point.length;
  }
  Launch(jobs, std::move(req), shard, bytes + 1024 * jobs.size());
}

bool ReadQueue::LaunchBatch(Queue::Group& jobs, Inode parent) {
  auto& first = jobs.front();
  const bool positioned = first.names.empty();
  size_t count = positioned ? first.ranges.size() : first.names.size();
  if (count > limit_) return false;
  auto name = [&](size_t i) -> std::string_view { return positioned ? first.ranges[i].name : first.names[i]; };
  auto owner = Route(parent, name(0), shards_);
  components::BatchIndex unique(count);
  uint64_t bytes = 0;
  // Only bypass the full planner for a single unique slice. A repeated name
  // needs exact range deduplication and an independent copy for each caller.
  for (size_t i = 0; i < count; ++i) {
    bytes += positioned ? first.ranges[i].length : kMaxFileBytes;
    auto key = name(i);
    if (bytes > kRangeReplyBytes || (shards_ > 1 && Route(parent, key, shards_) != owner)) return false;
    if (unique.First(std::hash<std::string_view>{}(key), [&](size_t j) { return key == name(j); }) != i) return false;
  }
  Request req{positioned ? Op::ReadRanges : Op::Read, parent};
  req.batch.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    if (positioned) {
      auto& range = first.ranges[i];
      req.batch.emplace_back(std::move(range.name), RangeSpec(range.offset, range.length));
    } else
      req.batch.emplace_back(std::move(first.names[i]));
  }
  Launch(jobs, std::move(req), owner, bytes + 1024 * count);
  return true;
}

void ReadQueue::Complete(Queue::Group& jobs) {
  auto& first = jobs.front();
  auto rpc = std::move(first.rpc);
  Reply reply;
  auto s = ops_.FinishRead(*rpc, reply, first.ranges);
  if (rpc->single_only) {
    // An old owner was selected before dispatch, possibly during a retry.
    // Return the group reservation before resubmitting independent calls.
    rpc.reset();
    for (auto& job : jobs) job.single_only = true;
    return queue_.Requeue(jobs);
  }
  if (rpc->request.handle_ranges) {
    ++groups_;
    grouped_ += jobs.size();
  }
  if (rpc->request.batch.empty()) return first.Finish(std::move(s), std::move(reply.data));
  return Distribute(jobs, std::move(s), std::move(reply.results));
}

void ReadQueue::Execute(Queue::Group& jobs) {
  auto& first = jobs.front();
  auto& point = first.point;
  if (first.rpc) return Complete(jobs);
  if (first.kind == Kind::Handle) return LaunchHandles(jobs);
  Inode id;
  auto s = std::visit([&](const auto& parent) { return resolve_(parent, id); }, first.parent);
  if (!s.ok()) {
    for (auto& job : jobs) job.Finish(s);
    return;
  }
  // A blocking point caller already owns a result slot. Its lane can park
  // directly on the peer completion. Other groups may suspend and return
  // the lane to the queue. Multi-slice plans still run through ReadWindow.
  const bool waiting = std::holds_alternative<Waiter*>(first.completion);
  if (!first.Batch() && jobs.size() == 1) {
    if (waiting) {
      std::string out;
      auto status = first.kind == Kind::File ? ops_.ReadFile(id, point.name, out)
                                             : ops_.PRead(id, point.name, point.offset, point.length, out);
      return first.Finish(std::move(status), std::move(out));
    }
    auto owner = Route(id, point.name, shards_);
    Request req{first.kind == Kind::File ? Op::Read : Op::PRead, id, std::move(point.name), point.offset, {},
                first.kind == Kind::File ? 0u : point.length};
    return Launch(jobs, std::move(req), owner, 0);
  }
  // The existing planner routes by shard and deduplicates only equivalent requests.
  // Already-dispatched requests are never joined, even if their names match.
  if (!first.Batch()) {
    ++groups_;
    grouped_ += jobs.size();
    if (first.kind == Kind::File) {
      first.names.reserve(jobs.size());
      for (auto& job : jobs) first.names.emplace_back(std::move(job.point.name));
    } else {
      first.ranges.reserve(jobs.size());
      for (auto& job : jobs) first.ranges.emplace_back(std::move(job.point));
    }
  }
  if (!waiting && LaunchBatch(jobs, id)) return;
  std::vector<BatchResult> rows;
  s = first.names.empty() ? ops_.MultiPRead(id, first.ranges, rows) : ops_.PRead(id, first.names, rows, first.order);
  Distribute(jobs, std::move(s), std::move(rows));
}
void ReadQueue::Distribute(Queue::Group& jobs, Status s, std::vector<BatchResult> rows) {
  auto& first = jobs.front();
  if (first.Batch()) return first.Finish(std::move(s), {}, std::move(rows));
  // A failed shard can coexist with successful neighbors. Only a pre-dispatch failure
  // lacks a result vector and should affect every participant.
  if (rows.size() != jobs.size()) {
    if (s.ok()) s = Error(KYTESTORE_PROTOCOL_ERROR);
    for (auto& job : jobs) job.Finish(s);
    return;
  }
  size_t i = 0;
  for (auto& job : jobs) {
    auto& row = rows[i++];
    job.Finish(std::move(row.status), std::move(row.data));
  }
}
}  // namespace neofs::sdk::internal
