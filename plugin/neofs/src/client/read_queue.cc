#include "client/read_queue.h"

#include "client/path.h"
#include "client/ranges.h"

namespace neofs::client {
ReadQueue::ReadQueue(const InodeClient& ops, const Options& options, const ClientStats& limits, uint16_t shards,
                     Resolve resolve)
    : ops_(ops),
      resolve_(std::move(resolve)),
      shards_(shards),
      limit_(options.max_reads_per_rpc),
      queue_(
          std::min<uint32_t>(limits.parallelism, options.async_read_workers ? options.async_read_workers : 2),
          options.async_read_depth, limits.work_bytes / 8, [this](auto it, auto end) { return Select(it, end); },
          [this](auto& jobs) { Run(jobs); }) {}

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
  job.weight = sizeof(Job) + 256 + bytes;  // List node, shared completion and allocator overhead.
  if (auto path = std::get_if<std::string_view>(&parent)) {
    if (!ValidPath(*path)) return Failure<Result>(KYTESTORE_INVALID_ARGUMENT);
    job.parent = std::string(*path);
    job.weight += path->size();
  } else {
    job.parent = std::get<DirectoryHandle>(parent);
  }
  if (shards_ > 1) job.key = SchedulingKey(job, parent);
  auto future = job.completion.emplace<std::promise<Result>>().get_future();
  if (!queue_.Push(std::move(job))) {
    ++rejected_;
    job.Finish(Error(KYTESTORE_BUSY));
    job.Publish();
  }
  return future;
}

std::future<ReadResult> ReadQueue::Point(DirectoryRef parent, std::string_view name, uint64_t offset, uint32_t length,
                                         bool whole) {
  if (!ValidName(name) || offset > INT64_MAX) return Failure(KYTESTORE_INVALID_ARGUMENT);
  if (length > kMaxRangeBytes) return Failure(KYTESTORE_REQUEST_TOO_LARGE);
  Job job(whole ? Kind::File : Kind::Range);
  job.point = {std::string(name), offset, length};
  return Submit<ReadResult>(std::move(job), parent, name.size());
}
std::future<ReadResult> ReadQueue::Handle(FileHandle handle, uint64_t offset, uint32_t length) {
  if (!handle.token || offset > INT64_MAX) return Failure(KYTESTORE_INVALID_ARGUMENT);
  if (length > kMaxRangeBytes) return Failure(KYTESTORE_REQUEST_TOO_LARGE);
  Job job(Kind::Handle);
  job.handle = handle;
  job.point = {{}, offset, length};
  return Submit<ReadResult>(std::move(job), DirectoryHandle{}, 0);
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
  if (first.Batch() || first.kind == Kind::Handle) return 1;
  size_t bytes = 0, count = 0;
  for (; it != end; ++it) {
    const auto& job = *it;
    if (first.key != job.key || count == limit_ || first.kind != job.kind || first.parent != job.parent) break;
    if ((bytes += job.point.length) > kRangeReplyBytes) break;
    ++count;
  }
  return count;
}

void ReadQueue::Run(Queue::Group& jobs) {
  // A rejected path or failed worker must settle every outstanding promise. Never let an
  // exception on a background thread escape into std::terminate or abandon another caller.
  try {
    Execute(jobs);
    return;
  } catch (const std::bad_alloc&) {
    for (auto& job : jobs) job.Finish({KYTESTORE_OUT_OF_MEMORY, {}});
  } catch (...) {
    for (auto& job : jobs) job.Finish({KYTESTORE_INTERNAL, {}});
  }
}
void ReadQueue::Execute(Queue::Group& jobs) {
  auto& first = jobs.front();
  auto& point = first.point;
  if (first.kind == Kind::Handle) {
    std::string bytes;
    auto s = ops_.PRead(first.handle, point.offset, point.length, bytes);
    return first.Finish(std::move(s), std::move(bytes));
  }
  Inode id;
  auto s = std::visit([&](const auto& parent) { return resolve_(parent, id); }, first.parent);
  if (!s.ok()) {
    for (auto& job : jobs) job.Finish(s);
    return;
  }
  if (!first.Batch() && jobs.size() == 1) {
    std::string bytes;
    s = first.kind == Kind::File ? ops_.ReadFile(id, point.name, bytes)
                                 : ops_.PRead(id, point.name, point.offset, point.length, bytes);
    return first.Finish(std::move(s), std::move(bytes));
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
  std::vector<BatchResult> rows;
  s = first.names.empty() ? ops_.MultiPRead(id, first.ranges, rows) : ops_.PRead(id, first.names, rows, first.order);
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
}  // namespace neofs::client
