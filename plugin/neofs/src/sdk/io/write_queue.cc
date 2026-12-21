#include "sdk/io/write_queue.h"

#include <array>

#include "format/open.h"
#include "sdk/io/blob_io.h"

namespace neofs::sdk::internal {
WriteQueue::WriteQueue(kytestore::BlobSdkRuntime runtime, const ClientStats& limits, Send send, Burst burst)
    : burst_(std::move(burst)),
      send_(std::move(send)),
      queue_(
          limits.settings.async_write_workers, limits.settings.async_write_depth, limits.work_bytes / 8,
          [this](auto it, auto end) { return Select(it, end); }, [this](auto& jobs) { Run(jobs); }, 0,
          components::KeyOrder::Serial, QueueWorkers(std::move(runtime))) {}

void WriteQueue::Statistics(ClientStats& out) const {
  out.async_writes = accepted_;
  out.write_groups = groups_;
  out.write_rejected = rejected_;
}

std::future<Status> WriteQueue::Failure(Status status) {
  std::promise<Status> promise;
  promise.set_value(std::move(status));
  return promise.get_future();
}

std::future<Status> WriteQueue::Submit(OpenToken file, uint64_t offset, std::string_view bytes,
                                       std::shared_ptr<PendingWrites> pending, std::shared_ptr<void> renewal) {
  if (bytes.size() > kMaxRangeBytes) return Failure(Error(KYTESTORE_REQUEST_TOO_LARGE));
  if (offset > INT64_MAX - bytes.size()) return Failure(Error(KYTESTORE_INVALID_ARGUMENT));
  Job job{static_cast<uint16_t>(file.inode),
          bytes.size() + sizeof(Job) + 128,
          file,
          offset,
          std::string(bytes),
          pending,
          std::move(renewal),
          {},
          {}};
  auto future = job.completion.get_future();
  pending->Begin();
  try {
    if (queue_.Push(std::move(job))) {
      ++accepted_;
      return future;
    }
  } catch (...) {
    pending->Finish(KYTESTORE_OK);
    throw;
  }
  // A refused submission never entered the shard FIFO, so the next
  // barrier must not report it as an ambiguous storage operation.
  ++rejected_;
  pending->Finish(KYTESTORE_OK);
  job.completion.set_value(Error(KYTESTORE_BUSY));
  return future;
}

void WriteQueue::Job::Publish() {
  pending->Finish(result.code);
  completion.set_value(std::move(result));
}

// Never wait to fill a window or step over a partial edit in this shard.
// Keep each user write in one slice. A refused fast path can therefore
// execute the exact original sequence of per-handle operations.
size_t WriteQueue::Select(Queue::Iterator first, Queue::Iterator end) const {
  size_t count = 0, bytes = 0, slices = 1;
  for (auto it = first; it != end && count < kMaxBatch * (burst_ ? kAppendWindow : 1); ++it) {
    if (it->key != first->key) continue;
    if (!(it->handle.token & kSingleWriterToken) || it->data.empty() || it->offset % kMaxFileBytes ||
        it->data.size() % kMaxFileBytes)
      break;
    if (!burst_ && (it->handle.inode != first->handle.inode || it->handle.token != first->handle.token)) break;
    if (it->data.size() > kMaxRangeBytes - bytes) {
      if (!burst_ || ++slices > kAppendWindow) break;
      bytes = 0;
    }
    bytes += it->data.size();
    ++count;
  }
  return count;
}

void WriteQueue::Run(Queue::Group& jobs) {
  auto first = jobs.begin();
  try {
    if (burst_ && jobs.size() > 1) {
      std::vector<Request> rows;
      rows.reserve(jobs.size());
      for (const auto& job : jobs) {
        auto& r = rows.emplace_back(Request{Op::PWrite, job.handle.inode, "_", job.offset});
        r.direct = true;
        r.token = job.handle.token;
        r.frame = job.data;
      }
      if (auto result = burst_(rows)) {
        ++groups_;
        for (auto& job : jobs) job.result = *result;
        return;
      }
    }
    std::array<WriteRange, kMaxBatch> ranges;
    while (first != jobs.end()) {
      auto last = first;
      size_t count = 0, bytes = 0;
      while (last != jobs.end() && count < ranges.size() && last->handle.token == first->handle.token &&
             last->handle.inode == first->handle.inode && last->data.size() <= kMaxRangeBytes - bytes) {
        ranges[count++] = {last->offset, last->data};
        bytes += last->data.size();
        ++last;
      }
      ++groups_;
      auto s = send_(first->handle, {ranges.data(), count});
      for (; first != last; ++first) first->result = s;
    }
  } catch (...) {
    for (; first != jobs.end(); ++first) first->result.code = KYTESTORE_OUTCOME_UNKNOWN;
  }
}
}  // namespace neofs::sdk::internal
