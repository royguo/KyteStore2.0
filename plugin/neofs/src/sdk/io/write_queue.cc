#include "sdk/io/write_queue.h"

#include <array>

#include "format/open.h"

namespace neofs::sdk::internal {
WriteQueue::WriteQueue(kytestore::BlobSdkRuntime runtime, const ClientStats& limits, Send send)
    : send_(std::move(send)),
      queue_(
          limits.settings.async_write_workers, limits.settings.async_write_depth, limits.work_bytes / 8, Select,
          [this](auto& jobs) { Run(jobs); }, 0, components::KeyOrder::Serial, QueueWorkers(std::move(runtime))) {}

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

// Only combine complete blocks under the same exclusive grant. A partial
// block requires a fresh boundary read after every earlier overwrite.
// Skip other keys just as BatchQueue does when extracting the group.
size_t WriteQueue::Select(Queue::Iterator first, Queue::Iterator end) {
  if (!(first->handle.token & kSingleWriterToken)) return 1;
  size_t count = 0, bytes = 0;
  for (auto it = first; it != end && count < kMaxBatch; ++it) {
    if (it->key != first->key) continue;
    if (it->handle.inode != first->handle.inode || it->handle.token != first->handle.token || it->data.empty() ||
        it->offset % kMaxFileBytes || it->data.size() % kMaxFileBytes || it->data.size() > kMaxRangeBytes - bytes)
      break;
    bytes += it->data.size();
    ++count;
  }
  return count;
}

void WriteQueue::Run(Queue::Group& jobs) {
  std::array<WriteRange, kMaxBatch> ranges;
  size_t count = 0;
  for (const auto& job : jobs) ranges[count++] = {job.offset, job.data};
  ++groups_;
  try {
    auto s = send_(jobs.front().handle, {ranges.data(), count});
    for (auto& job : jobs) job.result = s;
  } catch (...) {
    for (auto& job : jobs) job.result.code = KYTESTORE_OUTCOME_UNKNOWN;
  }
}
}  // namespace neofs::sdk::internal
