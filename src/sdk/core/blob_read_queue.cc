#include "blob_handle.h"

namespace kytestore::blob {
void BlobHandleState::Describe(const Operation& op, Outputs& out) {
  // Zero-length and non-read operations act as barriers, including rejected writer operations
  // submitted on a read handle. Descriptors and returned byte counts are outputs too.
  if (!op.bytes || (!op.read && !op.ranges)) {
    out.Exclusive();
  } else if (op.ranges) {
    out.Add(op.ranges->data(), op.ranges->size_bytes());
    for (const auto& r : *op.ranges) out.Add(r.buffer, r.length);
  } else {
    out.Add(op.output, op.bytes);
    out.Add(op.read, sizeof(*op.read));
  }
  out.Sort();
}
// Called with the admission lock held. Never bypass a blocked head: a later request may
// overlap that head even if it has no dependency on the currently executing batches.
size_t BlobHandleState::TakeReads(Batch& batch, Outputs& outputs) {
  if (jobs_.empty()) return 0;
  Describe(jobs_.front().op, outputs);
  if (!reads_.Available(outputs)) return 0;
  batch[0] = std::move(jobs_.front());
  jobs_.pop_front();
  size_t count = 1, bytes = batch[0].op.bytes;
  while (count < batch.size() && !jobs_.empty() && Compatible(batch[0], jobs_.front(), bytes)) {
    Outputs next;
    Describe(jobs_.front().op, next);
    if (outputs.Conflicts(next) || !reads_.Available(next)) break;
    Describe(jobs_.front().op, outputs);
    bytes += jobs_.front().op.bytes;
    batch[count++] = std::move(jobs_.front());
    jobs_.pop_front();
  }
  return count;
}

void BlobHandleState::DrainReads(bool caller, bool started) {
  std::unique_lock lock(mutex_);
  for (;;) {
    Batch batch;
    Outputs outputs;
    const auto count = TakeReads(batch, outputs);
    if (!count) {
      // A conflicting reservation always has a live owner. Only the final owner can
      // observe an empty queue, finish the terminal operation and wake a blocking Close.
      if (--readers_) return;
      assert(jobs_.empty() && !reads_.Size());
      while (close_pending_) DeliverClose(lock, started);
      ReleaseOwner();
      return;
    }
    const auto sequence = reads_.Start(outputs);
    if (reads_.Size() > 1) runtime_->metrics.ParallelReadBatch();
    exclusive_ = outputs.ExclusiveAccess();
    Assist();
    lock.unlock();

    auto jobs = std::span(batch).first(count);
    auto deadline = jobs.front().deadline;
    for (const auto& job : jobs)
      if (job.deadline.ExpiresUs() < deadline.ExpiresUs()) deadline = job.deadline;
    const bool combined = started && count > 1 && !deadline.Expired() && RunReadBatch(jobs, deadline);
    for (auto& job : jobs) {
      if (!started)
        job.status = job.op.Fail(KYTESTORE_OUT_OF_MEMORY);
      else if (!combined)
        job.status = Execute(job.op, job.deadline, job.budget_us);
      if (job.op.read) {
        if (job.status.code)
          *job.op.read = 0;
        else if (combined)
          *job.op.read = job.op.bytes;
      }
    }

    // IO workers are joined. Reserve one callback turn for the whole batch. A callback
    // may enqueue work or close the handle, so never invoke it under the admission lock.
    lock.lock();
    const auto turn = reads_.Ready(sequence);
    if (!reads_.Turn(turn)) runtime_->metrics.ReadCallbackWait();
    drained_.wait(lock, [&] { return reads_.Turn(turn); });
    lock.unlock();
    for (auto& job : jobs) {
      // A ready result can outlive its original budget behind a prior callback.
      if (!job.status.code && job.deadline.Expired()) job.status = job.op.Fail(KYTESTORE_DEADLINE_EXCEEDED);
      Complete(job.done, job.status);
    }
    lock.lock();
    reads_.Release(outputs);
    exclusive_ = false;
    if (reads_.Size()) drained_.notify_all();
    for (auto& job : jobs) {
      reserved_ -= job.op.bytes;
      --pending_;
      job.charge.Reset();
    }
    if (caller && (readers_ > 1 || !jobs_.empty() || close_pending_)) {
      // A synchronous caller should not inherit an unbounded queue of other clients' reads.
      if (readers_ == 1) {
        try {
          if (Schedule()) continue;
        } catch (const std::bad_alloc&) {
          continue;
        }
      }
      --readers_;
      return;
    }
  }
}
}  // namespace kytestore::blob
