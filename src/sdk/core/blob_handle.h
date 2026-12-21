#pragma once
#include <array>
#include <cstring>
#include <deque>

#include "blob_completion.h"
#include "blob_io.h"
#include "common/log.h"
#include "kytestore/c/io_limits.h"
#include "scheduling/completion_window.h"
#include "sdk/runtime/blob_condition.h"

namespace kytestore::blob {

// The wrapper and an admitted close can release their references independently. A worker holds the
// state until the last callback returns, even when the application releases its C handle during the close.
struct BlobHandleSlot {
  std::shared_ptr<BlobHandleState> state;  // Access atomically once Open has returned the wrapper.
  std::shared_ptr<BlobHandleState> Load() const { return std::atomic_load(&state); }
  void Retire() { std::atomic_store(&state, decltype(state){}); }
};

// Writers serialize the complete operation. Read-only handles admit disjoint batches
// in parallel. Both share queue accounting and reserve Close outside the data limit.
class BlobHandleState : public std::enable_shared_from_this<BlobHandleState> {
 public:
  using Lease = memory::InstanceBudget::Lease;
  struct Operation {
    const char* input = nullptr;                       // Borrowed input bytes for an append.
    char* output = nullptr;                            // Borrowed output buffer for a read.
    kytestore_blob_append_result_t* append = nullptr;  // Append result supplied by the caller.
    size_t* read = nullptr;                            // Read byte count supplied by the caller.
    uint64_t offset = 0;                               // Absolute Blob offset for a read or resize.
    size_t bytes = 0;                                  // Requested byte count.
    enum class Resize { None, Tail, PublishForFront };
    Resize resize = Resize::None;       // Owner operation on the admitted absolute offset, serialized with Appends.
    uint64_t* published_end = nullptr;  // Caller output for the absolute published EOF.
    std::optional<std::span<kytestore_blob_read_range_t>>
        ranges{};  // MultiPRead descriptors borrowed until completion.
    kytestore_blob_status_t Fail(kytestore_status_t code) const {
      if (read) *read = 0;
      if (ranges) BlobIo::FailReadRanges(*ranges, code);
      return {code, 0};
    }
  };
  BlobHandleState(std::shared_ptr<BlobRuntime> runtime, BlobId id, bool writer, Lease charge,
                  scheduling::CompletionOrder order)
      : runtime_(std::move(runtime)),
        charge_(std::move(charge)),
        io_(runtime_, id, writer),
        reads_(writer ? 0 : runtime_->disks.ReadBatchLimit(), order) {}
  Status Open() {
    BlobDeadline scope(BlobDeadline::Deadline(runtime_->directory.TimeoutUs()));
    return io_.Open(weak_from_this());
  }
  kytestore_blob_status_t Submit(Operation op, kytestore_blob_completion_t callback, uint32_t timeout_ms = 0) {
    if (op.bytes > KYTESTORE_CHUNK_IO_LIMIT)
      LOG_EVERY_N_SECONDS(
          WARNING, 30,
          "blob_large_io operation=%s bytes=%zu CS limit=8MiB, requests may be split, atomicity is not guaranteed",
          op.append   ? "append"
          : op.ranges ? "multipread"
                      : "pread",
          op.bytes);
    const bool synchronous = !callback.done;
    const uint64_t budget = (op.published_end || op.resize != Operation::Resize::None)
                                ? runtime_->directory.TimeoutUs()
                                : uint64_t(timeout_ms  ? timeout_ms
                                           : op.append ? runtime_->write_timeout_ms
                                                       : runtime_->read_timeout_ms) *
                                      1000;
    const auto deadline =
        op.resize == Operation::Resize::None ? BlobDeadline::Deadline(budget) : BlobDeadline::Current().Capped(budget);
    return CompletionWait::Run(callback, [&](kytestore_blob_completion_t done) -> kytestore_blob_status_t {
      bool inline_run = false;
      {
        std::lock_guard lock(mutex_);
        if (closing_) return {KYTESTORE_CLOSED, 0};
        if ((synchronous && InCallback() && running_) || pending_ >= 256 || op.bytes > (128ULL << 20) - reserved_)
          return {KYTESTORE_BUSY, 0};
        Lease charge(runtime_->memory);
        if (!charge.TryGrow(sizeof(Job) + 256)) return {KYTESTORE_OUT_OF_MEMORY, 0};
        jobs_.push_back({op, done, deadline, std::move(charge), {}, !synchronous, budget});
        if (!running_) {
          inline_run = synchronous;
          if (!inline_run) {
            try {
              if (auto code = Schedule()) {
                jobs_.pop_back();
                return {code, 0};
              }
            } catch (...) {
              jobs_.pop_back();
              throw;
            }
          }
          running_ = true;
          if (inline_run && reads_.Limit()) ++readers_;
        } else if (CanAssist()) {
          if (synchronous && jobs_.size() == 1) {
            ++readers_;
            inline_run = true;
          } else {
            Assist();
          }
        }
        reserved_ += op.bytes;
        ++pending_;
      }
      if (inline_run) Drain(true);
      return {};
    });
  }
  // Reserve one terminal operation outside the data queue. Even a full FIFO can be closed. Admission and the
  // last ordinary submission share the same mutex, and a failed dispatch leaves the handle open for I/O.
  kytestore_blob_status_t Close(std::shared_ptr<BlobHandleSlot> slot, kytestore_blob_completion_t done) {
    BlobDeadline::Deadline deadline(runtime_->directory.TimeoutUs());
    std::unique_lock lock(mutex_);
    if (done.done) {
      if (close_pending_ || blocking_closes_) return {KYTESTORE_BUSY, 0};
      if (!running_) {
        if (auto code = Schedule()) return {code, 0};
        running_ = true;
      }
      closing_ = true;
      close_pending_ = PendingClose{std::move(slot), done, deadline};
      return {};
    }

    // A synchronous caller can time out while an earlier callback is still running. Never leave a stack
    // waiter in the queue after returning. The caller takes ownership only once the FIFO is idle.
    if (running_ && InCallback()) return {KYTESTORE_BUSY, 0};
    closing_ = true;
    ++blocking_closes_;
    if (!drained_.wait_for(lock, std::chrono::microseconds(deadline.Remaining()), [&] { return !running_; })) {
      --blocking_closes_;
      return {KYTESTORE_DEADLINE_EXCEEDED, 0};
    }
    running_ = true;
    lock.unlock();
    const auto status = FinishClose(*slot, deadline);
    lock.lock();
    --blocking_closes_;
    ReleaseOwner();
    return status;
  }

 private:
  struct PendingClose {
    std::shared_ptr<BlobHandleSlot> slot;  // Retained through publication, independent of the public wrapper.
    kytestore_blob_completion_t done;      // Caller context borrowed through the terminal callback.
    BlobDeadline::Deadline deadline;       // Includes time spent behind all earlier operations and callbacks.
  };
  kytestore_blob_status_t FinishClose(BlobHandleSlot& slot, BlobDeadline::Deadline deadline) noexcept {
    if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
    try {
      BlobDeadline scope(deadline);
      auto s = io_.Close();
      if (s.ok()) slot.Retire();
      return {s.code, s.cause_code};
    } catch (const std::bad_alloc&) {
      return {KYTESTORE_OUT_OF_MEMORY, 0};
    } catch (...) {
      return {KYTESTORE_INTERNAL, 0};
    }
  }
  // Called with mutex_ held after the last callback or a synchronous close.
  void ReleaseOwner() {
    running_ = false;
    drained_.notify_all();
  }
  struct Job {
    Operation op;                        // Requested operation and borrowed arguments.
    kytestore_blob_completion_t done{};  // Final completion and its caller context.
    BlobDeadline::Deadline deadline;     // Deadline fixed at admission.
    Lease charge;                        // Managed memory reserved until completion.
    kytestore_blob_status_t status{};    // Result delivered to the caller.
    bool async = false;                  // Request was submitted with a callback.
    uint64_t budget_us = 0;  // Original budget, used for compatible batching and the bounded receipt window.
  };
  static constexpr uint64_t kMaxReceiptUs = 500000;
  static constexpr size_t kBatchJobs = 16;
  using Batch = std::array<Job, kBatchJobs>;

  kytestore_blob_status_t Execute(const Operation& op, BlobDeadline::Deadline deadline, uint64_t budget) {
    if (deadline.Expired()) return op.Fail(KYTESTORE_DEADLINE_EXCEEDED);
    try {
      BlobDeadline scope(deadline, op.append ? deadline.ExpiresUs() + std::min(budget, kMaxReceiptUs) : 0);
      if (op.resize != Operation::Resize::None) {
        auto s = op.resize == Operation::Resize::Tail ? io_.Truncate(op.offset) : io_.PublishForFrontCut(op.offset);
        return {s.code, s.cause_code};
      }
      if (op.ranges) {
        auto s = io_.MultiRead(*op.ranges);
        return {s.code, s.cause_code};
      }
      if (op.published_end) {
        auto s = io_.SyncBlobMeta(*op.published_end);
        return {s.code, s.cause_code};
      }
      auto s =
          op.append ? io_.Append({op.input, op.bytes}, *op.append) : io_.Read(op.offset, op.output, op.bytes, *op.read);
      return {s.code, s.cause_code};
    } catch (const std::bad_alloc&) {
      return op.Fail(KYTESTORE_OUT_OF_MEMORY);
    } catch (...) {
      return op.Fail(KYTESTORE_INTERNAL);
    }
  }
  bool Compatible(const Job& first, const Job& next, size_t total) const {
    if (first.status.code || next.status.code || first.budget_us != next.budget_us || !first.async || !next.async ||
        first.op.ranges || next.op.ranges || !first.op.bytes || !next.op.bytes ||
        bool(first.op.append) != bool(next.op.append) || total >= KYTESTORE_APPEND_BATCH_TARGET ||
        next.op.bytes > KYTESTORE_APPEND_BATCH_TARGET - total)
      return false;
    if (first.op.append) return io_.CanBatchAppends(total, total + next.op.bytes);
    return io_.CoversRead(first.op.offset, first.op.bytes) && io_.CoversRead(next.op.offset, next.op.bytes);
  }
  bool RunReadBatch(std::span<Job> jobs, BlobDeadline::Deadline deadline) {
    std::array<kytestore_blob_read_range_t, kBatchJobs> descriptors;
    auto ranges = std::span(descriptors).first(jobs.size());
    for (size_t i = 0; i < jobs.size(); ++i) {
      const auto& op = jobs[i].op;
      ranges[i] = {op.offset, op.output, op.bytes, 0, {}};
    }
    // Separate PRead calls may reuse a destination. Execute those in FIFO order so that each callback sees
    // its own bytes. Disjoint outputs can borrow the same scatter planner as public MultiPRead.
    size_t bytes = 0;
    if (BlobReadPlanner::ValidateRanges(ranges.data(), ranges.size(), bytes).code) return false;
    try {
      BlobDeadline scope(deadline);
      if (!io_.MultiRead(ranges, /*speculative=*/true).ok()) return false;
    } catch (...) {
      // No completion has been published. Retry individually with the original error and timeout semantics.
      return false;
    }
    if (std::any_of(ranges.begin(), ranges.end(), [](const auto& r) { return r.bytes_read != r.length; })) return false;
    runtime_->metrics.Batched(false, jobs.size());
    for (auto& job : jobs) {
      if (job.deadline.Expired()) job.status = job.op.Fail(KYTESTORE_DEADLINE_EXCEEDED);
    }
    return true;
  }
  bool RunBatch(std::span<Job> jobs, size_t bytes) {
    auto& first = jobs.front();
    auto deadline = first.deadline;
    for (const auto& job : jobs)
      if (job.deadline.ExpiresUs() < deadline.ExpiresUs()) deadline = job.deadline;
    if (deadline.Expired()) return false;
    if (!first.op.append) return RunReadBatch(jobs, deadline);
    Lease scratch(runtime_->memory);
    if (!scratch.TryGrow(bytes + 64)) return false;
    std::unique_ptr<char[]> buffer;
    try {
      buffer.reset(new char[bytes]);
    } catch (const std::bad_alloc&) {
      return false;
    }
    size_t pos = 0;
    for (const auto& job : jobs) {
      std::memcpy(buffer.get() + pos, job.op.input, job.op.bytes);
      pos += job.op.bytes;
    }
    kytestore_blob_append_result_t range{};
    auto op = first.op;
    op.bytes = bytes;
    op.input = buffer.get();
    op.append = &range;
    // An unresolved append may have reached every unit. Each original caller receives its own status, and
    // no payload is replayed after a partial or unconfirmed write.
    const auto status = Execute(op, deadline, first.budget_us);
    runtime_->metrics.Batched(true, jobs.size());
    pos = 0;
    for (auto& job : jobs) {
      job.status = status;
      if (!status.code) *job.op.append = {range.offset + pos, job.op.bytes};
      pos += job.op.bytes;
    }
    return true;
  }
  kytestore_status_t Schedule() {
    const auto status = BlobExecutor::Requests().Post(
        runtime_, [self = shared_from_this()](bool started) { self->Drain(false, started); });
    if (!status && reads_.Limit()) ++readers_;
    return status;
  }
  // Additional readers are opportunistic. The current owner remains responsible for progress
  // when the SDK cannot reserve another coroutine stack or the shared executor rejects a post.
  bool CanAssist() const {
    return !jobs_.empty() && readers_ < reads_.Limit() && readers_ == reads_.Size() && !exclusive_;
  }
  void Assist() noexcept {
    if (!CanAssist()) return;
    try {
      Schedule();
    } catch (const std::bad_alloc&) {
      // The scheduled worker count changes only on successful dispatch.
    }
  }

  using Outputs = scheduling::OutputRanges<KYTESTORE_BLOB_MAX_READ_RANGES + 1>;
  static void Describe(const Operation& op, Outputs& out);
  size_t TakeReads(Batch& batch, Outputs& outputs);
  void DrainReads(bool caller, bool started);

  void DeliverClose(std::unique_lock<std::mutex>& lock, bool started) {
    auto close = *close_pending_;
    lock.unlock();
    auto status =
        started ? FinishClose(*close.slot, close.deadline) : kytestore_blob_status_t{KYTESTORE_OUT_OF_MEMORY, 0};
    lock.lock();
    close_pending_.reset();
    lock.unlock();
    Complete(close.done, status);
    lock.lock();
  }

  void Drain(bool caller = false, bool started = true) {
    if (reads_.Limit()) return DrainReads(caller, started);
    for (;;) {
      Batch batch;
      size_t count = 0, bytes = 0;
      // Cancelled requests are completed in FIFO order before a potentially slow MS lookup. New work on this
      // writer cannot observe a partially refreshed view. Other handles own their own drain and keep running.
      bool refresh = false;
      if (refresh_pending_) {
        std::lock_guard lock(mutex_);
        refresh = refresh_pending_ && (jobs_.empty() || jobs_.front().status.code != KYTESTORE_CANCELLED);
        if (refresh) refresh_pending_ = false;
      }
      if (refresh) io_.RefreshAfterWriteFailure();
      {
        std::unique_lock lock(mutex_);
        if (jobs_.empty()) {
          if (!close_pending_) {
            ReleaseOwner();
            return;
          }
          DeliverClose(lock, started);
          continue;
        }
        do {
          batch[count++] = std::move(jobs_.front());
          jobs_.pop_front();
          bytes += batch[count - 1].op.bytes;
        } while (count < batch.size() && !jobs_.empty() && Compatible(batch[0], jobs_.front(), bytes));
      }
      const bool combined = started && count > 1 && RunBatch(std::span(batch).first(count), bytes);
      kytestore_status_t failure = KYTESTORE_OK;
      for (auto& job : std::span(batch).first(count)) {
        // A cancelled constituent has never lent its payload to a transport.
        if (!combined && !job.status.code) {
          if (failure && job.op.append)
            job.status = {KYTESTORE_CANCELLED, failure};
          else if (!started)
            job.status = job.op.Fail(KYTESTORE_OUT_OF_MEMORY);
          else
            job.status = Execute(job.op, job.deadline, job.budget_us);
        }
        if (combined && job.op.read && !job.status.code) *job.op.read = job.op.bytes;
        if (job.op.append && job.status.code && job.status.code != KYTESTORE_CANCELLED && !failure) {
          failure = job.status.code;
          {
            std::lock_guard lock(mutex_);
            for (auto& next : jobs_)
              if (next.op.append && !next.status.code) next.status = {KYTESTORE_CANCELLED, failure};
            refresh_pending_ = job.async;
          }
          if (!job.async) io_.RefreshAfterWriteFailure();
        }
        Complete(job.done, job.status);
        std::lock_guard lock(mutex_);
        reserved_ -= job.op.bytes;
        --pending_;
        job.charge.Reset();
      }
      if (caller) {
        std::lock_guard lock(mutex_);
        if (!jobs_.empty() || close_pending_) {
          try {
            if (!Schedule()) return;
          } catch (const std::exception&) { /* Keep FIFO ownership if dispatch cannot allocate. */
          }
        }
      }
    }
  }
  static void Complete(kytestore_blob_completion_t done, kytestore_blob_status_t status) {
    const bool outer = InCallback();
    InCallback() = true;
    done.done(done.context, status);
    InCallback() = outer;
  }
  static bool& InCallback() {
#ifdef KYTE_BLOB_DATA_CLIENT
    if (auto* task = kytestore_io_current()) return task->in_callback;
#endif
    static thread_local bool active = false;
    return active;
  }
  std::shared_ptr<BlobRuntime> runtime_;
  Lease charge_;
  BlobIo io_;
  std::mutex mutex_;
  BlobCondition drained_;
  std::deque<Job> jobs_;
  scheduling::CompletionWindow<Outputs, BlobConnections::kMaxReadBatches>
      reads_;               // Zero capacity selects the writer FIFO.
  size_t readers_ = 0;      // Scheduled and active read workers, including workers delivering callbacks.
  bool exclusive_ = false;  // The only active batch is a control barrier.
  std::optional<PendingClose> close_pending_;  // Terminal callback owned by the current FIFO drain.
  size_t blocking_closes_ = 0;                 // Synchronous callers waiting for the FIFO or executing the MS decision.
  size_t pending_ = 0, reserved_ = 0;
  bool running_ = false, closing_ = false, refresh_pending_ = false;
};
}  // namespace kytestore::blob
