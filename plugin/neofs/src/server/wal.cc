#include "server/service.h"

namespace neofs {
void Service::StagePublication(Job& job, Publication& group) {
  ++group.count;
  directory_->Attach(job.request);
  job.code = directory_->Apply(job.request, job.reply, &group.published).code;
  if (!job.code)
    ++group.mutations;
  else if (job.code == KYTESTORE_CORRUPTION || job.code == KYTESTORE_CRC_FAILED || job.code == KYTESTORE_INTERNAL)
    group.failure = job.code;
}

Status Service::CommitPublications(size_t count, uint32_t mutations) {
  FileSystem::Frame frame;
  auto s = directory_->PreparePublication(frame, mutations);
  if (!s.ok() || !frame.Bytes()) return s;
  if (counters_) counters_->wal_groups.fetch_add(1, std::memory_order_relaxed);

  // One writer per active shard. The existing FIFO retains the jobs, so
  // there is no second unbounded queue or coroutine parked on an idle shard.
  bool started = false, done = false;
  Status result;
  auto write = [&] {
    return Healthy() ? directory_->WritePublication(std::move(frame)) : Error(KYTESTORE_UNAVAILABLE);
  };
  if (frame.RequiresCheckpoint()) {
    result = write();
  } else {
    // Join the writer on every exit, including a failed speculative read.
    // No borrow of this stack or the old directory survives recovery.
    auto posted = helpers_.Runtime()->Post([&](auto code) noexcept {
      {
        // Post queues a coroutine on the same worker. Let it enter storage
        // first, even when the FIFO already has a full following group.
        std::lock_guard lock(mutex_);
        started = true;
        wal_wake_.notify_all();
      }
      try {
        result = code ? Error(code) : write();
      } catch (...) {
        result = Error(KYTESTORE_INTERNAL);
      }
      std::lock_guard lock(mutex_);
      done = true;
      wal_wake_.notify_all();
    });
    if (!posted.ok()) {
      // Submission was rejected before the callback could own the frame.
      result = write();
    } else {
      using Clock = std::chrono::steady_clock;
      std::unique_lock lock(mutex_);
      wal_wake_.wait(lock, [&] { return started; });
      while (!done && !ahead_.failure && ahead_.count < GroupPolicy::kMaxJobs) {
        // Wait only for outstanding IO. A new arrival can make progress
        // before it completes. Never add a timer to fill a group.
        awaiting_jobs_ = true;
        wal_wake_.wait(lock, [&] { return done || queue_.size() > count + ahead_.count; });
        awaiting_jobs_ = false;
        if (done || !Healthy()) break;
        auto* job = queue_[count + ahead_.count];
        if (job->revoked || job->request.op != Op::PublishData || job->request.limit != kDeferred ||
            policy_.PublicationPrefix(queue_, count) <= ahead_.count)
          break;
        ++claimed_;  // Withdraw must retain the borrowed descriptor until the leader rejoins.
        lock.unlock();
        const auto start = counters_ ? Clock::now() : Clock::time_point{};
        try {
          StagePublication(*job, ahead_);
        } catch (...) {
          ahead_.failure = KYTESTORE_INTERNAL;
        }
        if (counters_) {
          ahead_.apply_us += std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count();
          if (ahead_.count == 1) counters_->overlap_groups.fetch_add(1, std::memory_order_relaxed);
          counters_->overlap_jobs.fetch_add(1, std::memory_order_relaxed);
        }
        lock.lock();
      }
      wal_wake_.wait(lock, [&] { return done; });
    }
  }
  if (result.ok() && !Healthy()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  if (result.ok()) directory_->CompletePublication(mutations);
  return result;
}
}  // namespace neofs
