#include "metadata_window.h"

#include <sys/eventfd.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <utility>

#include "neofs/posix/file.h"

namespace neofs::mount {
MetadataWindow::MetadataWindow(kytestore::BlobSdkRuntime runtime, const sdk::ClientStats& stats, bool profile,
                               uint32_t trace_requests)
    : runtime_(std::move(runtime)),
      // Metadata shares SDK admission with existing async data reads and
      // foreground publication. Leave half the slots for those operations.
      limit_(std::max<size_t>(1, std::min<size_t>(stats.max_calls / 2, stats.settings.async_read_depth))),
      // At most half a window and at most 1/64 of work memory. A tiny
      // budget naturally falls back to synchronous admission.
      deferred_limit_(std::min<uint64_t>((limit_ + 1) / 2, stats.work_bytes / 64 / kDeferredBytes)),
      profile_(profile || trace_requests ? std::make_unique<DispatchProfile>(trace_requests) : nullptr),
      wake_(eventfd(0, EFD_CLOEXEC)) {}

MetadataWindow::~MetadataWindow() {
  Drain();
  if (wake_ >= 0) close(wake_);
}

void MetadataWindow::Submit(std::unique_ptr<MetadataRequest> request) {
  if (profile_) {
    request->timing_ = std::make_unique<DispatchProfile::Job>();
    if (profile_->trace) request->timing_->row = profile_->trace->Current();
  }
  // The dispatcher polls completions before the next receive at the
  // storage bound. Also enforce it for direct or multi-submit callbacks.
  while (Full()) Collect(DispatchProfile::kCapacity);
  if (active_ == limit_) {
    // Reaching limit_ already sealed the last directory observation.
    queue_.push_back(std::move(request));
    deferred_peak_ = std::max(deferred_peak_, ++deferred_);
    ++deferred_total_;
  } else {
    auto binding = request->Directory();
    if (binding && staged_ && request->inode == staged_->inode && binding == staged_->Directory()) {
      staged_->followers_.push_back(request->req);
      ++merged_;
    } else {
      Flush();
      auto* job = request.get();
      queue_.push_back(std::move(request));
      if (binding)
        staged_ = job;
      else
        Post(job);
    }
    peak_ = std::max(peak_, ++active_);
    if (active_ == limit_) Flush();
  }
  ++submitted_;
  retained_peak_ = std::max(retained_peak_, ++retained_);
}

void MetadataWindow::Refill() {
  // A completed job needs no SDK slot while awaiting a prior reply. Its
  // storage and order remain charged until publication. Refill only on the
  // dispatcher and outside mutex_ since the Runtime can reject inline.
  while (deferred_ && active_ < limit_) {
    auto* job = queue_[queue_.size() - deferred_].get();
    --deferred_;
    ++active_;
    Post(job);
  }
}

void MetadataWindow::Flush() {
  if (staged_) Post(std::exchange(staged_, nullptr));
}

void MetadataWindow::Post(MetadataRequest* job) {
  if (job->timing_) job->timing_->post = DispatchProfile::Now();
  auto status = runtime_.Post([this, job](kytestore_status_t code) noexcept { Complete(job, code); });
  // Post rejection never invokes its callback. Retire the error in order too.
  if (!status.ok()) {
    rejected_ += 1 + job->followers_.size();
    Complete(job, status.code);
  }
}

void MetadataWindow::Complete(MetadataRequest* request, kytestore_status_t status) noexcept {
  if (request->timing_) {
    request->timing_->start = DispatchProfile::Now();
    if (auto* row = request->timing_->row) row->worker = runtime_.CurrentWorker();
  }
  int error = EIO;
  try {
    error = status == KYTESTORE_OK ? request->Execute() : sdk::posix::Errno({status, {}});
  } catch (const std::bad_alloc&) {
    error = ENOMEM;
  } catch (...) {
    error = EIO;
  }
  // Notify under the lock. Once the dispatcher observes ready_ it can
  // destroy both the job and the last reference to this window.
  std::lock_guard lock(mutex_);
  request->result_ = error;
  if (request->timing_) request->timing_->ready = DispatchProfile::Now();
  request->ready_ = true;
  completed_ += 1 + request->followers_.size();
  if (notified_) return;
  while (eventfd_write(wake_, 1) < 0 && errno == EINTR) {
  }
  notified_ = true;
  ++wakeups_;
}

// Called under mutex_. The common FIFO case only checks the first bit.
// Bound work on the dispatcher independently of the configured queue size.
size_t MetadataWindow::NextReply() const {
  if (queue_.front()->ready_) return 0;
  constexpr size_t kLookahead = 8;
  const size_t end = std::min(queue_.size() - deferred_, kLookahead);
  for (size_t i = 1; i < end; ++i) {
    if (!queue_[i - 1]->inode) break;  // An unresolved name could be a hard link to any inode.
    const auto& job = queue_[i];
    if (!job->inode || !job->ready_ || !job->IndependentReply()) continue;
    if (std::none_of(queue_.begin(), queue_.begin() + i, [&](const auto& prior) { return prior->inode == job->inode; }))
      return i;
  }
  return queue_.size();
}

void MetadataWindow::Collect(DispatchProfile::Phase reason) {
  DispatchProfile::Scope collect(Profile(), DispatchProfile::kCollect);
  Flush();
  {
    DispatchProfile::Scope wait(Profile(), reason);
    eventfd_t count;
    while (eventfd_read(wake_, &count) < 0 && errno == EINTR) {
    }
  }
  // Clear before inspecting the queue. A completion between read and
  // rearming is already visible here. Later completions must signal again.
  {
    std::lock_guard lock(mutex_);
    notified_ = false;
  }
  while (Pending()) {
    size_t index;
    {
      std::lock_guard lock(mutex_);
      // Completions can race the previous reply. Account for them before
      // removing the corresponding jobs, even if this empties the window.
      active_ -= std::exchange(completed_, 0);
      index = NextReply();
    }
    // Posting never moves a queue entry. A new completion after selection
    // wakes the dispatcher even when no reply was eligible this time.
    if (deferred_) Refill();
    if (index == queue_.size()) break;
    auto job = std::move(queue_[index]);
    if (job->timing_) job->timing_->retire = DispatchProfile::Now();
    if (index == 0) {
      queue_.pop_front();
    } else {
      queue_.erase(queue_.begin() + index);
      ++bypassed_;
    }
    retained_ -= 1 + job->followers_.size();
    auto reply = [&](fuse_req_t target) {
      try {
        job->Reply(target, job->result_);
      } catch (const std::bad_alloc&) {
        fuse_reply_err(target, ENOMEM);
      } catch (...) {
        fuse_reply_err(target, EIO);
      }
    };
    DispatchProfile::Scope replies(Profile(), DispatchProfile::kReply);
    reply(job->req);
    for (auto target : job->followers_) reply(target);
    if (job->timing_)
      profile_->Record(job->Operation(), *job->timing_, job->IndependentReply(), 1 + job->followers_.size(),
                       DispatchProfile::Now());
  }
}

void MetadataWindow::Wait(fuse_ino_t inode) {
  Flush();
  while (std::any_of(queue_.begin(), queue_.end(), [inode](const auto& job) { return job->inode == inode; }))
    Collect(DispatchProfile::kInode);
}

void MetadataWindow::Drain() {
  while (Pending()) Collect(DispatchProfile::kDrain);
}
}  // namespace neofs::mount
