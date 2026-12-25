#include "metadata_window.h"

#include <sys/eventfd.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>

#include "neofs/posix/file.h"

namespace neofs::mount {
MetadataWindow::MetadataWindow(kytestore::BlobSdkRuntime runtime, const sdk::ClientStats& stats)
    : runtime_(std::move(runtime)),
      // Metadata shares SDK admission with existing async data reads and
      // foreground publication. Leave half the slots for those operations.
      limit_(std::max<size_t>(1, std::min<size_t>(stats.max_calls / 2, stats.settings.async_read_depth))),
      wake_(eventfd(0, EFD_CLOEXEC)) {}

MetadataWindow::~MetadataWindow() {
  Drain();
  if (wake_ >= 0) close(wake_);
}

void MetadataWindow::Submit(std::unique_ptr<MetadataRequest> request) {
  while (queue_.size() >= limit_) Collect();
  auto* job = request.get();
  queue_.push_back(std::move(request));
  peak_ = std::max(peak_, queue_.size());
  ++submitted_;
  auto status = runtime_.Post([this, job](kytestore_status_t code) noexcept { Complete(job, code); });
  // Post rejection never invokes its callback. Retire the error in order too.
  if (!status.ok()) {
    ++rejected_;
    Complete(job, status.code);
  }
}

void MetadataWindow::Complete(MetadataRequest* request, kytestore_status_t status) noexcept {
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
  request->ready_ = true;
  while (eventfd_write(wake_, 1) < 0 && errno == EINTR) {
  }
}

void MetadataWindow::Collect() {
  // One read consumes all accumulated notifications. A completion racing
  // this read may leave an extra wakeup, so always check the FIFO itself.
  eventfd_t count;
  while (eventfd_read(wake_, &count) < 0 && errno == EINTR) {
  }
  while (Pending()) {
    {
      std::lock_guard lock(mutex_);
      if (!queue_.front()->ready_) break;
    }
    auto job = std::move(queue_.front());
    queue_.pop_front();
    try {
      job->Reply(job->result_);
    } catch (const std::bad_alloc&) {
      fuse_reply_err(job->req, ENOMEM);
    } catch (...) {
      fuse_reply_err(job->req, EIO);
    }
  }
}

void MetadataWindow::Wait(fuse_ino_t inode) {
  while (std::any_of(queue_.begin(), queue_.end(), [inode](const auto& job) { return job->inode == inode; })) Collect();
}

void MetadataWindow::Drain() {
  while (Pending()) Collect();
}
}  // namespace neofs::mount
