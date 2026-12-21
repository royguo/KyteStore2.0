#include "blob_sessions.h"

#include <algorithm>

#include "common/system_util.h"

namespace kytestore::blob {
using Op = BlobDirectory::Wire::Op;
BlobSessions::~BlobSessions() {
  std::unique_lock lock(mutex_);
  stopping_ = true;
  wake_.notify_all();
  // The last reference may be released on the same worker as our timer.
  wake_.wait(lock, [&] { return !running_ && !starting_; });
}
Status BlobSessions::Start(BlobId id, const std::shared_ptr<BlobWriterLease>& writer) {
#ifdef KYTE_BLOB_DATA_CLIENT
  {
    if (auto code = scheduler_.Ensure()) return {code, "SDK worker startup failed"};
    std::unique_lock lock(mutex_);
    if (!starting_ && !running_) {
      auto charge = stack_.Sibling();
      if (!charge.TryGrow(kKyteBlobJobStackBytes)) return {KYTESTORE_OUT_OF_MEMORY, "writer scheduler stack"};
      starting_ = true;
      auto code = kytestore_io_post(
          scheduler_.Pool(), kKyteBlobJobStackBytes,
          [](void* ptr, bool started) {
            auto& sessions = *static_cast<BlobSessions*>(ptr);
            std::unique_lock guard(sessions.mutex_);
            sessions.starting_ = false;
            sessions.running_ = started;
            sessions.wake_.notify_all();
            if (!started) return;
            guard.unlock();
            sessions.Run();
            guard.lock();
            sessions.running_ = false;
            sessions.wake_.notify_all();
          },
          this);
      if (code) {
        starting_ = false;
        return {code, "writer scheduler startup failed"};
      }
      stack_ = std::move(charge);
    }
    wake_.wait(lock, [&] { return !starting_; });
    if (!running_) return {KYTESTORE_OUT_OF_MEMORY, "writer scheduler coroutine"};
  }
#else
  return {KYTESTORE_UNSUPPORTED, "writer scheduler requires the data client"};
#endif
  const auto sent = SystemUtil::MonotonicMicros();
  auto s = directory_.Request(Op::Session, id, writer->lease, std::string("blob-sdk"));
  if (!s.ok()) return s;
  writer->id = id;
  writer->expires = sent + writer->lease.remaining_lease_us;
  writer->renew_at = sent + writer->lease.remaining_lease_us / 3;
  std::lock_guard lock(mutex_);
  writers_.emplace(id.low, writer);
  return {};
}
void BlobSessions::Attach(BlobWriterLease& lease, std::weak_ptr<BlobHandleState> owner) {
  std::lock_guard lock(mutex_);
  lease.handle = std::move(owner);
}
std::shared_ptr<BlobHandleState> BlobSessions::Find(BlobId id) {
  std::lock_guard lock(mutex_);
  const auto [first, last] = writers_.equal_range(id.low);
  for (auto it = last; it != first;) {
    auto w = (--it)->second.lock();
    // A stopped lease may still own an ambiguous resize. The most recently opened handle gets first refusal.
    if (w && w->id.high == id.high) {
      if (auto owner = w->handle.lock()) return owner;
    }
  }
  return {};
}
void BlobSessions::Maintain(BlobWriterLease& w) {
  if (w.closed.load()) return;
  const auto now = SystemUtil::MonotonicMicros();
  // The lease fields below belong exclusively to the scheduler after Start.
  if (now >= w.renew_at) {
    kyte::meta::SessionLease lease;
    auto s = directory_.Request(Op::Renew, w.id, lease, w.id, w.lease.session_id, w.lease.accepted_renew_sn + 1);
    if (s.ok()) {
      w.lease.accepted_renew_sn = lease.accepted_renew_sn;
      w.expires = now + lease.remaining_lease_us;
      w.renew_at = now + lease.remaining_lease_us / 3;
    } else if (s.code == KYTESTORE_NOT_FOUND) {
      w.expires = 0;
      w.closed = true;
      return;
    }
  }
  kyte::meta::WriterProgress progress;
  {
    std::unique_lock lock(w.mutex, std::try_to_lock);
    if (!lock || w.updating || !w.ready || w.closed || w.progress.outcome_unknown || w.progress.unpublished ||
        !w.progress.tail || !w.progress.tail->confirmed_length ||
        (w.reported_group == w.progress.tail->key.chunk_id && w.reported_end == w.progress.tail->confirmed_length))
      return;
    progress = w.progress;
  }
  uint64_t adopted = 0;
  auto s = directory_.Request(Op::Checkin, w.id, adopted, progress.position, *progress.tail);
  if (s.ok()) {
    w.reported_group = progress.tail->key.chunk_id;
    w.reported_end = progress.tail->confirmed_length;
  }
}
void BlobSessions::Run() {
  std::unique_lock lock(mutex_);
  while (!wake_.wait_for(lock, std::chrono::seconds(1), [&] { return stopping_.load(); })) {
    try {
      std::erase_if(writers_, [](const auto& w) { return w.second.expired(); });
      std::vector<std::weak_ptr<BlobWriterLease>> batch;
      batch.reserve(writers_.size());
      for (const auto& entry : writers_) batch.push_back(entry.second);
      lock.unlock();
      for (auto& entry : batch) {
        if (stopping_.load()) break;
        if (auto writer = entry.lock()) {
          try {
            BlobDeadline scope(BlobDeadline::Deadline(std::min<uint64_t>(directory_.TimeoutUs(), 1'000'000)));
            Maintain(*writer);
          } catch (const std::exception&) { /* Retry on the next tick. */
          }
        }
      }
      lock.lock();
    } catch (const std::bad_alloc&) {
      if (!lock.owns_lock()) lock.lock();
    }
  }
}
}  // namespace kytestore::blob
