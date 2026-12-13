#include "metaserver/placement_directory.h"

#include <algorithm>
#include <chrono>
#include <new>

#include "common/system_util.h"

namespace kyte::meta {
using kytestore::SystemUtil;

Status PlacementDirectory::Fetch(uint64_t deadline, std::shared_ptr<const PlacementPolicy>& view,
                                 uint64_t& valid_until) {
  const auto as_of = SystemUtil::MonotonicMicros();
  coordinator::DiskPage page;
  page.view = coordinator::DiskPage::View::WithOffline;
  page.limit = coordinator::DiskPage::kMaxEntries;
  std::vector<coordinator::LiveDisk> disks;
  for (;;) {
    const auto start = SystemUtil::MonotonicMicros();
    if (deadline <= start) return {KYTESTORE_DEADLINE_EXCEEDED, "disk directory refresh timed out"};
    std::vector<coordinator::LiveDisk> batch;
    auto result = coordinators_.ListDisks(page, batch, deadline - start);
    if (!result.ok()) {
      if (result.code == coordinator::Code::kClusterMismatch)
        return {KYTESTORE_UNAVAILABLE, "Coordinator cluster mismatch during placement discovery"};
      return {static_cast<kytestore_status_t>(result.code), result.message};
    }
    if (batch.size() > page.limit) return {KYTESTORE_PROTOCOL_ERROR, "oversized Coordinator disk directory page"};
    for (auto& disk : batch) {
      if (disk.disk_id <= page.after_disk_id || disk.node_id.empty() ||
          (disk.access != coordinator::DiskAccess::Offline &&
           (!disk.session || !coordinator::MembershipPolicy::ValidEndpoint(disk.endpoint))))
        return {KYTESTORE_PROTOCOL_ERROR, "invalid Coordinator disk identity, endpoint or page order"};
      page.after_disk_id = disk.disk_id;
      if (disk.access == coordinator::DiskAccess::Offline || (disk.accepts_new_groups && disk.remaining_lease_us))
        disks.push_back(std::move(disk));
    }
    if (batch.size() < page.limit) break;
  }
  const uint64_t now = SystemUtil::MonotonicMicros();
  if (deadline <= now) return {KYTESTORE_DEADLINE_EXCEEDED, "disk directory refresh timed out"};
  valid_until = now + 2 * refresh_us_;
  // Charge the whole directory walk against each lease. Coordinator and MS clocks need
  // no synchronization and a slow final page cannot extend an earlier lease.
  const auto elapsed = now - as_of;
  std::erase_if(disks, [&](const auto& d) {
    if (d.access == coordinator::DiskAccess::Offline) return false;
    if (d.remaining_lease_us <= elapsed) return true;
    valid_until = std::min(valid_until, as_of + std::min(d.remaining_lease_us, UINT64_MAX - as_of));
    return false;
  });
  view = std::make_shared<PlacementPolicy>(std::move(disks));
  return {};
}

std::shared_ptr<const PlacementPolicy> PlacementDirectory::Cached(size_t required_nodes) {
  std::lock_guard lock(mutex_);
  if (view_ && SystemUtil::MonotonicMicros() < valid_until_ && view_->NodeCount() >= required_nodes) return view_;
  return {};
}

Status PlacementDirectory::Get(const Call& call, size_t required, std::shared_ptr<const PlacementPolicy>& out) {
  out.reset();
  const auto start = SystemUtil::MonotonicMicros();
  const uint64_t deadline = start + std::min(call.timeout_us, UINT64_MAX - start);
  std::unique_lock lock(mutex_);
  for (;;) {
    const auto now = SystemUtil::MonotonicMicros();
    if (now >= deadline) return {KYTESTORE_DEADLINE_EXCEEDED, "disk directory wait timed out"};
    if (view_ && now < valid_until_) {
      if ((!required && now < refresh_at_) || (required && (view_->NodeCount() >= required || now < retry_at_))) {
        out = view_;
        return {};
      }
    }
    if (now < retry_at_ && !last_error_.ok()) {
      if (call.reply_hint) call.reply_hint->scope = control::FailureScope::Dependency;
      return last_error_;
    }
    if (!fetching_) break;
    if (!required) return {};
    if (deadline == UINT64_MAX)
      ready_.wait(lock);
    else
      ready_.wait_for(lock, std::chrono::microseconds(std::min<uint64_t>(deadline - now, INT64_MAX / 1000)));
  }
  fetching_ = true;
  lock.unlock();
  std::shared_ptr<const PlacementPolicy> next;
  uint64_t expiry = 0;
  Status status;
  try {
    status = Fetch(deadline, next, expiry);
  } catch (const std::bad_alloc&) {
    status.code = KYTESTORE_OUT_OF_MEMORY;
  } catch (const std::exception& e) {
    status = {KYTESTORE_UNAVAILABLE, e.what()};
  }
  lock.lock();
  const auto now = SystemUtil::MonotonicMicros();
  fetching_ = false;
  ready_.notify_all();
  if (status.ok() && now >= expiry) status = {KYTESTORE_UNAVAILABLE, "disk directory leases expired during refresh"};
  retry_at_ = now + std::min<uint64_t>(250'000, refresh_us_);
  if (status.ok()) {
    view_.swap(next);
    valid_until_ = expiry;
    refresh_at_ = std::min(now + refresh_us_, expiry);
    out = view_;
  } else if (call.reply_hint) {
    call.reply_hint->scope = control::FailureScope::Dependency;
  }
  last_error_ = status;
  lock.unlock();  // Destroy the previous index outside the publication lock.
  return status;
}
}  // namespace kyte::meta
