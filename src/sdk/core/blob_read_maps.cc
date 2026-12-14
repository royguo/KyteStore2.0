#include "blob_read_maps.h"

#include <chrono>

namespace kytestore::blob {
Status BlobReadMaps::Fetch(BlobId id, View& out, Request request) try {
  BlobDirectory::Lease retained(memory_);
  kyte::meta::BlobReadMap fresh;
  bool unchanged = false;
  Status status;
  if (request == Request::Compare) {
    const auto& old = out->map.info;
    status = directory_.RefreshReadMap({id, old.first, old.eof, old.map_version}, fresh, retained, unchanged);
  } else {
    status = directory_.OpenRead(id, fresh, retained, request == Request::Reload);
  }
  if (status.ok() && !unchanged) {
    retained.Grow(sizeof(Snapshot) + 64);
    out = std::make_shared<Snapshot>(Snapshot{std::move(retained), std::move(fresh)});
  }
  return status;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, {}};
} catch (...) {
  return {KYTESTORE_INTERNAL, {}};
}

Status BlobReadMaps::Refresh(BlobId id, BlobMetrics::Refresh reason, View& view, bool empty_suffix) {
  if (reason == BlobMetrics::EndOfFile) {
    // A reader crossing EOF must observe a Sync or writer Close that finished before this read.
    metrics_.Refreshed(reason);
    // Even one mapped Group can avoid a full reload. MS still checks the active tail at the same
    // snapshot. Reads that can serve cached bytes always refresh their routes in full.
    return Fetch(id, view, empty_suffix && view && !view->map.blocks.empty() ? Request::Compare : Request::Open);
  }
  const Key key{id.high, id.low, view ? view->map.info.map_version : 0, view ? view->map.info.eof : 0};
  std::shared_ptr<Pending> request;
  {
    std::unique_lock lock(mutex_);
    const auto active = pending_.find(key);
    if (active != pending_.end()) {
      request = active->second;
      metrics_.JoinedRefresh();
      const auto remaining =
          std::chrono::microseconds(BlobDeadline::Current().Capped(directory_.TimeoutUs()).Remaining());
      if (!request->ready.wait_for(lock, remaining, [&] { return request->done; }))
        return {KYTESTORE_DEADLINE_EXCEEDED, "waiting for a shared Blob map refresh"};
      lock.unlock();  // Releasing a handle's old map can destroy many groups.
      if (request->status.ok()) view = request->snapshot;
      return request->status;
    }
    BlobDirectory::Lease reservation(memory_);
    if (!reservation.TryGrow(sizeof(Pending) + sizeof(Key) + 192)) return {KYTESTORE_OUT_OF_MEMORY, {}};
    request = std::make_shared<Pending>(std::move(reservation));
    pending_.emplace(key, request);
  }
  metrics_.Refreshed(reason);
  auto status = Fetch(id, request->snapshot, Request::Reload);
  {
    std::lock_guard lock(mutex_);
    request->status = std::move(status);
    request->done = true;
    pending_.erase(key);
  }
  request->ready.notify_all();
  if (request->status.ok()) view = request->snapshot;
  return request->status;
}
}  // namespace kytestore::blob
