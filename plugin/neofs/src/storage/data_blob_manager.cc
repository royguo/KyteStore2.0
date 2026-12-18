#include "storage/data_blob_manager.h"

#include <algorithm>

#include "protocol.h"

namespace neofs {
static Status EmptyBlob(Backend& storage, SegmentId& id) {
  std::unique_ptr<Segment> blob;
  auto s = storage.CreateData(blob);
  if (!s.ok()) return s;
  if (!blob || blob->Size() || !blob->Id().low || !blob->Id().high) return Error(KYTESTORE_CORRUPTION);
  id = blob->Id();
  return {};
}

Status DataBlobManager::Allocate(Backend& storage, uint64_t now, uint64_t peer, uint64_t next, uint64_t last,
                                 SegmentId& id) {
  if (writing.size() >= kMaxWriting) return Error(KYTESTORE_BUSY);
  demand_until_ = now + kFileLeaseMs;
  if (ready_.empty()) {
    auto s = EmptyBlob(storage, id);
    if (!s.ok()) return s;
  } else {
    id = ready_.back();
    ready_.pop_back();
  }
  if (!writing.emplace(id, Grant{peer, next, last, 0, demand_until_}).second) return Error(KYTESTORE_CORRUPTION);
  return {};
}

bool DataBlobManager::Release(SegmentId id, uint64_t peer) {
  auto it = writing.find(id);
  if (it == writing.end() || it->second.peer != peer) return false;
  writing.erase(it);
  return true;
}

bool DataBlobManager::Expire(uint64_t now) {
  if (now >= demand_until_) ready_.clear();
  for (auto& [id, grant] : writing)
    if (grant.durable && grant.until <= now) grant.draining = true;
  return std::erase_if(writing, [&](const auto& x) { return !x.second.durable && x.second.until <= now; }) != 0;
}

// At most one speculative creation per background maintenance turn. All
// creations share the backend's fence and serial with its checkpoint sweep.
Status DataBlobManager::Refill(Backend& storage, uint64_t now) {
  if (now >= demand_until_ || ready_.size() >= kPoolSize) return {};
  SegmentId id;
  auto s = EmptyBlob(storage, id);
  if (!s.ok()) return s;
  if (writing.contains(id) || std::ranges::find(ready_, id) != ready_.end()) return Error(KYTESTORE_CORRUPTION);
  ready_.push_back(id);
  return {};
}

void DataBlobManager::Retain(std::set<SegmentId>& ids) const {
  ids.insert(ready_.begin(), ready_.end());
  for (const auto& [id, grant] : writing) ids.insert(id);
}
}  // namespace neofs
