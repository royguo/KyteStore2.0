#include "metaserver/cache/read_map_cache.h"

#include "metaserver/blob_validation.h"
#include "protocol/openmetrics_counters.h"

namespace kyte::meta {
bool ReadMapCache::Eligible(const BlobRecord& blob) {
  return !blob.deleted && !blob.recovering && !blob.pending && !blob.state.open_tail &&
         blob.state.sealed_prefix_end > blob.state.first_valid_offset;
}

bool ReadMapCache::Matches(const ReadMapInfo& info, const BlobState& b) {
  return info.blob.high == b.blob.high && info.blob.low == b.blob.low && info.map_version == b.map_version &&
         info.capacity == b.capacity_bytes && info.first == b.first_valid_offset && info.eof == b.sealed_prefix_end &&
         info.replica_type == b.replica_type && info.replica_count == b.replica_count &&
         BlobValidation::SameLayout(info.ec, b.ec);
}

// Account for the entry, ordered index, list, shared ownership and allocation overhead.
// Charge vector capacity and all three strings per target, including short inline strings.
uint64_t ReadMapCache::Charge(const BlobReadMap& map) {
  uint64_t bytes = sizeof(Entry) + 256 + map.blocks.capacity() * sizeof(ReadMapBlock);
  for (const auto& b : map.blocks) {
    bytes += b.groups.capacity() * sizeof(ReadGroup) + b.targets.capacity() * sizeof(ReadTarget) +
             (b.chunk_ids.capacity() + b.unique_ids.capacity()) * sizeof(uint64_t) +
             b.discarded.capacity() * sizeof(BlobRange) + b.tails.capacity() * sizeof(ReadTail) +
             b.target_indices.capacity() * sizeof(uint16_t) + 192;
    for (const auto& t : b.targets)
      bytes += t.target.node_id.capacity() + t.target.disk_id.capacity() + t.endpoint.ip.capacity() + 96;
  }
  return bytes;
}

void ReadMapCache::Erase(Lru::iterator it) {
  const auto id = (*it)->map.info.blob;
  index_.erase({id.high, id.low});
  lru_.erase(it);
}

bool ReadMapCache::HasCandidate(BlobId id) const {
  if (!Enabled()) return false;
  std::lock_guard lock(mutex_);
  return index_.contains({id.high, id.low});
}

bool ReadMapCache::Lookup(const BlobRecord& blob, BlobReadMap& out, Mode mode) {
  if (!Enabled()) return false;
  // A failed point probe falls through to a full snapshot. Classify misses and evict
  // stale entries only in the snapshot that actually supplies the response.
  const bool probe = mode == Mode::Probe;
  const bool bypass = mode == Mode::Force;
  if (!Eligible(blob)) {
    if (!probe) ++lookups_[Ineligible];
    return false;
  }
  const auto& b = blob.state;
  std::shared_ptr<const Entry> hit;
  {
    std::lock_guard lock(mutex_);
    const auto found = index_.find({b.blob.high, b.blob.low});
    if (found == index_.end()) {
      if (!probe) ++lookups_[bypass ? Bypass : Miss];
      return false;
    }
    auto it = found->second;
    const auto& info = (*it)->map.info;
    if (bypass || !Matches(info, b)) {
      if (probe) return false;
      ++lookups_[bypass ? Bypass : Stale];
      // A reader may have started its database snapshot before a newer map was installed.
      if (info.map_version <= b.map_version) Erase(it);
      return false;
    }
    lru_.splice(lru_.begin(), lru_, it);
    hit = *it;
  }
  out = hit->map;
  ++lookups_[Hit];
  return true;
}

ReadMapCache::Pending ReadMapCache::Prepare(const BlobReadMap& map, uint64_t elapsed_us) noexcept try {
  if (!Enabled() || map.blocks.empty()) return {};
  const auto bytes = Charge(map);
  ++builds_;
  build_bytes_ += bytes;
  build_us_ += elapsed_us;
  const auto& info = map.info;
  const Key key{info.blob.high, info.blob.low};
  if (bytes > budget_.Limit() || !map.Valid(info.blob)) {
    ++skipped_;
    return {};
  }
  Budget::Lease reservation(budget_);
  {
    std::lock_guard lock(mutex_);
    if (auto existing = index_.find(key); existing != index_.end()) {
      if ((*existing->second)->map.info.map_version >= info.map_version) return {};
      Erase(existing->second);
    }
    while (!reservation.TryGrow(bytes)) {
      if (lru_.empty()) {
        ++skipped_;
        return {};
      }
      Erase(std::prev(lru_.end()));
      ++evictions_;
    }
  }
  // The reservation bounds concurrent copies. Copy the map outside the LRU lock.
  return std::make_shared<const Entry>(Entry{std::move(reservation), map});
} catch (const std::bad_alloc&) {
  ++skipped_;
  return {};
}

void ReadMapCache::Publish(Pending entry) noexcept try {
  if (!entry) return;
  const auto& info = entry->map.info;
  const Key key{info.blob.high, info.blob.low};
  std::lock_guard lock(mutex_);
  if (auto existing = index_.find(key); existing != index_.end()) {
    if ((*existing->second)->map.info.map_version >= info.map_version) return;
    Erase(existing->second);
  }
  lru_.push_front(std::move(entry));
  try {
    index_.emplace(key, lru_.begin());
  } catch (...) {
    lru_.pop_front();
    throw;
  }
} catch (const std::bad_alloc&) {
  // The caller already has its committed response. Resource pressure only prevents caching it.
  ++skipped_;
}

void ReadMapCache::Metrics(protocol::OpenMetricsCounters& out) const {
  constexpr std::array names{"hit", "miss", "stale", "bypass", "ineligible"};
  out.Family("kytestore_metaserver_read_map_cache_lookups");
  for (size_t i = 0; i < Count; ++i) out.Sample(lookups_[i].load(), {{"result", names[i]}});
  out.Gauge("kytestore_metaserver_read_map_cache_limit_bytes", budget_.Limit());
  out.Gauge("kytestore_metaserver_read_map_cache_used_bytes", Used());
  out.Family("kytestore_metaserver_read_map_cache_evictions");
  out.Sample(evictions_.load());
  out.Family("kytestore_metaserver_read_map_cache_skipped");
  out.Sample(skipped_.load());
  out.Family("kytestore_metaserver_read_map_builds");
  out.Sample(builds_.load());
  out.Family("kytestore_metaserver_read_map_build_bytes");
  out.Sample(build_bytes_.load());
  out.Family("kytestore_metaserver_read_map_build_microseconds");
  out.Sample(build_us_.load());
}
}  // namespace kyte::meta
