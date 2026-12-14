#pragma once

#include <atomic>
#include <list>
#include <map>
#include <memory>
#include <mutex>

#include "common/memory/instance_budget.h"
#include "metaserver/store.h"

namespace kyte::meta {
// The owning Service validates a Blob in its catalog snapshot before every lookup.
// No map, including one being copied or evicted, can outlive that Service.
class ReadMapCache {
 public:
  explicit ReadMapCache(uint64_t limit) : budget_(limit) {}
  bool Enabled() const { return budget_.Limit() != 0; }
  static bool Eligible(const BlobRecord&);
  bool Lookup(const BlobRecord&, BlobReadMap&, bool bypass);
  void Publish(const BlobReadMap&, uint64_t elapsed_us) noexcept;
  void Metrics(protocol::OpenMetricsCounters&) const;
  uint64_t Used() const { return budget_.Used(); }

 private:
  using Budget = kytestore::memory::InstanceBudget;
  using Key = std::pair<uint64_t, uint64_t>;  // Physical cluster and full namespace-qualified Blob ID.
  struct Entry {
    Budget::Lease charge;  // Reserved before copying. Released after the last reader drops the map.
    BlobReadMap map;       // Immutable, fully validated sealed routes.
  };
  using Lru = std::list<std::shared_ptr<const Entry>>;
  static uint64_t Charge(const BlobReadMap&);
  static bool Matches(const ReadMapInfo&, const BlobState&);
  void Erase(Lru::iterator);
  enum Result { Hit, Miss, Stale, Bypass, Ineligible, Count };
  Budget budget_;
  mutable std::mutex mutex_;
  Lru lru_;  // Most recent at the front. The mutex guards both containers.
  std::map<Key, Lru::iterator> index_;
  std::array<std::atomic<uint64_t>, Count> lookups_{};
  std::atomic<uint64_t> evictions_{}, skipped_{}, builds_{}, build_bytes_{}, build_us_{};
};
}  // namespace kyte::meta
