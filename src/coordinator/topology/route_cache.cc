#include "coordinator/topology/route_cache.h"

#include "coordinator/store.h"

namespace kyte::coordinator::topology {
static bool Fits(const Reply& snapshot) {
  // Count capacities, including placement masks. Larger snapshots still travel
  // to the caller, but cannot permanently occupy a slot.
  size_t bytes = snapshot.members.capacity() * sizeof(Member) + snapshot.masks.capacity() * sizeof(std::string);
  bytes += snapshot.positions.capacity() * sizeof(Position);
  for (const auto& mask : snapshot.masks) bytes += mask.capacity();
  return bytes <= (2u << 20);
}

void RouteCache::Attach(CoordinatorStore& store, const Request& r, Reply& renewal) {
  auto scope = Directory::Prefix(r);
  auto& slot = slots_[std::hash<std::string>{}(scope) % slots_.size()];
  std::unique_lock lock(slot.mutex, std::try_to_lock);
  if (!lock) return;
  auto& cached = slot.snapshot;
  // Every renewal already read the header and the store clock. A change from
  // another Coordinator or a silent expiry invalidates our proof of freshness.
  if (slot.scope != scope || cached.generation != renewal.generation || renewal.observed_us < cached.observed_us ||
      renewal.observed_us >= cached.expires_us) {
    Request list{};
    list.op = Op::List;
    list.cluster = r.cluster;
    list.ns = r.ns;
    list.group = r.group;
    list.shards = r.shards;
    Reply fresh;
    // The renewal has already committed. Keep range reads out of its
    // serializable transaction. A lookup outage must not undo the grant.
    if (!store.PluginTopology(list, fresh).ok() || !fresh.revision || fresh.members.empty() ||
        fresh.members.size() != fresh.masks.size())
      return;
    if (!Fits(fresh)) {
      if (fresh.revision != r.known_revision) {
        renewal.members = std::move(fresh.members);
        renewal.masks = std::move(fresh.masks);
        renewal.positions = std::move(fresh.positions);
      }
      renewal.revision = fresh.revision;
      return;
    }
    slot.scope = std::move(scope);
    cached = std::move(fresh);
  }
  if (cached.revision != r.known_revision) {
    renewal.members = cached.members;
    renewal.masks = cached.masks;
    renewal.positions = cached.positions;
  }
  renewal.revision = cached.revision;
}
}  // namespace kyte::coordinator::topology
