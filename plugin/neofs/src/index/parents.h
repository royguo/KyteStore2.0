#pragma once

#include <folly/container/F14Map.h>

#include "components/segmented_cache.h"
#include "index/placement.h"

namespace neofs {
// The sequencer owns local parent links and the current request. Peer workers
// share only the bounded cache of revocable remote confirmations under the service mutex.
class Parents {
 public:
  explicit Parents(uint16_t shard, uint64_t bytes = 1u << 20) : shard_(shard), confirmed_(bytes) {}
  bool Remote(Inode id) const { return id != kRoot && static_cast<uint16_t>(id) != shard_; }
  bool Confirmed(Inode id) { return confirmed_.Get(id) != nullptr; }
  void Remember(Inode id) {
    if (Remote(id)) confirmed_.Put(id, true);
  }
  void Forget(Inode id) { confirmed_.Erase(id); }
  // A positive entry may be evicted while a verified request is waiting in the FIFO.
  // Its source and destination remain valid for this group without pinning cache entries.
  void Attach(Inode source, Inode destination) {
    source_ = source;
    destination_ = destination;
  }
  bool Contains(Inode id) const { return Remote(id) ? id == source_ || id == destination_ : links_.contains(id); }
  // The inode home keeps the actual parent, including a parent on another shard.
  // Zero means no local link. The root is its own parent.
  Inode ParentOf(Inode id) const {
    auto it = links_.find(id);
    return it == links_.end() ? 0 : it->second;
  }
  // A remote anchor ends the locally verifiable path. Its true parent may be on another shard.
  Inode Ancestor(Inode id) const { return Remote(id) ? kRoot : links_.at(id); }
  bool Insert(Inode id, Inode parent) { return links_.emplace(id, parent).second; }
  void Erase(Inode id) { links_.erase(id); }
  void Move(Inode id, Inode dest) { links_.at(id) = dest; }
  const auto& Links() const { return links_; }

 private:
  // Recovery visits every link. No caller relies on order or retains an iterator across mutations.
  folly::F14ValueMap<Inode, Inode> links_{{kRoot, kRoot}};  // Local directory inode to parent.
  struct Cost {
    size_t operator()(Inode, bool) const { return 0; }  // Both fields are inline. The cache charges its nodes.
  };
  const uint16_t shard_;                                     // Local partition ID.
  components::SegmentedCache<Inode, bool, Cost> confirmed_;  // Positive results only.
  Inode source_ = 0, destination_ = 0;                       // Verified by the service before admission.
};
}  // namespace neofs
