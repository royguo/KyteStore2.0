#pragma once

#include <map>
#include <vector>

#include "storage/segment.h"

namespace neofs {
// One instance per shard. Only the shard sequencer changes ownership.
// Ready IDs have never left the NM and can be discarded on restart.
class DataBlobManager {
 public:
  struct Grant {
    uint64_t peer;           // Only this SDK may publish a prefix.
    uint64_t next;           // First unused reserved inode sequence.
    uint64_t last;           // Exclusive end of the reservation.
    uint64_t end;            // Contiguous metadata acknowledgement, never the append position.
    uint64_t until;          // Idle deadline on this owner.
    std::string receipt{};   // Last acknowledged descriptor for byte-identical retries.
    bool durable = false;    // A journal row pins this Blob until its tail is accounted for.
    bool resumable = false;  // A live SDK may finish publishing after an NM restart.
    bool draining = false;   // An expired or recovered stream cannot accept a new grant.
    uint64_t retry = 0;      // Earliest retry time in milliseconds while MS fences an old append session.
  };
  static constexpr size_t kMaxWriting = 4096;
  static constexpr size_t kPoolSize = 2;
  Status Allocate(Backend&, uint64_t now, uint64_t peer, uint64_t next, uint64_t last, SegmentId&);
  bool Release(SegmentId, uint64_t peer);
  bool Expire(uint64_t now);
  Status Refill(Backend&, uint64_t now);
  void Retain(std::set<SegmentId>&) const;
  size_t Ready() const { return ready_.size(); }
  std::map<SegmentId, Grant> writing;  // SDK streams, independent of the number of open files.

 private:
  uint64_t demand_until_ = 0;     // Cold shards allocate nothing.
  std::vector<SegmentId> ready_;  // Unopened empty Blobs, bounded by kPoolSize.
};
}  // namespace neofs
