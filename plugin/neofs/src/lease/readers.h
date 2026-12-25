#pragma once

#include <chrono>
#include <list>
#include <map>

#include "format/open.h"
#include "format/reader_proof.h"

namespace neofs::lease {
// One instance per shard FIFO. Every lease has the same TTL and the lease clock
// is nondecreasing, so a renewal moves exactly one entry to the tail. No stale
// deadlines accumulate, even for a single long-lived file.
class Readers {
 public:
  Readers() = default;
  Readers(const Readers&) = delete;

  void Add(Inode id, uint64_t token, uint64_t now) {
    Expire(now);
    auto it = deadlines_.insert(deadlines_.end(), {id, token, now + kFileLeaseMs});
    index_.emplace(Key{id, token}, it);
  }
  uint64_t Deadline(Inode id, uint64_t token) const {
    if (!(token & kReadOnlyPin)) return 0;
    auto it = index_.find({id, token});
    return it == index_.end() ? 0 : it->second->until;
  }
  // Called only after validating the lease. A delayed renewal cannot recreate it.
  void Renew(Inode id, uint64_t token, uint64_t now) {
    auto item = index_.at({id, token});
    item->until = now + kFileLeaseMs;
    deadlines_.splice(deadlines_.end(), deadlines_, item);
  }
  void Remove(Inode id, uint64_t token) {
    auto it = index_.find({id, token});
    deadlines_.erase(it->second);
    index_.erase(it);
  }
  void Expire(uint64_t now) {
    for (size_t n = 0; n < kMaxBatch && !deadlines_.empty() && deadlines_.front().until <= now; ++n) {
      const auto& head = deadlines_.front();
      Remove(head.id, head.token);
    }
  }
  // After fencing a remote owner, allow its last cached mappings to drain.
  // Only retirement is delayed. Neither file access nor lease renewal is restored.
  void DrainMappings() { drain_ = Clock::now() + kReaderMappingLifetime; }
  bool Protects(Inode id) const {
    if (drain_ != Clock::time_point{} && Clock::now() < drain_) return true;
    auto it = index_.lower_bound({id, 0});
    return it != index_.end() && it->first.first == id;
  }

 private:
  using Clock = std::chrono::steady_clock;
  struct Lease {
    Inode id;
    uint64_t token;
    uint64_t until;
  };
  using Key = std::pair<Inode, uint64_t>;
  Clock::time_point drain_{};
  std::list<Lease> deadlines_;
  std::map<Key, std::list<Lease>::iterator> index_;
};
}  // namespace neofs::lease
