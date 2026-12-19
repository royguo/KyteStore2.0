#pragma once

#include <algorithm>
#include <cstdint>
#include <functional>
#include <list>
#include <map>
#include <memory_resource>
#include <string>
#include <utility>

namespace neofs::components {
inline size_t StringBytes(const std::string& text) {
  return text.capacity() > std::string{}.capacity() ? text.capacity() + 1 : 0;
}

// Measure the actual node sizes requested by the selected standard library, including
// its private tree and list links. The allocator's internal rounding is outside this limit.
class AllocationMeter final : public std::pmr::memory_resource {
 public:
  size_t Bytes() const { return bytes_; }

 private:
  void* do_allocate(size_t size, size_t alignment) override {
    void* p = std::pmr::new_delete_resource()->allocate(size, alignment);
    bytes_ += size;
    return p;
  }
  void do_deallocate(void* p, size_t size, size_t alignment) override {
    bytes_ -= size;
    std::pmr::new_delete_resource()->deallocate(p, size, alignment);
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
  size_t bytes_ = 0;  // Live requested bytes for this resource's containers.
};

// Single-owner cache. Cost returns additional storage owned by a key and a value,
// excluding their inline fields. A scan borrows without promotion. Demand protects
// a reused entry against a one-pass scan. With Protect=false this is a plain LRU.
template <class Key, class Value, class Cost, bool Protect = true>
class SegmentedCache {
 public:
  explicit SegmentedCache(uint64_t budget) : budget_(budget) {}
  SegmentedCache(const SegmentedCache&) = delete;
  SegmentedCache& operator=(const SegmentedCache&) = delete;

  uint64_t Bytes() const { return bytes_; }
  uint64_t ProtectedBytes() const { return protected_bytes_; }
  const Value* Peek(const Key& key) const {
    auto p = entries_.find(key);
    return p == entries_.end() ? nullptr : &p->second.value;
  }
  // A pointer remains valid through Get and Peek, never across a removal or fill.
  const Value* Get(const Key& key, bool demand = true) {
    return GetIf(
        key, [](const Value&) { return true; }, demand);
  }
  // A partial hit does not earn a protected slot. Inspect must not modify the cache.
  // A borrowed key may compare with an owned key without allocating on a hit.
  template <class Inspect, class Lookup = Key>
  const Value* GetIf(const Lookup& key, Inspect inspect, bool demand = true) {
    auto p = entries_.find(key);
    if (p == entries_.end() || !inspect(std::as_const(p->second.value))) return nullptr;
    auto& entry = p->second;
    if (demand) {
      if constexpr (Protect) {
        if (!entry.hot) protected_bytes_ += entry.charge;
        protected_.splice(protected_.begin(), QueueFor(entry), entry.position);
        entry.hot = true;
        Balance();
      } else {
        probation_.splice(probation_.begin(), probation_, entry.position);
      }
    }
    return &entry.value;
  }
  // Amend an existing item without copying it or promoting a background fill.
  // Keep both queues charged for its actual retained capacity, even on shrink.
  // The return value reports whether the callback ran. Eviction may follow it.
  template <class Change, class Lookup = Key>
  bool Update(const Lookup& key, Change change) {
    auto p = entries_.find(key);
    if (p == entries_.end()) return false;
    auto& entry = p->second;
    try {
      change(entry.value);
    } catch (...) {
      Remove(p);
      throw;
    }
    const auto extra = Cost{}(p->first, entry.value);
    if (extra > budget_ || node_bytes_ > budget_ - extra) {
      Remove(p);
      return true;
    }
    const auto charge = node_bytes_ + extra;
    if (charge != entry.charge) {
      Release(entry);
      entry.charge = charge;
      bytes_ += charge;
      if (entry.hot) protected_bytes_ += charge;
      Balance();
      while (bytes_ > budget_) Erase(Victim());
    }
    return true;
  }
  void Resize(uint64_t budget) {
    budget_ = budget;
    Balance();
    while (bytes_ > budget_) Erase(Victim());
  }
  // Some resources (for example open files) have a count limit independent
  // of their memory footprint. Trim only after releasing borrowed entries.
  void TrimToEntries(size_t limit) {
    while (entries_.size() > limit) Erase(Victim());
  }
  void Clear() {
    protected_.clear();
    probation_.clear();
    entries_.clear();
    bytes_ = protected_bytes_ = 0;
  }
  void Erase(const Key& key) {
    auto p = entries_.find(key);
    if (p == entries_.end()) return;
    Remove(p);
  }
  // Erase an ordered half-open interval without scanning or promoting unrelated entries.
  void EraseRange(const Key& first, const Key& limit) {
    if (!(first < limit)) return;
    auto p = entries_.lower_bound(first);
    while (p != entries_.end() && p->first < limit) p = Remove(p);
  }
  // Reuse a full LRU slot only for an equal-size overwrite. The updater must
  // leave capacity unchanged. Never publish the old identity with new bytes.
  template <class Update>
  bool Recycle(Key key, Update update)
    requires(!Protect)
  {
    if (entries_.empty() || entries_.contains(key)) return false;
    auto it = entries_.find(Victim());
    auto& slot = it->second;
    if (slot.charge <= budget_ - bytes_ || slot.charge != node_bytes_ + Cost{}(key, slot.value)) return false;
    if (!update(slot.value)) return false;
    auto node = entries_.extract(it);
    std::swap(node.key(), key);
    auto p = entries_.insert(std::move(node)).position;
    *slot.position = &p->first;
    probation_.splice(probation_.begin(), probation_, slot.position);
    return true;
  }

  // Replacement invalidates the previous version even when the new value is
  // too large. Measure one real pair of nodes before applying the admission test.
  bool Put(Key key, Value value) {
    Erase(key);
    auto extra = Cost{}(key, value);
    if (extra > budget_ || node_bytes_ > budget_ - extra) return false;
    typename Table::iterator p;
    if (!entries_.empty() && bytes_ > budget_ - extra - node_bytes_) {
      auto old = entries_.find(Victim());
      auto& slot = old->second;
      Release(slot);
      Queue spare(&meter_);
      spare.splice(spare.begin(), QueueFor(slot), slot.position);
      auto node = entries_.extract(old);
      while (bytes_ > budget_ - extra - node_bytes_) Erase(Victim());
      probation_.splice(probation_.begin(), spare);
      std::swap(node.key(), key);
      std::swap(node.mapped().value, value);
      p = entries_.insert(std::move(node)).position;
      probation_.front() = &p->first;
    } else {
      auto before = meter_.Bytes();
      p = entries_.try_emplace(std::move(key), Entry{0, std::move(value), {}, false}).first;
      probation_.push_front(&p->first);
      node_bytes_ = meter_.Bytes() - before;
    }
    // A move assignment can retain the destination's old string capacity.
    // Account the stored objects, including when reusing a formerly large key.
    const auto charge = node_bytes_ + Cost{}(p->first, p->second.value);
    p->second.charge = charge;
    p->second.position = probation_.begin();
    p->second.hot = false;
    bytes_ += charge;
    while (bytes_ > budget_) Erase(Victim());
    return charge <= budget_;
  }

 private:
  using Queue = std::pmr::list<const Key*>;
  struct Entry {
    size_t charge = 0;                  // Both nodes and all dynamic key and value bytes.
    Value value;                        // Sole owner of the cached item.
    typename Queue::iterator position;  // Exactly one recency slot.
    bool hot = false;                   // Reused by demand traffic since admission.
  };
  using Table = std::pmr::map<Key, Entry, std::less<>>;
  Queue& QueueFor(const Entry& entry) { return entry.hot ? protected_ : probation_; }
  const Key& Victim() const { return *(probation_.empty() ? protected_.back() : probation_.back()); }
  typename Table::iterator Remove(typename Table::iterator p) {
    Release(p->second);
    QueueFor(p->second).erase(p->second.position);
    return entries_.erase(p);
  }
  void Release(const Entry& entry) {
    bytes_ -= entry.charge;
    if (entry.hot) protected_bytes_ -= entry.charge;
  }
  void Balance() {
    while (protected_bytes_ > budget_ / 4 * 3) {
      auto& entry = entries_.at(*protected_.back());
      protected_bytes_ -= entry.charge;
      entry.hot = false;
      probation_.splice(probation_.begin(), protected_, entry.position);
    }
  }

  uint64_t budget_;               // Current upper bound on retained allocations in bytes.
  uint64_t bytes_ = 0;            // All admitted charges across both queues.
  uint64_t protected_bytes_ = 0;  // Subset reserved for repeated demand.
  size_t node_bytes_ = 0;         // One tree node plus one list node, measured on insertion.
  AllocationMeter meter_;         // Outlives the containers using its storage.
  Table entries_{&meter_};        // One index node per admitted value.
  Queue probation_{&meter_};      // Recently inserted or demoted entries.
  Queue protected_{&meter_};      // Reused entries, oldest at the back.
};
}  // namespace neofs::components
