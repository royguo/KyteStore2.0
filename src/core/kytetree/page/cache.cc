#include "page/page.h"
#include "storage/format.h"

namespace kytestore::tree::detail {
void Cache::Trim() {
  while (bytes_ > budget_) {
    auto& lru = bases_.empty() ? deltas_ : bases_;
    auto [segment, offset] = lru.back();
    auto group = entries_.find(segment);
    auto it = group->second.find(offset);
    bytes_ -= it->second.pin->Charge();
    group->second.erase(it);
    if (group->second.empty()) entries_.erase(group);
    lru.pop_back();
    ++counters_.evictions;
  }
}
void Cache::Resize(uint64_t limit) {
  std::lock_guard lock(mutex_);
  budget_ = limit;
  Trim();
}
uint64_t Cache::Size() const {
  std::lock_guard lock(mutex_);
  return bytes_;
}
void Cache::Clear() {
  std::lock_guard lock(mutex_);
  counters_.evictions += bases_.size() + deltas_.size();
  entries_.clear();
  bases_.clear();
  deltas_.clear();
  bytes_ = 0;
}
void Cache::Forget(uint64_t segment) {
  std::lock_guard lock(mutex_);
  auto group = entries_.find(segment);
  if (group == entries_.end()) return;
  for (auto& [offset, entry] : group->second) {
    bytes_ -= entry.pin->Charge();
    (entry.delta ? deltas_ : bases_).erase(entry.pos);
  }
  entries_.erase(group);
}
void Cache::Keep(const Part& ref, bool delta, Pin pin) {
  std::lock_guard lock(mutex_);
  Key key{*ref.segment, ref.offset};
  if (pin->Charge() > budget_) return;
  auto& group = entries_[key.first];
  if (group.contains(key.second)) return;
  auto& lru = delta ? deltas_ : bases_;
  lru.push_front(key);
  bytes_ += pin->Charge();
  group.emplace(key.second, Entry{std::move(pin), delta, lru.begin()});
  Trim();
}

Status Cache::Load(std::span<const Need> needs) {
  struct Request {
    Need need;                       // Caller owns the leaf and output across the wait.
    std::shared_ptr<Flight> flight;  // Held until all joined consumers finish.
  };
  std::vector<Request> own, joined;
  std::vector<Storage::Range> ranges;
  {
    std::lock_guard lock(mutex_);
    for (auto& need : needs) {
      auto& ref = need.leaf->parts[need.index];
      if (ref.dirty) {
        *need.output = ref.dirty;
        continue;
      }
      Key key{*ref.segment, ref.offset};
      auto group = entries_.find(key.first);
      if (group != entries_.end()) {
        if (auto it = group->second.find(key.second); it != group->second.end()) {
          auto& entry = it->second;
          auto& lru = entry.delta ? deltas_ : bases_;
          lru.splice(lru.begin(), lru, entry.pos);
          *need.output = entry.pin;
          continue;
        }
      }
      auto [it, first] = flights_.try_emplace(key);
      if (!first) {
        joined.push_back({need, it->second});
        ++counters_.shared;
        continue;
      }
      it->second = std::make_shared<Flight>();
      own.push_back({need, it->second});
      ranges.push_back({key.first, key.second, ref.length, {}});
    }
  }
  // Resolve our own misses before joining others, even when the sets overlap
  // in reverse order. No waiter holds the LRU mutex over a runtime suspension.
  Status result;
  if (!ranges.empty()) {
    ++counters_.reads;
    auto io = store_.Read(ranges);
    for (size_t i = 0; i < own.size(); ++i) {
      auto& [need, f] = own[i];
      auto& ref = need.leaf->parts[need.index];
      const bool delta = need.index != 0;
      ++(delta ? counters_.deltas : counters_.bases);
      f->status = io;
      if (io.ok()) f->status = DecodePage(ranges[i].data, need.leaf->id, delta, f->pin);
      if (f->status.ok()) {
        Keep(ref, delta, f->pin);
        *need.output = f->pin;
      } else
        result = f->status;
      {
        std::lock_guard lock(mutex_);
        flights_.erase({*ref.segment, ref.offset});
      }
      f->done.Signal();
    }
  }
  for (auto& [need, f] : joined) {
    if (auto s = f->done.Wait(); !s.ok()) return s;
    if (!f->status.ok()) return f->status;
    *need.output = f->pin;
  }
  return result;
}
}  // namespace kytestore::tree::detail
