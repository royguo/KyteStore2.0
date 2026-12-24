#pragma once
#include <mutex>

#include "space/protocol.h"

namespace neofs::space {
// Owned by a mounted shard-zero instance. The shard lease is the lifetime
// boundary, so no aggregate, timer or sample survives a change of owner.
class Registry {
 public:
  Registry(uint16_t shards, uint64_t capacity, uint32_t stale_ms)
      : slots_(shards), capacity_(capacity), stale_ms_(stale_ms) {}

  size_t Update(std::span<const Sample> samples, uint64_t now_ms) {
    std::lock_guard lock(mutex_);
    size_t accepted = 0;
    for (const auto& s : samples) {
      if (s.shard >= slots_.size() || !s.fence || !s.sequence) continue;
      auto& slot = slots_[s.shard];
      const auto& last = slot.sample;
      // A duplicate must not reset the stale timer. A new grant starts at sequence one.
      if (s.fence < last.fence || (s.fence == last.fence && s.sequence <= last.sequence)) continue;
      slot = {false, s, now_ms};
      ++accepted;
    }
    if (accepted) valid_ = false;
    return accepted;
  }

  // Shard zero can immediately withdraw a failed colocated sample. Keep
  // its fence so an already queued report cannot make totals complete again.
  void Withdraw(uint16_t shard, uint64_t fence) {
    std::lock_guard lock(mutex_);
    if (shard >= slots_.size() || !fence || slots_[shard].sample.fence > fence) return;
    auto& slot = slots_[shard];
    slot.sample.fence = fence;
    slot.sample.sequence = UINT64_MAX;
    slot.withdrawn = true;
    valid_ = false;
  }

  // A bounded copy of the last reports for the management heatmap. A
  // missing, withdrawn or stale report has no value, even on an empty shard.
  // Leave routing validation and serialization outside the registry lock.
  void ReadPage(uint16_t first, std::span<Sample> page, uint64_t now_ms) {
    std::lock_guard lock(mutex_);
    now_ms = std::max(now_ms, when_);
    for (size_t i = 0; i < page.size(); ++i) {
      page[i] = {};
      if (first + i >= slots_.size()) continue;
      const auto& slot = slots_[first + i];
      if (slot.sample.fence && !slot.withdrawn && now_ms - std::min(now_ms, slot.received) < stale_ms_)
        page[i] = slot.sample;
    }
  }

  SpaceUsage Snapshot(uint64_t now_ms) {
    std::lock_guard lock(mutex_);
    // A request can capture the clock before a concurrent scrape enters the lock.
    now_ms = std::max(now_ms, when_);
    if (valid_ && now_ms < expires_) {
      auto out = cached_;
      if (out.reported_shards) out.oldest_report_ms += now_ms - when_;
      return out;
    }
    SpaceUsage out;
    out.capacity_bytes = capacity_;
    out.total_shards = slots_.size();
    out.stale_after_ms = stale_ms_;
    expires_ = UINT64_MAX;
    for (const auto& slot : slots_) {
      if (!slot.sample.fence || slot.withdrawn) continue;
      const auto age = now_ms - std::min(now_ms, slot.received);
      ++out.reported_shards;
      if (age >= stale_ms_)
        ++out.stale_shards;
      else
        expires_ = std::min(expires_, Add(slot.received, stale_ms_));
      out.oldest_report_ms = std::max(out.oldest_report_ms, age);
      for (auto field : kFields) out.*field = Add(out.*field, slot.sample.usage.*field);
    }
    valid_ = true;
    when_ = now_ms;
    return cached_ = out;
  }

 private:
  struct Slot {
    bool withdrawn = false;  // Tombstone applies only to this or an older fence.
    Sample sample;           // Last accepted absolute counters.
    uint64_t received = 0;   // Monotonic milliseconds on this NM only.
  };
  std::mutex mutex_;         // No network or storage under the lock.
  std::vector<Slot> slots_;  // One entry per formatted shard.
  const uint64_t capacity_;  // Superblock soft limit.
  const uint32_t stale_ms_;  // Three missed reporting periods.
  SpaceUsage cached_;        // Shared by simultaneous SDK and Prometheus queries.
  bool valid_ = false;       // Invalidated by any changed sample.
  uint64_t when_ = 0;        // Snapshot time for advancing report age.
  uint64_t expires_ = 0;     // Next transition to stale.
};
}  // namespace neofs::space
