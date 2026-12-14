#pragma once

#include <array>
#include <cstdint>
#include <mutex>

#include "common/splitmix64.h"
#include "metaserver/types.h"

namespace kyte::meta {
// One bounded set of read hints per MS. A collision or a late observation only costs
// an extra database read. The transaction's Blob row always selects the actual Group.
class ActiveGroupCache {
 public:
  uint64_t Lookup(BlobId id) const {
    const auto& slot = slots_[Index(id)];
    std::lock_guard lock(slot.mutex);
    return slot.Matches(id) ? slot.group : 0;
  }

  void Remember(BlobId id, uint64_t group) {
    auto& slot = slots_[Index(id)];
    std::lock_guard lock(slot.mutex);
    if (!group && !slot.Matches(id)) return;
    slot.id = id;
    slot.group = group;
  }

 private:
  struct Slot {
    mutable std::mutex mutex;  // Protects the ID pair. Never held during a store call.
    BlobId id{};               // Complete cluster and namespace-qualified identity.
    uint64_t group = 0;        // Last observed active Group, zero for no hint.
    bool Matches(BlobId blob) const { return id.high == blob.high && id.low == blob.low; }
  };
  static constexpr size_t kSlots = 256;
  static size_t Index(BlobId id) { return kytestore::SplitMix64::Mix(id.low) % kSlots; }
  std::array<Slot, kSlots> slots_{};  // Direct-mapped to bound memory independently of the Blob count.
};
}  // namespace kyte::meta
