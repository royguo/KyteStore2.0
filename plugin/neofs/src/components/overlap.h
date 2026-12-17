#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

namespace neofs::components {
// Scheduling hint for work that can be grouped only by key. The first caller
// runs directly. A different key occupying the same slot also runs directly,
// so unrelated work cannot force a shared queue. Never use this for locking
// or matching results, since a fingerprint collision can still suggest a batch.
template <size_t Slots>
class Overlap {
  static_assert(Slots > 0);
  using Slot = std::atomic<uint64_t>;
  static constexpr uint64_t kCount = 0xffff;
  std::array<Slot, Slots> slots_{};  // Each atomic packs a 48-bit tag and a 16-bit active count.

 public:
  class Ticket {
    friend class Overlap;
    Slot* slot_;   // Borrowed until destruction, null for an untracked collision or a full counter.
    bool shared_;  // Another caller with this tag was active at admission.
    Ticket(Slot* slot, bool shared) : slot_(slot), shared_(shared) {}

   public:
    Ticket(const Ticket&) = delete;
    Ticket& operator=(const Ticket&) = delete;
    ~Ticket() {
      if (slot_) slot_->fetch_sub(1, std::memory_order_relaxed);
    }
    bool Shared() const { return shared_; }
  };

  // Only the number of active callers is shared. No application data is
  // published through a slot. A zero count makes its previous tag reusable.
  [[nodiscard]] Ticket Track(uint64_t key) {
    auto& slot = slots_[key % Slots];
    const uint64_t tag = (key ^ (key >> 48)) << 16;
    auto value = slot.load(std::memory_order_relaxed);
    for (;;) {
      const auto active = value & kCount;
      if (active == kCount || (active && (value & ~kCount) != tag)) return {nullptr, false};
      if (slot.compare_exchange_weak(value, tag | (active + 1), std::memory_order_relaxed)) return {&slot, active != 0};
    }
  }
};
}  // namespace neofs::components
