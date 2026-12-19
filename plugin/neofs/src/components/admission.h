#pragma once

#include <cstdint>
#include <mutex>
#include <utility>

namespace neofs::components {
// Bound both the number and the total weight of concurrent borrowers. Never enqueue a caller
// behind a stalled operation or hold the accounting lock while it executes.
class Admission {
 public:
  class Ticket {
   public:
    Ticket(const Ticket&) = delete;
    Ticket(Ticket&& other) noexcept : owner_(std::exchange(other.owner_, nullptr)), weight_(other.weight_) {}
    Ticket& operator=(const Ticket&) = delete;
    ~Ticket() {
      if (owner_) owner_->Release(weight_);
    }
    // Expand an existing reservation without taking another caller slot. The
    // borrower serializes growth before dispatch. Destruction releases the total.
    bool TryGrow(uint64_t extra) {
      if (!owner_) return false;
      std::lock_guard lock(owner_->mutex_);
      if (extra > owner_->remaining_) return false;
      owner_->remaining_ -= extra;
      weight_ += extra;
      return true;
    }
    explicit operator bool() const { return owner_ != nullptr; }

   private:
    friend class Admission;
    Ticket(Admission* owner, uint64_t weight) : owner_(owner), weight_(weight) {}
    Admission* owner_;  // Borrowed until release, null on rejection.
    uint64_t weight_;   // Amount reserved by this ticket.
  };
  Admission(uint32_t slots, uint64_t budget) : slots_(slots), remaining_(budget) {}
  // Retained stream windows share the work budget with in-flight RPCs.
  // They borrow bytes only and must never consume a dispatch slot.
  bool ReserveBytes(uint64_t weight) {
    std::lock_guard lock(mutex_);
    if (weight > remaining_) return false;
    remaining_ -= weight;
    return true;
  }
  void ReturnBytes(uint64_t weight) {
    std::lock_guard lock(mutex_);
    remaining_ += weight;
  }
  [[nodiscard]] Ticket Try(uint64_t weight) {
    std::lock_guard lock(mutex_);
    if (!slots_ || weight > remaining_) return {nullptr, 0};
    --slots_;
    remaining_ -= weight;
    return {this, weight};
  }

 private:
  void Release(uint64_t weight) {
    std::lock_guard lock(mutex_);
    ++slots_;
    remaining_ += weight;
  }
  std::mutex mutex_;    // Protects both counters as a single admission decision.
  uint32_t slots_;      // Remaining concurrent operations.
  uint64_t remaining_;  // Available weight, in caller-defined units.
};
}  // namespace neofs::components
