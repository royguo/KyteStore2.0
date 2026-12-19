#pragma once

#include <algorithm>
#include <atomic>
#include <cstring>
#include <memory>
#include <new>

#include "components/admission.h"
#include "neofs/sdk/types.h"

namespace neofs::sdk::internal {
// A client owns two pools so a stalled reader cannot starve all writers.
// Under memory pressure a stream falls back to smaller windows or direct IO.
class StreamBudget {
 public:
  void Configure(uint64_t bytes, uint32_t target, components::Admission& work) {
    work_ = &work;
    available_.store(bytes, std::memory_order_relaxed);
    target_ = target;
  }
  uint32_t Target() const { return target_; }
  bool Acquire(uint32_t bytes) {
    auto left = available_.load(std::memory_order_relaxed);
    while (left >= bytes) {
      if (available_.compare_exchange_weak(left, left - bytes, std::memory_order_relaxed)) {
        if (work_->ReserveBytes(bytes)) return true;
        available_.fetch_add(bytes, std::memory_order_relaxed);
        return false;
      }
    }
    return false;
  }
  void Release(uint32_t bytes) {
    work_->ReturnBytes(bytes);
    available_.fetch_add(bytes, std::memory_order_relaxed);
  }

 private:
  components::Admission* work_ = nullptr;  // Owned by the opening SDK.
  std::atomic<uint64_t> available_{0};     // Unreserved bytes.
  uint32_t target_ = 0;                    // Per-stream ceiling.
};

class StreamReservation {
 public:
  explicit StreamReservation(StreamBudget& budget) : budget_(budget) {}
  StreamReservation(const StreamReservation&) = delete;
  ~StreamReservation() { Resize(0); }
  uint32_t Size() const { return bytes_; }
  uint32_t Target() const { return budget_.Target(); }
  bool Resize(uint32_t bytes) {
    if (bytes > bytes_ && !budget_.Acquire(bytes - bytes_)) return false;
    if (bytes < bytes_) budget_.Release(bytes_ - bytes);
    bytes_ = bytes;
    return true;
  }

 private:
  StreamBudget& budget_;  // Shared by all streams of this direction.
  uint32_t bytes_ = 0;    // Charged until the buffer is destroyed.
};

class WriteBuffer {
 public:
  explicit WriteBuffer(StreamBudget& budget) : reservation_(budget) {}
  void Start(uint64_t position) { skew_ = position % kMaxFileBytes; }
  void Advance(size_t n) { Start(skew_ + n); }
  uint32_t Pending() const { return used_; }

  Status Drain(auto&& submit) {
    const auto n = used_;
    // Forget the prefix before submission. A missing acknowledgement must
    // never cause Close to append these bytes for a second time.
    used_ = 0;
    return n ? Send({data_.get(), n}, submit) : Status{};
  }

  Status Write(std::string_view input, auto&& submit) {
    while (!input.empty()) {
      const auto target = reservation_.Target();
      if (!target) return Send(input, submit);
      if (!used_ && input.size() >= (skew_ ? kMaxFileBytes - skew_ : target)) {
        // Finish a partial extent once, then bypass the buffer for aligned runs.
        const auto n = skew_ ? kMaxFileBytes - skew_ : input.size() - input.size() % kMaxFileBytes;
        auto s = Send(input.substr(0, n), submit);
        if (!s.ok()) return s;
        input.remove_prefix(n);
        continue;
      }
      if (input.size() > reservation_.Size() - used_) Grow(input.size());
      if (!reservation_.Size()) return Send(input, submit);
      const auto limit = skew_ ? kMaxFileBytes - skew_ : reservation_.Size();
      const auto n = std::min<size_t>(input.size(), limit - used_);
      std::memcpy(data_.get() + used_, input.data(), n);
      used_ += n;
      input.remove_prefix(n);
      if (used_ == limit && (skew_ || used_ == target || !n)) {
        auto s = Drain(submit);
        if (!s.ok()) return s;
      }
    }
    return {};
  }

 private:
  Status Send(std::string_view bytes, auto& submit) {
    Advance(bytes.size());
    return submit(bytes);
  }
  bool Reserve(uint32_t size) {
    const auto old = reservation_.Size();
    if (old >= size) return true;
    if (!reservation_.Resize(size)) return false;
    std::unique_ptr<char[]> next(new (std::nothrow) char[size]);
    if (!next) {
      reservation_.Resize(old);
      return false;
    }
    if (used_) std::memcpy(next.get(), data_.get(), used_);
    data_ = std::move(next);
    return true;
  }
  void Grow(size_t incoming) {
    constexpr uint32_t medium = 64 << 10;
    if (!skew_ && (used_ >= kMaxFileBytes || incoming > kMaxFileBytes - used_)) {
      const auto target = reservation_.Target();
      if ((used_ >= medium || incoming > medium - used_) && Reserve(target)) return;
      if (Reserve(std::min(medium, target))) return;
    }
    Reserve(kMaxFileBytes);
  }

  StreamReservation reservation_;  // Exact allocated output capacity.
  std::unique_ptr<char[]> data_;   // Lazily allocated for short writes only.
  uint32_t used_ = 0;              // Bytes not yet submitted.
  uint32_t skew_ = 0;              // Submitted position within an extent block.
};
}  // namespace neofs::sdk::internal
