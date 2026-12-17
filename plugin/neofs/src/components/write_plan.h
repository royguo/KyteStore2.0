#pragma once

#include <algorithm>
#include <cstdint>
#include <optional>
#include <string_view>
#include <vector>

namespace neofs::components {
// Assign append offsets in submission order. Collapse identical positioned
// ranges inside one commit window before scheduling disjoint full blocks.
class WritePlan {
 public:
  struct Slice {
    uint64_t offset;         // Logical byte position fixed before sorting.
    std::string_view bytes;  // Borrowed until the caller stages this group.
    size_t order;            // One-based submission order for positioned IO. Zero preserves an append receipt.
  };

  WritePlan(uint64_t size, uint32_t block_bytes) : end_(size), block_(block_bytes) {}

  bool Add(std::optional<uint64_t> offset, std::string_view bytes, uint64_t& assigned) {
    const auto start = offset.value_or(end_);
    if (!block_ || bytes.empty() || start % block_ || bytes.size() % block_ || start > INT64_MAX ||
        bytes.size() > INT64_MAX - start)
      return false;
    slices_.push_back({start, bytes, offset ? slices_.size() + 1 : 0});
    assigned = start;
    end_ = std::max(end_, start + bytes.size());
    return true;
  }

  bool Order() {
    std::sort(slices_.begin(), slices_.end(), [](const Slice& a, const Slice& b) {
      if (a.offset != b.offset) return a.offset < b.offset;
      return a.order < b.order;
    });
    size_t kept = 0;
    for (const auto& next : slices_) {
      if (kept) {
        auto& last = slices_[kept - 1];
        if (last.offset == next.offset && last.order && next.order && last.bytes.size() == next.bytes.size()) {
          // No reader, append or lease operation can observe the superseded bytes.
          last = next;
          continue;
        }
        if (next.offset < last.offset + last.bytes.size()) return false;
      }
      slices_[kept++] = next;
    }
    slices_.resize(kept);
    return true;
  }

  const auto& Slices() const { return slices_; }
  uint64_t End() const { return end_; }

 private:
  uint64_t end_;               // Tentative EOF, including earlier positioned writes.
  const uint32_t block_;       // Alignment required for independent updates.
  std::vector<Slice> slices_;  // One descriptor per admitted request.
};
}  // namespace neofs::components
