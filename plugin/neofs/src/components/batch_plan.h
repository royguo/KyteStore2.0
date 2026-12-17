#pragma once

#include <algorithm>
#include <cstddef>
#include <map>
#include <span>
#include <vector>

namespace neofs::components {
// Original positions make it possible to scatter replies without copying keys or payloads.
// Offer one slice from each partition before scheduling another slice from a busy partition.
template <typename Key>
class BatchPlan {
 public:
  struct Part {
    Key key;                          // Partition selected by the caller.
    std::span<const size_t> indices;  // Input positions in plan order. Valid while the plan is unchanged.
  };
  void Add(Key key, size_t index) { groups_[key].push_back(index); }
  // Reorder only indices. Reject equivalent keys within a partition before splitting,
  // so independent workers cannot race on two versions of the same input.
  template <typename Less>
  bool SortUnique(Less less) {
    for (auto& [key, items] : groups_) {
      std::sort(items.begin(), items.end(), less);
      for (size_t i = 1; i < items.size(); ++i)
        if (!less(items[i - 1], items[i])) return false;
    }
    return true;
  }
  // Already deduplicated reads only benefit from reordering when a partition spans multiple slices.
  void SortSplitGroups(size_t limit, auto less) {
    for (auto& [key, items] : groups_)
      if (items.size() > limit) std::sort(items.begin(), items.end(), less);
  }
  // Separate classes only after duplicate detection, retaining locality within each class.
  void Partition(auto first) {
    for (auto& [key, items] : groups_) std::stable_partition(items.begin(), items.end(), first);
  }
  std::vector<Part> Split(size_t limit) const& {
    return Split(limit, limit, [](size_t) { return size_t{1}; });
  }
  // Pack each partition under both limits without disturbing its order. Return no
  // slices if even one item cannot fit, so the caller cannot dispatch a prefix.
  template <typename Weight>
  std::vector<Part> Split(size_t limit, size_t budget, Weight weight) const& {
    std::vector<Part> parts;
    if (!limit || groups_.empty()) return parts;
    size_t n = 0;
    for (const auto& [key, items] : groups_) n += 1 + (items.size() - 1) / limit;
    parts.reserve(n);
    for (const auto& [key, items] : groups_) parts.push_back({key, items});
    for (size_t i = 0; i < parts.size(); ++i) {
      const auto indices = parts[i].indices;
      size_t used = 0, count = 0;
      while (count < std::min(indices.size(), limit)) {
        const size_t cost = weight(indices[count]);
        if (cost > budget - used) break;
        used += cost;
        ++count;
      }
      if (!count) return {};
      if (count == indices.size()) continue;
      parts[i].indices = indices.first(count);
      // A byte cut can grow parts beyond the count-only reservation.
      parts.push_back({parts[i].key, indices.subspan(count)});
    }
    return parts;
  }

 private:
  std::map<Key, std::vector<size_t>> groups_;  // Owns all index lists referenced by the slices.
};
}  // namespace neofs::components
