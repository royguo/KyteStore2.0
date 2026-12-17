#pragma once

#include <algorithm>
#include <cstdint>
#include <memory>
#include <variant>
#include <vector>

namespace neofs::components {
// Nonempty disjoint half-open intervals. Range::Merge accepts compatible
// overlaps or neighbors in either order and leaves its receiver unchanged on
// failure. Keep the first interval inline. Split large arrays into sorted
// leaves so a random insertion cannot move the entire suffix of a large file.
template <class Range, size_t Limit = 128>
class IntervalIndex {
  static_assert(Limit >= 8);
  using Rows = std::vector<Range>;

 public:
  explicit IntervalIndex(Range initial) : rows_(initial) {}
  uint64_t StorageBytes() const {
    if (auto* rows = std::get_if<Rows>(&rows_)) return rows->capacity() * sizeof(Range);
    if (auto* pages = std::get_if<Large>(&rows_)) return (*pages)->StorageBytes();
    return 0;
  }
  uint64_t End() const {
    if (auto* one = std::get_if<Range>(&rows_)) return one->End();
    if (auto* rows = std::get_if<Rows>(&rows_)) return rows->back().End();
    return std::get<Large>(rows_)->leaves.back().back().End();
  }
  const Range* Find(uint64_t point) const {
    if (auto* one = std::get_if<Range>(&rows_)) return one->Begin() <= point && point < one->End() ? one : nullptr;
    auto* rows = std::get_if<Rows>(&rows_);
    if (!rows) {
      const auto& pages = *std::get<Large>(rows_);
      // A point on an exclusive end belongs to the following leaf. A fill
      // at that same coordinate must also consider merging with its left neighbor.
      if (point == UINT64_MAX) return nullptr;
      rows = &pages.leaves[pages.Locate(point + 1)];
    }
    auto after = std::upper_bound(rows->begin(), rows->end(), point,
                                  [](uint64_t p, const Range& row) { return p < row.Begin(); });
    if (after == rows->begin() || point >= (after - 1)->End()) return nullptr;
    return &*(after - 1);
  }

  bool Add(Range next) {
    if (auto* one = std::get_if<Range>(&rows_)) {
      if (one->Merge(next)) return true;
      if (next.End() <= one->Begin())
        rows_ = Rows{next, *one};
      else if (one->End() <= next.Begin())
        rows_ = Rows{*one, next};
      else
        return false;
      return true;
    }
    if (auto* large = std::get_if<Large>(&rows_)) {
      if (!(*large)->Add(next)) return false;
      if ((*large)->leaves.size() > 1) return true;
      Rows single = std::move((*large)->leaves.front());
      rows_ = std::move(single);
    } else {
      auto& rows = std::get<Rows>(rows_);
      size_t first, last;
      if (!Collect(rows, next, first, last)) return false;
      Replace(rows, first, last, next);
    }
    auto& rows = std::get<Rows>(rows_);
    if (rows.size() == 1) {
      Range single = rows.front();
      rows_ = single;
    } else if (rows.size() > Limit) {
      rows_ = std::make_unique<Pages>(rows);
    }
    return true;
  }

 private:
  // Plan the complete replacement before modifying any leaf. Incompatible
  // touching intervals stay separate. An incompatible overlap rejects the fill.
  static bool Collect(const Rows& rows, Range& next, size_t& first, size_t& last) {
    auto it = std::lower_bound(rows.begin(), rows.end(), next.Begin(),
                               [](const Range& row, uint64_t p) { return row.End() < p; });
    first = it - rows.begin();
    for (; it != rows.end() && it->Begin() <= next.End(); ++it) {
      if (next.Merge(*it)) continue;
      if (it->Begin() == next.End()) break;
      if (it->End() != next.Begin()) return false;
      ++first;
    }
    last = it - rows.begin();
    return true;
  }
  static void Replace(Rows& rows, size_t first, size_t last, Range next) {
    if (first == last) {
      rows.insert(rows.begin() + first, next);
    } else {
      rows[first] = next;
      rows.erase(rows.begin() + first + 1, rows.begin() + last);
    }
  }

  struct Pages {
    explicit Pages(const Rows& rows) { Split(0, rows); }
    uint64_t StorageBytes() const { return sizeof(Pages) + leaves.capacity() * sizeof(Rows) + slots * sizeof(Range); }
    size_t Locate(uint64_t point) const {
      // A fill starting exactly at a boundary must consider its left neighbor.
      auto it = std::lower_bound(leaves.begin(), leaves.end(), point,
                                 [](const Rows& rows, uint64_t p) { return rows.back().End() < p; });
      return std::min<size_t>(it - leaves.begin(), leaves.size() - 1);
    }
    bool Add(Range next) {
      const auto start = Locate(next.Begin());
      auto& left = leaves[start];
      size_t first, last;
      if (!Collect(left, next, first, last)) return false;
      // Each additional leaf can contribute only a prefix. Fully covered
      // interior leaves can be retired without copying their contents.
      size_t end = start;
      while (end + 1 < leaves.size() && leaves[end + 1].front().Begin() <= next.End()) {
        size_t begin, stop;
        if (!Collect(leaves[end + 1], next, begin, stop)) return false;
        if (!stop) break;
        last = stop;
        ++end;
      }
      slots -= left.capacity();
      if (start == end) {
        if (first == last && left.size() == left.capacity()) left.reserve(left.size() + 8);
        Replace(left, first, last, next);
      } else {
        const auto& right = leaves[end];
        left.erase(left.begin() + first, left.end());
        left.push_back(next);
        left.insert(left.end(), right.begin() + last, right.end());
        for (size_t i = start + 1; i <= end; ++i) slots -= leaves[i].capacity();
        leaves.erase(leaves.begin() + start + 1, leaves.begin() + end + 1);
      }
      if (left.size() <= Limit) {
        slots += left.capacity();
      } else {
        Rows full = std::move(left);
        leaves.erase(leaves.begin() + start);
        Split(start, full);
      }
      return true;
    }
    void Split(size_t at, const Rows& rows) {
      auto mid = rows.begin() + rows.size() / 2;
      auto left = leaves.emplace(leaves.begin() + at, rows.begin(), mid);
      slots += left->capacity();
      auto right = leaves.emplace(left + 1, mid, rows.end());
      slots += right->capacity();
    }
    std::vector<Rows> leaves;  // Disjoint sorted ranges, indexed by each leaf's last endpoint.
    size_t slots = 0;          // Sum of allocated interval slots, including unused capacity.
  };
  using Large = std::unique_ptr<Pages>;
  std::variant<Range, Rows, Large> rows_;  // Inline interval, one array or an index of bounded leaves.
};
}  // namespace neofs::components
