#pragma once

#include <algorithm>
#include <memory>
#include <string_view>
#include <vector>

namespace kytestore::tree::detail {
// A two-level, memory-resident routing index. Both levels route by the
// inclusive lower fence. Sharing a whole branch avoids copying every leaf
// reference in a large tree for a small write. Only a private builder appends.
template <class Slot>
class Directory {
  static constexpr size_t kFanout = 64;
  using Group = std::vector<Slot>;
  struct Branch {
    size_t first;                     // Absolute ordinal within this snapshot.
    std::shared_ptr<Group> children;  // Immutable once shared.
  };
  void Grow() {
    nodes_.push_back({count_, std::make_shared<Group>()});
    nodes_.back().children->reserve(kFanout);
    writable_ = true;
  }
  const Branch& At(size_t i) const {
    auto it = std::upper_bound(nodes_.begin(), nodes_.end(), i, [](size_t n, const auto& b) { return n < b.first; });
    return *std::prev(it);
  }

 public:
  Directory() = default;
  Directory(const Directory&) = delete;
  Directory& operator=(const Directory&) = delete;

  // Monotonic edits can continue in the same branch. Crossing a gap
  // still costs at most a binary search, even in a sparsely edited tree.
  struct Cursor {
    size_t branch = 0;  // Lower bound in the immutable directory.
    size_t child = 0;   // Lower bound inside that branch.
  };
  struct Location {
    size_t page;            // Absolute leaf ordinal.
    const Slot& slot;       // Owned by the caller's snapshot.
    std::string_view high;  // Exclusive next fence. Empty at the right edge.
  };
  Location Seek(std::string_view key, Cursor& cursor) const {
    if (cursor.branch + 1 < nodes_.size() && nodes_[cursor.branch + 1].children->front()->low <= key) {
      ++cursor.branch;
      if (cursor.branch + 1 < nodes_.size() && nodes_[cursor.branch + 1].children->front()->low <= key) {
        auto it = std::upper_bound(nodes_.begin() + cursor.branch + 1, nodes_.end(), key,
                                   [](auto k, auto& b) { return k < b.children->front()->low; });
        cursor.branch = it - nodes_.begin() - 1;
      }
      cursor.child = 0;
    }
    auto& branch = nodes_[cursor.branch];
    auto& children = *branch.children;
    auto found = std::upper_bound(children.begin() + cursor.child + 1, children.end(), key,
                                  [](auto k, auto& leaf) { return k < leaf->low; });
    cursor.child = found - children.begin() - 1;
    std::string_view high;
    if (found != children.end())
      high = (*found)->low;
    else if (cursor.branch + 1 < nodes_.size())
      high = nodes_[cursor.branch + 1].children->front()->low;
    return {branch.first + cursor.child, *std::prev(found), high};
  }
  std::pair<size_t, const Slot&> Find(std::string_view key) const {
    auto it = std::upper_bound(nodes_.begin(), nodes_.end(), key,
                               [](auto k, auto& b) { return k < b.children->front()->low; });
    auto& branch = *std::prev(it);
    auto& children = *branch.children;
    auto found =
        std::upper_bound(children.begin(), children.end(), key, [](auto k, auto& leaf) { return k < leaf->low; });
    return {branch.first + static_cast<size_t>(found - children.begin() - 1), *std::prev(found)};
  }
  size_t Locate(std::string_view key) const { return Find(key).first; }
  const Slot& operator[](size_t i) const {
    auto& b = At(i);
    return (*b.children)[i - b.first];
  }
  const Slot& back() const { return nodes_.back().children->back(); }
  size_t size() const { return count_; }
  bool empty() const { return !count_; }
  void reserve(size_t n) { nodes_.reserve(n / kFanout + 1); }
  void push_back(Slot leaf) {
    if (!writable_ || nodes_.back().children->size() == kFanout) Grow();
    nodes_.back().children->push_back(std::move(leaf));
    ++count_;
  }
  void Share(const Directory& prior, size_t start, size_t end) {
    while (start < end) {
      const auto& b = prior.At(start);
      auto& rows = *b.children;
      const size_t next = std::min(end, b.first + rows.size());
      if (start == b.first && next - start == rows.size() && rows.size() >= kFanout / 2) {
        nodes_.push_back({count_, b.children});
        writable_ = false;
        count_ += rows.size();
      } else {
        auto pos = start - b.first;
        auto stop = next - b.first;
        while (pos < stop) {
          if (!writable_ || nodes_.back().children->size() == kFanout) Grow();
          auto& target = *nodes_.back().children;
          auto n = std::min(stop - pos, kFanout - target.size());
          target.insert(target.end(), rows.begin() + pos, rows.begin() + pos + n);
          count_ += n;
          pos += n;
        }
      }
      start = next;
    }
  }
  struct Iterator {
    const Directory* directory;  // Valid for the enclosing immutable snapshot.
    size_t ordinal;              // End is size().
    auto& operator*() const { return (*directory)[ordinal]; }
    Iterator& operator++() {
      ++ordinal;
      return *this;
    }
    bool operator==(const Iterator&) const = default;
  };
  Iterator begin() const { return {this, 0}; }
  Iterator end() const { return {this, count_}; }

 private:
  bool writable_ = false;      // Only newly allocated branches may be extended.
  size_t count_ = 0;           // Total leaves, including empty intervals.
  std::vector<Branch> nodes_;  // Ordered internal level.
};
}  // namespace kytestore::tree::detail
