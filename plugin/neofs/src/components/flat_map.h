#pragma once

#include <algorithm>
#include <iterator>
#include <memory>
#include <utility>
#include <vector>

namespace neofs::components {
// A small ordered map for private edits. Structural changes invalidate iterators.
// Only mapped values may be modified through an iterator. Use erase and emplace to change keys.
template <class Key, class Value, class Alloc = std::allocator<std::pair<Key, Value>>>
class FlatMap {
  using Rows = std::vector<std::pair<Key, Value>, Alloc>;

 public:
  using iterator = typename Rows::iterator;
  using const_iterator = typename Rows::const_iterator;

  FlatMap() = default;
  explicit FlatMap(const Alloc& alloc) : rows_(alloc) {}
  auto begin() { return rows_.begin(); }
  auto end() { return rows_.end(); }
  auto begin() const { return rows_.begin(); }
  auto end() const { return rows_.end(); }
  auto rbegin() const { return rows_.rbegin(); }
  bool empty() const { return rows_.empty(); }
  size_t size() const { return rows_.size(); }
  void reserve(size_t count) { rows_.reserve(count); }
  size_t StorageBytes() const { return rows_.capacity() * sizeof(typename Rows::value_type); }
  bool operator==(const FlatMap&) const = default;

  auto lower_bound(const Key& key) { return Lower(rows_, key); }
  auto lower_bound(const Key& key) const { return Lower(rows_, key); }
  auto upper_bound(const Key& key) const {
    return std::upper_bound(begin(), end(), key, [](const Key& k, const auto& row) { return k < row.first; });
  }
  auto find(const Key& key) { return Find(rows_, key); }
  auto find(const Key& key) const { return Find(rows_, key); }
  std::pair<iterator, bool> emplace(Key key, Value value) {
    auto it = empty() || rows_.back().first < key ? end() : lower_bound(key);
    if (it != end() && !(key < it->first)) return {it, false};
    return {rows_.emplace(it, std::move(key), std::move(value)), true};
  }
  Value& operator[](Key key) { return emplace(std::move(key), Value{}).first->second; }
  void erase(iterator it) { rows_.erase(it); }
  size_t erase(const Key& key) {
    auto it = find(key);
    if (it == end()) return 0;
    erase(it);
    return 1;
  }
  FlatMap SplitOff(iterator mid) {
    FlatMap right(rows_.get_allocator());
    right.rows_.assign(std::make_move_iterator(mid), std::make_move_iterator(end()));
    rows_.erase(mid, end());
    return right;
  }

 private:
  static auto Lower(auto& rows, const Key& key) {
    return std::lower_bound(rows.begin(), rows.end(), key, [](const auto& row, const Key& k) { return row.first < k; });
  }
  static auto Find(auto& rows, const Key& key) {
    auto it = Lower(rows, key);
    return it == rows.end() || key < it->first ? rows.end() : it;
  }

  Rows rows_;  // Contiguous ownership of keys and values, sorted by key.
};
}  // namespace neofs::components
