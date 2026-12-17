#pragma once

#include <algorithm>
#include <iterator>
#include <map>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace neofs::components {
// Two-level sorted map. Only the minimum of a block needs a tree node.
// Inserting or deleting a key invalidates iterators. Replacing a mapped value
// preserves them. Never change the key through a mutable iterator.
template <class Key, class Value, size_t Limit = 64>
class BlockMap {
  static_assert(Limit >= 8 && Limit % 4 == 0);
  using Row = std::pair<Key, Value>;
  using Block = std::vector<Row>;
  using Tree = std::map<Key, Block>;
  template <bool Const>
  class Cursor {
    using Outer = std::conditional_t<Const, typename Tree::const_iterator, typename Tree::iterator>;
    friend class BlockMap;
    friend class Cursor<true>;
    Cursor(Outer it, size_t slot) : it_(it), slot_(slot) {}

   public:
    using value_type = Row;
    using reference = std::conditional_t<Const, const Row&, Row&>;
    using pointer = std::conditional_t<Const, const Row*, Row*>;
    using iterator_category = std::bidirectional_iterator_tag;
    using difference_type = std::ptrdiff_t;
    Cursor() = default;
    template <bool C>
      requires(Const && !C)
    Cursor(const Cursor<C>& other) : it_(other.it_), slot_(other.slot_) {}
    pointer operator->() const { return &it_->second[slot_]; }
    reference operator*() const { return it_->second[slot_]; }
    bool operator==(const Cursor&) const = default;
    Cursor& operator++() {
      if (++slot_ == it_->second.size()) {
        ++it_;
        slot_ = 0;
      }
      return *this;
    }
    Cursor operator++(int) {
      auto old = *this;
      ++*this;
      return old;
    }
    Cursor& operator--() {
      if (!slot_) slot_ = (--it_)->second.size();
      --slot_;
      return *this;
    }
    Cursor operator--(int) {
      auto old = *this;
      --*this;
      return old;
    }

   private:
    Outer it_{};       // Block or the outer end sentinel.
    size_t slot_ = 0;  // Row in that block, zero for end.
  };

 public:
  using iterator = Cursor<false>;
  using const_iterator = Cursor<true>;
  auto begin() { return iterator(blocks_.begin(), 0); }
  auto end() { return iterator(blocks_.end(), 0); }
  auto begin() const { return const_iterator(blocks_.begin(), 0); }
  auto end() const { return const_iterator(blocks_.end(), 0); }
  auto cbegin() const { return begin(); }
  auto cend() const { return end(); }
  size_t size() const { return size_; }
  bool empty() const { return !size_; }
  auto lower_bound(const Key& k) const { return Bound<false>(blocks_, k); }
  auto upper_bound(const Key& k) const { return Bound<true>(blocks_, k); }
  auto find(const Key& k) const { return Find(blocks_, k); }
  auto find(const Key& k) { return Find(blocks_, k); }
  bool contains(const Key& k) const { return find(k) != end(); }
  Value& at(const Key& k) {
    auto it = find(k);
    if (it == end()) throw std::out_of_range("missing block key");
    return it->second;
  }
  Value& operator[](const Key& key) { return try_emplace(key).first->second; }
  std::pair<iterator, bool> try_emplace(const Key& key) {
    auto outer = blocks_.empty() ? blocks_.try_emplace(key).first : Locate(blocks_, key);
    auto& rows = outer->second;
    auto pos = Lower(rows, key);
    auto i = static_cast<size_t>(pos - rows.begin());
    if (pos != rows.end() && !(key < pos->first)) return {{outer, i}, false};
    if (rows.size() == Limit) {
      Block right;
      right.reserve(Limit / 2 + 4);
      auto mid = rows.begin() + Limit / 2;
      right.assign(std::make_move_iterator(mid), std::make_move_iterator(rows.end()));
      rows.erase(mid, rows.end());
      auto next = blocks_.emplace_hint(std::next(outer), right.front().first, std::move(right));
      Repack(rows);
      // The element at the old midpoint belongs to the right half. An
      // insertion immediately before it still belongs at the end of the left.
      if (i > Limit / 2) {
        outer = next;
        i -= Limit / 2;
      }
    }
    auto& block = outer->second;
    if (block.size() == block.capacity()) block.reserve(block.size() + 4);
    block.emplace(block.begin() + i, key, Value{});
    if (i == 0 && block.size() > 1) outer = Rekey(outer);
    ++size_;
    return {{outer, i}, true};
  }
  size_t erase(const Key& key) {
    auto p = find(key);
    if (p == end()) return 0;
    --size_;
    auto outer = p.it_;
    auto& rows = outer->second;
    rows.erase(rows.begin() + p.slot_);
    if (rows.empty()) {
      blocks_.erase(outer);
      return 1;
    }
    if (p.slot_ == 0) outer = Rekey(outer);
    if (rows.size() < Limit / 4 && blocks_.size() > 1) {
      auto left = outer == blocks_.begin() ? outer : std::prev(outer);
      auto right = std::next(left);
      if (left->second.size() + right->second.size() <= Limit * 3 / 4) {
        auto& lo = left->second;
        auto& hi = right->second;
        lo.reserve(lo.size() + hi.size());
        lo.insert(lo.end(), std::make_move_iterator(hi.begin()), std::make_move_iterator(hi.end()));
        blocks_.erase(right);
        return 1;
      }
    }
    if (rows.size() + 8 < rows.capacity()) Repack(rows);
    return 1;
  }

 private:
  // Limit unused space after a split or a long run of removals.
  static void Repack(Block& rows) {
    Block small;
    small.reserve(rows.size() + 4);
    small.assign(std::make_move_iterator(rows.begin()), std::make_move_iterator(rows.end()));
    rows.swap(small);
  }
  auto Rekey(typename Tree::iterator at) {
    auto node = blocks_.extract(at);
    node.key() = node.mapped().front().first;
    return blocks_.insert(std::move(node)).position;
  }
  static auto Locate(auto& tree, const Key& key) {
    auto it = tree.upper_bound(key);
    return it == tree.begin() ? it : std::prev(it);
  }
  static auto Lower(auto& block, const Key& key) {
    return std::lower_bound(block.begin(), block.end(), key,
                            [](const Row& row, const Key& k) { return row.first < k; });
  }
  template <bool Upper, class T>
  static auto Bound(T& tree, const Key& key) {
    auto it = Locate(tree, key);
    size_t slot = 0;
    if (it != tree.end()) {
      auto& block = it->second;
      auto p = Upper ? std::upper_bound(block.begin(), block.end(), key,
                                        [](const Key& k, const Row& row) { return k < row.first; })
                     : Lower(block, key);
      if (p == block.end())
        ++it;
      else
        slot = p - block.begin();
    }
    return Cursor<std::is_const_v<T>>(it, slot);
  }
  static auto Find(auto& tree, const Key& key) {
    auto it = Bound<false>(tree, key);
    if (it.it_ != tree.end() && key < it->first) return decltype(it)(tree.end(), 0);
    return it;
  }
  Tree blocks_;      // Inclusive lower bounds with a contiguous array per range.
  size_t size_ = 0;  // Total rows, excluding duplicate routing keys.
};
}  // namespace neofs::components
