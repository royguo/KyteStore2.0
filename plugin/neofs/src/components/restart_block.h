#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace neofs::components {
// Immutable sorted binary keys. A caller supplies a deterministic rank and breaks ties by
// the entire key. Every group starts with a full key. Other keys share a prefix with that key
// so an exact lookup needs neither a temporary string nor decoding unrelated values.
// This is private process memory. Never use this representation as a wire or disk format.
template <size_t Stride>
class RestartBlock {
  static_assert(Stride > 0);

 public:
  explicit RestartBlock(size_t count = 0, size_t hint = 0) {
    anchors_.reserve(count / Stride + (count % Stride != 0));
    bytes_.reserve(hint);
  }

  // Predict the exact append length before the value bytes become available.
  // The caller keeps the key storage alive until the group ends.
  class Layout {
   public:
    void Add(std::string_view key, size_t length) {
      Validate(bytes_, key.size(), length);
      if (count_ % Stride == 0) base_ = key;
      bytes_ += 4 + key.size() - (count_ % Stride ? Shared(base_, key) : 0) + length;
      ++count_;
    }
    RestartBlock Reserve() const { return RestartBlock(count_, bytes_); }

   private:
    std::string_view base_;  // First key of the current group, borrowed during planning.
    size_t count_ = 0;       // Planned rows.
    size_t bytes_ = 0;       // Planned byte stream, excluding anchors.
  };
  // Append in strictly increasing (rank, key) order. Both byte ranges are copied.
  void Append(uint64_t rank, std::string_view key, std::string_view value) {
    Validate(bytes_.size(), key.size(), value.size());
    size_t shared = 0;
    if (size_ % Stride == 0) {
      anchors_.push_back({rank, static_cast<uint32_t>(bytes_.size())});
    } else {
      shared = Shared(First(anchors_.back()), key);
    }
    bytes_.push_back(static_cast<char>(shared));
    bytes_.push_back(static_cast<char>(key.size() - shared));
    auto length = static_cast<uint16_t>(value.size());
    bytes_.append(reinterpret_cast<const char*>(&length), sizeof(length));
    bytes_.append(key.substr(shared));
    bytes_.append(value);
    ++size_;
  }
  void Compact() { bytes_.shrink_to_fit(); }
  size_t size() const { return size_; }
  size_t StorageBytes() const {
    return anchors_.capacity() * sizeof(Anchor) +
           (bytes_.capacity() > std::string{}.capacity() ? bytes_.capacity() + 1 : 0);
  }

  // A returned view lives until the block is modified or destroyed. The rank alone
  // never proves equality, including when a collision crosses a restart boundary.
  bool Find(uint64_t rank, std::string_view key, std::string_view& out) const {
    auto it = After(rank, key);
    if (it == anchors_.begin()) return false;
    const auto end = it == anchors_.end() ? bytes_.size() : it->offset;
    const auto& anchor = *--it;
    auto base = First(anchor);
    for (size_t at = anchor.offset; at < end;) {
      auto row = Next(at);
      if (row.prefix + row.tail.size() == key.size() && key.substr(row.prefix) == row.tail &&
          key.substr(0, row.prefix) == base.substr(0, row.prefix)) {
        out = row.value;
        return true;
      }
    }
    return false;
  }

  template <class Visitor>
  void Visit(Visitor visit) const {
    VisitWhile(0, [&](auto prefix, auto tail, auto value) {
      visit(prefix, tail, value);
      return true;
    });
  }
  // Start at the last anchor at or below the target. The consumer resolves
  // the exact boundary in the first group. Returning false stops the scan.
  template <class Visitor>
  bool VisitFrom(uint64_t rank, std::string_view key, Visitor visit) const {
    auto it = After(rank, key);
    return VisitWhile(it == anchors_.begin() ? 0 : std::prev(it)->offset, visit);
  }

 private:
  auto After(uint64_t rank, std::string_view key) const {
    return std::upper_bound(anchors_.begin(), anchors_.end(), rank,
                            [&](uint64_t r, const Anchor& a) { return r < a.rank || (r == a.rank && key < First(a)); });
  }
  template <class Visitor>
  bool VisitWhile(size_t start, Visitor visit) const {
    std::string_view base;
    for (size_t at = start, i = 0; at < bytes_.size(); ++i) {
      auto row = Next(at);
      if (i % Stride == 0) base = row.tail;
      if (!visit(base.substr(0, row.prefix), row.tail, row.value)) return false;
    }
    return true;
  }
  static void Validate(size_t offset, size_t key, size_t value) {
    if (key > UINT8_MAX || value > UINT16_MAX || offset > UINT32_MAX - 4 - key - value)
      throw std::length_error("restart block field exceeds its in-memory limit");
  }
  static size_t Shared(std::string_view base, std::string_view key) {
    size_t shared = 0;
    while (shared < key.size() && shared < base.size() && base[shared] == key[shared]) ++shared;
    return shared;
  }
  struct Anchor {
    uint64_t rank;    // Rank of the first key in this group.
    uint32_t offset;  // Start of its unshared key record in bytes_.
  };
  struct Row {
    size_t prefix;           // Bytes borrowed from this group's first key.
    std::string_view tail;   // Unshared key suffix.
    std::string_view value;  // Borrowed opaque value.
  };
  Row Next(size_t& at) const {
    const char* p = bytes_.data() + at;
    const auto tail = static_cast<uint8_t>(p[1]);
    uint16_t length;
    std::memcpy(&length, p + 2, sizeof(length));
    at += 4 + tail + length;
    return {static_cast<uint8_t>(*p), {p + 4, tail}, {p + 4 + tail, length}};
  }
  std::string_view First(const Anchor& anchor) const {
    size_t at = anchor.offset;
    return Next(at).tail;
  }
  std::vector<Anchor> anchors_;  // One binary search entry per group.
  std::string bytes_;            // Owned record bytes, without pointers into the source.
  size_t size_ = 0;              // Appended row count.
};
}  // namespace neofs::components
