#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <vector>

namespace neofs {
// An in-memory leaf for runs of a single file. Keep values opaque so the
// FileExtent codec and all of its validation stay on the normal paths.
// A different owner or a larger value falls back to the ordinary page.
class ExtentLeaf {
 public:
  static constexpr size_t kValueLimit = 31;
  struct Row {
    uint64_t block;  // Logical starting block within the owner file. Block zero normally lives in the inode.
    // Three fixed-width integers and a variable-length byte count fit here.
    char data[kValueLimit];  // Owned FileExtent bytes without the enclosing page record header.
    uint8_t length;          // Number of initialized bytes in data, independent of the file range length.

    std::string_view Value() const { return {data, length}; }
  };
  explicit ExtentLeaf(uint64_t owner) : owner_(owner) {}
  uint64_t Owner() const { return owner_; }
  size_t size() const { return rows_.size(); }
  size_t StorageBytes() const { return rows_.capacity() * sizeof(Row); }
  const auto& Rows() const { return rows_; }
  auto Lower(uint64_t block) const {
    return std::lower_bound(rows_.begin(), rows_.end(), block,
                            [](const Row& row, uint64_t b) { return row.block < b; });
  }
  const Row* Find(uint64_t block) const;
  const Row* Floor(uint64_t block) const;
  void Reserve(size_t n) { rows_.reserve(n); }
  // Reject oversize values or missing deletions without changing the leaf.
  bool Set(uint64_t block, std::optional<std::string_view> value);
  // Excludes the first key, which uses the page's lower bound as its prefix.
  size_t BodyBytes() const { return body_; }

 private:
  uint64_t owner_;         // One inode for all numeric subkeys in this leaf.
  size_t body_ = 0;        // Serialized records and adjacent-name costs in bytes, excluding the first name.
  std::vector<Row> rows_;  // Ordered by block. Structural edits invalidate borrowed row pointers.
};

// Only private edits carry a change set. It survives repeated staging in one
// commit group but never enters the immutable cache or the journal format.
class ExtentEdit {
 public:
  explicit ExtentEdit(const ExtentLeaf& base) : leaf_(base) {}
  const ExtentLeaf& Image() const { return leaf_; }
  const auto& Touched() const { return touched_; }
  bool Set(uint64_t block, std::optional<std::string_view> value);

 private:
  ExtentLeaf leaf_;                // Private current image for one original page interval.
  std::vector<uint64_t> touched_;  // Sorted unique block starts edited since the last commit, including erasures.
};
}  // namespace neofs
