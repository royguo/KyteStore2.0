// Test a frozen column layout for the numeric boundaries of one extent table.
// The live index also handles mutations, nonnumeric keys and references to page locations.
#include <algorithm>
#include <bit>
#include <sdsl/int_vector.hpp>

#include "check.h"
#include "index/rows.h"

namespace neofs::test {
class PackedBoundaries {
 public:
  explicit PackedBoundaries(const std::vector<Position>& keys) {
    uint64_t max_block = 0;
    CHECK(std::is_sorted(keys.begin(), keys.end()));
    for (const auto& key : keys) {
      CHECK(NumericKey(key.name));
      max_block = std::max(max_block, NumberAt(key.name, 9));
    }
    ids_ = sdsl::int_vector<>(keys.size(), 0, Width(keys.empty() ? 0 : keys.back().rank));
    blocks_ = sdsl::int_vector<>(keys.size(), 0, Width(max_block));
    for (size_t i = 0; i < keys.size(); ++i) {
      ids_[i] = keys[i].rank;
      blocks_[i] = NumberAt(keys[i].name, 9);
    }
  }

  // Like the extent index, take the predecessor in this table, even if a page starts on an earlier inode.
  // An upper bound of zero means that no page can cover this key.
  size_t UpperBound(uint64_t inode, uint64_t block) const {
    size_t lo = 0, hi = ids_.size();
    while (lo < hi) {
      const auto mid = lo + (hi - lo) / 2;
      const auto id = ids_[mid];
      if (id < inode || (id == inode && blocks_[mid] <= block))
        lo = mid + 1;
      else
        hi = mid;
    }
    return lo;
  }
  size_t ColumnBytes() const { return (ids_.bit_capacity() + blocks_.bit_capacity()) / 8; }

 private:
  static uint8_t Width(uint64_t value) { return std::max<unsigned>(1, std::bit_width(value)); }
  sdsl::int_vector<> ids_;     // Inode at each sorted page boundary.
  sdsl::int_vector<> blocks_;  // First logical 4 KiB block at that boundary.
};

static size_t CheckBounds(const std::vector<Position>& keys) {
  PackedBoundaries packed(keys);
  auto check = [&](uint64_t id, uint64_t block) {
    const auto it = std::upper_bound(keys.begin(), keys.end(), NumberKey(id, block));
    CHECK(packed.UpperBound(id, block) == static_cast<size_t>(it - keys.begin()));
  };
  check(0, 0);
  check(UINT64_MAX, UINT64_MAX);
  for (const auto& key : keys) {
    const auto block = NumberAt(key.name, 9);
    check(key.rank, block);
    if (block) check(key.rank, block - 1);
    if (block < UINT64_MAX) check(key.rank, block + 1);
    if (key.rank) check(key.rank - 1, UINT64_MAX);
  }
  return packed.ColumnBytes();
}
}  // namespace neofs::test

int main() {
  using namespace neofs;
  test::CheckBounds({});
  test::CheckBounds({NumberKey(0)});
  test::CheckBounds({NumberKey(1), NumberKey(1, UINT64_MAX), NumberKey(UINT64_MAX, UINT64_MAX)});
  // Sample four boundaries per fragmented file, including one near the end of a 16 MiB file.
  std::vector<Position> keys;
  for (uint64_t i = 0; i < 16384; ++i) {
    const auto inode = (((1ULL << 28) + i) << 16) | 5;
    for (uint64_t block : {1, 256, 768, 4095}) keys.push_back(NumberKey(inode, block));
  }
  const auto bytes = test::CheckBounds(keys);
  const auto pairs = keys.size() * 2 * sizeof(uint64_t);
  CHECK(bytes < pairs);
  std::printf("boundaries=%zu column_bytes=%zu uint64_pair_bytes=%zu\n", keys.size(), bytes, pairs);
}
