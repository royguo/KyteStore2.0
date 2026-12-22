#include "index/extent_leaf.h"

#include <bit>
#include <cstring>

#include "index/page.h"

namespace neofs {
const ExtentLeaf::Row* ExtentLeaf::Find(uint64_t block) const {
  auto it = Lower(block);
  return it != rows_.end() && it->block == block ? &*it : nullptr;
}
const ExtentLeaf::Row* ExtentLeaf::Floor(uint64_t block) const {
  auto it = Lower(block);
  if (it != rows_.end() && it->block == block) return &*it;
  return it == rows_.begin() ? nullptr : &*std::prev(it);
}

bool ExtentLeaf::Set(uint64_t block, std::optional<std::string_view> value) {
  if (value && value->size() > kValueLimit) return false;
  auto it = rows_.empty() || rows_.back().block < block ? rows_.end() : Lower(block);
  const bool exists = it != rows_.end() && it->block == block;
  if (!exists && !value) return false;
  // An insert replaces at most one adjacent prefix with two. A deletion
  // reverses this adjustment. The first name is charged by PageBytes.
  if (exists != value.has_value()) {
    auto cost = [](uint64_t a, uint64_t b) -> size_t { return 2 + 8 - std::countl_zero(a ^ b) / 8; };
    auto next = exists ? std::next(it) : it;
    size_t extra = Encoder::VarBytes(kExtents) + 2;
    if (it != rows_.begin()) extra += cost(std::prev(it)->block, block);
    if (next != rows_.end()) extra += cost(block, next->block);
    if (it != rows_.begin() && next != rows_.end()) extra -= cost(std::prev(it)->block, next->block);
    if (exists) {
      body_ -= extra + it->length;
      rows_.erase(it);
      return true;
    }
    it = rows_.insert(it, Row{block, {}, 0});
    body_ += extra;
  }
  const auto index = it - rows_.begin();
  auto& row = rows_[index];
  body_ -= row.length;
  row.length = value->size();
  body_ += row.length;
  if (row.length) std::memcpy(row.data, value->data(), row.length);
  return true;
}
bool ExtentEdit::Set(uint64_t block, std::optional<std::string_view> value) {
  if (!leaf_.Set(block, value)) return false;
  auto pos = std::lower_bound(touched_.begin(), touched_.end(), block);
  if (pos == touched_.end() || *pos != block) touched_.insert(pos, block);
  return true;
}
}  // namespace neofs
