#pragma once

#include "components/restart_block.h"
#include "index/page.h"

namespace neofs {
// Construct only from committed pages. Pending large strings have no stable extent yet.
// Prefix compression and the sparse search directory are independent of the durable codec.
class CompactPage {
 public:
  explicit CompactPage(const Page& page);
  // Reserve before the journal decides whether a delta fits. Its final addresses
  // have fixed width, so assigning extents must not change the allocation.
  static CompactPage Reserve(const Page& page);
  void Fill(const Page& page);
  size_t size() const { return block_.size(); }
  size_t StorageBytes() const { return block_.StorageBytes(); }
  bool Find(const Position& key, RecordView& out) const;
  bool NumericFloor(const Position& key, uint64_t& sub, RecordView& out) const;
  void Expand(Page& out) const;
  bool AppendAfter(const Position& after, size_t limit, std::vector<Entry>& out) const;
  // Visit the cached encoding for a streaming merge. All slices are borrowed.
  template <class Visitor>
  void Visit(Visitor visitor) const {
    block_.Visit(visitor);
  }

 private:
  RecordView Decode(std::string_view value) const;
  using Block = components::RestartBlock<8>;
  explicit CompactPage(Block block) : block_(std::move(block)) {}
  Block block_;           // Verified names and encoded records in cursor order.
  uint64_t cluster_ = 0;  // Common high part omitted by the record codec.
};

// A journal borrow survives only until the next fill, eviction or edit. Point reads
// decode one matching record. Editing, replay and ordered scans can request all rows.
class PageView {
 public:
  PageView() = default;
  PageView(const Page& page) : rows_(&page) {}
  explicit PageView(const CompactPage* compact) : compact_(compact) {}
  explicit operator bool() const { return rows_ || compact_; }
  // Copy the descriptor or borrow pending bytes until the page borrow ends.
  bool Find(const Position& key, RecordView& out) const {
    if (compact_) return compact_->Find(key, out);
    auto it = rows_->find(key);
    if (it == rows_->end()) return false;
    out = Borrow(it->second);
    return true;
  }
  // Greatest subkey at or below the request, scoped to one numeric owner.
  bool NumericFloor(const Position& key, uint64_t& sub, RecordView& out) const {
    if (compact_) return compact_->NumericFloor(key, sub, out);
    auto it = rows_->upper_bound(key);
    if (it == rows_->begin() || (--it)->first.rank != key.rank) return false;
    sub = NumberAt(it->first.name, 9);
    out = Borrow(it->second);
    return true;
  }
  // Return true only when another qualifying entry exists beyond the limit.
  bool AppendAfter(const Position& after, size_t limit, std::vector<Entry>& out) const;
  void CopyTo(Page& out) const {
    if (compact_)
      compact_->Expand(out);
    else if (rows_ != &out)
      out = *rows_;
  }
  const Page& Rows(Page& scratch) const {
    if (rows_) return *rows_;
    compact_->Expand(scratch);
    return scratch;
  }

 private:
  const Page* rows_ = nullptr;            // Staged edits, pinned redo or caller-owned scratch.
  const CompactPage* compact_ = nullptr;  // Alternative borrow from the immutable cache.
};
}  // namespace neofs
