#pragma once

#include "components/restart_block.h"
#include "index/page.h"

namespace neofs {
// A null start selects an exact lookup, otherwise return the preceding block.
bool LookupExtent(const ExtentLeaf& leaf, const Position& key, RecordView& out, uint64_t* start = nullptr);

// Construct only from committed pages. Pending large strings have no stable extent yet.
// Prefix compression and the sparse search directory are independent of the durable codec.
class CompactPage {
 public:
  explicit CompactPage(const Page& page);
  // Reserve before the journal decides whether a delta fits. Its final addresses
  // have fixed width, so assigning extents must not change the allocation.
  static CompactPage Reserve(const Page& page);
  void Fill(const Page& page);
  const ExtentLeaf* Extents() const { return std::get_if<ExtentLeaf>(&data_); }
  size_t size() const { return Extents() ? Extents()->size() : std::get<Block>(data_).size(); }
  size_t StorageBytes() const { return Extents() ? Extents()->StorageBytes() : std::get<Block>(data_).StorageBytes(); }
  bool Find(const Position& key, RecordView& out) const;
  bool NumericFloor(const Position& key, uint64_t& sub, RecordView& out) const;
  void Expand(Page& out) const;
  bool AppendAfter(const Position& after, size_t limit, std::vector<Entry>& out) const;
  // Visit the cached encoding for a streaming merge. All slices are borrowed.
  template <class Visitor>
  void Visit(Visitor visitor) const {
    if (auto* leaf = Extents()) {
      // The generic diff still needs this stream after a split or an owner change.
      Encoder e;
      for (auto& row : leaf->Rows()) {
        auto pos = NumberKey(leaf->Owner(), row.block);
        e.bytes.clear();
        EncodeEmbedded(e, kExtents, row.Value());
        visitor({}, pos.name, e.bytes);
      }
      return;
    }
    std::get<Block>(data_).Visit(visitor);
  }

 private:
  RecordView Decode(std::string_view value) const;
  using Block = components::RestartBlock<8>;
  explicit CompactPage(Block block) : data_(std::move(block)) {}
  explicit CompactPage(ExtentLeaf leaf) : data_(std::move(leaf)) {}
  std::variant<Block, ExtentLeaf> data_;  // Verified names and encoded records in cursor order.
  uint64_t cluster_ = 0;                  // Common high part omitted by the record codec.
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
    if (auto* edit = rows_->Edits()) return LookupExtent(edit->Image(), key, out);
    auto it = rows_->find(key);
    if (it == rows_->end()) return false;
    out = Borrow(it->second);
    return true;
  }
  // Greatest subkey at or below the request, scoped to one numeric owner.
  bool NumericFloor(const Position& key, uint64_t& sub, RecordView& out) const {
    if (compact_) return compact_->NumericFloor(key, sub, out);
    if (auto* edit = rows_->Edits()) return LookupExtent(edit->Image(), key, out, &sub);
    auto it = rows_->upper_bound(key);
    if (it == rows_->begin() || (--it)->first.rank != key.rank) return false;
    sub = NumberAt(it->first.name, 9);
    out = Borrow(it->second);
    return true;
  }
  // Return true only when another qualifying entry exists beyond the limit.
  bool AppendAfter(const Position& after, size_t limit, std::vector<Entry>& out) const;
  // Start tracking only from a resident image. A staged page already
  // carries the union of all changes since that image, or is fully expanded.
  void CopyForEdit(Page& out) const {
    if (compact_ && compact_->Extents())
      out = Page(*compact_->Extents());
    else
      CopyTo(out);
  }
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
