#include "index/page_view.h"

#include <stdexcept>

namespace neofs {
CompactPage::CompactPage(const Page& page) : CompactPage(Reserve(page)) { Fill(page); }
CompactPage CompactPage::Reserve(const Page& page) {
  if (auto* edit = page.Edits()) return CompactPage(edit->Image());
  if (!page.empty() && page.begin()->second.inode == kExtents) {
    ExtentLeaf leaf(page.begin()->first.rank);
    leaf.Reserve(page.size());
    for (const auto& [pos, row] : page) {
      if (!NumericKey(pos.name) || pos.rank != leaf.Owner() || NumberAt(pos.name, 1) != pos.rank || !row.embedded ||
          row.directory || row.inode != kExtents || row.Size() > ExtentLeaf::kValueLimit)
        break;
      leaf.Set(NumberAt(pos.name, 9), std::get<std::string>(row.data));
    }
    if (leaf.size() == page.size()) return CompactPage(std::move(leaf));
  }
  Block::Layout plan;
  for (const auto& [pos, row] : page) plan.Add(pos.name, RecordBytes(row));
  return CompactPage(plan.Reserve());
}
void CompactPage::Fill(const Page& page) {
  // Embedded extent bytes are final at reservation time.
  if (Extents()) return;
  Encoder record;
  for (const auto& [pos, r] : page) {
    if (auto* ref = std::get_if<Payload>(&r.data)) cluster_ = ref->segment.high;
    record.bytes.clear();
    EncodeRecord(record, r);
    std::get<Block>(data_).Append(pos.rank, pos.name, record.bytes);
  }
}

RecordView CompactPage::Decode(std::string_view bytes) const {
  Decoder d(bytes);
  RecordView row{d.VarUInt(), false, {}};
  // No outstanding local offsets exist in this in-memory representation. A zero
  // segment ID cannot alias a committed extent. Disk input always goes through CheckPage.
  if (!DecodeRecord(d, row, {cluster_, 0}, 0) || !d.Done()) throw std::logic_error("invalid cached record");
  return row;
}

bool LookupExtent(const ExtentLeaf& leaf, const Position& key, RecordView& out, uint64_t* start) {
  if (key.rank != leaf.Owner() || !NumericKey(key.name) || NumberAt(key.name, 1) != key.rank) return false;
  const auto block = NumberAt(key.name, 9);
  auto* row = start ? leaf.Floor(block) : leaf.Find(block);
  if (!row) return false;
  if (start) *start = row->block;
  out = {kExtents, false, row->Value(), true};
  return true;
}

bool CompactPage::Find(const Position& key, RecordView& out) const {
  if (auto* leaf = Extents()) return LookupExtent(*leaf, key, out);
  std::string_view value;
  if (!std::get<Block>(data_).Find(key.rank, key.name, value)) return false;
  out = Decode(value);
  return true;
}

// Numeric rows have a fixed-width big-endian key. VisitFrom seeks to the
// preceding restart, so only one group can contribute a match. Decode just
// its winning value, even when a hot leaf holds hundreds of extents.
bool CompactPage::NumericFloor(const Position& key, uint64_t& sub, RecordView& out) const {
  if (auto* leaf = Extents()) return LookupExtent(*leaf, key, out, &sub);
  std::string_view match;
  std::get<Block>(data_).VisitFrom(key.rank, key.name, [&](auto prefix, auto suffix, auto value) {
    char bytes[17];
    if (prefix.size() + suffix.size() != sizeof(bytes)) throw std::logic_error("invalid cached numeric key");
    prefix.copy(bytes, prefix.size());
    suffix.copy(bytes + prefix.size(), suffix.size());
    std::string_view name(bytes, sizeof(bytes));
    if (name > key.name) return false;
    if (NumberAt(name, 1) == key.rank) {
      sub = NumberAt(name, 9);
      match = value;
    }
    return name != key.name;
  });
  if (match.empty()) return false;
  out = Decode(match);
  return true;
}

void CompactPage::Expand(Page& out) const {
  if (auto* leaf = Extents()) {
    out = Page(Page::ExpandExtents(*leaf));
    return;
  }
  out = Page{};
  out.reserve(size());
  std::get<Block>(data_).Visit([&](std::string_view prefix, std::string_view suffix, std::string_view value) {
    std::string name;
    name.reserve(prefix.size() + suffix.size());
    name.append(prefix).append(suffix);
    out.emplace(Key(std::move(name)), Own(Decode(value)));
  });
}

bool CompactPage::AppendAfter(const Position& after, size_t limit, std::vector<Entry>& out) const {
  // Only the first group can overlap the cursor. Once a name qualifies, all
  // later names qualify regardless of hash collisions or deleted anchors.
  if (Extents()) {
    Page scratch;
    Expand(scratch);
    return PageView(scratch).AppendAfter(after, limit, out);
  }
  bool past = after.name.empty();
  return !std::get<Block>(data_).VisitFrom(after.rank, after.name, [&](auto prefix, auto tail, auto value) {
    if (past && out.size() == limit) return false;
    std::string name;
    name.reserve(prefix.size() + tail.size());
    name.append(prefix).append(tail);
    if (!past) {
      auto rank = DirectoryHash(name);
      if (rank < after.rank || (rank == after.rank && name <= after.name)) return true;
      past = true;
      if (out.size() == limit) return false;
    }
    auto row = Decode(value);
    out.push_back({std::move(name), row.inode, row.directory, row.Size()});
    return true;
  });
}

bool PageView::AppendAfter(const Position& after, size_t limit, std::vector<Entry>& out) const {
  if (compact_) return compact_->AppendAfter(after, limit, out);
  for (auto p = rows_->upper_bound(after); p != rows_->end(); ++p) {
    if (out.size() == limit) return true;
    out.push_back(p->second.Describe(p->first.name));
  }
  return false;
}
}  // namespace neofs
