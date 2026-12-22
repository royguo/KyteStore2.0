#include "index/delta.h"

namespace neofs {
// Merge the verified stream with the final sorted rows. Equal names dominate
// small mutations, so compare their two slices and encoded values in place.
// Only an insertion or deletion needs to reconstruct a key and recompute rank.
DeltaPlan::DeltaPlan(const CompactPage& before, const Page& after) {
  if (auto* edit = after.Edits(); edit && before.Extents() && before.Extents()->Owner() == edit->Image().Owner()) {
    // Only unchanged intervals retain tracking. Compare the group's final
    // value with its committed base, coalescing overwrites and cancellations.
    edits_.reserve(edit->Touched().size());
    for (auto block : edit->Touched()) {
      auto* old = before.Extents()->Find(block);
      auto* row = edit->Image().Find(block);
      if ((!old && !row) || (old && row && old->Value() == row->Value())) continue;
      edits_.push_back({NumberKey(edit->Image().Owner(), block).name, nullptr, row});
    }
    return;
  }
  auto next = after.begin();
  Encoder current;
  auto added = [&] {
    edits_.push_back({next->first.name, &next->second});
    ++next;
  };
  before.Visit([&](std::string_view prefix, std::string_view tail, std::string_view encoded) {
    auto matches = [&] {
      if (next == after.end()) return false;
      std::string_view name = next->first.name;
      return name.size() == prefix.size() + tail.size() && name.starts_with(prefix) && name.ends_with(tail);
    };
    if (!matches()) {
      std::string name(prefix);
      name.append(tail);
      auto old = Key(std::move(name));
      while (next != after.end() && next->first < old) added();
      if (next == after.end() || next->first != old) {
        edits_.push_back({std::move(old.name), nullptr});
        return;
      }
    }
    auto& row = next->second;
    current.bytes.clear();
    // Pending contents necessarily acquire a new offset, even for an identical overwrite.
    if (!row.External() || std::holds_alternative<Payload>(row.data)) EncodeRecord(current, row);
    if (current.bytes != encoded) edits_.push_back({next->first.name, &row});
    ++next;
  });
  while (next != after.end()) added();
}
size_t DeltaPlan::Bytes(const PageKey& key) const {
  size_t bytes = 8 + 1 + key.low.name.size();
  std::string_view previous = key.low.name;
  for (const auto& [name, record, extent] : edits_) {
    bytes += NameBytes(previous, name);
    bytes += extent ? Encoder::VarBytes(kExtents) + 2 + extent->length : (record ? RecordBytes(*record) : 1);
    previous = name;
  }
  return bytes;
}
void DeltaPlan::AppendTo(Encoder& e, const PageKey& key) const {
  e.U64(key.directory);
  e.U8(key.low.name.size());
  e.bytes.append(key.low.name);
  std::string_view previous = key.low.name;
  for (const auto& [name, record, extent] : edits_) {
    EncodeName(e, previous, name);
    previous = name;
    if (extent)
      EncodeEmbedded(e, kExtents, extent->Value());
    else if (record)
      EncodeRecord(e, *record);
    else
      e.VarUInt(0);
  }
}
std::string DeltaPlan::Encode(const PageKey& key) const {
  Encoder e;
  AppendTo(e, key);
  return std::move(e.bytes);
}
bool DeltaKey(Decoder& d, PageKey& key) {
  key.directory = d.U64();
  auto low = d.Take(d.U8());
  if (!DecodeBoundary(low, key)) return false;
  return d.Left() || d.Done();
}
bool ApplyDelta(Decoder& d, const PageKey& key, Page& page, SegmentId segment, uint64_t offset) {
  Position last;
  while (d.Left()) {
    Position pos;
    if (!DecodeName(d, last.name.empty() ? key.low.name : last.name, pos)) return false;
    if (pos < key.low || pos <= last) return false;
    last = pos;
    auto inode = d.VarUInt();
    if (!inode) {
      if (!page.erase(pos)) return false;
      continue;
    }
    Record record{inode, false, {}};
    if (!DecodeRecord(d, record, segment, offset)) return false;
    page[std::move(pos)] = std::move(record);
  }
  return d.Done() && !page.empty() && page.size() <= kMaxPageEntries && PageBytes(key, page) <= kPageBytes;
}
}  // namespace neofs
