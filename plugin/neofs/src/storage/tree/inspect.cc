#include "storage/tree/encoding.h"
#include "storage/tree/index.h"

namespace neofs::metadata {
// Reconcile the primary binding with the directory-only index, even for
// remote directory children. Recovery validates edge rows independently.
Status Index::VisitBindings(const std::function<Status(Inode, const Record&)>& visit) const {
  auto view = tree_->Read();
  uint64_t edges = 0;
  std::map<Inode, uint64_t> anchors;
  std::string begin;
  for (;;) {
    std::vector<kytestore::tree::Record> rows;
    if (auto s = view.Scan(begin, {}, kScanRows, rows, !begin.empty()); !s.ok()) return s;
    for (auto& item : rows) {
      if (item.key.empty()) return Corrupt();
      auto tag = static_cast<unsigned char>(item.key[0]);
      if (tag == kState && item.key.size() == 1) continue;
      if (Internal(tag) && item.key.size() == 17) continue;
      if (tag == kEdge) {
        ++edges;
        continue;
      }
      if (tag == kRemote) {
        Decoder d(item.value);
        auto count = d.U64();
        if (item.key.size() != 9 || !d.Done() || !count) return Corrupt();
        anchors.emplace(NumberAt(item.key, 1), count);
        continue;
      }
      if (tag != kName || item.key.size() <= 17) return Corrupt();
      const auto parent = NumberAt(item.key, 1);
      const auto name = std::string_view(item.key).substr(17);
      const auto count = config_.options.shard_count;
      if (!ValidDirectory(parent, count) || !ValidName(name) || NumberAt(item.key, 9) != DirectoryHash(name) ||
          Route(parent, name, count) != config_.shard)
        return Corrupt();
      if (parent != kRoot && static_cast<uint16_t>(parent) != config_.shard) {
        auto entry = anchors.find(parent);
        if (entry == anchors.end() || !entry->second) return Corrupt();
        if (!--entry->second) anchors.erase(entry);
      }
      Record row;
      if (auto s = TakeRecord(parent, item.value, row); !s.ok()) return s;
      if (row.directory) {
        if (!edges) return Corrupt();
        --edges;
        auto key = item.key;
        key[0] = kEdge;
        std::string edge;
        auto s = view.Get(key, edge);
        if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Corrupt() : s;
        if (edge != item.value) return Corrupt();
      }
      if (auto s = visit(parent, row); !s.ok()) return s;
    }
    if (rows.size() < kScanRows) break;
    begin = std::move(rows.back().key);
  }
  return edges || !anchors.empty() ? Corrupt() : Status{};
}

}  // namespace neofs::metadata
