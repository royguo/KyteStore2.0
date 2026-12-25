#include "format/back_pointer.h"
#include "storage/tree/index.h"
#include "storage/usage.h"

namespace neofs::metadata {
namespace {
Status Bad() { return Error(KYTESTORE_CORRUPTION); }
}  // namespace
Status Index::Rebuild(Parents& parents, uint64_t next) {
  auto edge = [&](Inode id, Inode parent) {
    return Sequence(id) && Sequence(id) < next && !parents.Remote(id) &&
           ValidDirectory(parent, config_.options.shard_count) && parents.Insert(id, parent);
  };
  auto view = tree_->Read();
  std::string begin(1, kEdge);
  for (;;) {
    std::vector<kytestore::tree::Record> rows;
    if (auto s = view.Scan(begin, std::string(1, kEdge + 1), kScanRows, rows, true); !s.ok()) return s;
    for (const auto& item : rows) {
      if (item.key.size() <= 17) return Bad();
      auto parent = NumberAt(item.key, 1);
      auto name = std::string_view(item.key).substr(17);
      Decoder d(item.value);
      auto id = d.U64();
      if (!ValidName(name) || DirectoryHash(name) != NumberAt(item.key, 9) ||
          Route(parent, name, config_.options.shard_count) != config_.shard || d.U8() != 1 || !d.Done() ||
          !ValidDirectory(id, config_.options.shard_count) || !ValidDirectory(parent, config_.options.shard_count))
        return Bad();
      if (!parents.Remote(id) && !edge(id, parent)) return Bad();
      if (config_.inode_attributes) ++subdirectories_[parent];
    }
    if (rows.size() < kScanRows) break;
    begin = std::move(rows.back().key);
  }
  begin.assign(1, kRemote);
  for (;;) {
    std::vector<kytestore::tree::Record> rows;
    if (auto s = view.Scan(begin, std::string(1, kRemote + 1), kScanRows, rows, true); !s.ok()) return s;
    for (const auto& item : rows) {
      if (item.key.size() != 9) return Bad();
      auto parent = NumberAt(item.key, 1);
      Decoder d(item.value);
      if (!d.U64() || !d.Done() || !parents.Remote(parent) || !IsStriped(parent) ||
          !ValidDirectory(parent, config_.options.shard_count) ||
          !Placement(parent, config_.options.shard_count).Contains(config_.shard))
        return Bad();
      parents.Remember(parent);
    }
    if (rows.size() < kScanRows) break;
    begin = std::move(rows.back().key);
  }
  CatalogDelta usage;
  for (auto table : {kParentLinks, kWritingBlobs, kDataCatalog, kRetiredFiles}) {
    Position after;
    for (;;) {
      ScanRows rows;
      if (auto s = Scan(table, after, kScanRows, rows, true); !s.ok()) return s;
      for (auto& [key, row] : rows) {
        auto sub = NumberAt(key.name, 9);
        auto& bytes = row.data;
        if (table == kRetiredFiles) {
          ++usage.retired;
        } else if (table == kParentLinks) {
          Decoder d(bytes);
          if (sub || !edge(key.rank, d.U64()) || !d.Done()) return Bad();
        } else {
          SegmentId id{sub, key.rank};
          if (!id.high || !id.low) return Bad();
          if (table == kWritingBlobs) {
            Decoder d(bytes);
            auto peer = d.U64();
            if (!peer || !d.Done() || grants_.writing.size() >= DataBlobManager::kMaxWriting) return Bad();
            DataBlobManager::Grant grant{peer, 0, 0, 0, 0};
            grant.durable = grant.draining = grant.resumable = true;
            if (!grants_.writing.emplace(id, std::move(grant)).second) return Bad();
            store_->streams.insert(id);
          } else {
            UsageRecord record;
            if (!record.Decode(bytes) || record.end > config_.capacity || !usage.Account(row, 1, *store_) ||
                !store_->data.insert(id).second)
              return Bad();
            if (auto it = grants_.writing.find(id); it != grants_.writing.end()) {
              if (record.discarded || record.end % (kDataHeader + kMaxFileBytes)) return Bad();
              it->second.end = record.end;
            }
          }
        }
      }
      if (rows.size() < kScanRows) break;
      after = rows.rbegin()->first;
    }
  }
  for (auto& [id, parent] : parents.Links())
    if (!parents.Remote(parent) && !parents.Contains(parent)) return Bad();
  usage.Apply(stats_);
  return {};
}
}  // namespace neofs::metadata
