#include "storage/tree/index.h"

#include "storage/tree/encoding.h"
#include "storage/usage.h"

namespace neofs::metadata {
namespace kt = kytestore::tree;
namespace {
static_assert(kWritingBlobs < 11);
static_assert(kAttributes > 12 && kDirectoryActivity < kName);
Status Bad() { return Error(KYTESTORE_CORRUPTION); }
void Big(std::string& key, uint64_t number) {
  for (int shift = 56; shift >= 0; shift -= 8) key.push_back(char(number >> shift));
}
std::string Prefix(Inode table) {
  if (Internal(table)) return std::string(1, char(table));
  std::string key(1, kName);
  Big(key, table);
  return key;
}
std::string Encode(Inode table, const Position& pos) {
  if (Internal(table) && !pos.name.empty()) {
    auto key = pos.name;
    key[0] = char(table);
    return key;
  }
  auto key = Prefix(table);
  if (!pos.name.empty()) {
    Big(key, pos.rank);
    key += pos.name;
  }
  return key;
}
void Save(kt::WriteBatch& batch, std::string key, const std::optional<Record>& row) {
  if (!row) return batch.Delete(std::move(key));
  if (row->embedded) return batch.Put(std::move(key), row->data);
  Encoder e;
  e.U64(row->inode);
  e.U8(row->directory);
  batch.Put(std::move(key), std::move(e.bytes));
}
}  // namespace

Index::Index(const Config& config, Backend& backend, Stats& stats, DataBlobManager& grants,
             std::unique_ptr<Segment> previous)
    : config_(config),
      stats_(stats),
      grants_(grants),
      store_(std::make_shared<Store>(config, backend, stats, grants, std::move(previous))) {}

Status Index::Open(Parents& parents, uint64_t& next, InodeUsage& usage, uint64_t confirmed) {
  store_->RequirePrefix(confirmed);
  kt::Options options;
  options.page_bytes = kPageBytes;
  const auto cache = uint64_t(config_.cache_pages) * kPageBytes;
  options.memory_bytes = cache - ContentBudget(config_);
  options.flush_bytes = std::min<uint64_t>(config_.capacity, options.flush_bytes);
  options.checkpoint_bytes = std::min<uint64_t>(config_.capacity / 4, options.checkpoint_bytes);
  options.max_segments = std::max(2u, config_.segments);
  if (!config_.deltas) options.max_deltas = 0;
  if (auto s = kt::Tree::OpenSequenced(store_, options, tree_); !s.ok()) return s;
  auto view = tree_->Read();
  if (!view.Sequence()) return {};
  std::string bytes;
  auto s = view.Get(std::string(1, kState), bytes);
  if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Bad() : s;
  Decoder d(bytes);
  next = d.U64();
  usage.files = d.U64();
  usage.bytes = d.U64();
  usage.bytes |= __uint128_t(d.U64()) << 64;
  if (!d.Done() || !next || next > kSequenceLimit) return Bad();
  return Rebuild(parents, next);
}
Status Index::Activate() {
  // A new fence must never append to its predecessor's writer. Materialize
  // its WAL privately, then publish only after all reachability checks pass.
  if (auto s = tree_->Checkpoint(config_.pack_on_open); !s.ok()) return s;
  if (auto s = store_->Activate(); !s.ok()) return s;
  Observe();
  return {};
}

// Private edits are cheap for the common one-RPC group. Materialize a view
// only if a later request in this FIFO group needs to see earlier mutations.
Status Index::Visible(kt::ReadView& out) {
  auto changes = group_.Changes();
  if (changes.empty()) {
    out = view_ ? *view_ : tree_->Read();
    return {};
  }
  if (applied_ != changes.size()) {
    kt::WriteBatch tail;
    auto before = view_ ? *view_ : tree_->Read();
    if (applied_) {
      for (auto& row : changes.subspan(applied_)) {
        if (row.erased)
          tail.Delete(row.key);
        else
          tail.Put(row.key, row.value);
      }
    }
    kt::ReadView updated;
    if (auto s = before.Overlay(applied_ ? tail : group_, updated); !s.ok()) return s;
    view_ = std::move(updated);
    applied_ = changes.size();
  }
  out = *view_;
  return {};
}
Status Index::Lookup(Inode table, const Position& pos, Record& out) {
  kt::ReadView view;
  if (auto s = Visible(view); !s.ok()) return s;
  std::string value;
  const auto reads = stats_.page_reads;
  auto s = view.Get(Encode(table, pos), value);
  if (s.ok() && reads == stats_.page_reads) ++stats_.page_hits;
  return s.ok() ? TakeRecord(table, value, out) : s;
}
Status Index::Probe(std::span<const RowKey> keys, std::vector<std::optional<Record>>& out) {
  kt::ReadView view;
  if (auto s = Visible(view); !s.ok()) return s;
  std::vector<std::string> encoded;
  encoded.reserve(keys.size());
  for (auto& key : keys) encoded.push_back(Encode(key.directory, key.position));
  Results results;
  const auto reads = stats_.page_reads;
  if (auto s = view.MultiGet(encoded, results); !s.ok()) return s;
  if (reads == stats_.page_reads) stats_.page_hits += keys.size();
  out.resize(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    if (!results[i]) continue;
    if (auto s = TakeRecord(keys[i].directory, results[i]->value, out[i].emplace()); !s.ok()) return s;
  }
  return {};
}
Status Index::Floors(std::span<const Position> keys, Results& out) {
  kt::ReadView view;
  if (auto s = Visible(view); !s.ok()) return s;
  std::vector<std::string> encoded;
  encoded.reserve(keys.size());
  for (auto& key : keys) encoded.push_back(Encode(kExtents, key));
  const auto reads = stats_.page_reads;
  auto s = view.MultiFloor(encoded, out, Prefix(kExtents));
  if (!s.ok()) return s;
  if (reads == stats_.page_reads) stats_.page_hits += keys.size();
  for (size_t i = 0; i < keys.size(); ++i) {
    if (!out[i]) continue;
    const auto& key = out[i]->key;
    if (key.size() != 17 || !NumberAt(key, 9)) return Bad();
    if (NumberAt(key, 1) != keys[i].rank) out[i].reset();
  }
  return {};
}
Status Index::Scan(Inode table, const Position& begin, size_t limit, ScanRows& rows, bool exclusive,
                   const Position* through) {
  kt::ReadView view;
  if (auto s = Visible(view); !s.ok()) return s;
  auto end = through ? Encode(table, *through) : Prefix(table);
  if (through)
    end.push_back(0);
  else {
    while (!end.empty() && uint8_t(end.back()) == 255) end.pop_back();
    if (end.empty()) return Bad();
    end.back() = char(uint8_t(end.back()) + 1);
  }
  std::vector<kt::Record> found;
  if (auto s = view.Scan(Encode(table, begin), end, limit, found, exclusive); !s.ok()) return s;
  rows.reserve(found.size());
  for (auto& item : found) {
    Position key;
    if (Internal(table)) {
      if (item.key.size() != 17) return Bad();
      item.key[0] = 0;
      key = {NumberAt(item.key, 1), std::move(item.key)};
    } else {
      if (item.key.size() <= 17) return Bad();
      key = Key(item.key.substr(17));
      if (!ValidName(key.name) || key.rank != NumberAt(item.key, 9)) return Bad();
    }
    Record row;
    if (auto s = TakeRecord(table, item.value, row); !s.ok()) return s;
    rows.emplace(std::move(key), std::move(row));
  }
  return {};
}

Status Index::Stage(const Edits& edits, const Edges& directories, const std::map<Inode, int64_t>& names, bool preview) {
  size_t bytes = 0;
  for (auto& [key, row] : edits) {
    if (Internal(key.directory) != NumericKey(key.position.name) ||
        (row && (row->embedded != Internal(key.directory) || (!row->embedded && !row->data.empty()) ||
                 (row->embedded &&
                  (row->inode != key.directory || row->directory || row->Size() > MetadataLimit(key.directory))))))
      return Bad();
    // Two length fields precede each WAL row. A directory binding adds
    // the table, parent, hash, inode and kind beside the original name.
    bytes += Internal(key.directory) ? 25 + (row ? row->Size() : 0) : 25 + key.position.name.size() + (row ? 9 : 0);
  }
  for (auto& [key, was_directory] : directories) {
    if (config_.inode_attributes && was_directory && !Subdirectories(key.directory)) return Bad();
    bytes += 40 + key.position.name.size();
  }
  // Each non-home owner must be able to serve populated stripes after
  // restart even if the home is offline. Do not trust a stale positive
  // after the last name disappears. Commit counts alongside the names.
  std::vector<std::pair<std::string, uint64_t>> anchors;
  for (auto [parent, delta] : names) {
    if (!delta || static_cast<uint16_t>(parent) == config_.shard) continue;
    kt::ReadView view;
    if (auto s = Visible(view); !s.ok()) return s;
    std::string key(1, kRemote), value;
    Big(key, parent);
    uint64_t count = 0;
    auto s = view.Get(key, value);
    if (s.ok()) {
      Decoder d(value);
      count = d.U64();
      if (!d.Done() || !count) return Bad();
    } else if (s.code != KYTESTORE_NOT_FOUND)
      return s;
    if (delta < 0 ? count < uint64_t(-delta) : UINT64_MAX - count < uint64_t(delta)) return Bad();
    anchors.emplace_back(std::move(key), count + delta);
    bytes += 25;
  }
  // Reserve room for the owner state, WAL envelope and next manifest.
  // Repeated edits overestimate the frame because the tree coalesces them.
  const uint64_t room = config_.capacity - std::max(stats_.checkpoint_bytes, config_.capacity / 4);
  if (bytes + pending_bytes_ + 128 > std::min<uint64_t>(64ull << 20, room)) return Error(KYTESTORE_NO_SPACE);
  if (preview) return {};
  pending_bytes_ += bytes;
  for (auto& [key, count] : anchors) {
    if (!count)
      group_.Delete(std::move(key));
    else {
      Encoder e;
      e.U64(count);
      group_.Put(std::move(key), std::move(e.bytes));
    }
  }
  for (auto& [key, row] : edits) {
    if (key.directory == kDataCatalog || key.directory == kWritingBlobs) {
      SegmentId id{NumberAt(key.position.name, 9), key.position.rank};
      (key.directory == kDataCatalog ? catalog_ : stream_changes_)[id] = row.has_value();
    }
    Save(group_, Encode(key.directory, key.position), row);
  }
  // A narrow directory-only secondary index lets a restart rebuild Parents
  // without scanning file names, inode contents or extent mappings.
  for (auto& [key, was_directory] : directories) {
    auto encoded = Encode(key.directory, key.position);
    encoded[0] = kEdge;
    auto& row = edits.at(key);
    // Count the name on this stripe even when the directory inode lives
    // elsewhere. A preview and a replacement of one directory by another
    // must not change the count.
    if (config_.inode_attributes && was_directory != bool(row && row->directory)) {
      if (!was_directory)
        ++subdirectories_[key.directory];
      else if (!--subdirectories_.at(key.directory))
        subdirectories_.erase(key.directory);
    }
    if (row && row->directory)
      Save(group_, std::move(encoded), row);
    else
      group_.Delete(std::move(encoded));
  }
  return {};
}

void Index::ClearGroup() {
  group_ = {};
  applied_ = pending_bytes_ = 0;
  catalog_.clear();
  stream_changes_.clear();
}

void Index::Complete(uint32_t mutations) {
  if (group_.Changes().empty()) view_.reset();
  stats_.mutations += mutations;
  Observe();
}

void Index::Observe() {
  auto stats = tree_->Stats();
  stats_.pages = stats.pages;
  stats_.delta_pages = stats.delta_pages;
  stats_.delta_bytes = stats.delta_bytes;
  stats_.delta_records = stats.delta_writes;
  stats_.live_bytes = stats.live_page_bytes;
  if (!config_.cache_pages) tree_->Evict();
}
Status Index::Checkpoint() {
  if (!group_.Changes().empty()) return Error(KYTESTORE_BUSY);
  if (auto s = tree_->Checkpoint(); !s.ok()) return s;
  Observe();
  return {};
}
}  // namespace neofs::metadata
