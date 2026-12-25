#include "index/tables.h"

#include "index/probe.h"
#include "index/times.h"
namespace neofs {
// Pin no page across a visit. Copy each selected value once, including
// repeated positions in overlapping reads. Missing sparse blocks are cached
// only in this operation, never in the journal or a writable leaf.
Status Tables::Prefetch(Inode table, std::span<const Position> keys, std::span<const RowKey> extra) {
  using Row = decltype(selected_)::iterator;
  std::vector<Row> pending;
  pending.reserve(keys.size() + extra.size());
  auto add = [&](Inode id, const Position& key) {
    auto [row, added] = selected_.try_emplace({id, key});
    if (added) pending.push_back(row);
  };
  if (access_ == Access::Edit) {
    auto parent = [&](Inode id) {
      if (!Internal(id) && !IsStriped(id)) add(kDirectoryTimes, NumberKey(id));
    };
    parent(table);
    for (auto& item : extra) parent(item.directory);
  }
  for (auto& key : keys) add(table, key);
  for (auto& [id, key] : extra) add(id, key);
  return ProbeRows(
      journal_, pending.size(), [&](size_t i) -> const RowKey& { return pending[i]->first; },
      [&](size_t i, const RecordView* row) {
        if (row) pending[i]->second = Own(*row);
      });
}
Status Tables::Find(Inode table, const Position& key, Record& row) {
  const Record* found;
  if (auto s = Fetch(table, key, found); !s.ok()) return s;
  if (!found) return Error(KYTESTORE_NOT_FOUND);
  row = *found;
  return {};
}
Status Tables::Fetch(Inode table, const Position& key, const Record*& out) {
  RowKey k{table, key};
  auto local = edits_.find(k);
  if (local != edits_.end()) {
    out = local->second ? &*local->second : nullptr;
    return {};
  }
  auto [it, added] = selected_.try_emplace(k);
  if (added) {
    // A predecessor at exactly the requested position also answers Get
    // and Drop. The private edit above always wins over this snapshot.
    if (table == kExtents && NumericKey(key.name)) {
      auto base = floors_.find(k);
      if (base != floors_.end()) {
        if (base->second.start && base->second.start == NumberAt(key.name, 9))
          it->second = Record{kExtents, false, base->second.value, true};
        out = it->second ? &*it->second : nullptr;
        return {};
      }
    }
    Record value;
    auto s = journal_.Rows().Lookup(table, key, value);
    if (s.ok())
      it->second = std::move(value);
    else if (s.code != KYTESTORE_NOT_FOUND) {
      selected_.erase(it);
      return s;
    }
  }
  out = it->second ? &*it->second : nullptr;
  return {};
}
Status Tables::Get(Table table, uint64_t id, uint64_t offset, std::string& value) {
  const Record* row;
  if (auto s = Fetch(table, NumberKey(id, offset), row); !s.ok()) return s;
  if (!row) return Error(KYTESTORE_NOT_FOUND);
  if (!row->embedded || row->inode != table) return Corrupt();
  value = row->data;
  return {};
}
Status Tables::Put(Table table, uint64_t id, uint64_t offset, std::string value) {
  if (value.size() > MetadataLimit(table)) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  return Set(table, NumberKey(id, offset), Record{table, false, std::move(value), true});
}
Status Tables::Drop(Table table, uint64_t id, uint64_t offset) {
  // All removal paths (including replacement, transaction replay and the
  // final GC pass for a pinned inode) converge on deletion of the owner row.
  if (journal_.InodeAttributes() && (table == kInodes || table == kDirectoryTimes)) {
    auto s = Drop(kAttributes, id);
    if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
  }
  return Set(table, NumberKey(id, offset), std::nullopt);
}
Status Tables::Set(Inode table, Position key, std::optional<Record> row) {
  if (access_ != Access::Edit) return Error(KYTESTORE_INTERNAL);
  // Only accounting, name bindings and deletes require a preimage. Do not
  // fetch a leaf merely to install a new extent start.
  if (!row || !Internal(table) || table == kInodes || table == kDataCatalog || table == kRetiredFiles) {
    const Record* before;
    if (auto s = Fetch(table, key, before); !s.ok()) return s;
    if (!row && !before) return Error(KYTESTORE_NOT_FOUND);
    if (table != kRoot && IsStriped(table) && bool(row) != bool(before)) names_[table] += row ? 1 : -1;
    if (table == kInodes) {
      if ((before && !inodes_.Account(*before, false)) || (row && !inodes_.Account(*row, true))) return Corrupt();
    } else if (table == kDataCatalog) {
      if ((before && !usage_.Account(*before, -1, journal_)) || (row && !usage_.Account(*row, 1, journal_)))
        return Corrupt();
    } else if (table == kRetiredFiles) {
      usage_.retired += int(bool(row)) - int(bool(before));
    } else if (!Internal(table) && ((before && before->directory) || (row && row->directory))) {
      directories_.try_emplace(RowKey{table, key}, before && before->directory);
    }
  }
  edits_.insert_or_assign(RowKey{table, std::move(key)}, std::move(row));
  return {};
}

Status Tables::Stage(uint64_t, bool preview) {
  Inode previous = 0;
  for (auto& [key, row] : edits_) {
    auto id = key.directory;
    if (id == previous || Internal(id)) continue;
    previous = id;
    if (IsStriped(id)) {
      // A name edit updates only its local stripe. No cross-owner work,
      // no read/modify/write and at most one extra row per parent in a batch.
      if (now_ && journal_.InodeAttributes()) {
        Encoder e;
        e.U64(now_);
        if (auto s = Put(kDirectoryActivity, id, 0, std::move(e.bytes)); !s.ok()) return s;
      }
      continue;
    }
    if (auto s = UpdateDirectoryTime(*this, id, now_); !s.ok()) return s;
  }
  auto s = journal_.Rows().Stage(edits_, directories_, names_, preview);
  if (s.ok() && !preview) {
    usage_.Apply(journal_.Metrics());
    journal_.inodes.Merge(inodes_);
    for (const auto& [hint, id] : revoked_) hint->erase(id);
  }
  return s;
}

Status Tables::PrefetchFloors(std::span<const Position> keys) {
  metadata::Results rows;
  if (auto s = journal_.Rows().Floors(keys, rows); !s.ok()) return s;
  for (size_t i = 0; i < keys.size(); ++i) {
    auto& result = floors_[{kExtents, keys[i]}];
    if (rows[i]) result = {NumberAt(rows[i]->key, 9), std::move(rows[i]->value)};
  }
  return {};
}

Status Tables::Floor(Inode id, uint64_t block, uint64_t& start, std::string& value) {
  // Compare the committed predecessor with the closest private mutation.
  // A tombstone masks exactly one start, never the run before it.
  while (block) {
    RowKey key{kExtents, NumberKey(id, block)};
    auto it = edits_.upper_bound(key);
    while (it != edits_.begin()) {
      --it;
      if (it->first.directory != kExtents || it->first.position.rank != id) {
        it = edits_.end();
        break;
      }
      if (it->second) break;
      if (it == edits_.begin()) {
        it = edits_.end();
        break;
      }
    }
    const auto candidate = it != edits_.end() && it->first <= key && it->first.directory == kExtents &&
                                   it->first.position.rank == id && it->second
                               ? NumberAt(it->first.position.name, 9)
                               : 0;
    if (candidate == block) {
      start = candidate;
      value = it->second->data;
      return {};
    }
    auto found = floors_.find(key);
    if (found == floors_.end()) {
      if (auto s = PrefetchFloors({&key.position, 1}); !s.ok()) return s;
      found = floors_.find(key);
    }
    const auto& base = found->second;
    if (candidate && candidate >= base.start) {
      start = candidate;
      value = it->second->data;
      return {};
    }
    if (!base.start) break;
    if (!edits_.empty() && edits_.contains({kExtents, NumberKey(id, base.start)})) {
      block = base.start - 1;
      continue;
    }
    start = base.start;
    value = base.value;
    return {};
  }
  return Error(KYTESTORE_NOT_FOUND);
}
Status Tables::Scan(Table table, uint64_t id, uint64_t from, std::vector<std::pair<uint64_t, std::string>>& out,
                    size_t limit, uint64_t through) {
  if (from > through || out.size() >= limit) return {};
  auto first = NumberKey(id, from), last = NumberKey(id, through);
  // A bounded scan must account for tombstones ahead of its last result.
  // Most sparse writes scan a singleton, so keep those on the point path.
  if (from == through) {
    std::string value;
    auto s = Get(table, id, from, value);
    if (s.ok()) out.emplace_back(from, std::move(value));
    return s.code == KYTESTORE_NOT_FOUND ? Status{} : s;
  }
  auto begin = edits_.lower_bound({table, first});
  auto end = edits_.upper_bound({table, last});
  size_t count = limit - out.size();
  for (auto it = begin; it != end && count < SIZE_MAX; ++it)
    if (!it->second) ++count;
  ScanRows rows;
  if (auto s = journal_.Rows().Scan(table, first, count, rows, false, &last); !s.ok()) return s;
  for (auto it = begin; it != end; ++it) {
    if (it->second)
      rows[it->first.position] = *it->second;
    else
      rows.erase(it->first.position);
  }
  for (auto& [key, row] : rows) {
    out.emplace_back(NumberAt(key.name, 9), std::move(row.data));
    if (out.size() == limit) break;
  }
  return {};
}
}  // namespace neofs
