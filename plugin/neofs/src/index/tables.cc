#include "index/tables.h"

#include "index/probe.h"
#include "index/times.h"
namespace neofs {
Status Tables::Load(Inode table, const Position& key, Leaf*& leaf) {
  auto it = journal_.Range(table, key);
  bool found = it != journal_.Pages().end();
  auto [p, add] = leaves_.try_emplace(found ? it->first : PageKey{table, {}});
  leaf = &p->second;
  if (!add || !found) return {};
  PageView view;
  auto s = journal_.View(p->first, leaf->rows, view);
  if (s.ok())
    view.CopyTo(leaf->rows);
  else
    leaves_.erase(p);
  return s;
}
// Pin no page across a visit. Copy each selected value once, including
// repeated positions in overlapping reads. Missing sparse blocks are cached
// only in this operation, never in the journal or a writable leaf.
Status Tables::Select(Inode table, std::span<const Position> keys, std::span<const PageKey> extra) {
  using Row = decltype(selected_)::iterator;
  std::vector<Row> pending;
  pending.reserve(keys.size() + extra.size());
  auto add = [&](Inode id, const Position& key) {
    auto [row, added] = selected_.try_emplace({id, key});
    if (added) pending.push_back(row);
  };
  for (auto& key : keys) add(table, key);
  for (auto& [id, key] : extra) add(id, key);
  return ProbeRows(
      journal_, pending.size(), [&](size_t i) -> const PageKey& { return pending[i]->first; },
      [&](size_t i, const RecordView* row) {
        if (row) pending[i]->second = Own(*row);
      });
}
Status Tables::Prefetch(Inode table, std::span<const Position> keys, std::span<const PageKey> extra) {
  if (Selective(table)) {
    for (const auto& key : extra)
      if (!Selective(key.directory)) return Error(KYTESTORE_INTERNAL);
    return Select(table, keys, extra);
  }
  if (access_ != Access::Edit && !extra.empty()) return Error(KYTESTORE_INTERNAL);
  std::vector<Index::const_iterator> reads;
  auto add = [&](Inode id, const Position& key) {
    auto it = journal_.Range(id, key);
    if (it != journal_.Pages().end() && leaves_.try_emplace(it->first).second) reads.push_back(it);
  };
  // Read any affected local directory times in the same gather as the names.
  auto parent = [&](Inode id) {
    if (!Internal(id) && !IsStriped(id)) add(kDirectoryTimes, NumberKey(id));
  };
  parent(table);
  for (const auto& key : keys) add(table, key);
  auto prior = table;
  for (const auto& [id, key] : extra) {
    if (id != prior) parent(id);
    prior = id;
    add(id, key);
  }
  return journal_.VisitBatch(reads, [&](const PageKey& k, PageView v) { v.CopyTo(leaves_.at(k).rows); });
}
Status Tables::Find(Inode table, const Position& key, Record& row) {
  return ProbeRow(journal_, table, key, [&](const RecordView& view) {
    row = Own(view);
    return Status{};
  });
}
Status Tables::Fetch(Inode table, const Position& key, const Record*& out) {
  Leaf* leaf;
  auto s = Load(table, key, leaf);
  if (!s.ok()) return s;
  auto it = leaf->rows.find(key);
  out = it == leaf->rows.end() ? nullptr : &it->second;
  return {};
}
Status Tables::Set(Inode table, Position key, std::optional<Record> record) {
  if (access_ != Access::Edit) return Error(KYTESTORE_INTERNAL);
  Leaf* leaf;
  auto s = Load(table, key, leaf);
  if (!s.ok()) return s;
  if (table == kInodes) {
    auto before = leaf->rows.find(key);
    if ((before != leaf->rows.end() && !inodes_.Account(before->second, false)) ||
        (record && !inodes_.Account(*record, true)))
      return Error(KYTESTORE_CORRUPTION);
  } else if (table == kDataCatalog || table == kRetiredFiles) {
    auto before = leaf->rows.find(key);
    if (table == kRetiredFiles)
      usage_.retired += int(record.has_value()) - int(before != leaf->rows.end());
    else if ((before != leaf->rows.end() && !usage_.Account(before->second, -1, journal_)) ||
             (record && !usage_.Account(*record, 1, journal_)))
      return Error(KYTESTORE_CORRUPTION);
  }
  if (record)
    leaf->rows[std::move(key)] = std::move(*record);
  else if (!leaf->rows.erase(key))
    return Error(KYTESTORE_NOT_FOUND);
  leaf->dirty = true;
  return {};
}
Status Tables::Get(Table table, uint64_t id, uint64_t offset, std::string& value) {
  if (Selective(table)) {
    auto key = NumberKey(id, offset);
    if (!selected_.empty()) {
      auto it = selected_.find({table, key});
      if (it != selected_.end()) {
        if (!it->second) return Error(KYTESTORE_NOT_FOUND);
        auto& row = *it->second;
        if (!row.embedded || row.inode != table) return Error(KYTESTORE_CORRUPTION);
        value = std::get<std::string>(row.data);
        return {};
      }
    }
    Record one;
    auto s = Find(table, key, one);
    if (!s.ok()) return s;
    if (!one.embedded || one.inode != table) return Error(KYTESTORE_CORRUPTION);
    value = std::get<std::string>(std::move(one.data));
    return {};
  }
  const Record* row;
  auto s = Fetch(table, NumberKey(id, offset), row);
  if (!s.ok()) return s;
  if (!row) return Error(KYTESTORE_NOT_FOUND);
  if (!row->embedded || row->inode != table) return Error(KYTESTORE_CORRUPTION);
  value = std::get<std::string>(row->data);
  return {};
}
Status Tables::PrefetchFloors(std::span<const Position> keys) {
  if (!Selective(kExtents)) return Prefetch(kExtents, keys);
  std::vector<decltype(floors_)::iterator> pending;
  pending.reserve(keys.size());
  for (const auto& key : keys) {
    auto [it, added] = floors_.try_emplace({kExtents, key});
    if (added) pending.push_back(it);
  }
  Status decoded;
  auto s = ProbePages(
      journal_, pending.size(), [&](size_t i) -> const PageKey& { return pending[i]->first; },
      [&](size_t i, PageView view) {
        auto& [key, result] = *pending[i];
        RecordView row;
        if (!view || !view.NumericFloor(key.low, result.start, row)) return;
        auto data = std::get_if<std::string_view>(&row.data);
        if (!result.start || !data || !row.embedded || row.inode != kExtents)
          decoded = Error(KYTESTORE_CORRUPTION);
        else
          result.value = *data;
      });
  return s.ok() ? decoded : s;
}

Status Tables::Floor(Inode id, uint64_t block, uint64_t& start, std::string& value) {
  auto key = NumberKey(id, block);
  if (Selective(kExtents)) {
    auto it = floors_.find({kExtents, key});
    if (it == floors_.end()) {
      auto s = PrefetchFloors({&key, 1});
      if (!s.ok()) return s;
      it = floors_.find({kExtents, key});
    }
    if (!it->second.start) return Error(KYTESTORE_NOT_FOUND);
    start = it->second.start;
    value = it->second.value;
    return {};
  }

  // An edit may have consumed the first row of a neighboring page. Only
  // these private, dirty leaves can have a stale lower bound. Stage fixes
  // all such bounds together, keeping subsequent reads on a single page.
  auto page = journal_.Range(kExtents, key);
  auto& pages = journal_.Pages();
  for (;;) {
    Leaf* leaf;
    auto s = Load(kExtents, page == pages.end() ? Position{} : page->first.low, leaf);
    if (!s.ok()) return s;
    auto row = leaf->rows.upper_bound(key);
    if (row != leaf->rows.begin()) {
      --row;
      if (row->first.rank != id) break;
      if (!row->second.embedded || row->second.inode != kExtents) return Error(KYTESTORE_CORRUPTION);
      start = NumberAt(row->first.name, 9);
      value = std::get<std::string>(row->second.data);
      return {};
    }
    if (!leaf->dirty || page == pages.end() || page->first.low.name.empty()) break;
    if (page == pages.begin())
      page = pages.end();
    else {
      --page;
      if (page->first.directory != kExtents) page = pages.end();
    }
  }
  return Error(KYTESTORE_NOT_FOUND);
}
Status Tables::Put(Table table, uint64_t id, uint64_t offset, std::string value) {
  if (value.size() > kMaxFileBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  return Set(table, NumberKey(id, offset), Record{table, false, std::move(value), true});
}
Status Tables::Drop(Table table, uint64_t id, uint64_t offset) {
  return Set(table, NumberKey(id, offset), std::nullopt);
}
Status Tables::Scan(Table table, uint64_t id, uint64_t from, std::vector<std::pair<uint64_t, std::string>>& rows,
                    size_t limit, uint64_t through) {
  auto key = NumberKey(id, from);
  const auto& pages = journal_.Pages();
  auto it = pages.upper_bound({table, key});
  do {
    Leaf* leaf;
    auto s = Load(table, key, leaf);
    if (!s.ok()) return s;
    for (auto r = leaf->rows.lower_bound(key); r != leaf->rows.end() && r->first.rank == id && rows.size() < limit;
         ++r) {
      auto sub = NumberAt(r->first.name, 9);
      if (sub > through) return {};
      rows.emplace_back(sub, std::get<std::string>(r->second.data));
    }
    if (rows.size() >= limit || it == pages.end() || it->first.directory != table || it->first.low.rank != id ||
        NumberAt(it->first.low.name, 9) > through)
      break;
    key = it->first.low;
    ++it;
  } while (true);
  return {};
}
Status Tables::Stage(uint64_t capacity, bool preview) {
  // Only name changes touch a parent. Fold all its changed leaves into one
  // timestamp edit. Striped parents would require a cross-owner write.
  Inode previous = 0;
  for (const auto& [key, leaf] : leaves_) {
    const auto id = key.directory;
    if (!leaf.dirty || id == previous || Internal(id) || IsStriped(id)) continue;
    previous = id;
    auto s = UpdateDirectoryTime(*this, id, now_);
    if (!s.ok()) return s;
  }
  Changes out;
  for (auto& [key, leaf] : leaves_) {
    if (!leaf.dirty) continue;
    auto boundary = key;
    // Removing a leading start can extend its predecessor across the old
    // fence. Retire that fence and publish the new one in the same edit.
    if (key.directory == kExtents && !key.low.name.empty() && !leaf.rows.empty() &&
        key.low != leaf.rows.begin()->first) {
      out.try_emplace(key);
      boundary.low = leaf.rows.begin()->first;
    }
    Split(std::move(boundary), std::move(leaf.rows), out, PayloadLimit(capacity));
  }
  if (out.empty()) return {};
  auto s = journal_.Stage(std::move(out), Journal::Edit::Ordinary, preview);
  if (s.ok() && !preview) {
    usage_.Apply(journal_.Metrics());
    journal_.inodes.Merge(inodes_);
    for (auto id : revoked_) writers_->erase(id);
  }
  return s;
}
}  // namespace neofs
