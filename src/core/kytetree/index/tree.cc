#include <array>

#include "storage/format.h"

namespace kytestore::tree::detail {
static Status Edit(Context& c, Root& root, const Slot& slot, std::span<const Entry> changes, bool observe) {
  // Fold only the active deltas. Persisted fragments remain immutable and
  // directly addressable until consolidation. An erase must survive the fold.
  auto leaf = std::make_shared<Leaf>();
  leaf->id = slot->id;
  leaf->low = slot->low;
  const auto& existing = slot->parts;
  bool replace = existing.size() > 1 && existing.back().dirty;
  leaf->parts.reserve(existing.size() + !replace);
  leaf->parts.assign(existing.begin(), existing.end() - replace);
  auto& parts = leaf->parts;
  auto delta = std::make_shared<Image>(changes, replace ? existing.back().dirty.get() : nullptr);
  parts.push_back({delta, {}, 0, 0});
  root.dirty -= slot->Dirty();
  const size_t limit = c.options.page_bytes - kPageOverhead;
  // The chain bound applies to persistent fragments. Keep one active
  // overlay even over a full chain. Otherwise a sparse write to 256 leaves
  // could require 256 decoded bases in the writer budget at once.
  if (delta->Payload().size() <= limit / 2) {
    root.dirty += leaf->Dirty();
    root.pages.push_back(std::move(leaf));
    return {};
  }
  return Consolidate(c, *leaf, root.next, root.pages, root.dirty, observe);
}
Status Consolidate(Context& c, const Leaf& leaf, uint64_t& next_id, Directory<Slot>& pages, uint64_t& dirty,
                   bool observe) {
  Pin all;
  if (auto s = Materialize(c, leaf, all); !s.ok()) return s;
  const auto limit = c.options.page_bytes - kPageOverhead;
  if (observe) ++c.counters.consolidations;
  // Repartition by encoded bytes. Keep the original left separator even for
  // an empty interval. Only compaction may remove a routing boundary.
  size_t at = 0, remaining = all->Payload().size();
  do {
    size_t end = at, bytes = 0;
    const size_t parts_needed = std::max<size_t>(1, (remaining + limit - 1) / limit);
    const size_t target = (remaining + parts_needed - 1) / parts_needed;
    while (end < all->Count() && bytes < target && all->Offset(end + 1) - all->Offset(at) <= limit) {
      ++end;
      bytes = all->Offset(end) - all->Offset(at);
    }
    remaining -= bytes;
    if (end == at && at < all->Count()) return {KYTESTORE_REQUEST_TOO_LARGE, {}};
    auto next = std::make_shared<Leaf>();
    next->id = at ? next_id++ : leaf.id;
    next->low = at ? all->Key(at) : leaf.low;
    if (at && observe) ++c.counters.splits;
    Pin base = !at && end == all->Count() ? all : std::make_shared<Image>(*all, at, end);
    next->parts.push_back({std::move(base), {}, 0, 0});
    dirty += next->Dirty();
    pages.push_back(std::move(next));
    at = end;
  } while (at < all->Count());
  return {};
}
Status Apply(Context& c, const Snapshot& before, const Rows& changes, Snapshot& after, bool observe) {
  auto root = std::make_shared<Root>();
  root->lsn = before->lsn;
  root->dirty = before->dirty;
  root->footprint = before->footprint;
  root->next = before->next;
  const auto& old = before->pages;
  root->pages.reserve(old.size() + 1);
  size_t prev = 0;
  Directory<Slot>::Cursor cursor;
  for (size_t i = 0; i < changes.size();) {
    auto [page, slot, high] = old.Seek(changes[i].key, cursor);
    root->pages.Share(old, prev, page);
    size_t end = i + 1;
    if (high.empty())
      end = changes.size();
    else
      while (end < changes.size() && changes[end].key < high) ++end;
    auto added = root->pages.size();
    if (auto s = Edit(c, *root, slot, std::span(changes).subspan(i, end - i), observe); !s.ok()) return s;
    root->footprint.Account(*slot, -1);
    for (; added < root->pages.size(); ++added) root->footprint.Account(*root->pages[added], 1);
    i = end;
    prev = page + 1;
  }
  root->pages.Share(old, prev, old.size());
  if (observe) ++root->lsn;
  after = std::move(root);
  return {};
}

static Status Earlier(Context& c, const Root& root, size_t i, std::string_view lower, std::optional<Record>& out) {
  // Tombstones can remove every candidate, including the old first key.
  // Seek across empty predecessors without ever crossing the caller's prefix.
  while (i && root.pages[i]->low > lower) {
    Pin rows;
    if (auto s = Materialize(c, *root.pages[--i], rows); !s.ok()) return s;
    if (!rows->Count()) continue;
    auto last = rows->At(rows->Count() - 1);
    if (last.key >= lower) out = last.Copy();
    break;
  }
  return {};
}

Status Lookup(Context& c, const Root& root, std::span<const std::string> keys, ReadView::Results& out, bool floor,
              std::string_view lower) {
  out.clear();
  out.resize(keys.size());
  // A gather owns one contiguous set of pins, regardless of request order.
  // Deduplicate by leaf in a bounded table. It is at most half full.
  constexpr size_t kGroup = 256;
  struct Group {
    const Leaf* leaf;     // Protected by the read view.
    size_t page;          // Ordinal for predecessor fallback.
    size_t first;         // First entry in the flattened pin array.
    size_t layers;        // Number of pins to search, reduced to one after a fold.
    size_t requests = 0;  // Searches sharing these layers.
  };
  for (size_t start = 0; start < keys.size(); start += kGroup) {
    const auto count = std::min(kGroup, keys.size() - start);
    std::array<uint16_t, 2 * kGroup> lookup{};
    std::array<uint16_t, kGroup> index{};
    std::vector<Group> groups;
    groups.reserve(count);
    size_t size = 0;
    Directory<Slot>::Cursor cursor;
    bool ordered = std::is_sorted(keys.begin() + start, keys.begin() + start + count);
    for (size_t j = 0; j < count; ++j) {
      auto& key = keys[start + j];
      if (key < lower) continue;
      const auto locate = [&]() -> std::pair<size_t, const Slot&> {
        if (!ordered) return root.pages.Find(key);
        auto found = root.pages.Seek(key, cursor);
        return {found.page, found.slot};
      };
      auto [page, slot] = locate();
      const auto& leaf = *slot;
      // An unflushed base can only have an unflushed overlay. The snapshot
      // owns both, so a predecessor search needs no gather or extra pins.
      if (!floor && leaf.parts.front().dirty) {
        for (auto part = leaf.parts.rbegin(); part != leaf.parts.rend(); ++part) {
          if (auto row = part->dirty->Exact(key)) {
            if (!row->erased) out[start + j] = row->Copy();
            break;
          }
        }
        continue;
      }
      if (floor && leaf.parts.front().dirty) {
        auto row = Previous(std::span<const Part>(leaf.parts), key);
        if (row) {
          if (row->key >= lower) out[start + j] = row->Copy();
        } else if (auto s = Earlier(c, root, page, lower, out[start + j]); !s.ok())
          return s;
        continue;
      }
      // A hit in the newest delta needs neither the base nor an older delta.
      if (auto& image = leaf.parts.back().dirty; image) {
        if (auto row = image->Exact(key); row && (!row->erased || !floor)) {
          if (!row->erased) out[start + j] = row->Copy();
          continue;
        }
      }
      size_t pos = page % lookup.size();
      while (lookup[pos] && groups[lookup[pos] - 1].page != page) pos = (pos + 1) % lookup.size();
      if (!lookup[pos]) {
        groups.push_back({&leaf, page, size, leaf.parts.size()});
        lookup[pos] = groups.size();
        size += leaf.parts.size();
      }
      index[j] = lookup[pos];
      ++groups[index[j] - 1].requests;
    }
    std::vector<Pin> pins(size);
    std::vector<Need> needs;
    needs.reserve(size);
    for (auto& group : groups) {
      auto& parts = group.leaf->parts;
      for (size_t i = 0; i < parts.size(); ++i) {
        auto& pin = pins[group.first + i];
        if (parts[i].dirty)
          pin = parts[i].dirty;
        else
          needs.push_back({group.leaf, i, &pin});
      }
    }
    if (!needs.empty()) {
      if (auto s = c.cache.Load(needs); !s.ok()) return s;
    }
    // Tombstones left by long runs of adjacent overwrites are especially
    // costly for Floor. Fold a heavily reused chain once for this gather.
    // The temporary pins expire at the end of this bounded gather.
    constexpr size_t kFoldRequests = 32;
    if (floor && count >= kFoldRequests) {
      for (auto& group : groups) {
        if (group.requests < kFoldRequests) continue;
        auto& base = pins[group.first];
        for (size_t i = 1; i < group.leaf->parts.size(); ++i)
          base = std::make_shared<Image>(*base, *pins[group.first + i]);
        group.layers = 1;
      }
    }
    for (size_t j = 0; j < count; ++j) {
      if (!index[j]) continue;
      auto& group = groups[index[j] - 1];
      auto layers = std::span<const Pin>(pins).subspan(group.first, group.layers);
      auto& key = keys[start + j];
      auto& result = out[start + j];
      if (floor) {
        auto row = Previous(layers, key);
        if (row) {
          if (row->key >= lower) result = row->Copy();
        } else if (auto s = Earlier(c, root, group.page, lower, result); !s.ok())
          return s;
      } else {
        for (auto it = layers.rbegin(); it != layers.rend(); ++it) {
          auto row = (*it)->Exact(key);
          if (!row) continue;
          if (!row->erased) result = row->Copy();
          break;
        }
      }
    }
  }
  return {};
}
}  // namespace kytestore::tree::detail

namespace kytestore::tree {
uint64_t ReadView::Sequence() const { return root_ ? root_->lsn : 0; }
uint64_t ReadView::DirtyBytes() const { return root_ ? root_->dirty : 0; }
Status ReadView::Get(std::string_view key, std::string& value) const {
  if (!root_) return {KYTESTORE_CLOSED, {}};
  const auto& leaf = *root_->pages.Find(key).second;
  for (size_t n = leaf.parts.size(); n; --n) {
    auto& ref = leaf.parts[n - 1];
    auto pin = ref.dirty;
    if (!pin) {
      detail::Need need{&leaf, n - 1, &pin};
      if (auto s = context_->cache.Load({&need, 1}); !s.ok()) return s;
    }
    if (auto row = pin->Exact(key)) {
      if (row->erased) break;
      value = row->value;
      return {};
    }
  }
  return {KYTESTORE_NOT_FOUND, {}};
}
Status ReadView::Floor(std::string_view key, Record& row, std::string_view lower) const {
  Results results;
  std::string owned(key);
  if (auto s = MultiFloor({&owned, 1}, results, lower); !s.ok()) return s;
  if (!results.front()) return {KYTESTORE_NOT_FOUND, {}};
  row = std::move(*results.front());
  return {};
}
Status ReadView::MultiGet(std::span<const std::string> keys, Results& out) const {
  return root_ ? detail::Lookup(*context_, *root_, keys, out, false, {}) : Status{KYTESTORE_CLOSED, {}};
}
Status ReadView::MultiFloor(std::span<const std::string> keys, Results& out, std::string_view lower) const {
  return root_ ? detail::Lookup(*context_, *root_, keys, out, true, lower) : Status{KYTESTORE_CLOSED, {}};
}
Status ReadView::Scan(std::string_view begin, std::string_view end, size_t limit, std::vector<Record>& out,
                      bool exclusive) const {
  if (!root_) return {KYTESTORE_CLOSED, {}};
  out.clear();
  out.reserve(std::min<size_t>(limit, 128));
  for (size_t i = root_->Locate(begin); i < root_->pages.size() && out.size() < limit; ++i) {
    const auto& leaf = *root_->pages[i];
    if (!end.empty() && leaf.low >= end) break;
    // A short cursor page over an in-memory base and its active delta
    // should not re-encode the entire leaf on every List. The snapshot
    // owns both images. Prefer the delta on ties, including tombstones.
    if (leaf.parts.size() == 2 && leaf.parts.front().dirty) {
      const auto& base = *leaf.parts.front().dirty;
      const auto& delta = *leaf.parts.back().dirty;
      auto a = base.LowerBound(begin), b = delta.LowerBound(begin);
      while ((a < base.Count() || b < delta.Count()) && out.size() < limit) {
        bool use_delta = b < delta.Count() && (a == base.Count() || delta.Key(b) <= base.Key(a));
        auto row = use_delta ? delta.At(b++) : base.At(a++);
        if (use_delta && a < base.Count() && base.Key(a) == row.key) ++a;
        if (!end.empty() && row.key >= end) return {};
        if (!row.erased && (!exclusive || row.key != begin)) out.push_back(row.Copy());
      }
      continue;
    }
    detail::Pin rows;
    if (auto s = detail::Materialize(*context_, leaf, rows); !s.ok()) return s;
    for (size_t j = rows->LowerBound(begin); j < rows->Count(); ++j) {
      auto row = rows->At(j);
      if (row.key < begin || (exclusive && row.key == begin)) continue;
      if ((!end.empty() && row.key >= end) || out.size() == limit) return {};
      out.push_back(row.Copy());
    }
  }
  return {};
}
Status ReadView::Overlay(const WriteBatch& edits, ReadView& result) const {
  if (!root_) return {KYTESTORE_CLOSED, {}};
  if (auto s = detail::Validate(edits, context_->options.page_bytes); !s.ok()) return s;
  detail::Snapshot updated;
  if (auto s = detail::Apply(*context_, root_, detail::Normalize(edits.Changes()), updated, false); !s.ok()) return s;
  result.context_ = context_;
  result.root_ = std::move(updated);
  return {};
}
}  // namespace kytestore::tree
