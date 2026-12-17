#pragma once

#include <folly/container/F14Map.h>
#include <folly/container/small_vector.h>

#include "storage/journal.h"

namespace neofs {
// Borrow a single matching row without materializing its value. The callback must
// finish before the next journal access can evict the page or destroy the scratch copy.
inline Status ProbeRow(Journal& journal, Inode table, const Position& key, auto consume) {
  auto it = journal.Range(table, key);
  if (!journal.MayContain(it, key)) return Error(KYTESTORE_NOT_FOUND);
  Page scratch;
  PageView view;
  auto s = journal.View(it->first, scratch, view);
  if (!s.ok()) return s;
  RecordView borrowed;
  if (!view.Find(key, borrowed)) return Error(KYTESTORE_NOT_FOUND);
  return consume(borrowed);
}

// Resolve each contributing leaf once, even across different tables. During
// the FIFO read the boundary addresses and caller keys are stable. A borrowed
// result is valid only inside consume. Missing pages have an empty view.
inline Status ProbePages(Journal& journal, size_t count, auto key_at, auto consume) {
  if (!count) return {};
  // Adjacent reads often share a single leaf. Allocate the hash table only for additional leaves.
  // VisitBatch can reorder pages, so identify the first group by its stable index key.
  const PageKey* first = nullptr;
  size_t first_head = count;
  folly::small_vector<size_t, 8> next(count);
  folly::small_vector<Index::const_iterator, 1> pages;
  folly::F14ValueMap<const PageKey*, size_t> heads;
  for (size_t i = 0; i < count; ++i) {
    const auto& key = key_at(i);
    auto it = journal.Range(key.directory, key.low);
    if (!journal.MayContain(it, key.low)) {
      consume(i, PageView{});
      continue;
    }
    if (!first) {
      first = &it->first;
      pages.push_back(it);
    }
    if (&it->first == first) {
      next[i] = std::exchange(first_head, i);
      continue;
    }
    if (heads.empty()) {
      heads.reserve(count - 1);
      pages.reserve(count);
    }
    auto [head, added] = heads.try_emplace(&it->first, count);
    if (added) pages.push_back(it);
    next[i] = std::exchange(head->second, i);
  }
  return journal.VisitBatch(pages, [&](const PageKey& boundary, PageView page) {
    const auto head = &boundary == first ? first_head : heads.at(&boundary);
    for (auto i = head; i != count; i = next[i]) consume(i, page);
  });
}
inline Status ProbeRows(Journal& journal, size_t count, auto key_at, auto consume) {
  return ProbePages(journal, count, key_at, [&](size_t i, PageView page) {
    RecordView row;
    consume(i, page && page.Find(key_at(i).low, row) ? &row : nullptr);
  });
}
}  // namespace neofs
