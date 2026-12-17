#pragma once

#include <unordered_map>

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
  std::vector<size_t> next(count);
  std::unordered_map<const PageKey*, size_t> heads;
  heads.reserve(count);
  std::vector<Index::const_iterator> pages;
  pages.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    const auto& key = key_at(i);
    auto it = journal.Range(key.directory, key.low);
    if (!journal.MayContain(it, key.low)) {
      consume(i, PageView{});
      continue;
    }
    auto [head, added] = heads.try_emplace(&it->first, count);
    if (added) pages.push_back(it);
    next[i] = std::exchange(head->second, i);
  }
  return journal.VisitBatch(pages, [&](const PageKey& boundary, PageView page) {
    for (auto i = heads.at(&boundary); i != count; i = next[i]) consume(i, page);
  });
}
inline Status ProbeRows(Journal& journal, size_t count, auto key_at, auto consume) {
  return ProbePages(journal, count, key_at, [&](size_t i, PageView page) {
    RecordView row;
    consume(i, page && page.Find(key_at(i).low, row) ? &row : nullptr);
  });
}
}  // namespace neofs
