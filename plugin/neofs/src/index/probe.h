#pragma once
#include "storage/journal.h"

namespace neofs {
// Borrowed results are valid only during the callback.
inline Status ProbeRow(Journal& journal, Inode table, const Position& key, auto consume) {
  Record row;
  if (auto s = journal.Rows().Lookup(table, key, row); !s.ok()) return s;
  return consume(Borrow(row));
}
inline Status ProbeRows(Journal& journal, size_t count, auto key_at, auto consume) {
  if (!count) return {};
  // The single-name and single-inode RPCs need no batch scratch. An
  // ordinary miss still consumes one result slot, just like MultiGet.
  if (count == 1) {
    const auto& key = key_at(0);
    Record owned;
    auto s = journal.Rows().Lookup(key.directory, key.position, owned);
    if (s.code == KYTESTORE_NOT_FOUND) {
      consume(0, static_cast<const RecordView*>(nullptr));
    } else if (!s.ok()) {
      return s;
    } else {
      auto row = Borrow(owned);
      consume(0, &row);
    }
    return {};
  }
  std::vector<RowKey> keys;
  keys.reserve(count);
  for (size_t i = 0; i < count; ++i) keys.push_back(key_at(i));
  std::vector<std::optional<Record>> rows;
  if (auto s = journal.Rows().Probe(keys, rows); !s.ok()) return s;
  for (size_t i = 0; i < count; ++i) {
    if (rows[i]) {
      auto row = Borrow(*rows[i]);
      consume(i, &row);
    } else
      consume(i, static_cast<const RecordView*>(nullptr));
  }
  return {};
}
}  // namespace neofs
