#pragma once

#include <map>
#include <set>

#include "check.h"

namespace neofs::test {
// Run only after writers have stopped and all participants have recovered.
// ListFiles has no cross-shard snapshot. This test deliberately pays for an
// independent whole-tree count outside the NM startup and GC paths.
inline void CheckLinkCounts(const Client& sdk) {
  struct Names {
    uint32_t expected;  // Count reported by the first visible name.
    uint64_t seen;      // Entries found across all directories and shards.
    uint64_t size;      // All aliases must observe the same EOF.
  };
  std::map<Inode, Names> files;
  std::set<Inode> visited;
  std::vector<std::string> paths{"/"};
  while (!paths.empty()) {
    auto parent = std::move(paths.back());
    paths.pop_back();
    std::string cursor;
    do {
      Listing page;
      OK(sdk.ListFiles(parent, cursor, 128, page));
      for (const auto& e : page.entries) {
        if (e.directory) {
          CHECK(!e.nlink && visited.insert(e.inode).second);
          paths.push_back((parent == "/" ? parent : parent + "/") + e.name);
          continue;
        }
        auto it = files.try_emplace(e.inode, Names{e.nlink, 0, e.size}).first;
        auto& names = it->second;
        CHECK(e.nlink && e.nlink == names.expected && e.size == names.size);
        CHECK(++names.seen <= names.expected);
      }
      CHECK(page.next.empty() || page.next != cursor);
      cursor = std::move(page.next);
    } while (!cursor.empty());
  }
  for (const auto& [_, counts] : files) CHECK(counts.seen == counts.expected);
}
}  // namespace neofs::test
