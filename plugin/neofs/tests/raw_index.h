#pragma once
#include "index/directory.h"

namespace neofs::test {
// Exercise the generic journal, range splits, foreign payloads and delta
// replay directly. This fixture is never linked into an owner or SDK.
class RawIndex final : public Directory {
 public:
  using Directory::Directory;
  Status Apply(const Request& req, Reply& reply);
  PageKey Locate(Inode dir, const Position& pos) const;
  Status Load(const PageKey& key, Page& page, const Changes* prefetched = nullptr);
  Status MutateMany(const Request& request, Reply& reply);
  Status Rename(const Request& req, const Changes* prefetched = nullptr);
  Status RenameMany(const Request& req, Reply& reply);
};
}  // namespace neofs::test
