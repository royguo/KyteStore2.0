#include "index/directory.h"
namespace neofs {
Status Directory::RequireEmpty(Inode dir) const {
  ScanRows first;
  if (auto s = journal_.Rows().Scan(dir, {}, 1, first); !s.ok()) return s;
  return first.empty() ? Status{} : Error(KYTESTORE_BUSY);
}
Status Directory::List(const Request& req, Reply& reply) {
  const auto limit = req.limit & ~kListWithAttributes;
  ScanRows names;
  auto cursor = req.name.empty() ? Position{} : Key(req.name);
  if (auto s = journal_.Rows().Scan(req.parent, cursor, size_t(limit) + 1, names, true); !s.ok()) return s;
  for (auto& [key, row] : names) {
    if (reply.entries.size() == limit) {
      reply.more = true;
      break;
    }
    reply.entries.push_back(row.Describe(key.name));
  }
  return {};
}
}  // namespace neofs
