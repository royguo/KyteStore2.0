#include <array>

#include "../raw_index.h"
namespace neofs::test {
bool RawIndex::Empty(Inode dir) const {
  const auto& pages = journal_.Pages();
  auto it = pages.lower_bound({dir, {}});
  return it == pages.end() || it->first.directory != dir;
}
Status RawIndex::List(const Request& req, Reply& reply) {
  const auto& pages = journal_.Pages();
  Position after = req.name.empty() ? Position{} : Key(req.name);
  auto it = pages.upper_bound({req.parent, after});
  // The anchor may have been deleted or split since the previous batch. Seek by the exclusive logical key.
  if (it != pages.begin() && std::prev(it)->first.directory == req.parent) --it;
  auto consume = [&](const PageKey&, PageView view) {
    if (!reply.more) reply.more = view.AppendAfter(after, req.limit, reply.entries);
  };
  while (it != pages.end() && it->first.directory == req.parent) {
    if (reply.entries.size() == req.limit) {
      reply.more = true;
      break;
    }
    // The anchor page may contain names before the cursor. Count its full size conservatively
    // so the first gather never speculates beyond the last page needed for this request.
    std::array<Index::const_iterator, kMaxBatch> window;
    size_t n = 0, entries = reply.entries.size();
    do {
      entries += journal_.Entries(it);
      window[n++] = it++;
    } while (n < config_.read_window && entries < req.limit && it != pages.end() && it->first.directory == req.parent);
    auto s = journal_.Visit({window.data(), n}, consume, PageAccess::Scan);
    if (!s.ok()) return s;
  }
  return {};
}
}  // namespace neofs::test
