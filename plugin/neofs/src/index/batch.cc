#include "index/directory.h"
#include "index/probe.h"

namespace neofs {
Status Directory::ReadGroup(std::span<const Request* const> requests, Reply& reply) {
  if (requests.empty()) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto& first = *requests.front();
  if (first.op != Op::Read && first.op != Op::Lookup && first.op != Op::PRead) return Error(KYTESTORE_INVALID_ARGUMENT);
  // One valid RPC may exceed the queue's grouping target. Only limit combinations of callers here.
  const size_t limit = requests.size() == 1 ? BatchLimit(first.op) : GroupLimit(first.op, config_.read_group_items);
  size_t count = 0;
  for (const auto* r : requests) {
    auto valid = Validate(*r, config_.shard, config_.options.shard_count);
    if (!valid.ok()) return valid;
    count += std::max<size_t>(1, r->batch.size());
    if (r->op != first.op || (r->op == Op::Lookup && r->limit != first.limit) || r->parent != first.parent ||
        count > limit)
      return Error(KYTESTORE_INVALID_ARGUMENT);
  }
  if (!parents_.Contains(first.parent)) return Error(KYTESTORE_NOT_FOUND);
  reply.results.resize(count);
  std::vector<PageKey> keys;
  keys.reserve(count);
  for (const auto* r : requests) {
    if (r->batch.empty())
      keys.push_back({first.parent, Key(r->name)});
    else
      for (const auto& item : r->batch) keys.push_back({first.parent, Key(item.name)});
  }
  std::vector<ContentRead> contents;
  auto s = ProbeRows(
      journal_, keys.size(), [&](size_t i) -> const PageKey& { return keys[i]; },
      [&](size_t i, const RecordView* row) {
        auto& item = reply.results[i];
        if (!row)
          item.status = Error(KYTESTORE_NOT_FOUND);
        else if (first.op == Op::Read && row->directory)
          item.status = Error(KYTESTORE_INVALID_ARGUMENT);
        else {
          item.entry = row->Describe(keys[i].low.name);
          if (first.op == Op::Read && row->External()) {
            if (auto ref = std::get_if<Payload>(&row->data))
              contents.push_back({*ref, &item.data});
            else
              item.data = std::get<std::string_view>(row->data);
          }
        }
      });
  return s.ok() && !contents.empty() ? journal_.ReadContents(contents) : s;
}
}  // namespace neofs
