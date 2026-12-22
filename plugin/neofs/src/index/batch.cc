#include "index/directory.h"
#include "index/probe.h"

namespace neofs {
Status Directory::GatherNames(const Config& config, const Parents& parents, std::span<const Request* const> requests,
                              std::vector<RowKey>& keys) {
  if (requests.empty()) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto& first = *requests.front();
  if (first.op != Op::Read && first.op != Op::Lookup && first.op != Op::PRead) return Error(KYTESTORE_INVALID_ARGUMENT);
  // One valid RPC may exceed the queue's grouping target. Only limit combinations of callers here.
  const size_t limit = requests.size() == 1 ? BatchLimit(first.op) : GroupLimit(first.op, config.read_group_items);
  size_t count = 0;
  for (const auto* r : requests) {
    auto valid = Validate(*r, config.shard, config.options.shard_count);
    if (!valid.ok()) return valid;
    count += std::max<size_t>(1, r->batch.size());
    if (r->op != first.op || (r->op == Op::Lookup && r->limit != first.limit) || r->parent != first.parent ||
        count > limit)
      return Error(KYTESTORE_INVALID_ARGUMENT);
  }
  if (!parents.Contains(first.parent)) return Error(KYTESTORE_NOT_FOUND);
  keys.reserve(count);
  for (const auto* r : requests) {
    if (r->batch.empty())
      keys.push_back({first.parent, Key(r->name)});
    else
      for (const auto& item : r->batch) keys.push_back({first.parent, Key(item.name)});
  }
  return {};
}
Status Directory::ReadGroup(std::span<const Request* const> requests, Reply& reply) {
  std::vector<RowKey> keys;
  if (auto s = Directory::GatherNames(config_, parents_, requests, keys); !s.ok()) return s;
  reply.results.resize(keys.size());
  const auto& first = *requests.front();
  return ProbeRows(
      journal_, keys.size(), [&](size_t i) -> const RowKey& { return keys[i]; },
      [&](size_t i, const RecordView* row) {
        auto& item = reply.results[i];
        if (!row)
          item.status = Error(KYTESTORE_NOT_FOUND);
        else if (first.op == Op::Read && row->directory)
          item.status = Error(KYTESTORE_INVALID_ARGUMENT);
        else {
          item.entry = row->Describe(keys[i].position.name);
        }
      });
}
}  // namespace neofs
