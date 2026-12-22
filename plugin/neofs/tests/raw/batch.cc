#include "../raw_index.h"
#include "probe.h"
namespace neofs::test {
Status RawIndex::ReadGroup(std::span<const Request* const> requests, Reply& reply) {
  std::vector<PageKey> keys;
  if (auto s = Directory::GatherNames(config_, parents_, requests, keys); !s.ok()) return s;
  reply.results.resize(keys.size());
  const auto& first = *requests.front();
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
}  // namespace neofs::test
