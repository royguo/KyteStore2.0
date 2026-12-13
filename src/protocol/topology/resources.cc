#include "protocol/topology/resources.h"

#include <algorithm>

#include "common/system_util.h"

namespace kyte::coordinator::resources {
bool ValidName(std::string_view s, size_t max_bytes) {
  return s.size() <= max_bytes && std::none_of(s.begin(), s.end(), [](unsigned char c) { return c < 32 || c == 127; });
}
std::string ResourceKey(uint64_t id) {
  auto digits = std::to_string(id);
  return "r" + std::string(20 - digits.size(), '0') + digits;
}
std::string GroupKey(std::string_view group) { return "q" + std::string(group); }
std::string Reply::Cursor() const {
  if (!entries.empty()) return ResourceKey(entries.back().resource);
  return groups.empty() ? std::string{} : GroupKey(groups.back());
}
static bool ValidCursor(std::string_view cursor) {
  if (cursor.empty()) return true;
  uint64_t id;
  auto tail = cursor.substr(1);
  if (cursor.front() == 'q') return !tail.empty() && ValidName(tail);
  return cursor.front() == 'r' && tail.size() == 20 && kytestore::SystemUtil::ParseUnsigned(tail, id);
}
Result Request::Validate() const {
  if (!cluster || !ns || !ValidName(directory) || !ValidName(id, KYTESTORE_RESOURCE_REQUEST_ID_MAX))
    return {Code::kInvalidArgument};
  if (id.empty())
    return changes.empty() && (after.empty() || (revision && ValidCursor(after))) ? Result{}
                                                                                  : Result{Code::kInvalidArgument};
  if (!after.empty() || changes.empty() || changes.size() > KYTESTORE_RESOURCE_BATCH_MAX)
    return {Code::kInvalidArgument};
  for (size_t i = 0; i < changes.size(); ++i) {
    const auto& c = changes[i];
    if (!ValidName(c.from) || !ValidName(c.to) || c.from == c.to || (i && changes[i - 1].resource >= c.resource))
      return {Code::kInvalidArgument};
  }
  return {};
}
std::string Request::EncodeChanges() const {
  std::string body;
  for (const auto& c : changes)
    body.append(std::to_string(c.resource)).append("\t").append(c.from).append("\t").append(c.to).append("\n");
  return body;
}
}  // namespace kyte::coordinator::resources
