#include "protocol/topology/resource_wire.h"

#include "protocol/frame_number.h"

namespace kyte::coordinator::resources {
using protocol::ParseFrameNumber;
void Wire::Encode(const Request& r, size_t bytes, Frame& f) {
  EncodeFields(f, "KTR1", {r.cluster, uint64_t(r.ns), r.directory, r.revision, r.after, r.id, uint64_t(bytes)});
}
bool Wire::Decode(const Frame& f, Request& r, size_t& bytes) {
  Fields a;
  if (Split(f, a) != 8 || a[0] != "KTR1" || !ParseFrameNumber(a[1], r.cluster) || !ParseFrameNumber(a[2], r.ns) ||
      !ParseFrameNumber(a[4], r.revision) || !ParseFrameNumber(a[7], bytes) || bytes > kMaxChangeBytes ||
      a[6].empty() != (bytes == 0))
    return false;
  r.directory = a[3];
  r.after = a[5];
  r.id = a[6];
  return true;
}
static bool Field(std::string_view& text, char delimiter, std::string_view& value) {
  auto n = text.find(delimiter);
  if (n == text.npos) return false;
  value = text.substr(0, n);
  text.remove_prefix(n + 1);
  return true;
}
bool Wire::DecodeChanges(std::string_view data, Request& r) {
  while (!data.empty()) {
    std::string_view line, id, from;
    uint64_t resource;
    if (r.changes.size() >= KYTESTORE_RESOURCE_BATCH_MAX || !Field(data, '\n', line) || !Field(line, '\t', id) ||
        !Field(line, '\t', from) || !ParseFrameNumber(id, resource))
      return false;
    r.changes.push_back({resource, std::string(from), std::string(line)});
  }
  return true;
}
std::string Wire::EncodePage(const Reply& r) {
  std::string body;
  for (const auto& group : r.groups) body.append("G\t").append(group).append("\n");
  for (const auto& e : r.entries)
    body.append("R\t").append(std::to_string(e.resource)).append("\t").append(e.group).append("\n");
  return body;
}
bool Wire::DecodePage(std::string_view data, const Request& req, Reply& r) {
  auto previous = req.after;
  while (!data.empty()) {
    std::string_view line, type, id;
    if (r.Size() >= kPageSize || !Field(data, '\n', line) || !Field(line, '\t', type)) return false;
    std::string key;
    if (type == "G") {
      if (line.empty() || !ValidName(line)) return false;
      key = GroupKey(line);
      r.groups.emplace_back(line);
    } else if (type == "R") {
      uint64_t resource;
      if (!Field(line, '\t', id) || !ParseFrameNumber(id, resource) || line.empty() || !ValidName(line)) return false;
      key = ResourceKey(resource);
      r.entries.push_back({resource, std::string(line)});
    } else
      return false;
    if (key <= previous) return false;
    previous = std::move(key);
  }
  return (!r.more || (r.Size() == kPageSize && (r.entries.empty() || r.entries.back().resource != UINT64_MAX))) &&
         (r.revision || !r.Size()) && (!req.revision || r.revision == req.revision);
}
void Wire::Encode(const Result& s, uint64_t cluster, const Reply& r, size_t bytes, Frame& f) {
  EncodeFields(f, "KTS1",
               {uint64_t(s.code), uint64_t(s.cause), uint64_t(EncodeHint(s)), cluster, r.revision, uint64_t(r.more),
                uint64_t(bytes)});
}
bool Wire::Decode(const Frame& f, uint64_t cluster, Result& s, Reply& r, size_t& bytes) {
  Fields a;
  uint32_t code, cause, more;
  uint64_t got;
  if (Split(f, a) != 8 || a[0] != "KTS1" || !ParseFrameNumber(a[1], code) || !kytestore::client::IsValidCode(code) ||
      !ParseFrameNumber(a[2], cause) || !kytestore::client::IsValidCode(cause) || !ParseFrameNumber(a[4], got) ||
      !ParseFrameNumber(a[5], r.revision) || !ParseFrameNumber(a[6], more) || more > 1 ||
      !ParseFrameNumber(a[7], bytes) || bytes > kMaxPageBytes || (code && (r.revision || more || bytes)))
    return false;
  r.more = more;
  s.code = Code(code);
  s.cause = Code(cause);
  return (cluster == got || s.code == Code::kClusterMismatch) && DecodeHint(a[3], s);
}
}  // namespace kyte::coordinator::resources
