#include "coordinator/topology/assignments.h"

#include <openssl/sha.h>

#include <map>
#include <stdexcept>

#include "common/system_util.h"

namespace kyte::coordinator::resources {
using kytestore::SystemUtil;
static std::string Digest(std::string_view bytes) {
  unsigned char digest[SHA256_DIGEST_LENGTH];
  if (!SHA256(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size(), digest))
    throw std::runtime_error("SHA-256 unavailable");
  return {reinterpret_cast<const char*>(digest), sizeof(digest)};
}
std::string Directory::Prefix(const Request& r) {
  // Fixed-width directory identity leaves room for a full group name in the SQL binary primary key.
  return "R1/" + std::to_string(r.ns) + "/" + Digest(r.directory) + char(0);
}
static Result ReadPage(topology::Rows& rows, const Request& r, Reply& out) {
  if (r.revision && r.revision != out.revision) return {Code::kConflict};
  const auto lower = r.after.empty() ? std::string("q") : r.after + char(0);
  const auto records = rows.Scan(lower, "s", kPageSize + 1);
  std::string_view previous = r.after;
  for (const auto& [key, value] : records) {
    if (!out.revision || key.empty() || key <= previous) return {Code::kCorruption, "invalid resource topology order"};
    previous = key;
    uint64_t id = 0;
    auto suffix = std::string_view(key).substr(1);
    if (key.front() == 'q') {
      if (suffix.empty() || !ValidName(suffix) || value != "O1") return {Code::kCorruption, "invalid owner group"};
    } else if (key.front() != 'r' || suffix.size() != 20 || !SystemUtil::ParseUnsigned(suffix, id) ||
               !value.starts_with("G1/") || value.size() == 3 || !ValidName(std::string_view(value).substr(3)))
      return {Code::kCorruption, "invalid resource assignment"};
    if (out.Size() == kPageSize) {
      out.more = true;
      break;
    }
    if (key.front() == 'q')
      out.groups.emplace_back(suffix);
    else
      out.entries.push_back({id, value.substr(3)});
  }
  return {};
}
static std::string Fingerprint(const Request& r) {
  const auto bytes = "A1/" + std::to_string(r.revision) + "\n" + r.EncodeChanges();
  return Digest(bytes);
}
static Result Replay(std::string_view receipt, std::string_view digest, Reply& out) {
  // Version, decision byte, 32 digest bytes, then the decimal revision of the original decision.
  uint64_t decided;
  constexpr size_t start = 4 + SHA256_DIGEST_LENGTH;
  if (receipt.size() <= start || !receipt.starts_with("A1/") || (receipt[3] != '+' && receipt[3] != '-') ||
      !SystemUtil::ParseCanonicalUnsigned(receipt.substr(start), decided) || decided > out.revision ||
      (receipt[3] == '+' && !decided))
    return {Code::kCorruption, "invalid resource operation receipt"};
  out.conflict = receipt[3] == '-' || receipt.substr(4, SHA256_DIGEST_LENGTH) != digest;
  out.revision = decided;
  return {};
}
Result Directory::Apply(topology::Rows& rows, const Request& r, Reply& out) {
  out = {};
  if (auto s = r.Validate(); !s.ok()) return s;
  if (auto header = rows.Get("v");
      header &&
      (!header->starts_with("V1/") ||
       !SystemUtil::ParseCanonicalUnsigned(std::string_view(*header).substr(3), out.revision) || !out.revision))
    return {Code::kCorruption, "invalid resource revision"};
  if (r.id.empty()) return ReadPage(rows, r, out);
  const std::string receipt_key = "i" + r.id;
  auto digest = Fingerprint(r);
  // Resolve replays before comparing the current version. A later owner must survive a late retry.
  if (auto receipt = rows.Get(receipt_key)) return Replay(*receipt, digest, out);
  out.conflict = r.revision != out.revision;
  if (!out.conflict) {
    for (const auto& c : r.changes) {
      auto current = rows.Get(ResourceKey(c.resource));
      if (current &&
          (!current->starts_with("G1/") || current->size() == 3 || !ValidName(std::string_view(*current).substr(3))))
        return {Code::kCorruption, "invalid group"};
      if ((current ? std::string_view(*current).substr(3) : std::string_view{}) != c.from) {
        out.conflict = true;
        break;
      }
    }
  }
  // All preconditions have been evaluated. A rejected batch writes only its replay decision.
  if (!out.conflict) {
    if (out.revision == UINT64_MAX) return {Code::kOutOfRange, "resource revision exhausted"};
    std::map<std::string_view, bool> roles;
    for (const auto& c : r.changes) {
      if (!c.from.empty()) roles[c.from] = true;
      if (!c.to.empty()) roles.try_emplace(c.to, false);
    }
    // A source is an established owner. Materialize a new destination once and retain even empty roles.
    for (auto [name, source] : roles) {
      auto key = GroupKey(name);
      auto marker = rows.Get(key);
      if ((!marker && source) || (marker && *marker != "O1")) return {Code::kCorruption, "invalid owner role"};
      if (!marker) rows.Put(key, "O1");
    }
    for (const auto& c : r.changes) {
      if (c.to.empty())
        rows.Erase(ResourceKey(c.resource));
      else
        rows.Put(ResourceKey(c.resource), "G1/" + c.to);
    }
    rows.Put("v", "V1/" + std::to_string(++out.revision));
  }
  rows.Put(receipt_key, (out.conflict ? "A1/-" : "A1/+") + digest + std::to_string(out.revision));
  return {};
}
}  // namespace kyte::coordinator::resources
