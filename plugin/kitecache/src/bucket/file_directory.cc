#include <set>

#include "bucket/encoding.h"
#include "bucket/files.h"

namespace kytestore::kitecache {
static constexpr std::string_view kMagic = "KiteCacheFiles/5\n";

static bool Digits(std::string_view name) {
  return !name.empty() && name.size() <= 20 && name.find_first_not_of("0123456789") == name.npos;
}

static bool FileNameValid(std::string_view name) {
  const auto dot = name.rfind('.');
  return dot != name.npos && Digits(name.substr(0, dot)) && (name.substr(dot) == ".sst" || name.substr(dot) == ".blob");
}

static bool ManifestNameValid(std::string_view name) { return name.starts_with("MANIFEST-") && Digits(name.substr(9)); }

Status FileDirectory::Encode(std::string_view identity, std::string& bytes) const {
  if (!ManifestNameValid(current) || manifest.empty() || entries.size() > UINT32_MAX)
    return {KYTESTORE_CORRUPTION, "invalid native directory"};
  bytes.assign(kMagic);
  bytes.append(identity).push_back('\n');
  encoding::Append(bytes, entries.size(), 4);
  std::set<uint64_t> tokens;
  std::set<std::pair<uint64_t, uint64_t>> ids;
  for (const auto& [name, ref] : entries) {
    if (!FileNameValid(name) || (ref.policy && !name.ends_with(".sst")) || !ref.token || !ref.bytes ||
        ref.bytes > BlobCreateOptions::kMaxCapacityBytes || !ref.id.high || !ref.id.low ||
        !tokens.insert(ref.token).second || !ids.emplace(ref.id.high, ref.id.low).second)
      return {KYTESTORE_CORRUPTION, "invalid native file"};
    bytes.push_back(static_cast<char>(name.size()));
    bytes.append(name);
    encoding::Append(bytes, ref.token, 8);
    encoding::Append(bytes, ref.bytes, 8);
    bytes.push_back(static_cast<char>(ref.policy));
    encoding::Append(bytes, ref.id.high, 8);
    encoding::Append(bytes, ref.id.low, 8);
  }
  bytes.append(current).push_back('\n');
  if (bytes.size() >= kMaxBytes || manifest.size() > kMaxBytes - bytes.size())
    return {KYTESTORE_REQUEST_TOO_LARGE, "bucket file directory exceeds 64 MiB"};
  bytes.append(manifest);
  return {};
}

Status FileDirectory::Decode(std::string_view identity, std::string_view bytes) {
  // Validate all basenames before opening any paths. A damaged remote file never chooses a local directory.
  const auto prefix = std::string(kMagic).append(identity).append("\n");
  if (bytes.size() > kMaxBytes || !bytes.starts_with(prefix) || bytes.size() < prefix.size() + 4)
    return {KYTESTORE_CORRUPTION, "invalid bucket file directory"};
  bytes.remove_prefix(prefix.size());
  const auto count = encoding::Read(bytes.substr(0, 4));
  bytes.remove_prefix(4);
  FileDirectory parsed;
  std::set<uint64_t> seen;
  std::set<std::pair<uint64_t, uint64_t>> ids;
  for (uint64_t i = 0; i < count; ++i) {
    if (bytes.empty()) return {KYTESTORE_CORRUPTION, "truncated file list"};
    const size_t n = static_cast<unsigned char>(bytes.front());
    bytes.remove_prefix(1);
    if (bytes.size() < n + 33 || !FileNameValid(bytes.substr(0, n)))
      return {KYTESTORE_CORRUPTION, "invalid native file basename"};
    const auto policy = static_cast<unsigned char>(bytes[n + 16]);
    if (policy > 1 || (policy && !bytes.substr(0, n).ends_with(".sst")))
      return {KYTESTORE_CORRUPTION, "invalid native file role"};
    const Entry ref{encoding::Read(bytes.substr(n, 8)),
                    encoding::Read(bytes.substr(n + 8, 8)),
                    policy == 1,
                    {encoding::Read(bytes.substr(n + 17, 8)), encoding::Read(bytes.substr(n + 25, 8))}};
    if (!ref.token || !ref.bytes || ref.bytes > BlobCreateOptions::kMaxCapacityBytes || !ref.id.high || !ref.id.low ||
        !ids.emplace(ref.id.high, ref.id.low).second || !seen.insert(ref.token).second ||
        !parsed.entries.emplace(bytes.substr(0, n), ref).second)
      return {KYTESTORE_CORRUPTION, "invalid or duplicate native file reference"};
    bytes.remove_prefix(n + 33);
  }
  const auto end = bytes.find('\n');
  if (end == bytes.npos || end + 1 == bytes.size() || !ManifestNameValid(bytes.substr(0, end)))
    return {KYTESTORE_CORRUPTION, "invalid CURRENT or missing MANIFEST"};
  parsed.current.assign(bytes.substr(0, end));
  parsed.manifest.assign(bytes.substr(end + 1));
  *this = std::move(parsed);
  return {};
}
}  // namespace kytestore::kitecache
