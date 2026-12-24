#pragma once

#include <charconv>
#include <optional>
#include <string>
#include <string_view>

#include "common/system_util.h"
#include "kytestore/c/blob.h"

namespace kyte::protocol {
// A management request travels only to a discovered MetaServer dashboard. The fixed
// path grammar keeps arbitrary Blob name bytes out of URL delimiters and headers.
struct BlobInspection {
  static constexpr std::string_view kPath = "/api/blob/v1/";
  static constexpr size_t kGroups = 8;
  static constexpr size_t kAliases = 16;
  static constexpr size_t kWork = 8;

  uint64_t cluster = 0;       // Physical cluster from the confirmed Coordinator directory.
  uint64_t offset = 0;        // Absolute byte to locate, clamped to the retained start.
  std::string stamp;          // Map version and visible EOF returned on the previous page, empty on first lookup.
  uint16_t namespace_id = 0;  // Zero for ID lookup. Otherwise the business scope of the exact name.
  std::string key;            // Canonical 32-hex Blob ID or raw, byte-exact name.

  uint64_t group = 0;            // Expected Group at offset for an explicit, single-slot CS observation.
  uint64_t binding = 0;          // Expected MS binding revision. A moved unit requires a new lookup.
  std::optional<uint64_t> slot;  // Absent for normal lookup. The caller cannot supply a CS or Chunk address.

  uint64_t work_group = 0;  // Inclusive seek key for the next membership page. Zero starts at the first record.
  uint64_t work_task = 0;   // Zero identifies a Group anchor, positive numbers identify physical tasks.

  static bool Pair(std::string_view text, uint64_t& first, uint64_t& second) {
    const auto dot = text.find('.');
    return dot != text.npos && Number(text.substr(0, dot), first) && first && Number(text.substr(dot + 1), second);
  }

  bool Valid() const {
    if ((work_group || work_task) && (!work_group || slot || stamp.empty())) return false;
    if ((group || binding || slot) && (!slot || *slot >= 64 || !group || !binding || stamp.empty())) return false;
    if (!cluster) return false;
    uint64_t version, eof;
    if (!stamp.empty() && !Pair(stamp, version, eof)) return false;
    if (namespace_id)
      return !key.empty() && key.size() <= KYTESTORE_BLOB_NAME_MAX_BYTES && key.find('\0') == key.npos && stamp.empty();
    uint64_t high, low;
    return kytestore::SystemUtil::ParseStorageId(key, high, low) && high == cluster && low;
  }

  static bool Number(std::string_view text, uint64_t& out) {
    return text.size() <= 20 && kytestore::SystemUtil::ParseUnsigned(text, out);
  }

  static std::string Hex(std::string_view bytes) {
    constexpr char digits[] = "0123456789abcdef";
    std::string out;
    out.reserve(bytes.size() * 2);
    for (unsigned char byte : bytes) {
      out += digits[byte >> 4];
      out += digits[byte & 15];
    }
    return out;
  }

  std::string Path() const {
    auto path = std::string(kPath) + std::to_string(cluster) + "/" + std::to_string(offset) + "/" +
                (stamp.empty() ? "-" : stamp) + "/" + std::to_string(namespace_id) + "/" +
                (namespace_id ? Hex(key) : key);
    if (slot) path += "/" + std::to_string(group) + "/" + std::to_string(binding) + "/" + std::to_string(*slot);
    if (work_group) path += "/work/" + std::to_string(work_group) + "." + std::to_string(work_task);
    return path;
  }

  static bool Parse(std::string_view path, BlobInspection& out) {
    BlobInspection q;
    if (!path.starts_with(kPath)) return false;
    path.remove_prefix(kPath.size());
    const auto part = [&]() {
      auto slash = path.find('/');
      if (slash == path.npos) return std::string_view{};
      auto item = path.substr(0, slash);
      path.remove_prefix(slash + 1);
      return item;
    };
    if (!Number(part(), q.cluster) || !Number(part(), q.offset)) return false;
    auto marker = part();
    if (marker.empty()) return false;
    if (marker != "-") q.stamp = marker;
    uint64_t ns;
    if (!Number(part(), ns) || ns > UINT16_MAX) return false;
    q.namespace_id = static_cast<uint16_t>(ns);
    if (ns) {
      if (path.size() > 2 * KYTESTORE_BLOB_NAME_MAX_BYTES || path.size() % 2) return false;
      while (!path.empty()) {
        unsigned byte;
        auto [end, ec] = std::from_chars(path.data(), path.data() + 2, byte, 16);
        if (ec != std::errc{} || end != path.data() + 2) return false;
        q.key += static_cast<char>(byte);
        path.remove_prefix(2);
      }
    } else if (path.find('/') != path.npos) {
      q.key = part();
      auto action = part();
      if (action == "work") {
        if (!Pair(path, q.work_group, q.work_task)) return false;
      } else if (!Number(action, q.group) || !Number(part(), q.binding) || !Number(path, q.slot.emplace())) {
        return false;
      }
    } else {
      q.key = path;
    }
    if (!q.Valid()) return false;
    out = std::move(q);
    return true;
  }
};
}  // namespace kyte::protocol
