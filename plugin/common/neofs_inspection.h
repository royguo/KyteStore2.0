#pragma once

#include <charconv>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>

// Shared by the console and the optional NM management endpoint. Neither
// component needs the other's client, storage types or RPC implementation.
namespace neofs::inspection {
inline constexpr std::string_view kPrefix = "/inspect/neofs/v1/";
inline constexpr size_t kPage = 24;
inline constexpr size_t kPath = 4096;

inline bool Number(std::string_view text, auto& n) {
  if (text.empty() || (text.size() > 1 && text.front() == '0')) return false;
  const auto end = text.data() + text.size();
  auto parsed = std::from_chars(text.data(), end, n);
  return parsed.ec == std::errc{} && parsed.ptr == end;
}

inline std::string Hex(std::string_view text) {
  std::string out;
  out.reserve(text.size() * 2);
  constexpr char hex[] = "0123456789abcdef";
  for (unsigned char c : text) {
    out += hex[c >> 4];
    out += hex[c & 15];
  }
  return out;
}

inline bool Unhex(std::string_view s, std::string& out, size_t limit) {
  if (s.size() > limit * 2 || s.size() % 2) return false;
  out.clear();
  for (; !s.empty(); s.remove_prefix(2)) {
    unsigned byte;
    auto d = std::from_chars(s.data(), s.data() + 2, byte, 16);
    if (d.ec != std::errc{} || d.ptr != s.data() + 2) return false;
    out += static_cast<char>(byte);
  }
  return true;
}

struct Query {
  uint64_t cluster = 0, filesystem = 0, nm = 0;
  uint16_t ns = 0, shard = 0;
  uint64_t inode = 0, after = 0, fence = 0;
  std::string view, path, cursor;

  bool Valid() const {
    if (!cluster || !ns || !filesystem || !nm || (view != "children" && !cursor.empty())) return false;
    if (view == "path")
      return path.starts_with('/') && path.size() <= kPath && path.find('\0') == path.npos && !inode && !shard &&
             !after && !fence;
    if (!path.empty()) return false;
    if (view == "space") return !shard && !inode && after < UINT16_MAX && (!after || fence);
    if (view == "files" || view == "directories") return !inode && (!after || fence);
    if (!inode || (inode == 1 ? shard != 0 : (inode < 65536 || uint16_t(inode) != shard))) return false;
    if (view == "children") return after < UINT16_MAX && cursor.size() <= 255 && ((!after && cursor.empty()) || fence);
    if (view == "directory") return !after;
    return view == "inode" && inode != 1 && !(inode >> 63) && after <= INT64_MAX && (!after || fence);
  }
  // Fixed numeric fields and a hex-encoded absolute path avoid URL decoding
  // differences. 'after' is an exclusive inode cursor, a logical byte
  // offset, or a directory placement slot paired with the last raw name.
  std::string Target() const {
    std::string out(kPrefix);
    for (uint64_t n : {cluster, uint64_t(ns), filesystem, nm, uint64_t(shard), inode, after, fence})
      out += std::to_string(n) + "/";
    return out + view + "/" + Hex(view == "children" ? cursor : path);
  }
  static bool Parse(std::string_view s, Query& q) {
    if (!s.starts_with(kPrefix)) return false;
    s.remove_prefix(kPrefix.size());
    auto take = [&]() {
      auto n = s.find('/');
      if (n == s.npos) return std::string_view{};
      auto part = s.substr(0, n);
      s.remove_prefix(n + 1);
      return part;
    };
    Query parsed;
    if (!Number(take(), parsed.cluster) || !Number(take(), parsed.ns) || !Number(take(), parsed.filesystem) ||
        !Number(take(), parsed.nm) || !Number(take(), parsed.shard) || !Number(take(), parsed.inode) ||
        !Number(take(), parsed.after) || !Number(take(), parsed.fence))
      return false;
    parsed.view = take();
    if (!Unhex(s, parsed.view == "children" ? parsed.cursor : parsed.path, kPath)) return false;
    if (!parsed.Valid()) return false;
    q = std::move(parsed);
    return true;
  }
};
}  // namespace neofs::inspection
