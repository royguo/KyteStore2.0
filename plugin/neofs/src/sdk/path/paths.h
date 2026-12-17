#pragma once

#include <algorithm>
#include <mutex>

#include "sdk/path/path.h"

namespace neofs::sdk::internal {
// One working directory per SDK. Capture it before asynchronous submission
// or resolving both sides of a rename. Canonical absolute paths stay borrowed.
class Paths {
 public:
  void Open(const FilesystemInfo& info) {
    uri_ = "neofs://" + std::to_string(info.cluster_id) + "-" + std::to_string(info.namespace_id) + "-" +
           std::to_string(info.filesystem_id);
  }
  const std::string& Uri() const { return uri_; }
  std::string Get() const {
    std::lock_guard lock(mutex_);
    return cwd_;
  }
  void Set(std::string path) {
    std::lock_guard lock(mutex_);
    cwd_.swap(path);
  }

  std::string Qualified(std::string_view absolute) const {
    constexpr char digits[] = "0123456789ABCDEF";
    std::string out;
    out.reserve(uri_.size() + absolute.size());
    out.append(uri_);
    for (unsigned char c : absolute) {
      if ((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '/' || c == '.' ||
          c == '-' || c == '_' || c == '~')
        out += c;
      else {
        out += '%';
        out += digits[c >> 4];
        out += digits[c & 15];
      }
    }
    return out;
  }

  bool Normalize(std::string_view& path, std::string& storage, std::string_view base = {}) const {
    std::string decoded;
    if (path.empty() || path.size() > 3 * kMaxPathBytes + 96 || path.find('\0') != path.npos) return false;
    // Recognize a scheme only before the first slash. Preserve colons in names.
    if (path.starts_with("neofs://")) {
      path.remove_prefix(8);
      auto end = path.find('/');
      if (uri_.empty() || path.substr(0, end) != std::string_view(uri_).substr(8)) return false;
      path = end == path.npos ? "/" : path.substr(end);
      if (path.size() > 3 * kMaxPathBytes || path.find_first_of("?#") != path.npos) return false;
      if (path.find('%') != path.npos) {
        auto hex = [](char c) {
          if (c >= '0' && c <= '9') return c - '0';
          if (c >= 'a' && c <= 'f') return c - 'a' + 10;
          if (c >= 'A' && c <= 'F') return c - 'A' + 10;
          return -1;
        };
        for (size_t i = 0; i < path.size(); ++i) {
          if (path[i] != '%') {
            decoded += path[i];
            continue;
          }
          if (i + 2 >= path.size()) return false;
          auto a = hex(path[i + 1]), b = hex(path[i + 2]);
          if (a < 0 || b < 0) return false;
          const auto ch = static_cast<char>(a * 16 + b);
          if (!ch || ch == '/') return false;
          decoded += ch;
          i += 2;
        }
        path = decoded;
      }
    } else if (path.starts_with("//") || path.find("://") < path.find('/')) {
      return false;
    }
    if (path.size() > kMaxPathBytes) return false;
    if (ValidPath(path)) {
      if (!decoded.empty()) {
        storage = std::move(decoded);
        path = storage;
      }
      return true;
    }
    storage = path.starts_with('/') ? "/" : base.empty() ? Get() : std::string(base);
    while (!path.empty()) {
      auto name = path.substr(0, path.find('/'));
      path.remove_prefix(name.size() + (name.size() != path.size()));
      if (name.empty() || name == ".") continue;
      if (name == "..") {
        if (storage == "/") return false;
        storage.resize(std::max<size_t>(1, storage.rfind('/')));
      } else {
        if (!ValidName(name)) return false;
        if (storage.size() > 1) storage += '/';
        storage += name;
        if (storage.size() > kMaxPathBytes) return false;
      }
    }
    path = storage;
    return true;
  }

 private:
  std::string uri_;           // Canonical identity, independent of the Coordinator seed list.
  mutable std::mutex mutex_;  // Guards only local working directory snapshots.
  std::string cwd_ = "/";     // Absolute, normalized, never qualified.
};
}  // namespace neofs::sdk::internal
