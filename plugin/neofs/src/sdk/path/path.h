#pragma once

#include "protocol.h"

namespace neofs::sdk::internal {
// Paths are borrowed for one synchronous operation. Keep the remaining slash at the
// front of each suffix so that no component or shared prefix needs a string allocation.
inline std::string_view NextName(std::string_view& path) {
  path.remove_prefix(1);
  const auto name = path.substr(0, path.find('/'));
  path.remove_prefix(name.size());
  return name;
}

inline bool ValidPath(std::string_view path) {
  if (!path.starts_with('/') || path.size() > kMaxPathBytes) return false;
  if (path == "/") return true;
  while (!path.empty())
    if (!ValidName(NextName(path))) return false;
  return true;
}

// Only the containing directory needs resolution. The final operation consumes
// the leaf name directly, including for creates where the leaf must be absent.
struct Leaf {
  std::string_view parent;  // Absolute path up to the last component, "/" for a top-level name.
  std::string_view name;    // A single validated component.
  bool Split(std::string_view path) {
    if (!path.starts_with('/') || path.size() > kMaxPathBytes) return false;
    const auto slash = path.rfind('/');
    if (slash == 1) return false;  // "//name" would otherwise look like "/name".
    parent = path.substr(0, slash ? slash : 1);
    name = path.substr(slash + 1);
    return ValidName(name);
  }
};

// Resolve both sides of a rename against the same common ancestor. Each operation starts at root,
// so a later path walk observes a rename by any SDK without waiting for a cache invalidation.
class PathResolver {
 public:
  static Status Resolve(std::string_view path, Inode& directory, auto&& lookup) {
    if (!ValidPath(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
    directory = kRoot;
    return Walk(path, directory, lookup);
  }

  static Status Pair(std::string_view a, std::string_view b, Inode& first, Inode& second, auto&& lookup) {
    if (!ValidPath(a) || !ValidPath(b)) return Error(KYTESTORE_INVALID_ARGUMENT);
    first = kRoot;
    while (a.size() > 1 && b.size() > 1) {
      auto left = a, right = b;
      const auto name = NextName(left);
      if (name != NextName(right)) break;
      auto s = Step(first, name, lookup);
      if (!s.ok()) return s;
      a = left;
      b = right;
    }
    second = first;
    auto s = Walk(a, first, lookup);
    return s.ok() ? Walk(b, second, lookup) : s;
  }

 private:
  static Status Step(Inode& parent, std::string_view name, auto& lookup) {
    Entry child;
    auto s = lookup(parent, name, child);
    if (!s.ok()) return s;
    if (!child.directory) return {KYTESTORE_INVALID_ARGUMENT, "expected a directory in the path"};
    parent = child.inode;
    return {};
  }
  static Status Walk(std::string_view path, Inode& directory, auto& lookup) {
    while (path.size() > 1) {
      auto s = Step(directory, NextName(path), lookup);
      if (!s.ok()) return s;
    }
    return {};
  }
};
}  // namespace neofs::sdk::internal
