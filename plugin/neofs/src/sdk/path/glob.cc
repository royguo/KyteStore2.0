#include "sdk/path/glob.h"

#include <map>

#include "sdk/client_impl.h"

namespace neofs::sdk {
Status Client::GlobStatus(std::string_view pattern, const Visitor& visit) const {
  if (!visit) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  // Glob syntax belongs only to the supplied path. A star in the working
  // directory must not broaden an application's relative query.
  const auto base = impl_->paths.Get();
  const auto raw = pattern;
  std::string storage;
  if (!impl_->paths.Normalize(pattern, storage, base)) return Error(KYTESTORE_INVALID_ARGUMENT);
  const bool relative = !raw.starts_with('/') && !raw.starts_with("neofs://");
  size_t literal_depth = 0;
  if (relative) {
    size_t depth = 0;
    std::string_view cwd = base;
    while (cwd.size() > 1) {
      internal::NextName(cwd);
      ++depth;
    }
    literal_depth = depth;
    for (auto rest = raw; !rest.empty();) {
      auto part = rest.substr(0, rest.find('/'));
      rest.remove_prefix(part.size() + (part.size() != rest.size()));
      if (part == "..") {
        if (!depth) return Error(KYTESTORE_INVALID_ARGUMENT);
        literal_depth = std::min(literal_depth, --depth);
      } else if (part != "." && !part.empty())
        ++depth;
    }
  }
  std::vector<internal::GlobComponent> parts;
  bool wildcard = false;
  while (pattern.size() > 1) {
    const bool literal = parts.size() < literal_depth;
    auto& part = parts.emplace_back();
    if (!part.Parse(internal::NextName(pattern), literal)) return Error(KYTESTORE_INVALID_ARGUMENT);
    wildcard |= part.Pattern();
  }

  // Enumerate only wildcard levels. Reuse each page's attributes and carry
  // the directory identity forward instead of re-walking each matched path.
  using Matches = std::map<std::string, Entry>;
  Matches current{{"/", Entry{"/", kRoot, true}}};
  const uint64_t budget = impl_->ops.GetClientStats().work_bytes / 4;
  for (const auto& part : parts) {
    const bool last = &part == &parts.back();
    Matches next;
    uint64_t bytes = 0;
    for (const auto& [parent, dir] : current) {
      auto add = [&](Entry& child) -> Status {
        if (!last && !child.directory) return {};
        std::string path = parent;
        if (path.size() > 1) path += '/';
        path += child.name;
        bytes += sizeof(Entry) + 128 + path.capacity() + child.name.capacity();
        if (path.size() > kMaxPathBytes || bytes > budget) return Error(KYTESTORE_REQUEST_TOO_LARGE);
        next.emplace(std::move(path), std::move(child));
        return {};
      };
      if (!part.Pattern()) {
        Entry entry;
        auto s = last ? impl_->ops.ResolveFile(dir.inode, part.Name(), {&entry})
                      : impl_->ops.ResolveName(dir.inode, part.Name(), entry);
        if (s.code == KYTESTORE_NOT_FOUND && wildcard) continue;
        if (!s.ok()) return s;
        if (!last && !entry.directory && !wildcard) return Error(KYTESTORE_INVALID_ARGUMENT);
        s = add(entry);
        if (!s.ok()) return s;
        continue;
      }
      Listing page;
      do {
        auto s = impl_->ops.ListFiles(dir.inode, page.next, kMaxList, page);
        if (!s.ok()) return s;
        for (auto& entry : page.entries) {
          if (!part.Matches(entry.name)) continue;
          s = add(entry);
          if (!s.ok()) return s;
        }
      } while (!page.next.empty());
    }
    current.swap(next);
    if (current.empty()) return {};
  }
  for (const auto& [name, entry] : current) {
    auto s = visit(name, entry);
    if (!s.ok()) return s;
  }
  return {};
}
}  // namespace neofs::sdk
