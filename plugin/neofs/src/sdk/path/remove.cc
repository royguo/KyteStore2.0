#include "sdk/client_impl.h"

namespace neofs::sdk {
Status Client::RemoveTree(std::string_view path) const {
  bool removed;
  auto s = RemoveTree(path, removed);
  return s.ok() && !removed ? Error(KYTESTORE_NOT_FOUND) : s;
}
Status Client::RemoveTree(std::string_view path, bool& removed) const {
  std::string storage;
  internal::Leaf leaf;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  Inode parent;
  auto s = impl_->Resolve(leaf.parent, parent);
  Entry root;
  auto& ops = impl_->ops;
  if (s.ok()) s = ops.ResolveName(parent, leaf.name, root);
  if (s.code == KYTESTORE_NOT_FOUND) {
    removed = false;
    return {};
  }
  if (!s.ok()) return s;
  // Even NOT_FOUND after this point may indicate a conflicting edit.
  auto remove_root = [&]() {
    auto result = ops.RemoveChecked(parent, root, root.directory);
    if (result.ok()) removed = true;
    return result;
  };
  if (!root.directory) return remove_root();

  // Freeze before the first page, including on retries. A freeze binds an
  // inode and its name, so a crashed SDK leaves a resumable tree. The walk
  // is not atomic. Each guarded removal has its own publication boundary.
  s = ops.FreezeDirectory(parent, root);
  if (!s.ok()) return s;
  struct Frame {
    Inode id;         // Frozen directory with a stable binding in its parent.
    Listing page;     // At most one page of direct entries per depth.
    size_t slot = 0;  // Next entry. The preceding slot identifies the active child.
  };
  std::vector<Frame> stack{{root.inode, {}}};
  while (!stack.empty()) {
    auto& frame = stack.back();
    if (frame.slot == frame.page.entries.size()) {
      if (frame.page.entries.empty() || !frame.page.next.empty()) {
        s = ops.ListFiles(frame.id, frame.page.next, kMaxBatch, frame.page);
        if (!s.ok()) return s;
        frame.slot = 0;
        s = ops.UnlinkChecked(frame.id, frame.page.entries);
        if (!s.ok()) return s;
      }
      if (frame.slot == frame.page.entries.size()) {
        stack.pop_back();
        if (stack.empty()) return remove_root();
        const auto& up = stack.back();
        s = ops.RemoveChecked(up.id, up.page.entries[up.slot - 1], true);
        if (!s.ok()) return s;
        continue;
      }
    }
    const auto& child = frame.page.entries[frame.slot++];
    if (!child.directory) continue;
    s = ops.FreezeDirectory(frame.id, child);
    if (!s.ok()) return s;
    stack.push_back({child.inode, {}});
  }
  return Error(KYTESTORE_INTERNAL);
}
}  // namespace neofs::sdk
