#include "sdk/client_impl.h"

namespace neofs::sdk {
Status Client::RemoveTree(std::string_view path) const {
  std::string storage;
  internal::Leaf leaf;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  Inode parent;
  auto s = impl_->Resolve(leaf.parent, parent);
  if (!s.ok()) return s;
  Entry root;
  auto& ops = impl_->ops;
  s = ops.ResolveName(parent, leaf.name, root);
  if (!s.ok()) return s;
  if (root.IsStriped()) return Error(KYTESTORE_UNSUPPORTED);
  if (!root.directory) return ops.RemoveChecked(parent, root);

  // A permanent striped descendant would make a complete deletion impossible.
  // Check the tree before its first edit. Each pass retains one page per depth,
  // never a vector of all names. Callers must serialize structural changes.
  struct Frame {
    Inode id;         // Resolved directory, independent of the cwd and ancestors' paths.
    Listing page;     // At most kMaxBatch children from the last successful listing.
    size_t slot = 0;  // Next child. slot - 1 identifies the active child on descent.
  };
  for (bool remove : {false, true}) {
    std::vector<Frame> stack{{root.inode, {}}};
    auto finish = [&]() -> Status {
      stack.pop_back();
      if (!remove || stack.empty()) return {};
      auto& up = stack.back();
      return ops.RemoveChecked(up.id, up.page.entries[up.slot - 1]);
    };
    while (!stack.empty()) {
      auto& frame = stack.back();
      if (frame.slot == frame.page.entries.size()) {
        if (!frame.page.entries.empty() && frame.page.next.empty()) {
          s = finish();
          if (!s.ok()) return s;
          continue;
        }
        s = ops.ListFiles(frame.id, frame.page.next, kMaxBatch, frame.page);
        if (!s.ok()) return s;
        if (frame.page.entries.empty()) {
          s = finish();
          if (!s.ok()) return s;
          continue;
        }
        frame.slot = 0;
        for (const auto& child : frame.page.entries)
          if (child.IsStriped()) return Error(KYTESTORE_UNSUPPORTED);
        if (remove) {
          // One guarded batch per page. A lost reply may hide a committed
          // subset. Stop immediately and leave reconciliation to the caller.
          s = ops.UnlinkChecked(frame.id, frame.page.entries);
          if (!s.ok()) return s;
        }
      }
      const auto& row = frame.page.entries[frame.slot++];
      if (!row.directory) continue;
      stack.push_back({row.inode, {}});
    }
  }
  return ops.RemoveChecked(parent, root);
}
}  // namespace neofs::sdk
