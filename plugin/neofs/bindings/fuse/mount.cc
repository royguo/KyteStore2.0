#include "mount.h"

#include <cerrno>
#include <csignal>
#include <cstdio>

#include "adapters/posix/attributes.h"

namespace neofs::mount {
void Mount::Remember(const FileInfo& info, Inode parent, const DirectoryHandle& directory) {
  auto containing = nodes.at(parent).directory;
  auto& node = nodes[info.inode];
  node = {containing, directory, parent, info.name, node.lookups + 1};
}
void Mount::Forget(Inode id, uint64_t count) {
  auto it = nodes.find(id);
  if (id == FUSE_ROOT_ID || it == nodes.end()) return;
  if (count >= it->second.lookups)
    nodes.erase(it);
  else
    it->second.lookups -= count;
}
int Mount::Attributes(Inode id, FileInfo& out) {
  if (id == FUSE_ROOT_ID) return sdk::posix::Errno(client.Stat("/", out));
  auto it = nodes.find(id);
  int error = it == nodes.end() ? ESTALE : sdk::posix::Errno(client.Stat(it->second.parent, it->second.name, out));
  return sdk::posix::ResolveAttributes(id, error, out, files);
}

int Mount::Run(const char* path) {
  DirectoryHandle root;
  if (!client.OpenDir("/", root).ok()) return 1;
  nodes.emplace(FUSE_ROOT_ID, Node{root, root, FUSE_ROOT_ID, "/", 1});

  const auto ops = Operations();
  const auto options =
      "-odefault_permissions,fsname=neofs,subtype=neofs,max_read=" + std::to_string(sdk::kMaxRangeBytes);
  fuse_args args = FUSE_ARGS_INIT(0, nullptr);
  int result = 1;
  if (fuse_opt_add_arg(&args, "neofs_mount") == 0 && fuse_opt_add_arg(&args, options.c_str()) == 0) {
    if (auto* session = fuse_session_new(&args, &ops, sizeof(ops), this)) {
      if (fuse_set_signal_handlers(session) == 0) {
        if (fuse_session_mount(session, path) == 0) {
          std::fprintf(stderr, "NeoFS mounted at %s (foreground, direct IO)\n", path);
          const int rc = fuse_session_loop(session);
          fuse_session_unmount(session);
          if (rc == 0 || rc == SIGINT || rc == SIGTERM) result = 0;
        }
        fuse_remove_signal_handlers(session);
      }
      fuse_session_destroy(session);
    }
  }
  fuse_opt_free_args(&args);
  return result;
}
}  // namespace neofs::mount
