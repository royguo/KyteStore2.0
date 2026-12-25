#include "mount.h"

#include <cerrno>
#include <csignal>
#include <cstdio>

#include "adapters/posix/attributes.h"

namespace neofs::mount {
void Mount::Remember(const FileInfo& info, Inode parent, const DirectoryHandle& directory) {
  Remember(info, parent, directory, nodes.at(parent).directory);
}
void Mount::Remember(const FileInfo& info, Inode parent, const DirectoryHandle& directory,
                     const DirectoryHandle& containing) {
  // Allocate the name before changing the lookup table, including on a failed PLUS reply.
  Node next{containing, directory, parent, info.name, 1};
  auto [it, inserted] = nodes.try_emplace(info.inode, std::move(next));
  if (!inserted) {
    next.lookups += it->second.lookups;
    next.pages = it->second.pages;
    it->second = std::move(next);
  }
}
void Mount::Forget(Inode id, uint64_t count) {
  auto it = nodes.find(id);
  if (id == FUSE_ROOT_ID || it == nodes.end()) return;
  if (count >= it->second.lookups)
    nodes.erase(it);
  else
    it->second.lookups -= count;
}
int Mount::Attributes(Inode id, FileInfo& out, sdk::InodeAttributes* fields) {
  using sdk::posix::Errno;
  if (id == FUSE_ROOT_ID) {
    auto status = client.Stat("/", out);
    if (status.ok() && fields) status = client.GetAttributes(id, *fields);
    return Errno(status);
  }
  auto it = nodes.find(id);
  DirectoryHandle directory;
  int error =
      it == nodes.end() ? ESTALE : Errno(client.Stat(it->second.parent, it->second.name, out, directory, fields));
  if (!error && out.inode == id) return 0;
  // A cached name may designate a replacement. If a surviving handle
  // resolved the old inode, discard all attributes from the replacement.
  error = sdk::posix::ResolveAttributes(id, error, out, files);
  return error || !fields ? error : Errno(client.GetAttributes(id, *fields));
}

int Mount::Run(const char* path) {
  sdk::FilesystemInfo info;
  if (!client.GetFilesystemInfo(info).ok()) return 1;
  inode_attributes = info.inode_attributes;
  DirectoryHandle root;
  if (!client.OpenDir("/", root).ok()) return 1;
  nodes.emplace(FUSE_ROOT_ID, Node{root, root, FUSE_ROOT_ID, "/", 1});

  const auto ops = Operations();
  std::string options =
      "-odefault_permissions,nosuid,nodev,fsname=neofs,subtype=neofs,max_read=" + std::to_string(sdk::kMaxRangeBytes);
  if (other_users) {
    if (!inode_attributes) {
      std::fputs("NeoFS allow-other requires a filesystem with inode attributes.\n", stderr);
      return 1;
    }
    options += ",allow_other";
  }
  if (immutable) options += ",ro";
  fuse_args args = FUSE_ARGS_INIT(0, nullptr);
  int result = 1;
  if (fuse_opt_add_arg(&args, "neofs_mount") == 0 && fuse_opt_add_arg(&args, options.c_str()) == 0) {
    if (auto* session = fuse_session_new(&args, &ops, sizeof(ops), this)) {
      if (fuse_set_signal_handlers(session) == 0) {
        if (fuse_session_mount(session, path) == 0) {
          std::fprintf(stderr, "NeoFS mounted at %s (foreground, page cache, %s)\n", path,
                       immutable ? "read-only" : "write-through");
          const int rc = locks.Dispatch(*this, session);
          // SDK completions still own fuse_req_t and issue exactly one reply,
          // even when the connection closes before the read finishes.
          writes.Drain();
          reads.Drain();
          const auto stats = client.GetClientStats();
          std::fprintf(stderr,
                       "NeoFS mount read_peak=%u read_limit=%u grouped_reads=%llu read_groups=%llu "
                       "queue_rejected=%llu\n",
                       reads.Peak(), reads.Limit(), (unsigned long long)stats.grouped_reads,
                       (unsigned long long)stats.read_groups, (unsigned long long)stats.queue_rejected);
          std::fprintf(stderr,
                       "NeoFS mount write_peak=%zu write_limit=%zu publishes=%llu syncs=%llu owner_reads=%llu "
                       "extent_hits=%llu appends=%llu idle_closes=%llu\n",
                       writes.Peak(), writes.Limit(), (unsigned long long)stats.direct_publishes,
                       (unsigned long long)stats.direct_syncs, (unsigned long long)stats.read_rpcs,
                       (unsigned long long)stats.extent_cache_hits, (unsigned long long)stats.direct_appends,
                       (unsigned long long)stats.direct_idle_closes);
          std::fprintf(stderr, "NeoFS mount readdirplus_entries=%llu lookup=%llu getattr=%llu\n",
                       (unsigned long long)plus_entries, (unsigned long long)lookups, (unsigned long long)getattr);
          std::fprintf(stderr, "NeoFS mount cache_reuse=%llu cache_cold=%llu fuse_reads=%llu fuse_read_bytes=%llu\n",
                       (unsigned long long)reuse, (unsigned long long)cold, (unsigned long long)read_calls,
                       (unsigned long long)read_bytes);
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
