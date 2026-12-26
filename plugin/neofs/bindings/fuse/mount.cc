#include "mount.h"

#include <cerrno>
#include <csignal>
#include <cstdio>

namespace neofs::mount {
void Mount::Remember(const FileInfo& info, Inode parent, const DirectoryHandle& directory) {
  Remember(info, parent, directory, nodes.at(parent).directory);
}
void Mount::Remember(const FileInfo& info, Inode parent, const DirectoryHandle& directory,
                     const DirectoryHandle& containing) {
  // Allocate the name before changing the lookup table, including on a failed PLUS reply.
  Node next{containing, directory, parent, info.name, 1};
  next.published_size = info.size;
  auto [it, inserted] = nodes.try_emplace(info.inode, std::move(next));
  if (!inserted) {
    // A remote rename can leave the original inode reachable through
    // another name. A cached LOOKUP of the old name must never authorize
    // an OPEN (especially O_TRUNC) via that new binding.
    const auto& prev = it->second;
    if (prev.binding == Node::Binding::Cached) {
      if (prev.parent_id == parent && prev.name == next.name) {
        next.binding = Node::Binding::Cached;
      } else {
        next.retiring = names.Retire(prev.parent_id, prev.name);
        ++retirements;
        next.binding = Node::Binding::Rebound;
      }
    } else if (prev.binding == Node::Binding::Rebound || prev.binding == Node::Binding::Retry) {
      auto ticket = prev.retiring;
      int error = ticket ? ticket->result.load() : 0;
      if (error && error != EINPROGRESS) {
        ticket = names.Retire(ticket->parent, ticket->name);
        ++retirements;
      }
      // A lookup that raced the original OPEN cannot discharge its retry.
      if (error || prev.binding != Node::Binding::Retry) {
        next.retiring = std::move(ticket);
        next.binding = prev.binding;
      }
    }
    next.lookups += it->second.lookups;
    next.pages = it->second.pages;
    next.locks = prev.locks;
    next.readers = it->second.readers;
    it->second = std::move(next);
  }
}
// SETATTR and SETXATTR can operate by inode alone, without passing
// through OPEN. A name hint cannot authorize changes to a moved file.
// Live descriptions keep their own identity even after the last unlink.
int Mount::CheckEdit(Inode id) {
  auto it = nodes.find(id);
  if (it == nodes.end()) return 0;
  auto& node = it->second;
  if (node.NeedsLookup()) return ESTALE;
  // A descriptor on the old inode is not proof for a path operation.
  // SETATTR carrying an fh already uses the pin and bypasses this check.
  if (node.binding != Node::Binding::Cached) return 0;
  FileInfo current;
  auto status = client.Stat(node.parent, node.name, current);
  if (!status.ok()) return status.code == KYTESTORE_NOT_FOUND ? ESTALE : sdk::posix::Errno(status);
  if (current.inode != id) return ESTALE;
  return 0;
}
void Mount::Forget(Inode id, uint64_t count) {
  auto it = nodes.find(id);
  if (id == FUSE_ROOT_ID || it == nodes.end()) return;
  if (count >= it->second.lookups)
    nodes.erase(it);
  else
    it->second.lookups -= count;
}
int Mount::Run(const char* path) {
  if (metadata.Fd() < 0) {
    std::fputs("Cannot create NeoFS metadata completion event.\n", stderr);
    return 1;
  }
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
          names.Attach(session);
          const int rc = locks.Dispatch(*this, session);
          // SDK completions still own fuse_req_t and issue exactly one reply,
          // even when the connection closes before the read finishes.
          writes.Drain();
          reads.Drain();
          if (auto* profile = metadata.Profile()) profile->Report(stderr);
          const auto stats = client.GetClientStats();
          std::fprintf(stderr,
                       "NeoFS mount metadata_peak=%zu metadata_limit=%zu metadata_submitted=%llu "
                       "metadata_rejected=%llu sdk_rejected=%llu metadata_merged=%llu metadata_wakeups=%llu "
                       "metadata_bypassed=%llu metadata_deferred=%llu deferred_peak=%zu deferred_limit=%zu "
                       "metadata_retained_peak=%zu\n",
                       metadata.Peak(), metadata.Limit(), (unsigned long long)metadata.Submitted(),
                       (unsigned long long)metadata.Rejected(), (unsigned long long)stats.rejected,
                       (unsigned long long)metadata.Merged(), (unsigned long long)metadata.Wakeups(),
                       (unsigned long long)metadata.Bypassed(), (unsigned long long)metadata.Deferred(),
                       metadata.DeferredPeak(), metadata.DeferredLimit(), metadata.RetainedPeak());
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
          std::fprintf(stderr, "NeoFS mount cached_entries=%llu retirements=%llu open_revalidations=%llu\n",
                       (unsigned long long)cached_entries, (unsigned long long)retirements,
                       (unsigned long long)revalidations);
          fuse_session_unmount(session);
          names.Stop();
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
