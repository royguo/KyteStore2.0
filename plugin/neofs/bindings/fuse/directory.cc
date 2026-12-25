#include <fcntl.h>
#include <linux/fs.h>
#include <sys/sysmacros.h>

#include "adapters/posix/attributes.h"
#include "callbacks.h"
#include "lookup_batch.h"

namespace neofs::mount {
using sdk::posix::Errno;

// All entry operations return one lookup reference. Bind a directory from
// the same reply, without looking its name up again after creation.
enum class EntryOp { Lookup, MakeDir, MakeFile, Symlink };
static void ResolveEntry(fuse_req_t req, fuse_ino_t parent, const char* name, EntryOp op, std::string_view target = {},
                         mode_t mode = 0, sdk::SpecialNode special = {}) {
  if (std::string_view(name).size() > 255) return (void)fuse_reply_err(req, ENAMETOOLONG);
  auto& mount = State(req);
  auto it = mount.nodes.find(parent);
  if (it == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  const auto& directory = it->second.directory;
  FileInfo info;
  DirectoryHandle child;
  sdk::InodeAttributes fields;
  auto* extra = op == EntryOp::Lookup && mount.inode_attributes ? &fields : nullptr;
  sdk::Status status;
  switch (op) {
    case EntryOp::Symlink:
      status = mount.client.Symlink(target, directory, name, info, Creation(req, 0777));
      break;
    case EntryOp::Lookup:
      status = mount.client.Stat(directory, name, info, child, extra);
      if (status.ok() && !info.directory) {
        mount.writes.Wait(info.inode);
        bool changed = false;
        if (int error = mount.writers.Publish(info.inode, &changed)) return (void)fuse_reply_err(req, error);
        if (changed) status = mount.client.Stat(directory, name, info, child, extra);
      }
      break;
    case EntryOp::MakeDir: {
      sdk::DirectoryOptions options;
      options.attributes = Creation(req, mode);
      status = mount.client.Mkdir(directory, name, info, child, options);
      break;
    }
    case EntryOp::MakeFile: {
      if (special.Valid()) {
        status = mount.client.MakeNode(directory, name, special, Creation(req, mode), info);
        break;
      }
      File temp(mount.client);
      int error = temp.Create(directory, name, O_WRONLY, Creation(req, mode));
      if (!error) error = temp.Stat(info);
      if (!error) error = temp.Close();
      if (error) return (void)fuse_reply_err(req, error);
      info.name = name;
      break;
    }
  }
  if (!status.ok()) return (void)fuse_reply_err(req, Errno(status));
  auto entry = Entry(info, mount.MetadataTTL());
  if (int e = CompleteStat(mount, entry.attr, extra)) return (void)fuse_reply_err(req, e);
  mount.Remember(info, parent, child);
  if (fuse_reply_entry(req, &entry) != 0) mount.Forget(info.inode, 1);
}
static void Lookup(fuse_req_t req, fuse_ino_t parent, const char* name) {
  ++State(req).lookups;
  ResolveEntry(req, parent, name, EntryOp::Lookup);
}
static void Link(fuse_req_t req, fuse_ino_t id, fuse_ino_t parent, const char* name) {
  auto& mount = State(req);
  auto from = mount.nodes.find(id), to = mount.nodes.find(parent);
  if (from == mount.nodes.end() || to == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  const Node& node = from->second;
  if (node.directory != DirectoryHandle{}) return (void)fuse_reply_err(req, EPERM);
  const auto& dest = to->second.directory;
  if (int error = mount.writers.Publish(id)) return (void)fuse_reply_err(req, error);
  auto status = mount.client.Link(node.parent, node.name, dest, name, id);
  if (!status.ok()) {
    if (status.code == KYTESTORE_CONFLICT) return (void)fuse_reply_err(req, ESTALE);
    return (void)fuse_reply_err(req, Errno(status));
  }
  // A different mount may have already replaced this new name. Never
  // attribute a different inode to the kernel's original lookup.
  FileInfo info;
  status = mount.client.Stat(dest, name, info);
  if (!status.ok()) return (void)fuse_reply_err(req, Errno(status));
  if (info.inode != id) return (void)fuse_reply_err(req, ESTALE);
  auto entry = Entry(info, mount.MetadataTTL());
  if (int e = CompleteStat(mount, entry.attr)) return (void)fuse_reply_err(req, e);
  mount.Remember(info, parent);
  if (fuse_reply_entry(req, &entry) != 0) mount.Forget(id, 1);
}
static void Symlink(fuse_req_t req, const char* target, fuse_ino_t parent, const char* name) {
  if (std::string_view(target).size() > sdk::kMaxSymlinkBytes) return (void)fuse_reply_err(req, ENAMETOOLONG);
  ResolveEntry(req, parent, name, EntryOp::Symlink, target);
}
static void ReadLink(fuse_req_t req, fuse_ino_t id) {
  auto& mount = State(req);
  auto it = mount.nodes.find(id);
  if (it == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  std::string target;
  auto s = mount.client.ReadLink(it->second.parent, it->second.name, target, id);
  if (!s.ok()) return (void)fuse_reply_err(req, Errno(s));
  fuse_reply_readlink(req, target.c_str());
}
static void MakeDir(fuse_req_t req, fuse_ino_t parent, const char* name, mode_t mode) {
  ResolveEntry(req, parent, name, EntryOp::MakeDir, {}, mode);
}
static void MakeNode(fuse_req_t req, fuse_ino_t parent, const char* name, mode_t mode, dev_t device) {
  using sdk::NodeKind;
  sdk::SpecialNode special;
  switch (mode & S_IFMT) {
    case S_IFREG:
      break;
    case S_IFIFO:
      special.kind = NodeKind::kFifo;
      break;
    case S_IFSOCK:
      special.kind = NodeKind::kSocket;
      break;
    case S_IFBLK:
    case S_IFCHR:
      if (major(device) > 4095 || minor(device) > 1048575) return (void)fuse_reply_err(req, EINVAL);
      special.kind = S_ISBLK(mode) ? NodeKind::kBlock : NodeKind::kCharacter;
      special.device = (major(device) << 20) | minor(device);
      break;
    default:
      return (void)fuse_reply_err(req, EOPNOTSUPP);
  }
  ResolveEntry(req, parent, name, EntryOp::MakeFile, {}, mode, special);
}

static void Unlink(fuse_req_t req, fuse_ino_t parent, const char* name) {
  if (std::string_view(name).size() > 255) return (void)fuse_reply_err(req, ENAMETOOLONG);
  auto& mount = State(req);
  auto it = mount.nodes.find(parent);
  if (it == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  // Invalidate the name only. The SDK retains an open inode until final release.
  fuse_reply_err(req, Errno(mount.client.Unlink(it->second.directory, name)));
}

// The SDK reports BUSY for a nonempty directory and also for an ongoing
// transaction. Probe a single entry only on failure. Never retry the mutation.
static int DirectoryError(Mount& mount, const DirectoryHandle& parent, const char* name, const sdk::Status& status) {
  if (status.code != KYTESTORE_BUSY) return Errno(status);
  FileInfo info;
  DirectoryHandle child;
  sdk::Listing listing;
  if (mount.client.Stat(parent, name, info, child).ok() && info.directory &&
      mount.client.ListFiles(child, {}, 1, listing).ok() && !listing.entries.empty())
    return ENOTEMPTY;
  return EBUSY;
}
static void RemoveDir(fuse_req_t req, fuse_ino_t parent, const char* name) {
  if (std::string_view(name).size() > 255) return (void)fuse_reply_err(req, ENAMETOOLONG);
  auto& mount = State(req);
  auto it = mount.nodes.find(parent);
  if (it == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  const auto& dir = it->second.directory;
  auto status = mount.client.Rmdir(dir, name);
  fuse_reply_err(req, DirectoryError(mount, dir, name, status));
}
static void Rename(fuse_req_t req, fuse_ino_t parent, const char* name, fuse_ino_t dest, const char* target,
                   unsigned flags) {
  if (flags & ~RENAME_NOREPLACE) return (void)fuse_reply_err(req, EOPNOTSUPP);
  auto& mount = State(req);
  auto from = mount.nodes.find(parent), to = mount.nodes.find(dest);
  if (from == mount.nodes.end() || to == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  const auto& src = from->second.directory;
  const auto& dst = to->second.directory;
  // FUSE gives us two names, not the inode. Capture its identity to rebind a
  // remembered lookup after the single atomic rename, without scanning all nodes.
  FileInfo item;
  auto status = mount.client.Stat(src, name, item);
  if (!status.ok()) return (void)fuse_reply_err(req, Errno(status));
  auto node = mount.nodes.find(item.inode);
  std::string next(target);
  auto mode = flags & RENAME_NOREPLACE ? sdk::RenameMode::kNoReplace : sdk::RenameMode::kReplace;
  status = mount.client.Rename(src, name, dst, target, mode);
  if (!status.ok()) {
    if (status.code == KYTESTORE_INVALID_ARGUMENT) {
      FileInfo victim;
      if (mount.client.Stat(dst, target, victim).ok() && victim.directory != item.directory)
        return (void)fuse_reply_err(req, victim.directory ? EISDIR : ENOTDIR);
    }
    return (void)fuse_reply_err(req, item.directory ? DirectoryError(mount, dst, target, status) : Errno(status));
  }
  if (node != mount.nodes.end()) {
    node->second.parent = dst;
    node->second.parent_id = dest;
    node->second.name = std::move(next);
  }
  fuse_reply_err(req, 0);
}

static void StatFS(fuse_req_t req, fuse_ino_t) {
  sdk::FilesystemStatus status;
  auto result = State(req).client.GetStatus(status);
  if (!result.ok()) return (void)fuse_reply_err(req, Errno(result));
  auto fs = sdk::posix::Volume(status);
  fuse_reply_statfs(req, &fs);
}

static void OpenDir(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi) {
  auto& mount = State(req);
  auto node = mount.nodes.find(id);
  if (node == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  fi->fh = mount.next_handle++;
  auto& dir = mount.directories[fi->fh];
  dir.parent = node->second.parent_id;
  dir.identity = node->second.directory;
  auto status = mount.client.OpenDir(dir.identity, dir.stream, sdk::kMaxList);
  if (!status.ok() || fuse_reply_open(req, fi) != 0) mount.directories.erase(fi->fh);
  if (!status.ok()) fuse_reply_err(req, Errno(status));
}
template <bool Plus>
static void ReadDir(fuse_req_t req, fuse_ino_t id, size_t size, off_t offset, fuse_file_info* fi) {
  if (offset < 0) return (void)fuse_reply_err(req, EINVAL);
  auto& mount = State(req);
  auto& dir = mount.directories.at(fi->fh);
  // Sequential reads stream one SDK page at a time. Replay a seek from
  // the start instead of retaining one opaque SDK bookmark per child.
  if (dir.offset != offset) {
    auto status = mount.client.RewindDir(dir.stream);
    if (!status.ok()) return (void)fuse_reply_err(req, Errno(status));
    dir.offset = 0;
    dir.pending.reset();
  }
  LookupBatch refs(mount);
  std::string buffer(size, 0);
  size_t used = 0;
  while (used < size) {
    if (!dir.pending) {
      if (dir.offset < 2) {
        // An open directory can move before a rewind. Prefer the latest
        // known parent and retain the original parent only after FORGET.
        if (dir.offset) {
          auto node = mount.nodes.find(id);
          if (node != mount.nodes.end()) dir.parent = node->second.parent_id;
        }
        dir.pending = FileInfo{dir.offset ? ".." : ".", dir.offset ? dir.parent : id, true};
      } else {
        dir.fields.reset();
        auto* fields = Plus && mount.inode_attributes ? &dir.fields.emplace() : nullptr;
        auto status = mount.client.ReadDir(dir.stream, dir.pending, dir.child, fields);
        if (!status.ok()) return (void)fuse_reply_err(req, Errno(status));
        if (!dir.pending) break;
      }
    }
    if (dir.offset >= offset) {
      const auto& item = *dir.pending;
      auto entry = Entry(item, mount.MetadataTTL());
      size_t n;
      if constexpr (Plus) {
        if (dir.offset >= 2) {
          if (int e = CompleteStat(mount, entry.attr, dir.fields ? &*dir.fields : nullptr))
            return (void)fuse_reply_err(req, e);
        }
        n = fuse_add_direntry_plus(req, buffer.data() + used, size - used, item.name.c_str(), &entry, dir.offset + 1);
      } else
        n = fuse_add_direntry(req, buffer.data() + used, size - used, item.name.c_str(), &entry.attr, dir.offset + 1);
      if (n > size - used) break;
      if (Plus && dir.offset >= 2) refs.Remember(item, id, dir);
      used += n;
    }
    ++dir.offset;
    dir.pending.reset();
  }
  if (fuse_reply_buf(req, buffer.data(), used) == 0) refs.Sent();
}
static void ReleaseDir(fuse_req_t req, fuse_ino_t, fuse_file_info* fi) {
  auto& mount = State(req);
  auto dir = mount.directories.extract(fi->fh);
  fuse_reply_err(req, dir.empty() ? EBADF : Errno(mount.client.CloseDir(dir.mapped().stream)));
}

static void SyncDir(fuse_req_t req, fuse_ino_t, int, fuse_file_info* fi) {
  auto& mount = State(req);
  DirectoryHandle handle;
  auto status = mount.client.GetDirHandle(mount.directories.at(fi->fh).stream, handle);
  if (status.ok()) status = mount.client.FSync(handle);
  fuse_reply_err(req, Errno(status));
}
void InstallDirectoryOps(fuse_lowlevel_ops& ops) {
  ops.symlink = Request<Symlink>::Run;
  ops.readlink = Request<ReadLink>::Run;
  ops.lookup = Request<Lookup>::Run;
  ops.link = Request<Link>::Run;
  ops.mknod = Request<MakeNode>::Run;
  ops.mkdir = Request<MakeDir>::Run;
  ops.unlink = Request<Unlink>::Run;
  ops.rmdir = Request<RemoveDir>::Run;
  ops.rename = Request<Rename>::Run;
  ops.statfs = Request<StatFS>::Run;
  ops.fsyncdir = Request<SyncDir>::Run;
  ops.opendir = Request<OpenDir>::Run;
  ops.readdir = Request<ReadDir<false>>::Run;
  ops.readdirplus = Request<ReadDir<true>>::Run;
  ops.releasedir = Request<ReleaseDir>::Run;
}
}  // namespace neofs::mount
