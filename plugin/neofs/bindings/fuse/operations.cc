#include <fcntl.h>
#include <linux/falloc.h>
#include <sys/sysmacros.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <ctime>
#include <utility>

#include "callbacks.h"

namespace neofs::mount {
using sdk::posix::Errno;

static void Init(void* userdata, fuse_conn_info* conn) {
  // Both lock protocols must reach our callbacks. Without them Linux can
  // silently grant a separate exclusive lock on each mount. Libfuse fails
  // the handshake if the kernel cannot negotiate a required capability.
  conn->want |= FUSE_CAP_POSIX_LOCKS | FUSE_CAP_FLOCK_LOCKS;
  // Without PARALLEL_DIROPS Linux serializes first lookups under one
  // directory before they can reach the metadata window. The mount still
  // dispatches handle changes and namespace edits on its single owner.
  conn->want |= conn->capable & FUSE_CAP_PARALLEL_DIROPS;
  // Use the inode's shared page cache, but acknowledge ordinary writes only
  // after the SDK write. Validate on open. AUTO_INVAL would request
  // fresh attributes on hot reads after the attribute timeout expires.
  conn->want &= ~(FUSE_CAP_WRITEBACK_CACHE | FUSE_CAP_AUTO_INVAL_DATA | FUSE_CAP_HANDLE_KILLPRIV);
  // Mutable mounts establish positive TTLs only from a point lookup.
  // A directory scan may have observed an earlier namespace version.
  if (static_cast<Mount*>(userdata)->immutable)
    conn->want &= ~FUSE_CAP_READDIRPLUS_AUTO;
  else
    conn->want &= ~(FUSE_CAP_READDIRPLUS_AUTO | FUSE_CAP_READDIRPLUS);
  conn->max_write = std::min(conn->max_write, sdk::kMaxRangeBytes);
  conn->max_read = sdk::kMaxRangeBytes;
  conn->time_gran = 1000000;  // NeoFS timestamps use milliseconds.
}

struct stat Attributes(const FileInfo& entry) {
  struct stat attr {};
  attr.st_ino = entry.inode;
  attr.st_mode = entry.directory ? S_IFDIR | 0700 : entry.symlink ? S_IFLNK | 0777 : S_IFREG | 0600;
  if (entry.special.Valid()) {
    using sdk::NodeKind;
    const auto kind = entry.special.kind;
    attr.st_mode = 0600 | (kind == NodeKind::kFifo     ? S_IFIFO
                           : kind == NodeKind::kSocket ? S_IFSOCK
                           : kind == NodeKind::kBlock  ? S_IFBLK
                                                       : S_IFCHR);
    attr.st_rdev = makedev(entry.special.device >> 20, entry.special.device & ((1u << 20) - 1));
  }
  attr.st_nlink = entry.directory ? 2 : entry.nlink;
  attr.st_uid = getuid();
  attr.st_gid = getgid();
  attr.st_size = entry.size;
  attr.st_blksize = sdk::kMaxRangeBytes;
  attr.st_blocks = (entry.size + 511) / 512;
  if (entry.modification_time_ms >= 0) {
    attr.st_mtim.tv_sec = entry.modification_time_ms / 1000;
    attr.st_mtim.tv_nsec = entry.modification_time_ms % 1000 * 1000000;
  }
  if (entry.creation_time_ms >= 0)
    attr.st_atim = {entry.creation_time_ms / 1000, entry.creation_time_ms % 1000 * 1000000};
  attr.st_ctim = attr.st_mtim;
  return attr;
}
fuse_entry_param Entry(const FileInfo& info, double ttl) {
  fuse_entry_param e{};
  e.attr_timeout = e.entry_timeout = ttl;
  e.ino = info.inode;
  e.attr = Attributes(info);
  return e;
}
static void ForgetOne(fuse_req_t req, fuse_ino_t id, uint64_t count) {
  State(req).metadata.Wait(id);
  State(req).Forget(id, count);
  fuse_reply_none(req);
}
static void ForgetMany(fuse_req_t req, size_t count, fuse_forget_data* rows) {
  for (size_t i = 0; i < count; ++i) {
    State(req).metadata.Wait(rows[i].ino);
    State(req).Forget(rows[i].ino, rows[i].nlookup);
  }
  fuse_reply_none(req);
}
static int ChangeFile(File& file, const struct stat& attr, int mask) {
  if (mask & FUSE_SET_ATTR_SIZE) return file.Truncate(attr.st_size);
  auto time = attr.st_mtim;
  if (mask & FUSE_SET_ATTR_MTIME_NOW) {
    if (clock_gettime(CLOCK_REALTIME, &time) < 0) return errno;
  }
  if (time.tv_sec < 0 || time.tv_nsec < 0 || time.tv_nsec >= 1000000000) return EINVAL;
  auto ms = time.tv_nsec / 1000000;
  if (time.tv_sec > (INT64_MAX - ms) / 1000) return EOVERFLOW;
  return file.SetModificationTime(time.tv_sec * 1000 + ms);
}
static void SetAttr(fuse_req_t req, fuse_ino_t id, struct stat* attr, int mask, fuse_file_info* fi) {
  if (int error = State(req).writers.Publish(id)) return (void)fuse_reply_err(req, error);
  if (!fi) {
    if (int error = State(req).CheckEdit(id)) return (void)fuse_reply_err(req, error);
  }
  if (State(req).inode_attributes && !(mask & FUSE_SET_ATTR_SIZE)) {
    if (int error = SetFields(req, id, *attr, mask)) return (void)fuse_reply_err(req, error);
    return ReplySetAttr(req, id, fi);
  }
  // A normal touch asks the kernel for both timestamps. Like a noatime mount,
  // only record mtime. Never claim to have stored a caller-specified atime.
  bool resize = mask & FUSE_SET_ATTR_SIZE;
  bool mtime = mask & (FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_MTIME_NOW);
  if ((mask & (FUSE_SET_ATTR_MODE | FUSE_SET_ATTR_UID | FUSE_SET_ATTR_GID)) ||
      ((mask & FUSE_SET_ATTR_ATIME) && !(mask & FUSE_SET_ATTR_ATIME_NOW)) || (!resize && !mtime))
    return (void)fuse_reply_err(req, EOPNOTSUPP);
  auto& mount = State(req);
  int error;
  mount.reads.WaitInode(id);
  if (resize) mount.DataChanged(id);
  if (fi) {
    error = ChangeFile(mount.files.at(fi->fh), *attr, mask);
  } else {
    auto node = mount.nodes.find(id);
    if (node == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
    if (node->second.directory != DirectoryHandle{}) return (void)fuse_reply_err(req, EOPNOTSUPP);
    File temp(mount.client, &mount.writers);
    error = temp.Open(node->second.parent, node->second.name, id, resize ? O_WRONLY : O_RDONLY);
    if (!error) {
      error = ChangeFile(temp, *attr, mask);
      auto close_error = temp.Close();
      if (!error) error = close_error;
    }
  }
  if (error) return (void)fuse_reply_err(req, error);
  ReplySetAttr(req, id, fi);
}

static void Seek(fuse_req_t req, fuse_ino_t id, off_t offset, int whence, fuse_file_info* fi) {
  if (int error = State(req).writers.Publish(id)) return (void)fuse_reply_err(req, error);
  int64_t found;
  int error = State(req).files.at(fi->fh).SeekExtent(offset, whence, found);
  if (error) return (void)fuse_reply_err(req, error);
  fuse_reply_lseek(req, found);
}

static void Create(fuse_req_t req, fuse_ino_t parent, const char* name, mode_t mode, fuse_file_info* fi) {
  auto& mount = State(req);
  auto node = mount.nodes.find(parent);
  if (node == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  mount.ConfigureFile(*fi);
  fi->fh = mount.next_handle++;
  auto file = mount.files.try_emplace(fi->fh, mount.client, &mount.writers).first;
  auto error = file->second.Create(node->second.directory, name, fi->flags, Creation(req, mode));
  FileInfo info;
  sdk::InodeAttributes fields;
  auto* extra = mount.inode_attributes ? &fields : nullptr;
  if (!error) error = file->second.Stat(info, extra);
  if (error) {
    mount.files.erase(file);
    return (void)fuse_reply_err(req, error);
  }
  info.name = name;
  auto entry = Entry(info, mount.MetadataTTL());
  if (int e = CompleteStat(mount, entry.attr, extra)) {
    mount.files.erase(file);
    return (void)fuse_reply_err(req, e);
  }
  mount.Remember(info, parent);
  if (fuse_reply_create(req, &entry, fi) != 0) {
    mount.Forget(info.inode, 1);
    mount.files.erase(file);
  } else if (file->second.ReadOnly()) {
    ++mount.nodes.at(info.inode).readers;
  }
}
static void Read(fuse_req_t req, fuse_ino_t id, size_t size, off_t offset, fuse_file_info* fi) {
  auto& mount = State(req);
  // A preceding reopen can invalidate pages shared by every alias.
  mount.metadata.Wait(id);
  if (int error = mount.writers.Publish(id)) return (void)fuse_reply_err(req, error);
  auto& file = mount.files.at(fi->fh);
  ++mount.read_calls;
  mount.read_bytes += size;
  if (std::exchange(file.first_read, false)) {
    auto node = mount.nodes.find(id);
    if (node != mount.nodes.end()) node->second.pages.Read(fi->fh);
  }
  // The dispatcher waits for writes to this inode. A later write on
  // this description waits for outstanding reads before changing bytes.
  if (!size) return (void)fuse_reply_buf(req, nullptr, 0);
  mount.reads.Start(file.pending, id);
  int error;
  try {
    auto reply = [req, &file](sdk::ReadResult result, DispatchProfile::Tick submit = 0,
                              RequestTrace::Request* row = nullptr) noexcept {
      auto& state = State(req);
      auto* profile = state.metadata.Profile();
      auto callback = profile ? DispatchProfile::Now() : 0;
      if (result.status.ok())
        fuse_reply_buf(req, result.data.data(), result.data.size());
      else
        fuse_reply_err(req, Errno(result.status));
      if (profile) {
        const auto end = DispatchProfile::Now();
        profile->Read(submit, callback, end);
        if (row) {
          row->submit = submit;
          row->ready = callback;
          row->end = end;
        }
      }
      state.reads.Finish(file.pending);
    };
    // Keep the normal callback small enough for inline storage.
    if (auto* profile = mount.metadata.Profile()) {
      // The next receive may reuse the libfuse buffer before this callback.
      auto* row = profile->trace ? profile->trace->Current() : nullptr;
      error =
          file.ReadAsync(offset, size, [reply, row, submit = DispatchProfile::Now()](sdk::ReadResult result) noexcept {
            reply(std::move(result), submit, row);
          });
    } else {
      error = file.ReadAsync(offset, size, reply);
    }
  } catch (...) {
    mount.reads.Finish(file.pending);
    throw;
  }
  if (error) {
    mount.reads.Finish(file.pending);
    fuse_reply_err(req, error);
  }
}
static void Write(fuse_req_t req, fuse_ino_t id, const char* data, size_t size, off_t offset, fuse_file_info* fi) {
  auto& mount = State(req);
  auto it = mount.files.find(fi->fh);
  if (it == mount.files.end()) return (void)fuse_reply_err(req, EBADF);
  if (it->second.Id() != id) {
    mount.writes.Wait(it->second.Id());
    return (void)fuse_reply_err(req, it->second.WriteResult(EBADF));
  }
  auto& file = it->second;
  mount.reads.WaitInode(id);
  mount.DataChanged(id);
  mount.writes.Start(id);
  int error;
  try {
    // MAP_SHARED dirty pages are always positioned writes, even on an
    // O_APPEND pin. Hand off the borrowed bytes before the next receive.
    error = file.SubmitWrite(offset, {data, size}, fi->writepage, fi->flags,
                             [req, id, size, page = fi->writepage, &file, &mount](int result) noexcept {
                               if (result)
                                 fuse_reply_err(req, file.WriteResult(result, page));
                               else
                                 fuse_reply_write(req, size);
                               mount.writes.Finish(id);
                             });
  } catch (const std::bad_alloc&) {
    error = ENOMEM;
  } catch (...) {
    error = EIO;
  }
  if (error) {
    mount.writes.Finish(id);
    fuse_reply_err(req, file.WriteResult(error));
  }
}
static void Allocate(fuse_req_t req, fuse_ino_t, int mode, off_t offset, off_t length, fuse_file_info* fi) {
  sdk::RangeMode action;
  switch (mode) {
    case 0:
      action = sdk::RangeMode::kExtend;
      break;
    case FALLOC_FL_KEEP_SIZE:
      action = sdk::RangeMode::kKeepSize;
      break;
    case FALLOC_FL_KEEP_SIZE | FALLOC_FL_PUNCH_HOLE:
      action = sdk::RangeMode::kPunchHole;
      break;
    case FALLOC_FL_ZERO_RANGE:
      action = sdk::RangeMode::kZeroRange;
      break;
    case FALLOC_FL_ZERO_RANGE | FALLOC_FL_KEEP_SIZE:
      action = sdk::RangeMode::kZeroKeepSize;
      break;
    default:
      return (void)fuse_reply_err(req, mode & FALLOC_FL_PUNCH_HOLE ? EINVAL : EOPNOTSUPP);
  }
  auto& mount = State(req);
  auto& file = mount.files.at(fi->fh);
  mount.reads.WaitInode(file.Id());
  mount.DataChanged(file.Id());
  fuse_reply_err(req, file.Allocate(offset, length, action));
}
static void CopyRange(fuse_req_t req, fuse_ino_t id, off_t from, fuse_file_info* input, fuse_ino_t, off_t to,
                      fuse_file_info* output, size_t size, int flags) {
  if (flags) return (void)fuse_reply_err(req, EINVAL);
  auto& files = State(req).files;
  if (int error = State(req).writers.Publish(id)) return (void)fuse_reply_err(req, error);
  size_t copied;
  auto& target = files.at(output->fh);
  State(req).writes.Wait(target.Id());
  State(req).reads.WaitInode(target.Id());
  State(req).DataChanged(target.Id());
  int error = files.at(input->fh).CopyRangeTo(from, target, to, size, copied);
  // Argument rejection can cause a normal userspace copy fallback.
  if (error && error != EINVAL && error != EBADF && error != EOPNOTSUPP) target.WriteResult(error);
  if (error) return (void)fuse_reply_err(req, error);
  fuse_reply_write(req, copied);
}
static void Flush(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi) {
  auto& mount = State(req);
  auto& file = mount.files.at(fi->fh);
  if (!file.ReadOnly()) mount.metadata.Drain();
  const int error = file.Barrier(file.Flush());
  const int unlock = mount.locks.Flush(mount, id, *fi);
  fuse_reply_err(req, error ? error : unlock);
}
static void Sync(fuse_req_t req, fuse_ino_t id, int data_only, fuse_file_info* fi) {
  auto& file = State(req).files.at(fi->fh);
  if (file.ReadOnly()) {
    if (int error = State(req).writers.Publish(id)) return (void)fuse_reply_err(req, error);
  }
  fuse_reply_err(req, file.Barrier(file.Sync(data_only != 0)));
}
fuse_lowlevel_ops Mount::Operations() {
  fuse_lowlevel_ops ops{};
  ops.init = Init;
  InstallLocks(ops);
  ops.forget = ForgetOne;
  ops.forget_multi = ForgetMany;
  InstallMetadata(ops);
  ops.setattr = Request<SetAttr>::Run;
  ops.create = Request<Create>::Run;
  ops.read = Request<Read>::Concurrent;
  ops.write = Request<Write>::Run;
  ops.fallocate = Request<Allocate>::Run;
  ops.copy_file_range = Request<CopyRange>::Run;
  ops.flush = Request<Flush>::Concurrent;
  ops.fsync = Request<Sync>::Run;
  ops.lseek = Request<Seek>::Run;
  InstallAttributes(ops);
  InstallDirectoryOps(ops);
  return ops;
}
}  // namespace neofs::mount
