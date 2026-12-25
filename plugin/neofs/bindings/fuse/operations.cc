#include <fcntl.h>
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
  // Use the inode's shared page cache, but acknowledge ordinary writes only
  // after the SDK write. Validate on open. With zero attribute TTL, AUTO_INVAL
  // would fetch attributes from the owner even for every hot in-range read.
  conn->want &= ~(FUSE_CAP_WRITEBACK_CACHE | FUSE_CAP_AUTO_INVAL_DATA);
  // Mutable mounts must revalidate names on every lookup. Sending PLUS
  // attributes there only creates references the kernel cannot reuse.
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
  State(req).Forget(id, count);
  fuse_reply_none(req);
}
static void ForgetMany(fuse_req_t req, size_t count, fuse_forget_data* rows) {
  for (size_t i = 0; i < count; ++i) State(req).Forget(rows[i].ino, rows[i].nlookup);
  fuse_reply_none(req);
}
static void GetAttr(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi) {
  auto& mount = State(req);
  ++mount.getattr;
  FileInfo info;
  const auto file = fi ? mount.files.find(fi->fh) : mount.files.end();
  auto error = file != mount.files.end() ? file->second.Stat(info) : mount.Attributes(id, info);
  if (error) return (void)fuse_reply_err(req, error);
  auto attr = Attributes(info);
  fuse_reply_attr(req, &attr, mount.MetadataTTL());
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
  // A normal touch asks the kernel for both timestamps. Like a noatime mount,
  // only record mtime. Never claim to have stored a caller-specified atime.
  bool resize = mask & FUSE_SET_ATTR_SIZE;
  bool mtime = mask & (FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_MTIME_NOW);
  if ((mask & (FUSE_SET_ATTR_MODE | FUSE_SET_ATTR_UID | FUSE_SET_ATTR_GID)) ||
      ((mask & FUSE_SET_ATTR_ATIME) && !(mask & FUSE_SET_ATTR_ATIME_NOW)) || (!resize && !mtime))
    return (void)fuse_reply_err(req, EOPNOTSUPP);
  auto& mount = State(req);
  int error;
  if (fi) {
    error = ChangeFile(mount.files.at(fi->fh), *attr, mask);
  } else {
    auto node = mount.nodes.find(id);
    if (node == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
    if (node->second.directory != DirectoryHandle{}) return (void)fuse_reply_err(req, EOPNOTSUPP);
    File temp(mount.client);
    error = temp.Open(node->second.parent, node->second.name, id, resize ? O_WRONLY : O_RDONLY);
    if (!error) {
      error = ChangeFile(temp, *attr, mask);
      auto close_error = temp.Close();
      if (!error) error = close_error;
    }
  }
  if (error) return (void)fuse_reply_err(req, error);
  GetAttr(req, id, fi);
}

static void Seek(fuse_req_t req, fuse_ino_t, off_t offset, int whence, fuse_file_info* fi) {
  int64_t found;
  int error = State(req).files.at(fi->fh).SeekExtent(offset, whence, found);
  if (error) return (void)fuse_reply_err(req, error);
  fuse_reply_lseek(req, found);
}

static void Open(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi) {
  auto& mount = State(req);
  auto node = mount.nodes.find(id);
  if (node == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  fi->fh = mount.next_handle++;
  auto file = mount.files.try_emplace(fi->fh, mount.client).first;
  const bool validate = !mount.immutable && (fi->flags & O_ACCMODE) == O_RDONLY;
  ReaderProof revision;
  auto error = validate ? file->second.Reopen(node->second, id, fi->flags, revision)
                        : file->second.Open(node->second.parent, node->second.name, id, fi->flags);
  bool reuse = false;
  if (validate && !error) {
    reuse = node->second.pages.Open(fi->fh, revision);
    if (reuse)
      ++mount.reuse;
    else
      ++mount.cold;
  } else {
    node->second.pages = {};
  }
  mount.ConfigureFile(*fi, reuse);
  // The kernel sends no RELEASE if the opening task was interrupted.
  if (error || fuse_reply_open(req, fi) != 0) mount.files.erase(file);
  if (error) fuse_reply_err(req, error);
}
static void Create(fuse_req_t req, fuse_ino_t parent, const char* name, mode_t, fuse_file_info* fi) {
  auto& mount = State(req);
  auto node = mount.nodes.find(parent);
  if (node == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  mount.ConfigureFile(*fi);
  fi->fh = mount.next_handle++;
  auto file = mount.files.try_emplace(fi->fh, mount.client).first;
  auto error = file->second.Create(node->second.directory, name, fi->flags);
  FileInfo info;
  if (!error) error = file->second.Stat(info);
  if (error) {
    mount.files.erase(file);
    return (void)fuse_reply_err(req, error);
  }
  info.name = name;
  mount.Remember(info, parent);
  auto entry = Entry(info, mount.MetadataTTL());
  if (fuse_reply_create(req, &entry, fi) != 0) {
    mount.Forget(info.inode, 1);
    mount.files.erase(file);
  }
}
static void Read(fuse_req_t req, fuse_ino_t id, size_t size, off_t offset, fuse_file_info* fi) {
  auto& mount = State(req);
  auto& file = mount.files.at(fi->fh);
  ++mount.read_calls;
  mount.read_bytes += size;
  if (std::exchange(file.first_read, false)) {
    auto node = mount.nodes.find(id);
    if (node != mount.nodes.end()) node->second.pages.Read(fi->fh);
  }
  // Keep reads on writable descriptions ordered with writes and truncate.
  // For read-only opens submit to the existing SDK queue without waiting
  // for a batch. The kernel owns req until the terminal reply.
  if (!file.ReadOnly() || !size) {
    std::string bytes;
    int error = file.Read(offset, size, bytes);
    if (error) return (void)fuse_reply_err(req, error);
    return (void)fuse_reply_buf(req, bytes.data(), bytes.size());
  }
  mount.reads.Start(file.pending);
  int error;
  try {
    error = file.ReadAsync(offset, size, [req, &file](sdk::ReadResult result) noexcept {
      auto& window = State(req).reads;
      if (result.status.ok())
        fuse_reply_buf(req, result.data.data(), result.data.size());
      else
        fuse_reply_err(req, Errno(result.status));
      window.Finish(file.pending);
    });
  } catch (...) {
    mount.reads.Finish(file.pending);
    throw;
  }
  if (error) {
    mount.reads.Finish(file.pending);
    fuse_reply_err(req, error);
  }
}
static void Write(fuse_req_t req, fuse_ino_t, const char* data, size_t size, off_t offset, fuse_file_info* fi) {
  // Writable shared mappings are outside the mount contract. Never turn
  // kernel writeback on an arbitrary handle into a user append.
  if (fi->writepage) return (void)fuse_reply_err(req, EOPNOTSUPP);
  auto& file = State(req).files.at(fi->fh);
  auto error = file.WriteResult(file.Write(offset, {data, size}));
  if (error) return (void)fuse_reply_err(req, error);
  fuse_reply_write(req, size);
}
static void CopyRange(fuse_req_t req, fuse_ino_t, off_t from, fuse_file_info* input, fuse_ino_t, off_t to,
                      fuse_file_info* output, size_t size, int flags) {
  if (flags) return (void)fuse_reply_err(req, EINVAL);
  auto& files = State(req).files;
  size_t copied;
  auto& target = files.at(output->fh);
  int error = files.at(input->fh).CopyRangeTo(from, target, to, size, copied);
  // Argument rejection can cause a normal userspace copy fallback.
  if (error && error != EINVAL && error != EBADF && error != EOPNOTSUPP) target.WriteResult(error);
  if (error) return (void)fuse_reply_err(req, error);
  fuse_reply_write(req, copied);
}
static void Flush(fuse_req_t req, fuse_ino_t, fuse_file_info* fi) {
  auto& file = State(req).files.at(fi->fh);
  fuse_reply_err(req, file.Barrier(file.Flush()));
}
static void Sync(fuse_req_t req, fuse_ino_t, int data_only, fuse_file_info* fi) {
  auto& file = State(req).files.at(fi->fh);
  fuse_reply_err(req, file.Barrier(file.Sync(data_only != 0)));
}
static void Release(fuse_req_t req, fuse_ino_t, fuse_file_info* fi) {
  auto& mount = State(req);
  auto it = mount.files.find(fi->fh);
  if (it == mount.files.end()) return (void)fuse_reply_err(req, EBADF);
  mount.reads.Wait(it->second.pending);
  auto file = mount.files.extract(it);
  fuse_reply_err(req, file.mapped().Close());
}

// ENOSYS can select a kernel fallback. Reject even the first request
// explicitly until the filesystem can arbitrate locks across clients.
template <typename... Args>
static void UnsupportedLock(fuse_req_t req, Args...) {
  fuse_reply_err(req, EOPNOTSUPP);
}

fuse_lowlevel_ops Mount::Operations() {
  fuse_lowlevel_ops ops{};
  ops.init = Init;
  ops.getlk = UnsupportedLock;
  ops.setlk = UnsupportedLock;
  ops.flock = UnsupportedLock;
  ops.forget = ForgetOne;
  ops.forget_multi = ForgetMany;
  ops.getattr = Request<GetAttr>::Run;
  ops.setattr = Request<SetAttr>::Run;
  ops.open = Request<Open>::Run;
  ops.create = Request<Create>::Run;
  ops.read = Request<Read>::Run;
  ops.write = Request<Write>::Run;
  ops.copy_file_range = Request<CopyRange>::Run;
  ops.flush = Request<Flush>::Run;
  ops.fsync = Request<Sync>::Run;
  ops.release = Request<Release>::Run;
  ops.lseek = Request<Seek>::Run;
  InstallDirectoryOps(ops);
  return ops;
}
}  // namespace neofs::mount
