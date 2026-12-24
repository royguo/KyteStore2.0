#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <ctime>

#include "callbacks.h"

namespace neofs::mount {
using sdk::posix::Errno;

static void Init(void*, fuse_conn_info* conn) {
  conn->want &= ~FUSE_CAP_WRITEBACK_CACHE;
  conn->max_write = std::min(conn->max_write, sdk::kMaxRangeBytes);
  conn->max_read = sdk::kMaxRangeBytes;
  conn->time_gran = 1000000;  // NeoFS timestamps use milliseconds.
}

struct stat Attributes(const FileInfo& entry) {
  struct stat attr {};
  attr.st_ino = entry.inode;
  attr.st_mode = entry.directory ? S_IFDIR | 0700 : S_IFREG | 0600;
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
fuse_entry_param Entry(const FileInfo& info) {
  fuse_entry_param e{};  // Zero timeouts. Other clients may replace a binding at any time.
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
  FileInfo info;
  const auto file = fi ? mount.files.find(fi->fh) : mount.files.end();
  auto error = file != mount.files.end() ? file->second.Stat(info) : mount.Attributes(id, info);
  if (error) return (void)fuse_reply_err(req, error);
  auto attr = Attributes(info);
  fuse_reply_attr(req, &attr, 0);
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
  fi->direct_io = 1;
  fi->fh = mount.next_handle++;
  auto file = mount.files.try_emplace(fi->fh, mount.client).first;
  auto error = file->second.Open(node->second.parent, node->second.name, id, fi->flags);
  // The kernel sends no RELEASE if the opening task was interrupted.
  if (error || fuse_reply_open(req, fi) != 0) mount.files.erase(file);
  if (error) fuse_reply_err(req, error);
}
static void Create(fuse_req_t req, fuse_ino_t parent, const char* name, mode_t, fuse_file_info* fi) {
  auto& mount = State(req);
  auto node = mount.nodes.find(parent);
  if (node == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  fi->direct_io = 1;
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
  auto entry = Entry(info);
  if (fuse_reply_create(req, &entry, fi) != 0) {
    mount.Forget(info.inode, 1);
    mount.files.erase(file);
  }
}
static void Read(fuse_req_t req, fuse_ino_t, size_t size, off_t offset, fuse_file_info* fi) {
  std::string bytes;
  int error = State(req).files.at(fi->fh).Read(offset, size, bytes);
  if (error) return (void)fuse_reply_err(req, error);
  fuse_reply_buf(req, bytes.data(), bytes.size());
}
static void Write(fuse_req_t req, fuse_ino_t, const char* data, size_t size, off_t offset, fuse_file_info* fi) {
  auto error = State(req).files.at(fi->fh).Write(offset, {data, size});
  if (error) return (void)fuse_reply_err(req, error);
  fuse_reply_write(req, size);
}
static void CopyRange(fuse_req_t req, fuse_ino_t, off_t from, fuse_file_info* input, fuse_ino_t, off_t to,
                      fuse_file_info* output, size_t size, int flags) {
  if (flags) return (void)fuse_reply_err(req, EINVAL);
  auto& files = State(req).files;
  size_t copied;
  int error = files.at(input->fh).CopyRangeTo(from, files.at(output->fh), to, size, copied);
  if (error) return (void)fuse_reply_err(req, error);
  fuse_reply_write(req, copied);
}
static void Flush(fuse_req_t req, fuse_ino_t, fuse_file_info* fi) {
  // A dup or fork can produce several flushes before the final release.
  fuse_reply_err(req, State(req).files.at(fi->fh).Flush());
}
static void Sync(fuse_req_t req, fuse_ino_t, int data_only, fuse_file_info* fi) {
  fuse_reply_err(req, State(req).files.at(fi->fh).Sync(data_only != 0));
}
static void Release(fuse_req_t req, fuse_ino_t, fuse_file_info* fi) {
  auto file = State(req).files.extract(fi->fh);
  fuse_reply_err(req, file.empty() ? EBADF : file.mapped().Close());
}

fuse_lowlevel_ops Mount::Operations() {
  fuse_lowlevel_ops ops{};
  ops.init = Init;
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
