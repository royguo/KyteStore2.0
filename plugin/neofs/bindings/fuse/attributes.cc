#include "format/attributes.h"

#include <sys/xattr.h>

#include <algorithm>
#include <ctime>

#include "callbacks.h"

namespace neofs::mount {
using sdk::posix::Errno;

sdk::CreationAttributes Creation(fuse_req_t req, mode_t mode) {
  if (!State(req).inode_attributes) return {};
  // FUSE_CAP_DONT_MASK is off. Linux has already applied the caller's umask.
  auto* caller = fuse_req_ctx(req);
  return {mode & 07777u, caller->uid, caller->gid};
}

static timespec UnixTime(int64_t ms) { return {ms / 1000, ms % 1000 * 1000000}; }

int CompleteStat(Mount& mount, struct stat& attr, const sdk::InodeAttributes* fields) {
  if (!mount.inode_attributes) return 0;
  sdk::InodeAttributes loaded;
  if (!fields) {
    auto s = mount.client.GetAttributes(attr.st_ino, loaded);
    if (!s.ok()) return Errno(s);
    fields = &loaded;
  }
  ApplyFields(attr, *fields);
  return 0;
}

void ApplyFields(struct stat& attr, const sdk::InodeAttributes& a) {
  if (attr.st_ino == FUSE_ROOT_ID) attr.st_mode = S_IFDIR | 0755;
  // FUSE serializes nlink as a uint32_t, including . and the parent edge.
  if (S_ISDIR(attr.st_mode)) attr.st_nlink = 2 + std::min<uint64_t>(a.subdirectories, UINT32_MAX - 2);
  if (a.owner.mode != UINT32_MAX) attr.st_mode = (attr.st_mode & S_IFMT) | a.owner.mode;
  if (a.owner.uid != UINT32_MAX) attr.st_uid = a.owner.uid;
  if (a.owner.gid != UINT32_MAX) attr.st_gid = a.owner.gid;
  if (a.access_time_ms >= 0) attr.st_atim = UnixTime(a.access_time_ms);
  if (a.directory_time_ms >= 0) attr.st_mtim = UnixTime(a.directory_time_ms);
  if (a.change_time_ms >= 0) {
    auto changed = UnixTime(a.change_time_ms);
    if (changed.tv_sec > attr.st_ctim.tv_sec ||
        (changed.tv_sec == attr.st_ctim.tv_sec && changed.tv_nsec > attr.st_ctim.tv_nsec))
      attr.st_ctim = changed;
  }
}

static int Millis(timespec ts, int64_t& out) {
  if (ts.tv_sec < 0 || ts.tv_nsec < 0 || ts.tv_nsec >= 1000000000) return EINVAL;
  auto ms = ts.tv_nsec / 1000000;
  if (ts.tv_sec > (INT64_MAX - ms) / 1000) return EOVERFLOW;
  out = ts.tv_sec * 1000 + ms;
  return 0;
}
int SetFields(fuse_req_t req, Inode id, const struct stat& attr, int mask) {
  sdk::AttributeChange edit;
  if (mask & FUSE_SET_ATTR_MODE) edit.owner.mode = attr.st_mode & 07777;
  if (mask & FUSE_SET_ATTR_UID) edit.owner.uid = attr.st_uid;
  if (mask & FUSE_SET_ATTR_GID) edit.owner.gid = attr.st_gid;
  if (mask & FUSE_SET_ATTR_ATIME_NOW)
    edit.access_time_ms = attributes::kNow;
  else if (mask & FUSE_SET_ATTR_ATIME) {
    if (int e = Millis(attr.st_atim, edit.access_time_ms)) return e;
  }
  if (mask & FUSE_SET_ATTR_MTIME_NOW)
    edit.modification_time_ms = attributes::kNow;
  else if (mask & FUSE_SET_ATTR_MTIME) {
    if (int e = Millis(attr.st_mtim, edit.modification_time_ms)) return e;
  }
  // chown(-1,-1) leaves ownership intact but still touches ctime.
  return Errno(State(req).client.SetAttributes(id, edit));
}

static void ReplyValue(fuse_req_t req, size_t capacity, std::string_view value) {
  if (!capacity) return (void)fuse_reply_xattr(req, value.size());
  if (capacity < value.size()) return (void)fuse_reply_err(req, ERANGE);
  fuse_reply_buf(req, value.data(), value.size());
}
static void ListXattr(fuse_req_t req, fuse_ino_t id, size_t size) {
  sdk::InodeAttributes record;
  auto s = State(req).client.GetAttributes(id, record);
  if (!s.ok()) return (void)fuse_reply_err(req, Errno(s));
  std::string names;
  for (const auto& [name, _] : record.extended) {
    names += name;
    names.push_back('\0');
  }
  ReplyValue(req, size, names);
}
static void GetXattr(fuse_req_t req, fuse_ino_t id, const char* name, size_t size) {
  if (!attributes::ValidName(name)) return (void)fuse_reply_err(req, EOPNOTSUPP);
  sdk::InodeAttributes record;
  auto s = State(req).client.GetAttributes(id, record);
  if (!s.ok()) return (void)fuse_reply_err(req, Errno(s));
  auto it = record.extended.find(name);
  if (it == record.extended.end()) return (void)fuse_reply_err(req, ENODATA);
  ReplyValue(req, size, it->second);
}
static void EditXattr(fuse_req_t req, Inode id, const char* name, std::string_view value, sdk::AttributeOp op) {
  if (!attributes::ValidName(name)) return (void)fuse_reply_err(req, EOPNOTSUPP);
  if (value.size() > attributes::kMaxBytes) return (void)fuse_reply_err(req, E2BIG);
  if (int error = State(req).CheckEdit(id)) return (void)fuse_reply_err(req, error);
  sdk::AttributeChange change;
  change.op = op;
  change.name = name;
  change.value = value;
  auto s = State(req).client.SetAttributes(id, change);
  fuse_reply_err(req, s.code == KYTESTORE_NOT_FOUND ? ENODATA : Errno(s));
}
static void SetXattr(fuse_req_t req, fuse_ino_t id, const char* name, const char* data, size_t size, int flags) {
  if (flags && flags != XATTR_CREATE && flags != XATTR_REPLACE) return (void)fuse_reply_err(req, EINVAL);
  using sdk::AttributeOp;
  EditXattr(req, id, name, {data, size},
            flags == XATTR_CREATE    ? AttributeOp::kCreate
            : flags == XATTR_REPLACE ? AttributeOp::kReplace
                                     : AttributeOp::kSet);
}
static void RemoveXattr(fuse_req_t req, fuse_ino_t id, const char* name) {
  EditXattr(req, id, name, {}, sdk::AttributeOp::kRemove);
}
void InstallAttributes(fuse_lowlevel_ops& ops) {
  ops.getxattr = Request<GetXattr>::Run;
  ops.setxattr = Request<SetXattr>::Change;
  ops.removexattr = Request<RemoveXattr>::Change;
  ops.listxattr = Request<ListXattr>::Run;
}
}  // namespace neofs::mount
