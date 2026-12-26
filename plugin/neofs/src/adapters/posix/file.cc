#include "neofs/posix/file.h"

#include <fcntl.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <utility>

#include "adapters/posix/attributes.h"
#include "adapters/posix/writers.h"
#include "sdk/client_impl.h"

namespace neofs::sdk::posix {
int Errno(const Status& status) {
  switch (status.code) {
    case KYTESTORE_OK:
      return 0;
    case KYTESTORE_NOT_FOUND:
      return ENOENT;
    case KYTESTORE_ALREADY_EXISTS:
      return EEXIST;
    case KYTESTORE_INVALID_ARGUMENT:
      return EINVAL;
    case KYTESTORE_BUSY:
      return EBUSY;
    case KYTESTORE_CONFLICT:
      return EAGAIN;
    case KYTESTORE_CLOSED:
      return ESTALE;
    case KYTESTORE_UNSUPPORTED:
      return EOPNOTSUPP;
    case KYTESTORE_OUT_OF_MEMORY:
      return ENOMEM;
    case KYTESTORE_OUT_OF_RANGE:
    case KYTESTORE_LENGTH_OVERFLOW:
    case KYTESTORE_OFFSET_OVERFLOW:
    case KYTESTORE_REQUEST_TOO_LARGE:
      return EFBIG;
    case KYTESTORE_NO_SPACE:
    case KYTESTORE_METADATA_LIMIT_EXCEEDED:
      return ENOSPC;
    case KYTESTORE_IO_TIMEOUT:
    case KYTESTORE_DEADLINE_EXCEEDED:
      return ETIMEDOUT;
    case KYTESTORE_UNAVAILABLE:
      return EHOSTUNREACH;
    default:
      std::fprintf(stderr, "NeoFS file operation failed status=%s cause=%s %s\n", kytestore_status_label(status.code),
                   kytestore_status_label(status.cause_code), status.message.c_str());
      return EIO;
  }
}

kytestore::BlobSdkRuntime File::Runtime(Client& client) { return client.impl_->ops.Runtime(); }

File::~File() {
  if (!handle_.inode) return;
  try {
    Close();
  } catch (...) {
    std::fputs("NeoFS could not retire a file description during cleanup.\n", stderr);
  }
}
int File::Create(const DirectoryHandle& parent, std::string_view name, int flags, CreationAttributes attributes) {
  return Acquire(parent, name, 0, flags, nullptr, attributes);
}
int File::Open(const DirectoryHandle& parent, std::string_view name, Inode expected, int flags) {
  return expected ? Acquire(parent, name, expected, flags) : EINVAL;
}
int File::Acquire(const DirectoryHandle& parent, std::string_view name, Inode expected, int flags,
                  ReaderProof* revision, CreationAttributes attributes, FileInfo* info, InodeAttributes* fields) {
  if (handle_.inode) return EBADF;
  OpenOptions options;
  options.attributes = attributes;
  options.writer_mode = WriterMode::kShared;
  switch (flags & O_ACCMODE) {
    case O_RDONLY:
      options.access = FileAccess::kReadOnly;
      break;
    case O_WRONLY:
      options.access = FileAccess::kWriteOnly;
      break;
    case O_RDWR:
      break;
    default:
      return EINVAL;
  }
  if ((flags & O_TRUNC) && options.access == FileAccess::kReadOnly) return EACCES;
  options.create = options.exclusive = !expected;
  // Never send O_TRUNC with a name-based open. A concurrent rename could
  // otherwise truncate an unrelated replacement between lookup and open.
  // The pin keeps the identity and locks of this open description. A
  // separate data lease is only needed when the application first writes.
  const bool pin = writers_ && options.access != FileAccess::kReadOnly;
  if (pin) options.access = FileAccess::kReadOnly;
  const bool reader = expected && !pin && options.access == FileAccess::kReadOnly;
  auto mode = pin ? Client::OpenMode::WritePin : reader ? Client::OpenMode::MountRead : Client::OpenMode::Standard;
  auto status = client_.OpenAt(parent, name, handle_, options, mode, revision, info, fields);
  if (!status.ok()) {
    if (!expected || !pin) return Errno(status);
    return ResolvePinFailure(expected, Errno(status),
                             [&](FileInfo& current) { return Errno(client_.Stat(parent, name, current)); });
  }
  // A hard-link alias or an older descriptor may fault the newly
  // invalidated Linux pages. Drop mappings on all handles for this inode
  // before returning OPEN, without waiting for the next token heartbeat.
  // Readers fence old aliases inside the cache before installing the
  // newly granted run. A second invalidation here would evict it too.
  if (expected && !reader) client_.impl_->ops.Reopen(handle_.inode);
  flags_ = flags;
  lock_attempted_ = false;
  int error = expected && handle_.inode != expected ? ESTALE : 0;
  if (!error && pin) writer_ = &writers_->Attach(handle_.inode);
  if (!error && expected && (flags & O_TRUNC)) error = Truncate(0);
  if (error) Close();
  return error;
}

int File::PrepareWriter(bool shared) const {
  if (!writer_) return 0;
  return writer_->Prepare(client_, shared, [&](WriterMode mode, FileHandle& out) {
    return Errno(client_.AcquireWriter(handle_, mode, out));
  });
}

const FileHandle& File::DataHandle() const { return writer_ && writer_->handle.inode ? writer_->handle : handle_; }
void File::Written() {
  if (writer_ && !writer_->shared) writer_->pending = true;
}
int File::Lock(const AdvisoryLock& lock, AdvisoryLock* conflict) const {
  if (!conflict && lock.type != LockType::kUnlock) lock_attempted_ = true;
  auto apply = [&] { return Errno(client_.FileLock(handle_, lock, conflict)); };
  if (conflict || lock.type == LockType::kUnlock) return apply();
  const int error = writer_ ? writer_->AcquireLock(client_, apply) : apply();
  // A different holder may have published new extents since OPEN, even
  // at the same file size. Fence all local aliases before refilling pages.
  if (!error) client_.impl_->ops.Reopen(handle_.inode);
  return error;
}

bool File::ReadOnly() const { return handle_.inode && (flags_ & O_ACCMODE) == O_RDONLY; }
int File::Stat(FileInfo& out, InodeAttributes* fields) const {
  return handle_.inode ? Errno(client_.FStat(handle_, out, fields)) : EBADF;
}
int File::Read(int64_t offset, size_t count, std::string& data) const {
  if (!handle_.inode || (flags_ & O_ACCMODE) == O_WRONLY) return EBADF;
  if (offset < 0) return EINVAL;
  if (count > kMaxRangeBytes) return EFBIG;
  data.clear();
  return count ? Errno(client_.PRead(handle_, offset, count, data)) : 0;
}
int File::ReadAsync(int64_t offset, size_t count, Client::ReadCallback done) const {
  if (!handle_.inode || (flags_ & O_ACCMODE) == O_WRONLY) return EBADF;
  if (offset < 0) return EINVAL;
  if (count > kMaxRangeBytes) return EFBIG;
  return Errno(client_.PReadAsync(handle_, offset, count, std::move(done)));
}
int File::SubmitWrite(int64_t offset, std::string_view data, bool writeback, int request_flags,
                      std::function<void(int)> done) {
  if (!handle_.inode || (flags_ & O_ACCMODE) == O_RDONLY) return EBADF;
  if (offset < 0 || !done) return EINVAL;
  if (data.size() > kMaxRangeBytes) return EFBIG;
  // libfuse borrows the input only through the callback. Detach once and
  // let concurrent files reach the SDK. Only an eligible exclusive write
  // may complete after the data append and before metadata publication.
  const auto kind = ClassifyWrite(writeback, request_flags);
  auto result = client_.impl_->ops.Runtime().Post(
      [this, offset, bytes = std::string(data), kind, done = std::move(done)](kytestore_status_t code) noexcept {
        int error = EIO;
        try {
          if (code != KYTESTORE_OK)
            error = Errno({code, {}});
          else if (kind == WriteKind::Writeback)
            error = Writeback(offset, bytes);
          else
            error = WriteAt(offset, bytes, kind == WriteKind::Append);
        } catch (const std::bad_alloc&) {
          error = ENOMEM;
        } catch (...) {
          error = EIO;
        }
        done(error);
      });
  return result.ok() ? 0 : Errno(result);
}
int File::Write(int64_t offset, std::string_view data) { return WriteAt(offset, data, flags_ & O_APPEND); }
int File::WriteAt(int64_t offset, std::string_view data, bool append) {
  if (!handle_.inode || (flags_ & O_ACCMODE) == O_RDONLY) return EBADF;
  if (offset < 0) return EINVAL;
  if (data.size() > kMaxRangeBytes) return EFBIG;
  if (data.empty()) return 0;
  if (int error = PrepareWriter(append)) return error;
  // The inode owner assigns the append offset. Never compute EOF locally.
  uint64_t actual;
  auto status = append ? client_.Append(DataHandle(), data, actual) : client_.PWrite(DataHandle(), offset, data);
  if (!status.ok()) return Errno(status);
  Written();
  if (flags_ & O_DSYNC) return Sync((flags_ & O_SYNC) != O_SYNC);
  return 0;
}
int File::Writeback(int64_t offset, std::string_view data) {
  if (!handle_.inode || (flags_ & O_ACCMODE) == O_RDONLY) return EBADF;
  if (offset < 0) return EINVAL;
  if (data.size() > kMaxRangeBytes || data.size() > static_cast<uint64_t>(INT64_MAX - offset)) return EFBIG;
  if (data.empty()) return 0;
  if (int error = PrepareWriter()) return error;
  auto s = client_.PWrite(DataHandle(), offset, data);
  if (!s.ok()) return Errno(s);
  Written();
  // A kernel writeback can arrive after close(2), without a later FLUSH.
  return Flush();
}
int File::CopyRangeTo(int64_t from, File& target, int64_t to, size_t count, size_t& copied) const {
  copied = 0;
  if (!Id() || !target.Id() || (flags_ & O_ACCMODE) == O_WRONLY || (target.flags_ & O_ACCMODE) == O_RDONLY ||
      (!target.writers_ && (target.flags_ & O_APPEND)))
    return EBADF;
  if (&client_ != &target.client_) return EXDEV;
  if (from < 0 || to < 0) return EINVAL;
  if (Id() == target.Id() && count > static_cast<size_t>(std::max(from, to) - std::min(from, to))) return EINVAL;
  if (int error = target.PrepareWriter()) return error;
  // A large copy cannot monopolize the foreground FUSE loop. Bound each
  // reply to one range, so there is no partial prefix on a failed write.
  uint64_t progress;
  auto status =
      client_.CopyFileRange(handle_, from, target.DataHandle(), to, std::min<size_t>(count, kMaxRangeBytes), progress);
  if (!status.ok()) return Errno(status);
  if (progress) target.Written();
  if (progress && (target.flags_ & O_DSYNC)) {
    if (auto error = target.Sync((target.flags_ & O_SYNC) != O_SYNC)) return error;
  }
  copied = progress;
  return 0;
}
int File::Truncate(int64_t size) {
  if (!handle_.inode || (flags_ & O_ACCMODE) == O_RDONLY) return EBADF;
  if (size < 0) return EINVAL;
  if (int error = PrepareWriter()) return error;
  return Errno(client_.Truncate(DataHandle(), size));
}
int File::Allocate(int64_t offset, int64_t length, RangeMode mode) {
  if (!handle_.inode || (flags_ & O_ACCMODE) == O_RDONLY) return EBADF;
  if (offset < 0 || length <= 0) return EINVAL;
  if (length > INT64_MAX - offset) return EFBIG;
  if (int error = PrepareWriter()) return error;
  return Errno(client_.AllocateRange(DataHandle(), offset, length, mode));
}
int File::SetModificationTime(int64_t mtime_ms) {
  return handle_.inode ? Errno(client_.SetModificationTime(handle_, mtime_ms)) : EBADF;
}
int File::SeekExtent(int64_t offset, int whence, int64_t& found) const {
  if (!handle_.inode) return EBADF;
  if (offset < 0 || (whence != SEEK_DATA && whence != SEEK_HOLE)) return EINVAL;
  uint64_t position;
  auto status = client_.Seek(handle_, offset, whence == SEEK_DATA ? SeekWhence::kData : SeekWhence::kHole, position);
  if (!status.ok()) return status.code == KYTESTORE_NOT_FOUND ? ENXIO : Errno(status);
  found = static_cast<int64_t>(position);
  return 0;
}
int File::Flush() const {
  if (!handle_.inode) return EBADF;
  if (writer_) return writer_->Publish(client_);
  return (flags_ & O_ACCMODE) == O_RDONLY ? 0 : Errno(client_.Flush(handle_));
}
int File::Sync(bool data_only) const {
  if (!handle_.inode) return EBADF;
  if (writer_ && writer_->failure) return writer_->failure;
  int error = Errno(data_only ? client_.FDataSync(DataHandle()) : client_.FSync(DataHandle()));
  if (writer_ && writer_->handle.inode) {
    if (!error) writer_->pending = false;
    if (error) writer_->failure = error;
  }
  return error;
}
bool File::TryReleaseReader() {
  if (!ReadOnly() || !writers_ || lock_attempted_ || !client_.impl_->ops.ReleaseReader({handle_.inode, handle_.token}))
    return false;
  // The mount never duplicates the SDK handle. Its last reference removes
  // the local renewal and mapping. The worker owns only the immutable key.
  handle_ = {};
  return true;
}
int File::Close() {
  if (!handle_.inode) return EBADF;
  // Release the data grant before the last descriptor pin. Unlink must
  // see the pin until the writer has published its entire prefix.
  // Clear local ownership first. The destructor must not retry a detach
  // or close if the SDK throws after sending the operation.
  auto handle = std::exchange(handle_, {});
  int error = std::exchange(writer_, nullptr) ? writers_->Detach(handle.inode) : 0;
  auto status = client_.CloseFile(handle);
  return error ? error : Errno(status);
}
}  // namespace neofs::sdk::posix
