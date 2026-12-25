#pragma once

#include "neofs/sdk/client.h"

namespace neofs::sdk::posix {
// POSIX adapters return a positive errno, zero on success. Never replay an
// uncertain mutation. Keep the original SDK status for diagnostics at this boundary.
int Errno(const Status& status);

// One open file description. The client outlives the file. The caller serializes
// operations, calls Close to observe errors, and uses a new File for each open.
class File {
 public:
  explicit File(Client& client) : client_(client) {}
  ~File();
  File(const File&) = delete;
  File& operator=(const File&) = delete;

  // Create only a missing name. Open checks a previous lookup before any truncation.
  int Create(const DirectoryHandle& parent, std::string_view name, int flags, CreationAttributes attributes = {});
  int Open(const DirectoryHandle& parent, std::string_view name, Inode expected, int flags);
  Inode Id() const { return handle_.inode; }  // Zero before open or after close.
  bool ReadOnly() const;  // Access mode captured at open, independent of flags on individual FUSE requests.
  int Stat(FileInfo& out, InodeAttributes* fields = nullptr) const;
  int Read(int64_t offset, size_t count, std::string& data) const;
  // Serialize Close and mutations after all outstanding callbacks. Returns
  // a positive errno without invoking done for invalid submissions.
  int ReadAsync(int64_t offset, size_t count, Client::ReadCallback done) const;
  int Write(int64_t offset, std::string_view data);
  // Shared mmap writeback always addresses dirty bytes by offset, even if
  // Linux chose an O_APPEND description as the writable pin.
  int Writeback(int64_t offset, std::string_view data);
  // At most one SDK read/write pair per call. A short count leaves the next range to the caller.
  int CopyRangeTo(int64_t from, File& target, int64_t to, size_t count, size_t& copied) const;
  int Truncate(int64_t size);
  int Allocate(int64_t offset, int64_t length, RangeMode mode);
  int SetModificationTime(int64_t mtime_ms);
  // Resolve SEEK_DATA or SEEK_HOLE against the inode owner's extent map.
  int SeekExtent(int64_t offset, int whence, int64_t& found) const;
  int Lock(const AdvisoryLock& lock, AdvisoryLock* conflict = nullptr) const {
    return Errno(client_.FileLock(handle_, lock, conflict));
  }
  int Flush() const;
  int Sync(bool data_only) const;
  int Close();

 protected:
  // The mount retains this description and serializes its operations
  // until done. A rejected post returns errno without invoking done.
  int SubmitWrite(int64_t offset, std::string_view data, bool writeback, std::function<void(int)> done);
  // Only the mount requests an inode revision with a read-only open.
  int Acquire(const DirectoryHandle& parent, std::string_view name, Inode expected, int flags,
              ReaderProof* revision = nullptr, CreationAttributes attributes = {});

 private:
  Client& client_;
  FileHandle handle_;
  int flags_ = 0;
};
}  // namespace neofs::sdk::posix
