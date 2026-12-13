#include <algorithm>

#include "bucket/blob_fs/filesystem.h"
#include "bucket/recovery.h"

namespace kytestore::kitecache {
using engine::FileOptions;
using engine::IODebugContext;
using engine::IOOptions;
using engine::IOStatus;
using engine::Slice;

// The committed native length excludes EC padding. Bound every read before issuing a request and reject
// short reads within the logical file, including a remote truncation after the file was opened.
static IOStatus ReadRange(const NativeFile& file, uint64_t offset, size_t length, Slice* result, char* scratch) {
  *result = {};
  if (offset >= file.ref.bytes || !length) return IOStatus::OK();
  if (!scratch) return IOStatus::InvalidArgument("missing cache file read buffer");
  length = std::min<uint64_t>(length, file.ref.bytes - offset);
  for (size_t done = 0; done < length;) {
    const size_t part = std::min<size_t>(length - done, kFragmentBytes);
    size_t read = 0;
    // A stale source can disappear while the SDK refreshes placement. Confirm a hard loss once
    // on the refreshed map. Any inconclusive failure preserves the DB for retry.
    for (unsigned attempt = 0;; ++attempt) {
      const auto s = file.reader->PRead(offset + done, scratch + done, part, read);
      if (s.ok() && read == part) break;
      if (!s.ok() && !ConfirmedFileLoss(s)) return FileStatus(s);
      if (attempt) {
        std::lock_guard lock(file.pins->mutex);
        if (!file.pins->failed.length) file.pins->failed = {file.ref.id, offset + done, part};
        return IOStatus::Corruption("lost or truncated immutable KiteCache input");
      }
    }
    done += read;
  }
  *result = Slice(scratch, length);
  return IOStatus::OK();
}

class RandomFile final : public engine::FSRandomAccessFile {
 public:
  explicit RandomFile(std::shared_ptr<NativeFile> file) : file_(std::move(file)) {}
  IOStatus Read(uint64_t offset, size_t n, const IOOptions&, Slice* result, char* scratch,
                IODebugContext*) const override {
    return ReadRange(*file_, offset, n, result, scratch);
  }
  IOStatus GetFileSize(uint64_t* size) override {
    *size = file_->ref.bytes;
    return IOStatus::OK();
  }

 private:
  const std::shared_ptr<NativeFile> file_;  // Pins this immutable input across replacement of the published head.
};

class SequentialFile final : public engine::FSSequentialFile {
 public:
  explicit SequentialFile(std::shared_ptr<NativeFile> file) : file_(std::move(file)) {}
  IOStatus Read(size_t n, const IOOptions&, Slice* result, char* scratch, IODebugContext*) override {
    auto s = ReadRange(*file_, offset_, n, result, scratch);
    if (s.ok()) offset_ += result->size();
    return s;
  }
  IOStatus Skip(uint64_t bytes) override {
    offset_ += std::min(bytes, file_->ref.bytes - offset_);
    return IOStatus::OK();
  }

 private:
  const std::shared_ptr<NativeFile> file_;  // Holds the shared reader until this scan finishes.
  uint64_t offset_ = 0;                     // Next logical byte, bounded by the native length.
};

IOStatus BlobFileSystem::NewRandomAccessFile(const std::string& path, const FileOptions& opts,
                                             std::unique_ptr<engine::FSRandomAccessFile>* out, IODebugContext* dbg) {
  if (!Native(path)) return target()->NewRandomAccessFile(path, opts, out, dbg);
  auto file = Find(NameOf(path));
  if (!file) return IOStatus::PathNotFound(path);
  auto s = OpenReader(*file);
  if (!s.ok()) return FileStatus(s);
  *out = std::make_unique<RandomFile>(std::move(file));
  return IOStatus::OK();
}

IOStatus BlobFileSystem::NewSequentialFile(const std::string& path, const FileOptions& opts,
                                           std::unique_ptr<engine::FSSequentialFile>* out, IODebugContext* dbg) {
  if (!Native(path)) return target()->NewSequentialFile(path, opts, out, dbg);
  auto file = Find(NameOf(path));
  if (!file) return IOStatus::PathNotFound(path);
  auto s = OpenReader(*file);
  if (!s.ok()) return FileStatus(s);
  *out = std::make_unique<SequentialFile>(std::move(file));
  return IOStatus::OK();
}
}  // namespace kytestore::kitecache
