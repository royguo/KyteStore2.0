#pragma once

#include <atomic>
#include <mutex>
#include <shared_mutex>

#include "components/file_position.h"
#include "protocol.h"
#include "sdk/io/write_queue.h"
#include "sdk/rpc/inode_client.h"

namespace neofs::sdk {
// One State per descriptor. Copies of FileHandle alias the same descriptor.
// Dup allocates another State referencing the same open file description.
struct FileHandle::State {
  struct Description {
    Description(const FilesystemInfo& info, OpenOptions options)
        : cluster(info.cluster_id),
          filesystem(info.filesystem_id),
          access(options.access),
          writer_mode(options.writer_mode),
          append(options.append) {}

    // Closed aliases can still retain this description. Drop the
    // registration when the last live descriptor closes or is abandoned.
    void ReleaseDescriptor() {
      if (!--descriptors) renewal.reset();
    }

    internal::PendingWrites writes;  // Accepted PWriteAsync calls across all duplicates.
    std::shared_ptr<void> renewal;   // Shared registration released on final close or abandonment.
    OpenToken key;                   // Immutable once the lease has been granted.
    const uint64_t cluster;          // Cluster half of the superblock identity.
    const uint64_t filesystem;       // Reject handles from a different or reformatted filesystem.
    const FileAccess access;         // SDK access mode shared by duplicates.
    const WriterMode writer_mode;    // Bound to the owner token through all duplicates.
    std::atomic<bool> append;        // Also inspected outside the cursor lock by CopyFileRange.
    std::shared_mutex mutex;         // Concurrent PWrite calls finish before Close, cursor changes and sync barriers.
    uint64_t position = 0;           // Next sequential byte offset. Positioned IO bypasses this cursor.
    size_t descriptors = 1;          // Live descriptor states, excluding closed aliases and plain C++ copies.
  };
  State(const FilesystemInfo& info, OpenOptions options) : file(std::make_shared<Description>(info, options)) {}
  explicit State(const std::shared_ptr<Description>& original) : file(original) {
    // Dup holds the description mutex and has checked that its source is open.
    ++file->descriptors;
  }
  ~State() {
    // Abandoning a descriptor must not prevent another duplicate's final
    // close. The last abandoned lease expires on the owner without SDK IO.
    if (!closed) {
      std::lock_guard lock(file->mutex);
      file->ReleaseDescriptor();
    }
  }

  Status Read(const internal::InodeClient& ops, uint32_t length, std::string& out, uint32_t limit) {
    std::lock_guard lock(file->mutex);
    if (closed) return Error(KYTESTORE_CLOSED);
    auto s = ops.ReadStream(file->key, file->position, length, out, limit);
    if (s.ok()) file->position += out.size();
    return s;
  }
  Status Write(const internal::InodeClient& ops, std::string_view bytes, size_t& confirmed) {
    std::lock_guard lock(file->mutex);
    if (closed) return Error(KYTESTORE_CLOSED);
    // The owner assigns an append's offset. Never guess a new position
    // when the reply is lost, even if another duplicate is still live.
    if (bytes.size() > uint64_t(INT64_MAX) || (!file->append && file->position > INT64_MAX - bytes.size()))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    do {
      auto start = file->position;
      auto part = bytes.substr(0, kMaxRangeBytes);
      auto s = file->append ? ops.Append(file->key, part, start)
                            : ops.PWrite(file->key, start, part, part.size() < bytes.size());
      if (!s.ok()) return s;
      if (!part.empty()) file->position = start + part.size();
      confirmed += part.size();
      bytes.remove_prefix(part.size());
    } while (!bytes.empty());
    return {};
  }
  Status Seek(const internal::InodeClient& ops, int64_t displacement, SeekWhence whence, uint64_t& out) {
    std::lock_guard lock(file->mutex);
    if (closed) return Error(KYTESTORE_CLOSED);
    uint64_t base = 0;
    switch (whence) {
      case SeekWhence::kSet:
        break;
      case SeekWhence::kWithinFile: {
        if (displacement < 0) return Error(KYTESTORE_INVALID_ARGUMENT);
        if (!displacement) break;
        FileInfo info;
        auto s = ops.FStat(file->key, info);
        if (!s.ok()) return s;
        if (static_cast<uint64_t>(displacement) > info.size) return Error(KYTESTORE_READ_PAST_END);
        break;
      }
      case SeekWhence::kCurrent:
        base = file->position;
        break;
      case SeekWhence::kEnd: {
        FileInfo info;
        auto s = ops.FStat(file->key, info);
        if (!s.ok()) return s;
        base = info.size;
        break;
      }
      case SeekWhence::kData:
      case SeekWhence::kHole: {
        if (displacement < 0) return Error(KYTESTORE_INVALID_ARGUMENT);
        auto s = ops.SeekExtent(file->key, displacement, whence, base);
        if (!s.ok()) return s;
        displacement = 0;
        break;
      }
      default:
        return Error(KYTESTORE_INVALID_ARGUMENT);
    }
    if (!components::ShiftPosition(base, displacement, file->position)) return Error(KYTESTORE_INVALID_ARGUMENT);
    out = file->position;
    return {};
  }
  Status Remaining(const internal::InodeClient& ops, std::optional<int64_t> skip, uint64_t& out) {
    std::lock_guard lock(file->mutex);
    if (closed) return Error(KYTESTORE_CLOSED);
    if (skip && *skip <= 0) {
      out = 0;
      return {};
    }
    // Hold the shared cursor through the EOF observation and update. A separate
    // Tell followed by Seek would race a sequential read through a duplicate.
    FileInfo info;
    auto s = ops.FStat(file->key, info);
    if (!s.ok()) return s;
    const auto available = info.size > file->position ? info.size - file->position : 0;
    out = skip ? std::min<uint64_t>(*skip, available) : available;
    if (skip) file->position += out;
    return {};
  }
  Status Close(const internal::InodeClient& ops) {
    std::lock_guard lock(file->mutex);
    if (closed) return Error(KYTESTORE_CLOSED);
    auto queued = file->writes.Wait();
    if (!queued.ok()) {
      // Keep the token on failure and drain any successful neighbors.
      auto flushed = ops.Flush(file->key);
      return flushed.ok() ? queued : flushed;
    }
    // Only the final descriptor may release the lease. Leave it usable
    // for reconciliation if the owner cannot confirm the outcome.
    Status s;
    if (ops.ReaderClosed(file->key))
      s = Error(KYTESTORE_CLOSED);
    else if (file->descriptors == 1)
      s = ops.CloseFile(file->key);
    else
      s = ops.Flush(file->key);
    if (s.ok() || s.code == KYTESTORE_CLOSED) {
      file->ReleaseDescriptor();
      closed = true;
    }
    return s;
  }

  const std::shared_ptr<Description> file;  // One shared lease and cursor per OpenFile.
  std::atomic<bool> closed{false};          // A close invalidates this descriptor and all its plain copies.
};
}  // namespace neofs::sdk
