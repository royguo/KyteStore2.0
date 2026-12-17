#pragma once

#include <atomic>
#include <mutex>

#include "client/inode_client.h"
#include "components/file_position.h"
#include "protocol.h"

namespace neofs {
// Only sequential IO and seeks share the position. Positioned IO holds
// neither this mutex nor an SDK-wide lock, including during a Peer call.
struct FileHandle::State {
  State(const FilesystemInfo& info, OpenOptions options)
      : cluster(info.cluster_id), filesystem(info.filesystem_id), access(options.access), append(options.append) {}

  Status Read(const client::InodeClient& ops, uint32_t length, std::string& out) {
    std::lock_guard lock(mutex);
    if (closed) return Error(KYTESTORE_CLOSED);
    auto s = ops.PRead(key, position, length, out);
    if (s.ok()) position += out.size();
    return s;
  }

  Status Write(const client::InodeClient& ops, std::string_view bytes) {
    std::lock_guard lock(mutex);
    if (closed) return Error(KYTESTORE_CLOSED);
    // Append assigns EOF at the owner, including when other opens write
    // concurrently. A failed or ambiguous write must not guess a new position.
    auto start = position;
    auto s = append ? ops.Append(key, bytes, start) : ops.PWrite(key, start, bytes);
    if (s.ok() && !bytes.empty()) position = start + bytes.size();
    return s;
  }

  Status Seek(const client::InodeClient& ops, int64_t displacement, SeekWhence whence, uint64_t& out) {
    std::lock_guard lock(mutex);
    if (closed) return Error(KYTESTORE_CLOSED);
    uint64_t base = 0;
    switch (whence) {
      case SeekWhence::kSet:
        break;
      case SeekWhence::kCurrent:
        base = position;
        break;
      case SeekWhence::kEnd: {
        FileInfo info;
        auto s = ops.FStat(key, info);
        if (!s.ok()) return s;
        base = info.size;
        break;
      }
      default:
        return Error(KYTESTORE_INVALID_ARGUMENT);
    }
    if (!components::ShiftPosition(base, displacement, position)) return Error(KYTESTORE_INVALID_ARGUMENT);
    out = position;
    return {};
  }

  Status Close(const client::InodeClient& ops) {
    std::lock_guard lock(mutex);
    if (closed) return Error(KYTESTORE_CLOSED);
    auto s = ops.CloseFile(key);
    if (s.ok() || s.code == KYTESTORE_CLOSED) closed = true;
    return s;
  }

  OpenToken key;                    // Immutable once the lease has been granted.
  const uint64_t cluster;           // Cluster half of the superblock identity.
  const uint64_t filesystem;        // Prevent reuse on another or reformatted filesystem.
  const FileAccess access;          // Local per-open access policy, independent of filesystem permissions.
  const bool append;                // Route sequential writes through the owner's atomic Append.
  std::atomic<bool> closed{false};  // An explicit close invalidates all local copies.
  std::mutex mutex;                 // Serializes operations that consume the shared position.
  uint64_t position = 0;            // Next sequential byte offset. Seeking past EOF allocates no storage.
};
}  // namespace neofs
