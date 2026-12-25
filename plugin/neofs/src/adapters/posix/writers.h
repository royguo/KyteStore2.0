#pragma once

#include <fcntl.h>

#include <unordered_map>

#include "neofs/posix/file.h"

namespace neofs::sdk::posix {
// F_SETFL changes O_APPEND for the whole open description, including
// duplicates. Dirty mmap pages always use their supplied offsets.
enum class WriteKind { Positioned, Append, Writeback };
inline WriteKind ClassifyWrite(bool writeback, int request_flags) {
  if (writeback) return WriteKind::Writeback;
  return request_flags & O_APPEND ? WriteKind::Append : WriteKind::Positioned;
}

// One entry per inode with writable descriptions on this mount. The FUSE
// dispatcher owns the table. Its per-inode write window also serializes
// each entry with the SDK callback, which never accesses the table.
struct Writer {
  FileHandle handle;      // Lazily acquired data lease, never used as a lock owner.
  size_t references = 0;  // Open writable descriptions, including mmap pins.
  bool shared = false;    // Append or locking requires shared writes until the last release.
  bool pending = false;   // A successful positioned write may still need publication.
  int failure = 0;        // First failed publication, shared by all participating descriptions.

  int AcquireLock(Client& client, auto lock_pin) {
    if (int error = Publish(client)) return error;
    // The lock belongs to the pin. A denied lock must never release a
    // live data grant or change the mode used by the next write.
    if (int error = lock_pin()) return error;
    if (!shared) {
      // The lock is already held. Retain any close failure for the next
      // write and barrier without misreporting the lock acquisition.
      Release(client);
      shared = true;
    }
    return 0;
  }

  int Prepare(Client& client, bool require_shared, auto acquire) {
    if (failure) return failure;
    // Drain the old grant before changing policy. A competing mount can
    // win between close and acquire. Return its conflict, never replay IO.
    if (require_shared && !shared && handle.inode) {
      if (int error = Release(client)) return error;
    }
    if (handle.inode) return 0;
    const auto mode = require_shared || shared ? WriterMode::kShared : WriterMode::kExclusive;
    int error = acquire(mode, handle);
    // A denied append or lock must not change the next positioned write.
    if (!error) shared = mode == WriterMode::kShared;
    return error;
  }

  int Publish(Client& client) {
    if (!pending) return failure;
    const int error = Errno(client.Flush(handle));
    if (!error) pending = false;
    if (!failure) failure = error;
    return failure;
  }

  int Release(Client& client) {
    int error = Publish(client);
    if (handle.inode) {
      int closed = Errno(client.CloseFile(handle));
      if (!error) error = closed;
      handle = {};
    }
    failure = error;
    return error;
  }
};

class WriterTable {
 public:
  explicit WriterTable(Client& client) : client_(client) {}
  Writer& Attach(Inode id) {
    auto& writer = writers_[id];
    ++writer.references;
    return writer;
  }
  int Detach(Inode id) {
    auto it = writers_.find(id);
    auto& w = it->second;
    if (--w.references) return w.Publish(client_);
    auto last = writers_.extract(it);
    return last.mapped().Release(client_);
  }
  // An independent reader has a different token. The SDK cannot infer
  // this dependency from its handle, so publish before a cold page fault.
  int Publish(Inode id, bool* changed = nullptr) {
    auto it = writers_.find(id);
    if (it == writers_.end()) return 0;
    if (changed) *changed = it->second.pending;
    return it->second.Publish(client_);
  }

 private:
  Client& client_;                             // Outlives all descriptions on the mount.
  std::unordered_map<Inode, Writer> writers_;  // References remain stable on rehash.
};
}  // namespace neofs::sdk::posix
