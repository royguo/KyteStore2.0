#pragma once

#include "format/reader_proof.h"

namespace neofs::mount {
// One key per live kernel inode. All names of a hard link share this state.
// Only the FUSE dispatcher touches it. No payload or lease is retained here.
class CachedPages {
 public:
  bool Open(uint64_t handle, const ReaderProof& current) {
    // A cold OPEN reply asks Linux to invalidate the inode. The task may
    // still be processing that reply when a second OPEN arrives. Do not
    // reuse its pages until the kernel actually uses that new handle.
    if (!pending_ && current.end && current == revision_) return true;
    revision_ = current;
    pending_ = handle;
    return false;
  }
  void Read(uint64_t handle) {
    if (handle == pending_) pending_ = 0;
  }

 private:
  ReaderProof revision_{};  // Last validated metadata head and per-inode change position.
  uint64_t pending_ = 0;    // Most recent cold OPEN awaiting a kernel READ, zero when confirmed.
};
}  // namespace neofs::mount
