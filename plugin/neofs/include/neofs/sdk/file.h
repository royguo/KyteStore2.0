#pragma once

#include <memory>

#include "neofs/sdk/types.h"

namespace neofs::sdk {
// A lease survives NM process restarts. The opening SDK renews live handles by default.
// Treat the token as opaque and close the handle as soon as it is no longer needed.
inline constexpr uint64_t kFileLeaseMs = 60000;
class FileHandle {
 public:
  Inode inode = 0;     // Stable identity returned by OpenFile. Treat as read-only.
  uint64_t token = 0;  // Opaque lease identity. Copies share the same open and position.

 private:
  friend class Client;
  struct State;
  std::shared_ptr<State> state_;  // Per-open SDK state, independent of the wire token.
};

enum class FileAccess { kReadWrite, kReadOnly, kWriteOnly };
// Allocation is logical. NeoFS never promises reserved physical space.
enum class RangeMode : uint32_t {
  kExtend = 1,    // Grow through the end of the range without overwriting existing data.
  kKeepSize,      // Check the writable handle and leave EOF unchanged.
  kPunchHole,     // Release covered blocks and keep EOF.
  kZeroRange,     // Replace the range with zeros and grow as needed.
  kZeroKeepSize,  // Zero only the intersection with the current file.
};
// A writer lease protects one inode across all names. Readers never conflict.
enum class WriterMode { kShared, kExclusive };

// Copy an observation for retries, including retries on a different client
// connected to the same filesystem. This ID cannot be used for file IO.
class WriterLeaseId {
 public:
  bool operator==(const WriterLeaseId&) const = default;

 private:
  friend class Client;
  uint64_t cluster_ = 0;     // Superblock identity, high half.
  uint64_t filesystem_ = 0;  // Superblock identity, low half.
  Inode inode_ = 0;          // A reused path must not redirect an old recovery.
  uint64_t grant_ = 0;       // Zero if no exclusive writer was observed.
};
struct WriterLeaseInfo {
  bool active = false;        // At least one live writable open, ignoring readers.
  bool exclusive = false;     // Only an exclusive writer can be revoked.
  uint64_t remaining_ms = 0;  // Longest observed lifetime. Concurrent renewal can extend it.
  WriterLeaseId lease_id;     // Conditional recovery target, also bound for closed files.
};

enum class SeekWhence { kSet, kCurrent, kEnd, kData, kHole, kWithinFile };

// Status flags of one open file description. Creation and truncation
// are one-shot operations and never appear in these flags.
struct FileFlags {
  FileAccess access = FileAccess::kReadWrite;    // Immutable mode chosen at open.
  bool append = false;                           // Shared by descriptors created through Dup.
  WriterMode writer_mode = WriterMode::kShared;  // Immutable lease mode. Read-only opens always report kShared.
};

struct OpenOptions {
  FileAccess access = FileAccess::kReadWrite;  // SDK access mode for this open, independent of other opens.
  bool create = false;                         // Create an empty regular file when missing.
  bool exclusive = false;                      // Require create and reject an existing name.
  bool truncate = false;                       // Set the size to zero in the same edit as a writable open.
  bool append = false;  // Sequential Write uses the owner's current EOF. PWrite stays positioned.
  WriterMode writer_mode = WriterMode::kShared;  // kExclusive requires write access and excludes all other writers.
  CreationAttributes attributes{};  // Optional initial metadata for exclusive create. Applied in the same edit.
};

struct ReadRange {
  uint64_t offset = 0;  // Absolute byte offset, independent of the sequential cursor.
  uint32_t length = 0;  // Exact nonzero byte count, including any holes.
};

struct WriteRange {
  uint64_t offset = 0;    // Absolute byte offset in the open file.
  std::string_view data;  // Nonempty borrowed bytes. Keep the buffer stable through MultiPWrite.
};
}  // namespace neofs::sdk
