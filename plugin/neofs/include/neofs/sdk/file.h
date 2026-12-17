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
// A writer lease protects one inode across all names. Readers never conflict.
enum class WriterMode { kShared, kExclusive };
enum class SeekWhence { kSet, kCurrent, kEnd, kData, kHole };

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
