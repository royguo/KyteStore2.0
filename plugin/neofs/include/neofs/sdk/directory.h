#pragma once

#include <optional>
#include <variant>
#include <vector>

#include "neofs/sdk/attributes.h"
#include "neofs/sdk/types.h"

namespace neofs::sdk {
enum class RenameMode { kNoReplace, kReplace };

enum class DirectoryLayout { kLocal, kStriped };

struct DirectoryOptions {
  // Explicit layout across all shards, including on a single-shard filesystem.
  static constexpr uint32_t kAllShards = UINT32_MAX;
  // Resolve once at mkdir from the distinct NMs in the local CO snapshot.
  static constexpr uint32_t kAutomatic = UINT32_MAX - 1;
  // Fixed for this inode. Use 1 for a local directory or an explicit width up to the formatted shard count.
  uint32_t stripe_count = kAutomatic;
  CreationAttributes attributes{};  // Optional initial permissions and IDs for a newly created directory.
  bool Valid(uint16_t shards) const {
    return stripe_count == kAutomatic || stripe_count == kAllShards || (stripe_count && stripe_count <= shards);
  }
};
// An ordering hint for bulk ingest. Use ShardFor to determine placement for any directory.
uint64_t DirectoryHash(std::string_view name);

struct Listing {
  std::vector<Entry> entries;  // Direct children only, in stripe and hash order.
  std::string next;            // Opaque binary continuation for this directory. Empty at end.
};

// An immutable directory identity for repeated calls, including from other SDKs on this filesystem.
// Follows renames. Does not pin a deleted directory, hold a lease or require a close operation.
class DirectoryHandle {
  friend class StatusIterator;

 public:
  bool operator==(const DirectoryHandle&) const = default;
  DirectoryHandle() = default;  // Invalid until OpenDir succeeds.

 private:
  friend class Client;
  uint64_t cluster_ = 0;     // Cluster half of the superblock identity.
  uint64_t filesystem_ = 0;  // Filesystem half. Reformatting invalidates old handles.
  Inode directory_ = 0;      // Resolved directory, independent of its current path.
};

// Accept either a path (borrowed for this call only) or an OpenDir result.
using DirectoryRef = std::variant<std::string_view, DirectoryHandle>;

// A bookmark from TellDir, valid only on its original open stream.
// It retains a single listing cursor, independent of page size.
class DirectoryPosition {
 private:
  friend class Client;
  uint64_t stream_ = 0;  // Identity of the open stream. Zero is invalid.
  std::string next_;     // Empty at the beginning and at EOF.
  bool end_ = false;     // Distinguishes EOF from a rewind.
};

// A caller-owned, paginated walk. Serialize use of one stream. Separate
// streams can walk the same directory concurrently without server state.
class DirectoryStream {
 public:
  DirectoryStream() = default;
  DirectoryStream(const DirectoryStream&) = delete;
  DirectoryStream& operator=(const DirectoryStream&) = delete;

 private:
  friend class Client;
  uint64_t identity_ = 0;      // Changed by every successful OpenDir and cleared on close.
  DirectoryHandle directory_;  // Stable identity resolved by OpenDir.
  uint32_t limit_ = 0;         // Maximum entries per fetch. Zero denotes a closed stream.
  // Populated only for directory streams that request attributes.
  std::vector<std::optional<InodeAttributes>> headers_;
  Listing page_;       // Current page and opaque cursor to the next page.
  size_t offset_ = 0;  // Next unread entry in the current page.
  bool end_ = false;   // Last page fetched. Buffered entries may remain.
};

class Client;
// Pull one file or directory entry at a time. The opening Client must outlive this cursor.
// Each level retains at most one page. A failed fetch can be retried with Next.
class StatusIterator {
 public:
  Status Next(std::string& absolute, std::optional<FileInfo>& entry);

 private:
  friend class Client;
  struct Frame {
    DirectoryHandle dir;  // Stable directory identity from Stat or the parent page.
    size_t prefix;        // Parent path length, restored after descent.
    Listing page;         // Empty before the first fetch.
    size_t slot = 0;      // Next child in the page.
  };
  void Push(Inode id);
  const Client* client_ = nullptr;  // Borrowed until iteration stops.
  uint64_t cluster_ = 0;            // Cluster of the opening client.
  uint64_t filesystem_ = 0;         // Validates handles across format changes.
  uint32_t limit_ = 0;              // Maximum rows per page.
  bool recursive_ = false;          // Descend into children.
  bool files_only_ = false;         // Skip directories when listing files.
  std::string path_;                // Current absolute path.
  std::optional<FileInfo> single_;  // A file argument yields one row.
  std::vector<Frame> stack_;        // Depth first traversal, no server-side cursor.
};
}  // namespace neofs::sdk
