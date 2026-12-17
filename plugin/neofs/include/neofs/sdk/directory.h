#pragma once

#include <variant>
#include <vector>

#include "neofs/sdk/types.h"

namespace neofs::sdk {
enum class RenameMode { kNoReplace, kReplace };

enum class DirectoryLayout { kLocal, kStriped };

struct DirectoryOptions {
  // Explicit permanent layout across all shards, including on a single-shard filesystem.
  static constexpr uint32_t kAllShards = UINT32_MAX;
  // Fixed at creation. One local shard by default. Wider directories are permanent.
  uint32_t stripe_count = 1;
  bool Valid(uint16_t shards) const { return stripe_count == kAllShards || (stripe_count && stripe_count <= shards); }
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
  Listing page_;               // Current page and opaque cursor to the next page.
  size_t offset_ = 0;          // Next unread entry in the current page.
  bool end_ = false;           // Last page fetched. Buffered entries may remain.
};
}  // namespace neofs::sdk
