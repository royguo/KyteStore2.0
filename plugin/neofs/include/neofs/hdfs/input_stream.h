#pragma once

#include <span>
#include <vector>

#include "neofs/hdfs/stream.h"

namespace neofs::sdk::hdfs {
using sdk::ReadRange;
// Callers must coordinate with writers when a stable file version is needed.
// A concurrent write or truncate can cause a failed read or stale or mixed bytes.
class InputStream final : public Stream {
 public:
  InputStream() = default;
  bool HasCapability(std::string_view name) const;
  // Large requests span bounded RPCs. EOF returns a successful
  // short read. Only the sequential overload advances the native cursor.
  Status Read(uint32_t length, std::string& data);
  Status Read(uint64_t offset, uint32_t length, std::string& data) const;
  // Positioned exact read. On READ_PAST_END both data and cursor are unchanged.
  Status ReadFully(uint64_t offset, size_t length, std::string& data) const;
  // Non-overlapping exact reads, in caller order. A short range fails the
  // operation without publishing a prefix or changing the sequential cursor.
  Status ReadVectored(std::span<const ReadRange> ranges, std::vector<std::string>& data) const;
  // Length of the open inode, independent of cursor position and subsequent renames.
  Status GetVisibleLength(uint64_t& bytes) const;
  Status Available(uint64_t& bytes) const;        // Logical bytes remaining at the observed EOF.
  Status Skip(int64_t count, uint64_t& skipped);  // Nonpositive requests skip zero bytes.
  Status Seek(int64_t offset);                    // Reject offsets beyond the observed EOF.
 private:
  friend class FileSystem;
  uint32_t buffer_bytes_ = kMaxRangeBytes;  // Bound each sequential or positioned read RPC.
};
}  // namespace neofs::sdk::hdfs
