#pragma once

#include "neofs/hdfs/stream.h"

namespace neofs::sdk::hdfs {
class InputStream final : public Stream {
 public:
  InputStream() = default;
  // Both overloads accept up to kMaxRangeBytes. EOF returns a successful
  // short read. Only the sequential overload advances the native cursor.
  Status Read(uint32_t length, std::string& data);
  Status Read(uint64_t offset, uint32_t length, std::string& data) const;
  // Positioned exact read. On READ_PAST_END both data and cursor are unchanged.
  Status ReadFully(uint64_t offset, size_t length, std::string& data) const;
  Status Seek(int64_t offset);  // Absolute byte offset from the start.
};
}  // namespace neofs::sdk::hdfs
