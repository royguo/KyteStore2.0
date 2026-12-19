#pragma once

#include <memory>
#include <span>
#include <vector>

#include "neofs/sdk/file.h"

namespace neofs::sdk {
class Client;

// One sequential cursor and one lease. Keep the opening client alive. Serialize
// Close and destruction with all calls. Positioned reads may run concurrently.
class FileStream {
 public:
  FileStream();
  FileStream(FileStream&&) noexcept;
  FileStream(const FileStream&) = delete;
  FileStream& operator=(const FileStream&) = delete;
  ~FileStream();

  bool IsOpen() const { return state_ != nullptr; }
  Status Open(Client& client, std::string_view path, uint32_t rpc_bytes = kMaxRangeBytes,
              uint32_t initial_read_bytes = kMaxFileBytes);
  Status Create(Client& client, std::string_view path, bool overwrite = true, bool create_parents = true);
  Status Append(Client& client, std::string_view path);
  Status GetPos(uint64_t& offset) const;
  Status Close();

  // Sequential reads use the shared read-ahead budget. Offset reads never
  // touch the cursor, the buffered window or the sequential access history.
  Status Read(uint32_t length, std::string& data);
  Status Read(uint64_t offset, uint32_t length, std::string& data) const;
  Status ReadFully(uint64_t offset, size_t length, std::string& data) const;
  Status ReadVectored(std::span<const ReadRange> ranges, std::vector<std::string>& data) const;
  Status GetVisibleLength(uint64_t& bytes) const;
  Status Available(uint64_t& bytes) const;
  Status Skip(int64_t count, uint64_t& skipped);
  Status Seek(int64_t offset);

  // Buffered success means accepted by this stream. Flush, Sync or Close
  // before publication. Unsubmitted bytes are lost if the process exits.
  Status WriteBuffered(std::string_view data);
  // Drain any buffered prefix, then confirm this call's bytes independently.
  Status Write(std::string_view data, size_t& confirmed);
  Status Flush() const;
  Status Sync() const;

 private:
  struct State;
  std::unique_ptr<State> state_;  // Owns the private descriptor and its budget reservation.
};
}  // namespace neofs::sdk
