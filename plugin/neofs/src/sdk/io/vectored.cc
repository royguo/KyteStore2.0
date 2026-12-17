#include <algorithm>
#include <cstring>

#include "neofs/sdk.h"
#include "protocol.h"

namespace neofs::sdk::internal {
// Check every descriptor before touching a caller buffer, issuing a mutation
// or consuming a sequential position. Empty regions may have a null base.
static Status VectorSize(std::span<const iovec> buffers, uint32_t& total) {
  if (buffers.size() > 1024) return Error(KYTESTORE_INVALID_ARGUMENT);
  total = 0;
  for (const auto& v : buffers) {
    if (!v.iov_base && v.iov_len) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (v.iov_len > kMaxRangeBytes - total) return Error(KYTESTORE_REQUEST_TOO_LARGE);
    total += v.iov_len;
  }
  return {};
}

static Status Scatter(std::span<const iovec> buffers, uint32_t& bytes_read, auto read) {
  uint32_t total;
  auto s = VectorSize(buffers, total);
  if (!s.ok()) return s;
  std::string data;
  s = read(total, data);
  if (!s.ok()) return s;
  size_t offset = 0;
  for (const auto& v : buffers) {
    if (offset == data.size()) break;
    size_t n = std::min(data.size() - offset, v.iov_len);
    if (n) std::memcpy(v.iov_base, data.data() + offset, n);
    offset += n;
  }
  bytes_read = offset;
  return {};
}

static Status Gather(std::span<const iovec> buffers, auto write) {
  uint32_t total;
  auto s = VectorSize(buffers, total);
  if (!s.ok()) return s;
  // Keep all slices in a single owner operation, including append mode.
  if (!total) return write(std::string_view{});
  std::string data;
  for (const auto& v : buffers) {
    if (!v.iov_len) continue;
    std::string_view bytes(static_cast<const char*>(v.iov_base), v.iov_len);
    if (v.iov_len == total) return write(bytes);
    if (data.empty()) data.reserve(total);
    data.append(bytes);
  }
  return write(std::string_view(data));
}
}  // namespace neofs::sdk::internal

namespace neofs::sdk {
Status Client::ReadV(const FileHandle& h, std::span<const iovec> buffers, uint32_t& bytes_read) const {
  return internal::Scatter(buffers, bytes_read, [&](uint32_t n, std::string& data) { return Read(h, n, data); });
}
Status Client::PReadV(const FileHandle& h, uint64_t offset, std::span<const iovec> buffers,
                      uint32_t& bytes_read) const {
  return internal::Scatter(buffers, bytes_read,
                           [&](uint32_t n, std::string& data) { return PRead(h, offset, n, data); });
}
Status Client::WriteV(const FileHandle& h, std::span<const iovec> buffers) const {
  return internal::Gather(buffers, [&](std::string_view data) { return Write(h, data); });
}
Status Client::PWriteV(const FileHandle& h, uint64_t offset, std::span<const iovec> buffers) const {
  return internal::Gather(buffers, [&](std::string_view data) { return PWrite(h, offset, data); });
}
}  // namespace neofs::sdk
