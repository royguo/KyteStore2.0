#pragma once
#include <cstdint>
#include <string_view>

namespace kytestore::kitecache {
// Operation numbers are stable in the KCV2 peer protocol.
enum class Operation : uint8_t { Put = 1, Get = 2, Delete = 3, Exist = 4, Touch = 5 };

// Views borrow the caller's arguments or the peer receive buffer through synchronous execution.
struct Request {
  Operation op;              // Operation submitted to the bucket owner.
  std::string_view key;      // Binary user key, including the empty key.
  std::string_view value{};  // Binary Put value, empty for all other operations.
  uint64_t ttl_ms = 0;       // Relative to admission at the owner. Zero disables expiration.
  bool ReadOnly() const { return op == Operation::Get || op == Operation::Exist; }
};
}  // namespace kytestore::kitecache
