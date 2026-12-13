#pragma once
#include <optional>

#include "protocol/topology/types.h"

namespace kyte::coordinator::topology {
struct Record {
  Member member{};          // Public endpoint and shard.
  std::string incarnation;  // Private identity authorizing renewal or departure.
  uint32_t ttl_ms = 0;      // Granted lifetime.
  uint64_t expires_us = 0;  // Deadline on the authoritative metastore clock.
  uint64_t sequence = 0;    // Last accepted renewal, for idempotent transport retries.
  std::string mask{};       // Stable optional multi-shard registration, same lifetime as the ticket.
};
// All operations see one serializable scope transaction. Provider failures abort the entire operation.
class Rows {
 public:
  virtual ~Rows() = default;
  virtual std::optional<std::string> Get(std::string_view key) = 0;
  virtual void Put(std::string_view key, std::string_view value) = 0;
  virtual void Erase(std::string_view key) = 0;
  using Records = std::vector<std::pair<std::string, std::string>>;
  // Relative keys in [lower, upper), ordered by their bytes with at most limit records.
  virtual Records Scan(std::string_view lower, std::string_view upper, size_t limit) = 0;
};
class Directory {
 public:
  static Result Apply(Rows&, uint64_t now_us, const Request&, Reply&);
  static std::string Prefix(const Request&);
};
}  // namespace kyte::coordinator::topology
