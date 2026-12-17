#pragma once

#include "neofs/hdfs/stream.h"

namespace neofs::sdk::hdfs {
class OutputStream final : public Stream {
 public:
  OutputStream() = default;
  bool HasCapability(std::string_view name) const;
  // Confirmed excludes an uncertain final fragment. A lost response
  // can mean OUTCOME_UNKNOWN. Do not replay a write without reconciliation.
  Status Write(std::string_view data);
  Status Write(std::string_view data, size_t& confirmed);
  // Local ordering only. No dirty client buffer, RPC or remote lease check.
  Status Flush() const;
  // Native writes already publish both data and metadata. Both barriers
  // verify the lease and order after completed writes on this descriptor.
  Status HFlush() const;
  Status HSync() const;
};
}  // namespace neofs::sdk::hdfs
