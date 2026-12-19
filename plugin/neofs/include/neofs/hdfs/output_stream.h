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
  // Accept into the SDK buffer. Check Flush, HFlush, HSync or Close for publication errors.
  Status WriteBuffered(std::string_view data);
  // Drain pending extent descriptors. A publication error reaches the caller.
  Status Flush() const;
  // Both barriers wait for data and metadata publication, then
  // verify the lease and order after completed writes on this descriptor.
  Status HFlush() const;
  Status HSync() const;
};
}  // namespace neofs::sdk::hdfs
