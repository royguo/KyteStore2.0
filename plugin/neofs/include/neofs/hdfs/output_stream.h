#pragma once

#include "neofs/hdfs/stream.h"

namespace neofs::sdk::hdfs {
class OutputStream final : public Stream {
 public:
  OutputStream() = default;
  // One native sequential write, up to kMaxRangeBytes. A lost response
  // can mean OUTCOME_UNKNOWN. Do not replay a write without reconciliation.
  Status Write(std::string_view data);
  // Native writes already publish both data and metadata. Both barriers
  // verify the lease and order after completed writes on this descriptor.
  Status HFlush() const;
  Status HSync() const;
};
}  // namespace neofs::sdk::hdfs
