#pragma once
#include "client/coordinator_client.h"

namespace kytestore::blob {
// Select per call. One directory can serve application threads and runtime
// tasks concurrently, including during initial discovery and shutdown.
class BlobControl {
 public:
  static client::Result Exchange(const ChunkServerEndpoint&, const kyte::protocol::ControlFrame::Frame&,
                                 const kyte::v2::local::IoDeadline&, bool&, const kyte::protocol::ControlReceiver&);
  static client::Result Coordinator(const ChunkServerEndpoint&, kyte::coordinator::CoordinatorCall&);
};
}  // namespace kytestore::blob
