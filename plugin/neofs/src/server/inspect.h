#pragma once

#include "../../../common/metrics_listener.h"
#include "server/shard_manager.h"

namespace neofs::inspection {
// One outstanding operation per NM, including work for disconnected
// clients. Destroy after joining the listener, before unmounting shards.
class Endpoint {
 public:
  Endpoint(kytestore::BlobSdkRuntime& runtime, ShardManager& manager, const FilesystemInfo& info)
      : runtime_(runtime), manager_(manager), info_(info) {}
  kytestore::plugin::ManagementGet Handler(bool enabled);
  ~Endpoint() {
    if (active_.valid()) active_.wait();
  }

 private:
  kytestore::BlobSdkRuntime& runtime_;
  ShardManager& manager_;
  const FilesystemInfo& info_;
  kytestore::plugin::Response active_;
};
}  // namespace neofs::inspection
