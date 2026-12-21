#pragma once
#include <memory>
#include <string>

#include "kytestore/c/blob.h"
#include "sdk/runtime/blob_io_plan.h"

namespace kytestore::config {
class Registry;
}
namespace kytestore::blob {
kytestore_blob_status_t StartClient(kytestore_blob_sdk_options_t, kytestore_blob_io_options_t,
                                    kytestore_blob_cache_options_t, kytestore_transport_protocol_t,
                                    kytestore_rdma_params_t, kytestore_blob_client_t**, config::Registry&,
                                    BlobIoPlan::Disk disk);
struct BlobRuntime;
}  // namespace kytestore::blob
struct kytestore_blob_client {
  std::string config_json;                                // Immutable startup settings, owned by this SDK instance.
  std::shared_ptr<kytestore::blob::BlobRuntime> runtime;  // Lifetime of this client's service connections.
};
