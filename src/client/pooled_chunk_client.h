#pragma once

#include "kytestore/chunk_sdk.h"
#include "sdk_runtime.h"

namespace kytestore::client {
// A bound Chunk client whose dispatch coroutine shares the owner's Photon runtime.
class PooledChunkClient : public ChunkSdk {
 public:
  Status OpenBound(const ChunkSdkOptions& options, kytestore_io_pool* pool, kytestore_rdma_qp_info_t* applied = nullptr,
                   const kytestore_io_placement* placement = nullptr) {
    return OpenWith(options, [&](auto... args) {
      return kytestore_client_open_pooled_on(pool, placement, options.rdma_params, applied, args...);
    });
  }
};
}  // namespace kytestore::client
