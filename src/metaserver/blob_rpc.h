#pragma once

#include "metaserver/service.h"
#include "protocol/meta_catalog.h"
#include "protocol/meta_io.h"

namespace kyte::meta {
class ForegroundRpcMetrics;
class BlobRpc {
 public:
  static protocol::MetaCatalogWire::Reply Catalog(const protocol::MetaCatalogWire::Request&, BlobCatalog*,
                                                  uint64_t cluster_id, const v2::local::IoDeadline&,
                                                  ForegroundRpcMetrics&);
  static Status ReadWorkMetrics(uint64_t cluster_id, const coordinator::ChunkServerEndpoint&, std::string&);
  static void Serve(int fd, const protocol::ControlFrame::Frame&, Service*, uint64_t cluster_id,
                    const v2::local::IoDeadline&, ForegroundRpcMetrics&);
};
}  // namespace kyte::meta
