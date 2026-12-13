#include "client/coordinator_client.h"
#include "common/text.h"
#include "kytestore/c/client.h"

kytestore_status_t kytestore_client_resolve_disk(void* context, const char* node, const char* disk, uint64_t timeout,
                                                 kytestore_target_endpoint_t* out, kytestore_error_t* error) {
  if (!context || !node || !disk || !out || !timeout) return KYTESTORE_INVALID_ARGUMENT;
  const auto& config = *static_cast<const kytestore_resolver_config_t*>(context);
  if (!config.coordinator_seeds || !config.cluster_id) return KYTESTORE_INVALID_ARGUMENT;
  try {
    using namespace kyte::coordinator;
    kyte::v2::local::IoDeadline deadline(timeout);
    std::vector<ChunkServerEndpoint> seeds;
    auto s = MembershipPolicy::ParseEndpoints(config.coordinator_seeds, seeds);
    if (!s.ok()) return KYTESTORE_INVALID_ARGUMENT;
    CoordinatorClient client(std::move(seeds), PhotonCoordinatorTransport);
    ServiceDirectory view;
    s = client.Discover(view, deadline.Remaining());
    if (s.ok() && view.cluster_id != config.cluster_id) return KYTESTORE_CLUSTER_MISMATCH;
    ChunkServerEndpoint endpoint;
    if (s.ok()) s = client.Resolve(node, disk, endpoint, deadline.Remaining());
    if (!s.ok()) {
      if (error) {
        kytestore::text::CopyCString(error->message, {s.message});
        error->cause_code = static_cast<uint32_t>(s.cause);
      }
      return static_cast<kytestore_status_t>(s.code);
    }
    if (endpoint.ip.size() >= sizeof(out->ip)) return KYTESTORE_PROTOCOL_ERROR;
    kytestore::text::CopyCString(out->ip, {endpoint.ip});
    out->port = endpoint.port;
    out->rdma_port = endpoint.rdma_port;
    return KYTESTORE_OK;
  } catch (const std::bad_alloc&) {
    return KYTESTORE_OUT_OF_MEMORY;
  } catch (...) {
    return KYTESTORE_INTERNAL;
  }
}
