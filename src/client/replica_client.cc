#include "chunkserver_route.h"
#include "client/internal_chunk_client.h"
#include "client/repair_client.h"
#include "service/chunkserver_membership.h"

namespace kyte::v2::local {
class TcpReplicaReader final : public ReplicaReader {
 public:
  kytestore::client::ChunkServerClient client{RpcRequestSource::Internal};
  uint64_t id = 0;
  Result Read(uint64_t offset, std::span<const iovec> output, IoDeadline deadline) override {
    const auto timeout = std::min(deadline.Remaining(), kytestore::client::ClientOptions::kDefaultTimeoutUs);
    if (!timeout) return IoDeadline::Rejected();
    auto result = client.SetTimeout(timeout);
    return result.ok() ? client.ReadIntoV(id, offset, output) : result;
  }
};
Result TcpReplicaClient::Open(const ReplicaLocation& source, std::unique_ptr<ReplicaReader>& reader,
                              IoDeadline deadline) {
  reader.reset();
  auto session = std::make_unique<TcpReplicaReader>();
  const auto timeout = std::min(deadline.Remaining(), kytestore::client::ClientOptions::kDefaultTimeoutUs);
  if (!timeout) return IoDeadline::Rejected();
  if (!source.target.Valid()) return {Code::kInvalidArgument, "repair source requires a target node and disk"};
  kytestore::client::ClientOptions options;
  options.host = source.host;
  options.port = source.port;
  options.rdma_port = source.rdma_port;
  options.target = source.target;
  if (coordinator_) {
    options.resolve_target = ChunkServerMembership::ResolveTarget;
    options.resolve_context = coordinator_;
  }
  kytestore::client::ChunkServerRoute route(options);
  uint64_t bound = 0;
  auto result = route.Connect(session->client, bound, IoDeadline(timeout));
  if (!result.ok()) return result;
  const auto remaining = std::min(deadline.Remaining(), kytestore::client::ClientOptions::kDefaultTimeoutUs);
  if (!remaining) return IoDeadline::Rejected();
  result = session->client.SetTimeout(remaining);
  if (!result.ok()) return result;
  session->id = source.chunk_id;
  result = session->client.OpenReplica(source.chunk_id, session->descriptor);
  if (result.ok()) reader = std::move(session);
  return result;
}
}  // namespace kyte::v2::local
