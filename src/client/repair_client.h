#pragma once

namespace kyte::coordinator {
class Membership;
}
#include <sys/uio.h>

#include <memory>

#include "chunkserver/chunk_types.h"
#include "common/io_deadline.h"
#include "metaserver/types.h"

namespace kyte::v2::local {
using kytestore::client::ChunkRepairRequest;
using kytestore::client::ChunkRepairResult;
using kytestore::client::RepairKind;
struct ReplicaLocation {
  std::string host;                        // Address of the source ChunkServer.
  uint16_t port = 0;                       // Source RPC port.
  uint16_t shard = KYTESTORE_NO_EC_SHARD;  // EC row index, or the no-shard sentinel for replicas.
  uint64_t chunk_id = 0;                   // Physical source Chunk ID.
  kytestore::ChunkServerTarget target;     // Expected node and disk identity.
  uint64_t unique_id = 0;                  // Expected source incarnation.
  std::optional<uint64_t> sealed_length;   // Physical bytes certified for this source when supplied.
  uint16_t rdma_port = 0;                  // Alternative RDMA port of this source, zero if unavailable.
  bool SameReplica(const ReplicaLocation& other) const {
    if (chunk_id != other.chunk_id || shard != other.shard || unique_id != other.unique_id) return false;
    if (!target.Empty() || !other.target.Empty()) return target == other.target;
    return host == other.host && port == other.port && rdma_port == other.rdma_port;
  }
};
struct RepairTopology {
  uint64_t length = 0;                            // Authoritative target length in bytes.
  uint64_t seal_time = 0;                         // Seal timestamp expected after repair.
  ChunkStatus final_state = ChunkStatus::Sealed;  // Disposition to install after verification.
  ChunkCreateProfile options;                     // Target creation and layout profile.
  std::vector<ReplicaLocation> sources;           // Eligible replica or EC donors.
  uint64_t revision = 0;                          // Seal authority revision.
  // Complete MS discard decision for this sealed target, in logical data pages.
  std::vector<DiscardedPages> discarded;  // MS-authoritative complete discarded page ranges.
  kytestore::EcLayout ec{};               // Authoritative MS geometry. Local header hints are advisory.
  uint64_t placement_revision = 0;        // Revision of physical slot bindings.
  uint64_t trim_revision = 0;             // Revision of the discard decision.
  uint64_t target_uid = 0;                // Expected current local incarnation.
  uint64_t group_id = 0;                  // Logical group containing the target.
  uint64_t cluster_id = 0;                // Owning MS cluster. Zero for a standalone topology provider.
  std::optional<meta::ReadTail> tail;     // Partial-stripe evidence for UAW.
  uint64_t formal_prefix = UINT64_MAX;    // Bytes per formal unit protected by ordinary parity.
  uint64_t source_revision = 0;           // Revalidate donors before authorizing a new installation.
  static constexpr size_t kMaxDiscardRanges = 1024;
  bool SameTarget(const RepairTopology& next) const {
    return cluster_id == next.cluster_id && revision == next.revision &&
           placement_revision == next.placement_revision && trim_revision == next.trim_revision &&
           target_uid == next.target_uid && group_id == next.group_id && tail == next.tail &&
           formal_prefix == next.formal_prefix && options == next.options && ec.data_units == next.ec.data_units &&
           ec.parity_units == next.ec.parity_units && ec.stripe_size_bytes == next.ec.stripe_size_bytes &&
           final_state == next.final_state && length == next.length && seal_time == next.seal_time &&
           discarded == next.discarded;
  }
  bool ValidDiscardRanges() const noexcept {
    if (discarded.empty()) return true;
    if (!revision || final_state != ChunkStatus::Sealed || !length || discarded.size() > kMaxDiscardRanges)
      return false;
    const auto tail = DiscardedPages::InteriorPages(length);
    uint64_t end = 0;
    for (const auto& range : discarded) {
      if (!range.count || range.first < end || range.first >= tail || range.count > tail - range.first) return false;
      end = range.first + range.count;
    }
    return true;
  }
};
// Donor locations may change during repair. The sealed target must stay identical.
// Each source binds its own physical instance when the target opens a read view.
class RepairTopologyClient {
 public:
  virtual ~RepairTopologyClient() = default;
  // Success includes both topology and the full discard list from one snapshot.
  // An empty list authorizes retaining every page. Unknown authority returns an error.
  virtual Result Resolve(uint64_t id, RepairTopology& topology, IoDeadline deadline) = 0;
  virtual Result AuthorizeInstall(uint64_t id, const RepairTopology& expected, uint64_t, IoDeadline deadline) {
    return CheckInstallation(id, expected, deadline);
  }
  virtual Result CheckInstallation(uint64_t id, const RepairTopology& expected, IoDeadline deadline) {
    RepairTopology current;
    auto s = Resolve(id, current, deadline);
    if (s.ok() && !expected.SameTarget(current)) return {Code::kConflict, "repair authority changed during staging"};
    return s;
  }
};
// An open reader owns one immutable source view until destruction.
class ReplicaReader {
 public:
  virtual ~ReplicaReader() = default;
  kytestore::client::ReplicaDescriptor descriptor;
  virtual Result Read(uint64_t offset, std::span<const iovec> output, IoDeadline deadline) = 0;
};
class ReplicaClient {
 public:
  virtual ~ReplicaClient() = default;
  virtual Result Open(const ReplicaLocation& source, std::unique_ptr<ReplicaReader>& reader, IoDeadline deadline) = 0;
};
class TcpReplicaClient final : public ReplicaClient {
 public:
  explicit TcpReplicaClient(coordinator::Membership* coordinator = nullptr) : coordinator_(coordinator) {}
  Result Open(const ReplicaLocation&, std::unique_ptr<ReplicaReader>&, IoDeadline) override;

 private:
  coordinator::Membership* coordinator_;
};

}  // namespace kyte::v2::local
