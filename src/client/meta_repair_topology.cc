#include "meta_repair_topology.h"

#include "metaserver/blob_validation.h"
#include "photon_control_stream.h"
#include "protocol/meta_io.h"
#include "protocol/read_sources.h"

namespace kyte::v2::local {
Result MetaRepairTopologyClient::Translate(uint64_t id, const meta::RepairView& view, RepairTopology& out) const {
  const auto& chunk = view.chunk;
  const auto& p = chunk.plan;
  const bool ec = meta::BlobValidation::IsEc(p.replica_type);
  const auto unit = std::find_if(p.replicas.begin(), p.replicas.end(),
                                 [&](const auto& r) { return r.target == target_ && r.unit_chunk_id == id; });
  if (!meta::BlobValidation::ValidatePlan(p).ok() || unit == p.replicas.end() ||
      (view.install_missing == bool(unit->unique_id)) || !chunk.seal_revision ||
      view.revisions.group_id != p.key.chunk_id || view.revisions.seal != chunk.seal_revision ||
      !view.revisions.placement || view.revisions.trim != chunk.trim.revision ||
      (p.replica_type == meta::ReplicaType::EcUaw) != chunk.uaw.has_value() ||
      (chunk.uaw && chunk.uaw->units.size() != p.replicas.size()))
    return {Code::kConflict, "invalid sealed MS repair decision"};
  if (ec && !chunk.trim.ranges.empty())
    return {Code::kUnavailable, "logical EC discard ranges require per-unit repair extents"};
  auto unit_end = [&](size_t slot) {
    return chunk.uaw ? chunk.uaw->units[slot].valid_end : meta::BlobValidation::FormalEnd(p, chunk.seal_length);
  };
  RepairTopology plan;
  plan.ec = p.ec;
  plan.target_uid = unit->unique_id;
  plan.options = {unit->role == meta::UnitRole::Redo ? p.redo_capacity_bytes : p.unit_capacity_bytes, false,
                  p.replica_type, ec ? unit->slot : uint16_t(KYTESTORE_NO_EC_SHARD)};
  plan.length = unit_end(unit->slot);
  plan.seal_time = chunk.seal_time;
  plan.revision = chunk.seal_revision;
  plan.placement_revision = view.revisions.placement;
  plan.trim_revision = view.revisions.trim;
  plan.source_revision = view.revisions.sources;
  plan.discarded = chunk.trim.ranges;
  plan.group_id = p.key.chunk_id;
  plan.cluster_id = view.revisions.cluster_id;
  if (chunk.uaw) {
    plan.formal_prefix = chunk.uaw->parity_prefix / p.ec.data_units;
    if (chunk.uaw->protected_length > chunk.uaw->parity_prefix) plan.tail = meta::ReadTail::From(0, p, *chunk.uaw);
  }
  uint64_t seen = 0;
  for (const auto& source : view.sources) {
    const auto& r = source.replica;
    if (r.slot >= p.replicas.size()) return {Code::kProtocolError, "invalid repair source slot"};
    const auto bit = protocol::ReadSources::Bit(r.slot);
    if ((seen & bit) || !(chunk.eligible_slots & bit))
      return {Code::kConflict, "duplicate or ineligible repair source"};
    seen |= bit;
    const auto& bound = p.replicas[r.slot];
    if (bound.target != r.target || r.slot == unit->slot || bound.unique_id != r.unique_id || !r.unique_id ||
        !r.endpoint.HasPort() || r.unit_chunk_id != bound.unit_chunk_id || r.unit_chunk_id != source.chunk_id)
      return {Code::kConflict, "source differs from the MS placement"};
    plan.sources.push_back({r.endpoint.ip, r.endpoint.port, ec ? r.slot : uint16_t(KYTESTORE_NO_EC_SHARD),
                            r.unit_chunk_id, r.target, r.unique_id, unit_end(r.slot), r.endpoint.rdma_port});
  }
  if (plan.sources.size() > 1) {
    const auto start =
        protocol::ReadSources::Select(protocol::ReadSources::Mask(plan.sources.size()), protocol::ReadSources::Start());
    std::rotate(plan.sources.begin(), plan.sources.begin() + start, plan.sources.end());
  }
  out = std::move(plan);
  return {};
}

Result MetaRepairTopologyClient::Resolve(uint64_t id, RepairTopology& out, IoDeadline limit) {
  return Request(id, &out, nullptr, limit);
}
Result MetaRepairTopologyClient::CheckInstallation(uint64_t id, const RepairTopology& expected, IoDeadline limit) {
  return Request(id, nullptr, &expected, limit);
}
Result MetaRepairTopologyClient::AuthorizeInstall(uint64_t id, const RepairTopology& expected, uint64_t uid,
                                                  IoDeadline limit) {
  return Request(id, nullptr, &expected, limit, uid);
}
Result MetaRepairTopologyClient::Request(uint64_t id, RepairTopology* out, const RepairTopology* expected,
                                         IoDeadline limit, uint64_t staged_uid) {
  using Wire = protocol::MetaIoWire;
  auto budget = peers_.Budget(std::min(limit.Remaining(), coordinator::LeasePolicy::kRpcTimeoutUs));
  coordinator::ServiceDirectory directory;
  auto status = coordinators_.Discover(directory, budget);
  if (!status.ok()) return status;
  if (expected && expected->cluster_id != directory.cluster_id)
    return {Code::kClusterMismatch, "repair decision belongs to a different MS cluster"};
  peers_.ReplaceEndpoints(directory.metaservers);
  meta::RowWriter body;
  body(id, target_);
  if (expected)
    body(staged_uid ? staged_uid : expected->target_uid,
         meta::ReplicaRevisions{expected->cluster_id, expected->group_id, expected->revision,
                                expected->placement_revision, expected->trim_revision, expected->source_revision});
  return peers_.Call(
      budget, expected ? control::Replay::IdempotentMutation : control::Replay::ReadOnly,
      [&](const kytestore::ChunkServerEndpoint& peer, const IoDeadline& deadline) -> control::AttemptResult {
        protocol::PhotonControlStream conn(deadline);
        Wire::Header request{staged_uid ? Wire::Op::AuthorizeInstall
                             : expected ? Wire::Op::WatchInstallation
                                        : Wire::Op::RepairTopology,
                             directory.cluster_id,
                             deadline.Remaining(),
                             {0, id}};
        protocol::ControlFrame::Frame frame;
        Wire::Encode(request, body.data, frame);
        if (!conn.Connect(peer))
          return control::AttemptResult::Transport({Code::kUnavailable, "MS repair connection failed"}, false);
        if (!conn.Send(frame) || !conn.Send(body.data) || !conn.Receive(frame))
          return control::AttemptResult::Transport({Code::kUnavailable, "MS repair exchange failed"},
                                                   expected != nullptr);
        Wire::Header reply;
        if (!Wire::Decode(frame, reply) || reply.op != request.op || reply.id != request.id ||
            reply.cluster_id != request.cluster_id)
          return control::AttemptResult::Transport({Code::kProtocolError, "invalid MS repair reply"}, false);
        std::string data(reply.size, 0);
        if (!conn.Receive(data) || Crc32c(data) != reply.crc)
          return control::AttemptResult::Transport({Code::kProtocolError, "incomplete MS repair reply"}, false);
        try {
          meta::RowReader read(data);
          meta::Status s;
          uint32_t hint;
          read(s, hint);
          Result r{static_cast<Code>(s.code), std::move(s.message)};
          r.cause = static_cast<Code>(s.cause_code);
          if (!control::ReplyHint::Decode(hint, r.control_hint)) meta::RecordFormat::Invalid();
          if (!r.ok()) return {std::move(r)};
          if (expected) {
            if (!read.bytes.empty()) meta::RecordFormat::Invalid();
            return {};
          }
          meta::RepairView view;
          read(view);
          if (view.revisions.cluster_id != request.cluster_id || !read.bytes.empty()) meta::RecordFormat::Invalid();
          return {Translate(id, view, *out)};
        } catch (const meta::StoreFailure&) {
          return control::AttemptResult::Transport({Code::kProtocolError, "invalid MS repair record"}, false);
        }
      });
}
}  // namespace kyte::v2::local
