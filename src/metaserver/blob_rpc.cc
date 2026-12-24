#include "blob_rpc.h"

#include <tuple>

#include "common/fault_injection.h"
#include "common/system_util.h"
#include "metaserver/foreground_rpc_metrics.h"
#include "protocol/native_control.h"
#include "protocol/openmetrics_counters.h"

namespace kyte::meta {
using Wire = protocol::MetaIoWire;

protocol::MetaCatalogWire::Reply BlobRpc::Catalog(const protocol::MetaCatalogWire::Request& req, BlobCatalog* service,
                                                  uint64_t cluster_id, const v2::local::IoDeadline& deadline,
                                                  ForegroundRpcMetrics& metrics) {
  using CatalogOp = protocol::MetaCatalogWire::Op;
  protocol::MetaCatalogWire::Reply reply{cluster_id};
  const uint64_t started = kytestore::SystemUtil::MonotonicMicros();
  if (!service) {
    reply.status = {coordinator::Code::kUnavailable, "MetaServer is waiting for discovery or storage"};
    reply.status.control_hint.scope = control::FailureScope::Endpoint;
  } else if (cluster_id != req.cluster_id)
    reply.status = {coordinator::Code::kClusterMismatch, "wrong metadata cluster"};
  else {
    Call call{cluster_id, std::min(deadline.Remaining(), req.timeout_us), 0, &reply.status.control_hint};
    const Mutation mutation{call, {req.operation_high, req.operation_low}};
    Status status;
    switch (req.op) {
      case CatalogOp::Create:
        status = service->CreateBlob(mutation, req.blob, reply.id);
        break;
      case CatalogOp::ResolveCreate:
        status = service->ResolveCreate(mutation, req.blob, reply.id);
        break;
      case CatalogOp::Lookup:
        status = service->LookupBlobId(call, req.blob.blob_name, reply.id, req.blob.namespace_id);
        break;
    }
    reply.status.code = static_cast<coordinator::Code>(status.code);
    reply.status.cause = static_cast<coordinator::Code>(status.cause_code);
  }
  metrics.Record(req.op, static_cast<kytestore_status_t>(reply.status.code),
                 static_cast<kytestore_status_t>(reply.status.cause),
                 kytestore::SystemUtil::MonotonicMicros() - started);
  return reply;
}

Status BlobRpc::ReadWorkMetrics(uint64_t cluster_id, const coordinator::ChunkServerEndpoint& endpoint,
                                std::string& text) {
  text.clear();
  v2::local::IoDeadline deadline(coordinator::LeasePolicy::kRpcTimeoutUs);
  Wire::Header request{Wire::Op::MaintenanceMetrics, cluster_id, deadline.Remaining()};
  protocol::ControlFrame::Frame frame;
  Wire::Encode(request, {}, frame);
  bool sent = false;
  auto r = protocol::NativeControl::Send(endpoint, frame, deadline, sent, [&](int fd) -> coordinator::Result {
    Wire::Header reply;
    std::string data;
    // Decode enforces the shared maximum body size before Receive allocates the metrics snapshot.
    if (!protocol::ControlSocket::Transfer(fd, frame, false, deadline) || !Wire::Decode(frame, reply) ||
        reply.op != request.op || reply.cluster_id != cluster_id || reply.id != request.id ||
        !Wire::Receive(fd, reply, data, deadline))
      return {coordinator::Code::kUnavailable, "incomplete MS metrics response"};
    try {
      RowReader in(data);
      Status status;
      uint32_t hint;
      in(status, hint);
      if (!status.ok()) return {static_cast<coordinator::Code>(status.code), std::move(status.message)};
      in(text);
      if (!in.bytes.empty()) RecordFormat::Invalid();
      return {};
    } catch (const StoreFailure&) {
      text.clear();
      return {coordinator::Code::kProtocolError, "invalid MS metrics response"};
    }
  });
  return {static_cast<kytestore_status_t>(r.code), std::move(r.message)};
}

// Only fully decoded requests may enter a metadata transaction.
template <class Output, class... Input, class Fn>
Status InvokeBlobMethod(RowReader& r, RowWriter& w, Fn&& fn) {
  std::tuple<Input...> args;
  std::apply([&](auto&... fields) { r(fields...); }, args);
  if (!r.bytes.empty()) RecordFormat::Invalid();
  Output out{};
  auto status = std::apply([&](auto&... fields) { return fn(fields..., out); }, args);
  if (status.ok()) w(out);
  return status;
}
void BlobRpc::Serve(int fd, const protocol::ControlFrame::Frame& request, Service* service, uint64_t cluster_id,
                    const v2::local::IoDeadline& header_deadline, ForegroundRpcMetrics& metrics) {
  Wire::Header h;
  if (!Wire::Decode(request, h)) return;
  std::string input;
  if ((h.op == Wire::Op::OpenRead && h.size != 2 * sizeof(uint64_t) && h.size != 2 * sizeof(uint64_t) + 1) ||
      (h.op == Wire::Op::RefreshReadMap && h.size != 5 * sizeof(uint64_t)) ||
      !Wire::Receive(fd, h, input, header_deadline))
    return;
  // Large committed maps can span many blocks. The caller's foreground budget
  // covers this snapshot, while the initial header and request body stay bounded.
  const auto deadline = h.op == Wire::Op::OpenRead || h.op == Wire::Op::RefreshReadMap
                            ? v2::local::IoDeadline(h.timeout_us)
                            : header_deadline.Capped(h.timeout_us);
  const uint64_t started = kytestore::SystemUtil::MonotonicMicros();
  RowReader r(input);
  RowWriter output;
  Status s;
  control::ReplyHint hint;
  Call call{cluster_id, std::min(h.timeout_us, deadline.Remaining()), 0, &hint};
  Mutation m{call, h.id};
  try {
    if (!service) {
      s.code = KYTESTORE_UNAVAILABLE;
      hint.scope = control::FailureScope::Endpoint;
    } else if (cluster_id != h.cluster_id)
      s.code = KYTESTORE_CLUSTER_MISMATCH;
    else
      switch (h.op) {
        case Wire::Op::Session:
          s = InvokeBlobMethod<SessionLease, std::string>(
              r, output, [&](auto& name, auto& out) { return service->CreateSession(m, name, out); });
          break;
        case Wire::Op::Renew:
          s = InvokeBlobMethod<SessionLease, BlobId, uint64_t, uint64_t>(
              r, output,
              [&](auto blob, auto id, auto sn, auto& out) { return service->RenewSession(call, blob, id, sn, out); });
          break;
        case Wire::Op::EndSession:
          s = InvokeBlobMethod<std::monostate, uint64_t>(r, output,
                                                         [&](auto id, auto&) { return service->CloseSession(m, id); });
          break;
        case Wire::Op::RefreshReadMap:
        case Wire::Op::OpenRead: {
          ReadMapStamp cached{};
          bool bypass_cache = false;
          if (h.op == Wire::Op::RefreshReadMap) {
            r(cached);
            if (!cached.map_version || cached.first > cached.eof) RecordFormat::Invalid();
          } else {
            r(cached.blob);
            if (!r.bytes.empty()) {
              r(bypass_cache);
              if (!bypass_cache) RecordFormat::Invalid();
            }
          }
          if (!r.bytes.empty()) RecordFormat::Invalid();
          BlobReadMap map;
          bool unchanged = false;
          s = service->ReadMapIfChanged(call, cached, map, unchanged, bypass_cache);
          if (s.ok() && unchanged) {
            output(true, cached);
          } else if (s.ok()) {
            const auto elapsed = kytestore::SystemUtil::MonotonicMicros() - started;
            Wire::SendReadMap(fd, h, map, deadline);
            metrics.Record(h.op, s.code, s.cause_code, elapsed);
            return;
          }
          break;
        }
        case Wire::Op::MaintenanceMetrics: {
          if (!r.bytes.empty()) RecordFormat::Invalid();
          protocol::OpenMetricsCounters snapshot;
          service->WorkMetrics(snapshot);
          metrics.Metrics(snapshot);
          output(snapshot.Finish());
          break;
        }
        case Wire::Op::Stat:
          s = InvokeBlobMethod<BlobState, BlobId>(r, output,
                                                  [&](auto id, auto& out) { return service->StatBlob(call, id, out); });
          break;
        case Wire::Op::BatchRenewLeases:
          s = InvokeBlobMethod<std::vector<kytestore_lease_renewal_result_t>, uint16_t, uint32_t,
                               std::vector<kytestore_lease_renewal_t>>(
              r, output, [&](auto ns, auto ttl, const auto& requests, auto& results) {
                return service->BatchRenewLeases(m, ns, requests, ttl, results);
              });
          break;
        case Wire::Op::RenewNamedLease:
          s = InvokeBlobMethod<kytestore_lease_state_t, uint16_t, std::string_view, uint64_t, uint64_t, uint32_t>(
              r, output, [&](auto ns, auto name, auto owner, auto fence, auto ttl, auto& state) {
                return service->ChangeLease(m, ns, name, KYTESTORE_LEASE_RENEW, owner, fence, ttl, {}, state);
              });
          break;
        case Wire::Op::ChangeLease:
          s = InvokeBlobMethod<kytestore_lease_state_t, uint16_t, std::string_view, uint32_t, uint64_t, uint64_t,
                               uint32_t, BlobId>(
              r, output,
              [&](auto ns, auto name, auto action, auto owner, auto fence, auto ttl, auto head, auto& state) {
                if (action == KYTESTORE_LEASE_RENEW)
                  return Status{KYTESTORE_INVALID_ARGUMENT, "use a scoped heartbeat to renew a named lease"};
                return service->ChangeLease(m, ns, name, action, owner, fence, ttl, head, state);
              });
          break;
        case Wire::Op::ChangeLeaseHeads:
          s = InvokeBlobMethod<std::vector<BlobId>, uint16_t, std::string_view, uint64_t, uint64_t, std::string_view,
                               std::vector<uint64_t>, BlobId>(
              r, output,
              [&](auto ns, auto name, auto owner, auto fence, auto directory, const auto& ids, auto head,
                  auto& result) {
                return service->ChangeLeaseHeads(m, ns, name, owner, fence, directory, ids, head, result);
              });
          break;
        case Wire::Op::InspectLeaseHeads:
          s = InvokeBlobMethod<std::vector<BlobId>, uint16_t, std::string_view, std::vector<uint64_t>>(
              r, output, [&](auto ns, auto directory, const auto& ids, auto& heads) {
                return service->InspectLeaseHeads(call, ns, directory, ids, heads);
              });
          break;
        case Wire::Op::InspectLease:
          s = InvokeBlobMethod<kytestore_lease_state_t, uint16_t, std::string_view>(
              r, output, [&](auto ns, auto name, auto& state) { return service->InspectLease(call, ns, name, state); });
          break;
        case Wire::Op::CreateNamespace:
          s = InvokeBlobMethod<std::monostate, uint16_t, std::string_view, std::string_view>(
              r, output,
              [&](auto id, auto name, auto desc, auto&) { return service->CreateNamespace(m, id, name, desc); });
          break;
        case Wire::Op::RenameNamespace:
          s = InvokeBlobMethod<std::monostate, uint16_t, std::string_view>(
              r, output, [&](auto id, auto name, auto&) { return service->RenameNamespace(m, id, name); });
          break;
        case Wire::Op::SoftDeleteNamespace:
          s = InvokeBlobMethod<std::monostate, uint16_t>(
              r, output, [&](auto id, auto&) { return service->SoftDeleteNamespace(m, id); });
          break;
        case Wire::Op::NamespaceUsage:
          s = InvokeBlobMethod<NamespaceUsagePage, uint16_t, uint64_t>(r, output, [&](auto ns, auto after, auto& page) {
            return service->ReadNamespaceUsage(call, ns, after, page);
          });
          break;
        case Wire::Op::ListNamespaces:
          s = InvokeBlobMethod<kytestore::NamespacePage, uint16_t, uint32_t>(
              r, output,
              [&](auto after, auto limit, auto& page) { return service->ListNamespaces(call, after, limit, page); });
          break;
        case Wire::Op::ListBlobs: {
          std::string_view prefix, after;
          uint32_t limit;
          r(prefix, after, limit);
          uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID;
          if (!r.bytes.empty()) r(namespace_id);
          s = InvokeBlobMethod<kytestore::BlobListPage>(r, output, [&](auto& page) {
            return service->ListBlobs(call, prefix, after, limit, page, namespace_id);
          });
          break;
        }
        case Wire::Op::ListNames:
          s = InvokeBlobMethod<kytestore::BlobNamePage, BlobId, std::string_view, uint32_t>(
              r, output, [&](auto id, auto after, auto limit, auto& page) {
                return service->ListBlobNames(call, id, after, limit, page);
              });
          break;
        case Wire::Op::HardLink:
          s = InvokeBlobMethod<std::monostate, BlobId, std::string_view>(
              r, output, [&](auto id, auto name, auto&) { return service->HardLinkBlob(m, id, name); });
          break;
        case Wire::Op::Rename:
          s = InvokeBlobMethod<Decision<std::monostate>, BlobId, std::string_view, std::string_view, RenameMode>(
              r, output, [&](auto id, auto from, auto to, auto mode, auto& out) {
                return service->RenameBlob(m, id, from, to, mode, out);
              });
          break;
        case Wire::Op::Unlink:
          s = InvokeBlobMethod<Decision<std::monostate>, BlobId, std::string_view>(
              r, output, [&](auto id, auto name, auto& out) { return service->UnlinkBlob(m, id, name, out); });
          break;
        case Wire::Op::DeleteBlob:
          s = InvokeBlobMethod<Decision<std::monostate>, BlobId>(
              r, output, [&](auto id, auto& out) { return service->DeleteBlob(m, id, out); });
          break;
        case Wire::Op::ConfirmSync:
          s = InvokeBlobMethod<PublishedEnd, WriterPosition, std::optional<ChunkKey>, uint64_t>(
              r, output, [&](const auto& position, const auto& group, auto end, auto& out) {
                return service->ConfirmSync(call, position, group, end, out);
              });
          break;
        case Wire::Op::Sync:
          s = InvokeBlobMethod<Decision<PublishedEnd>, WriterProgress, uint64_t>(
              r, output,
              [&](const auto& progress, auto end, auto& out) { return service->SyncWriter(m, progress, end, out); });
          break;
        case Wire::Op::GetTailCutGuard:
          s = InvokeBlobMethod<TailCutGuard, BlobId>(
              r, output, [&](auto id, auto& out) { return service->GetTailCutGuard(call, id, out); });
          break;
        case Wire::Op::Truncate:
          s = InvokeBlobMethod<ResizeReply<AdoptedEnd>, BlobId, uint64_t, TailCutAuthority>(
              r, output, [&](auto id, auto end, const auto& authority, auto& out) {
                return service->Truncate(m, id, end, authority, out);
              });
          break;
        case Wire::Op::Discard:
          s = InvokeBlobMethod<Decision<AdoptedEnd>, BlobId, uint64_t, std::vector<BlobRange>>(
              r, output, [&](auto id, auto version, const auto& ranges, auto& out) {
                return service->DiscardBlob(m, id, version, ranges, out);
              });
          break;
        case Wire::Op::FTruncate:
          s = InvokeBlobMethod<ResizeReply<RetainedStart>, BlobId, uint64_t>(
              r, output, [&](auto id, auto before, auto& out) { return service->FTruncate(m, id, before, out); });
          break;
        case Wire::Op::AcquireOperationIssuer:
          s = InvokeBlobMethod<uint64_t>(r, output,
                                         [&](auto& issuer) { return service->AcquireOperationIssuer(call, issuer); });
          break;
        case Wire::Op::QueryOperation:
          s = InvokeBlobMethod<OperationState, OperationQuery>(
              r, output, [&](const auto& query, auto& out) { return service->QueryOperation(call, query, out); });
          break;
        case Wire::Op::GetChunks:
          s = InvokeBlobMethod<ReadView, BlobId, ChunkRange>(
              r, output, [&](auto id, auto& range, auto& out) { return service->GetChunks(call, id, range, out); });
          break;
        case Wire::Op::OpenWrite:
          s = InvokeBlobMethod<Decision<WriteView>, BlobId, uint64_t>(
              r, output, [&](auto id, auto session, auto& out) { return service->OpenWrite(m, id, session, out); });
          break;
        case Wire::Op::PrepareChunkGroup:
          s = InvokeBlobMethod<PreparedChunkGroup, PrepareChunkGroupRequest>(
              r, output, [&](auto& req, auto& out) { return service->PrepareChunkGroup(m, req, out); });
          break;
        case Wire::Op::RefillGroups:
          s = InvokeBlobMethod<GroupGrant, WriterProgress, std::optional<ChunkKey>>(
              r, output, [&](auto& pos, auto& last, auto& out) { return service->RefillGroups(m, pos, last, out); });
          break;
        case Wire::Op::CommitChunkGroup:
          s = InvokeBlobMethod<CommittedChunkGroup, CommitChunkGroupRequest>(
              r, output, [&](auto& req, auto& out) { return service->CommitChunkGroup(m, req, out); });
          break;
        case Wire::Op::RepairTopology:
          s = InvokeBlobMethod<RepairView, uint64_t, kytestore::ChunkServerTarget>(
              r, output, [&](auto id, const auto& target, auto& out) {
                return service->GetDiskRepairTopology(call, id, target, out);
              });
          break;
        case Wire::Op::RequestChunkCheck:
          s = InvokeBlobMethod<std::monostate, ChunkCheckHint>(
              r, output, [&](const auto& target, auto&) { return service->RequestChunkCheck(call, target); });
          break;
        case Wire::Op::AuthorizeInstall:
          s = InvokeBlobMethod<std::monostate, uint64_t, kytestore::ChunkServerTarget, uint64_t, ReplicaRevisions>(
              r, output, [&](auto id, const auto& target, auto uid, const auto& revisions, auto&) {
                return service->AuthorizeInstall(call, id, target, uid, revisions);
              });
          break;
        case Wire::Op::WatchInstallation:
          s = InvokeBlobMethod<std::monostate, uint64_t, kytestore::ChunkServerTarget, uint64_t, ReplicaRevisions>(
              r, output, [&](auto id, const auto& target, auto uid, const auto& revisions, auto&) {
                return service->WatchInstallation(call, id, target, uid, revisions);
              });
          break;
        case Wire::Op::Checkin:
          s = InvokeBlobMethod<uint64_t, WriterPosition, TailProgress>(
              r, output, [&](auto& pos, auto& tail, auto& out) { return service->CheckinChunk(call, pos, tail, out); });
          break;
        case Wire::Op::CloseHandle:
          s = InvokeBlobMethod<WriterCloseReply, WriterProgress>(
              r, output, [&](auto& req, auto& out) { return service->CloseHandle(m, req, out); });
          break;
        case Wire::Op::Close:
          s = InvokeBlobMethod<Decision<AdoptedEnd>, WriterProgress>(
              r, output, [&](auto& req, auto& out) { return service->CloseWriter(m, req, out); });
          break;
      }
  } catch (const StoreFailure& e) {
    s = e.status;
  } catch (const std::bad_alloc&) {
    s.code = KYTESTORE_OUT_OF_MEMORY;
  }
  metrics.Record(h.op, s.code, s.cause_code, kytestore::SystemUtil::MonotonicMicros() - started);
#ifdef KYTE_ENABLE_FAULT_INJECTION
  kytestore::client::Code injected;
  if (s.ok() &&
      (h.op == Wire::Op::HardLink || h.op == Wire::Op::Rename || h.op == Wire::Op::Unlink ||
       h.op == Wire::Op::DeleteBlob) &&
      kytestore::fault::Inject("ms.names.drop_reply", injected))
    return;
  if (s.ok() &&
      (h.op == Wire::Op::Sync || h.op == Wire::Op::Truncate || h.op == Wire::Op::FTruncate ||
       h.op == Wire::Op::Discard) &&
      kytestore::fault::Inject("ms.extent.drop_reply", injected))
    return;
#endif
  RowWriter reply;
  reply(s, uint32_t(hint.Encode()));
  if (s.ok()) reply.data.append(output.data);
  protocol::ControlFrame::Frame frame;
  Wire::Encode(h, reply.data, frame);
  if (protocol::ControlSocket::Transfer(fd, frame, true, deadline))
    protocol::ControlSocket::Transfer(fd, reply.data, true, deadline);
}
}  // namespace kyte::meta
