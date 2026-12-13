#include <sys/socket.h>

#include <cassert>

#include "chunkserver/io_util.h"
#include "client/control_hint.h"
#include "metaserver/blob_rpc.h"
#include "metaserver/foreground_rpc_metrics.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::meta_rpc_receipt {
using namespace meta_fixture;
using Wire = kyte::protocol::MetaIoWire;
using Socket = kyte::protocol::ControlSocket;
using kyte::v2::local::IoDeadline;

struct Reply {
  kyte::meta::Status status;      // Decoded domain result.
  kyte::control::ReplyHint hint;  // Execution evidence returned to the SDK.
  std::string body;               // Remaining result bytes, empty on rejection.
};
static Reply Dispatch(Service* service, ForegroundRpcMetrics& metrics, Wire::Op op, OperationId id, std::string body,
                      uint64_t scope = 7) {
  int pair[2];
  assert(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair) == 0);
  kyte::v2::local::IoUtil::Fd server(pair[0]), caller(pair[1]);
  IoDeadline deadline(1'000'000);
  kyte::protocol::ControlFrame::Frame frame;
  Wire::Encode({op, scope, 1'000'000, id}, body, frame);
  assert(Socket::Transfer(caller.value, body, true, deadline));
  BlobRpc::Serve(server.value, frame, service, 7, deadline, metrics);
  Wire::Header header;
  assert(Socket::Transfer(caller.value, frame, false, deadline) && Wire::Decode(frame, header));
  assert(header.id == id && header.cluster_id == scope && header.op == op);
  std::string response;
  assert(Wire::Receive(caller.value, header, response, deadline));
  Reply reply;
  RowReader read(response);
  uint32_t hint = 0;
  read(reply.status, hint);
  assert(kyte::control::ReplyHint::Decode(hint, reply.hint));
  reply.body = read.bytes;
  if (!reply.status.ok()) assert(reply.body.empty());
  return reply;
}
template <class... Args>
static std::string Body(const Args&... args) {
  RowWriter out;
  out(args...);
  return std::move(out.data);
}
static SessionLease Lease(const Reply& reply) {
  assert(reply.status.ok());
  RowReader in(reply.body);
  SessionLease lease;
  in(lease);
  assert(in.bytes.empty() && lease.cluster_id == 7 && lease.session_id);
  return lease;
}

static void NamespaceListing() {
  Fixture f;
  ForegroundRpcMetrics metrics;
  constexpr uint16_t tenant = UINT16_MAX;
  constexpr uint16_t empty = 42;
  assert(f.a->CreateNamespace(f.Mut(), tenant, "tenant", {}).ok());
  assert(f.a->CreateNamespace(f.Mut(), empty, "empty", {}).ok());
  BlobCreateOptions options{4096, ReplicaType::Replica, "shared", {}, 1};
  BlobId default_id{}, tenant_id{};
  assert(f.a->CreateBlob(f.Mut(), options, default_id).ok());
  options.namespace_id = tenant;
  assert(f.a->CreateBlob(f.Mut(), options, tenant_id).ok());
  assert(f.a->HardLinkBlob(f.Mut(), tenant_id, "tenant-only").ok());
  assert(f.a->SoftDeleteNamespace(f.Mut(), tenant).ok());

  auto list = [&](std::string body) { return Dispatch(f.b.get(), metrics, Wire::Op::ListBlobs, {}, std::move(body)); };
  auto expect = [&](std::string body, const BlobListPage& page) {
    auto reply = list(std::move(body));
    assert(reply.status.ok() && reply.body == Body(page));
  };
  const auto first = Body(std::string_view{}, std::string_view{}, uint32_t{1});
  const auto next = Body(std::string_view{}, std::string_view{"shared"}, uint32_t{1});
  const BlobListPage default_page{{{"shared", default_id}}, false};
  expect(first, default_page);
  expect(first + Body(uint16_t{KYTESTORE_DEFAULT_NAMESPACE_ID}), default_page);
  expect(first + Body(uint16_t{0}), default_page);
  expect(next, {});
  expect(first + Body(tenant), {{{"shared", tenant_id}}, true});
  expect(next + Body(tenant), {{{"tenant-only", tenant_id}}, false});
  expect(first + Body(empty), {});
  assert(list(first + Body(uint16_t{99})).status.code == KYTESTORE_NAMESPACE_NOT_FOUND);
  assert(list(first + "!").status.code == KYTESTORE_CORRUPTION);
  assert(list(first + Body(tenant) + "!").status.code == KYTESTORE_CORRUPTION);
}

// Even a fully parsed prefix must not enter a transaction when trailing bytes make the request ambiguous.
static void RejectedRequests(Fixture& f, BlobId blob) {
  ForegroundRpcMetrics metrics;
  const auto mut = f.Mut();
  const Call call = mut.call;
  auto verify = [&](Wire::Op op, std::string body, Status expected) {
    assert(!expected.ok());
    assert(Dispatch(f.a.get(), metrics, op, mut.operation_id, body + "!").status.code == KYTESTORE_CORRUPTION);
    assert(Dispatch(f.a.get(), metrics, op, mut.operation_id, std::move(body)).status.code == expected.code);
  };
  const BlobId missing{7, UINT64_MAX - 17};
  const WriterPosition pos{{missing, 41, 99}, 7, 52};
  const WriterProgress progress{pos};
  const ChunkServerTarget target{std::string(32, 'f'), std::string(32, 'a')};
  const ReplicaRevisions revisions{7, 17, 1, 1, 1, 1};
  const uint64_t id = 901, uid = 12, end = 193;
  RepairView repair;
  verify(Wire::Op::RepairTopology, Body(id, target), f.a->GetDiskRepairTopology(call, id, target, repair));
  verify(Wire::Op::AuthorizeInstall, Body(id, target, uid, revisions),
         f.a->AuthorizeInstall(call, id, target, uid, revisions));
  verify(Wire::Op::WatchInstallation, Body(id, target, uid, revisions),
         f.a->WatchInstallation(call, id, target, uid, revisions));
  ChunkCheckHint hint{missing, id, 0, target, id, uid};
  verify(Wire::Op::RequestChunkCheck, Body(hint), f.a->RequestChunkCheck(call, hint));
  std::optional<ChunkKey> group;
  PublishedEnd published;
  verify(Wire::Op::ConfirmSync, Body(pos, group, end), f.a->ConfirmSync(call, pos, group, end, published));
  ChunkRange range{13, 8};
  ReadView view;
  verify(Wire::Op::GetChunks, Body(missing, range), f.a->GetChunks(call, missing, range, view));
  TailProgress tail;
  uint64_t size = 0;
  verify(Wire::Op::Checkin, Body(pos, tail), f.a->CheckinChunk(call, pos, tail, size));
  OperationQuery query{};
  OperationState result;
  verify(Wire::Op::QueryOperation, Body(query), f.a->QueryOperation(call, query, result));
  TailCutGuard guard;
  verify(Wire::Op::GetTailCutGuard, Body(missing), f.a->GetTailCutGuard(call, missing, guard));
  // Distinct operation IDs ensure one failed mutation cannot mask an unrelated failure through deduplication.
  auto mutation = [&](Wire::Op op, std::string args, const auto& invoke) {
    const auto m = f.Mut();
    assert(Dispatch(f.a.get(), metrics, op, m.operation_id, args + "!").status.code == KYTESTORE_CORRUPTION);
    const auto expected = invoke(m);
    assert(!expected.ok());
    assert(Dispatch(f.a.get(), metrics, op, m.operation_id, std::move(args)).status.code == expected.code);
  };
  TailCutAuthority authority{guard};
  mutation(Wire::Op::Truncate, Body(missing, end, authority), [&](auto m) {
    ResizeReply<AdoptedEnd> out;
    return f.a->Truncate(m, missing, end, authority, out);
  });
  mutation(Wire::Op::Close, Body(progress), [&](auto m) {
    Decision<AdoptedEnd> out;
    return f.a->CloseWriter(m, progress, out);
  });
  mutation(Wire::Op::CloseHandle, Body(progress), [&](auto m) {
    WriterCloseReply out;
    return f.a->CloseHandle(m, progress, out);
  });
  mutation(Wire::Op::RefillGroups, Body(progress, group), [&](auto m) {
    GroupGrant out;
    return f.a->RefillGroups(m, progress, group, out);
  });
  BlobState state;
  assert(f.a->StatBlob(call, blob, state).ok() && !state.sealed_prefix_end &&
         state.map_version == BlobState::kInitialMapVersion);
  const auto invalid = Dispatch(f.a.get(), metrics, Wire::Op::RefreshReadMap, {}, Body(ReadMapStamp{blob, 2, 1, 5}));
  assert(invalid.status.code == KYTESTORE_CORRUPTION);
  const auto total = metrics.Totals();
  assert(total.requests == 27 && total.failures == total.requests);
}

static void InspectLeaseHeads() {
  Fixture f;
  ForegroundRpcMetrics metrics;
  constexpr auto op = Wire::Op::InspectLeaseHeads;
  const auto request = Body(uint16_t{1}, std::string_view{"slots"}, std::vector<uint64_t>{0, UINT64_MAX});
  assert(Dispatch(f.a.get(), metrics, op, {}, request + "!").status.code == KYTESTORE_CORRUPTION);
  const auto reply = Dispatch(f.b.get(), metrics, op, {}, request);
  assert(reply.status.ok() && reply.body == Body(std::vector<BlobId>(2)));
}

static void NamedLeaseRenewal() {
  Fixture f;
  ForegroundRpcMetrics metrics;
  constexpr uint16_t ns = 1;
  constexpr std::string_view name = "manifest";
  constexpr uint32_t ttl = 30;
  kytestore_lease_state_t grant{};
  assert(f.a->ChangeLease(f.Mut(), ns, name, KYTESTORE_LEASE_ACQUIRE, 11, 0, 10, {}, grant).ok());

  // Neither the catalog mutation opcode nor a malformed heartbeat may bind the grant's issuer.
  const auto wrong = Body(ns, name, uint32_t{KYTESTORE_LEASE_RENEW}, grant.owner, grant.fence, ttl, BlobId{});
  assert(Dispatch(f.a.get(), metrics, Wire::Op::ChangeLease, {2, 1}, wrong).status.code == KYTESTORE_INVALID_ARGUMENT);
  constexpr auto op = Wire::Op::RenewNamedLease;
  const auto body = Body(ns, name, grant.owner, grant.fence, ttl);
  assert(Dispatch(f.b.get(), metrics, op, {2, 1}, body + "!").status.code == KYTESTORE_CORRUPTION);
  grant.expires_us = f.store.now + ttl * 1000;
  for (auto* service : {f.a.get(), f.b.get()}) {
    const auto reply = Dispatch(service, metrics, op, {3, 1}, body);
    assert(reply.status.ok() && reply.hint.execution == kyte::control::Execution::OperationDecided);
    assert(reply.body == Body(grant));
    f.store.now += 1000;
  }
}

static void BatchRenewalWire() {
  Fixture f;
  ForegroundRpcMetrics metrics;
  constexpr auto op = Wire::Op::BatchRenewLeases;
  constexpr uint16_t ns = 1;
  constexpr uint32_t ttl = 200;
  kytestore_lease_state_t grant{};
  assert(f.a->ChangeLease(f.Mut(), ns, "b", KYTESTORE_LEASE_ACQUIRE, 8, 0, 10, {}, grant).ok());
  const std::vector<kytestore_lease_renewal_t> requests{{{"b", 1}, 8, grant.fence}, {{"a", 1}, 9, 1}};
  const auto body = Body(ns, ttl, requests);
  for (const auto& malformed : {body + "!", body.substr(0, body.size() - 1), Body(ns, ttl, UINT32_MAX)})
    assert(Dispatch(f.a.get(), metrics, op, {4, 1}, malformed).status.code == KYTESTORE_CORRUPTION);
  grant.expires_us = f.store.now + ttl * 1000;
  const std::vector<kytestore_lease_renewal_result_t> expected{{KYTESTORE_OK, grant}, {KYTESTORE_CONFLICT, {}}};
  for (auto* service : {f.a.get(), f.b.get()}) {
    const auto reply = Dispatch(service, metrics, op, {4, 1}, body);
    assert(reply.status.ok() && reply.hint.execution == kyte::control::Execution::OperationDecided);
    assert(reply.body == Body(expected));
    f.store.now += 1000;
  }
}

static void SessionReplay(bool last) {
  Fixture f;
  ForegroundRpcMetrics metrics;
  BlobId blob{};
  assert(f.a->CreateBlob(f.Mut(), {1000, ReplicaType::Replica, "lease-owner", {}, 1}, blob).ok());
  const auto id = f.Mut().operation_id;
  const auto start = Body(std::string("writer"));
  const auto open = Wire::Op::Session;
  assert(Dispatch(nullptr, metrics, open, id, start).status.code == KYTESTORE_UNAVAILABLE);
  assert(Dispatch(f.a.get(), metrics, open, id, start, 8).status.code == KYTESTORE_CLUSTER_MISMATCH);
  assert(Dispatch(f.a.get(), metrics, open, id, start + "!").status.code == KYTESTORE_CORRUPTION);
  // The last Session ID commits on A. After restart B can only recover the original receipt.
  if (last) {
    IdRange padding;
    assert(f.store.ReserveIds(f.call, IdKind::Session, UINT64_MAX - 1, padding).ok());
  }
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(Dispatch(f.a.get(), metrics, open, id, start).status.code == KYTESTORE_OUTCOME_UNKNOWN);
  f.Restart();
  f.store.now += 10;
  const auto replay = [&](Service* service) {
    const auto reply = Dispatch(service, metrics, open, id, start);
    assert(reply.hint.execution == kyte::control::Execution::OperationDecided);
    const auto lease = Lease(reply);
    assert(lease.session_id == (last ? UINT64_MAX : 1));
    return lease;
  };
  const auto session = replay(f.b.get());
  assert(session.remaining_lease_us + 10 == f.options.session_lease_us);
  assert(Dispatch(f.a.get(), metrics, open, id, Body(std::string("another-writer"))).status.code == KYTESTORE_CONFLICT);
  const auto renewal = [&](Service* service, uint64_t seq) {
    return Dispatch(service, metrics, Wire::Op::Renew, {}, Body(blob, session.session_id, seq));
  };
  const auto fresh = Lease(renewal(f.a.get(), 5));
  f.store.now += 20;
  assert(renewal(f.b.get(), 4).status.code == KYTESTORE_CONFLICT);
  const auto same = Lease(renewal(f.b.get(), 5));
  assert(same.session_id == fresh.session_id && same.accepted_renew_sn == 5);
  assert(same.remaining_lease_us + 20 == fresh.remaining_lease_us);
  assert(replay(f.a.get()).remaining_lease_us == same.remaining_lease_us);
  const auto closed = f.Mut().operation_id;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  auto close = [&](Service* service) {
    return Dispatch(service, metrics, Wire::Op::EndSession, closed, Body(session.session_id));
  };
  assert(close(f.a.get()).status.code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(close(f.b.get()).status.ok());
  assert(!replay(f.b.get()).remaining_lease_us);
  assert(renewal(f.a.get(), 6).status.code == KYTESTORE_NOT_FOUND);
  const auto totals = metrics.Totals();
  assert(totals.requests == 14 && totals.failures == 8);
  if (!last) RejectedRequests(f, blob);
}

int Entry(int, char**) {
  SessionReplay(false);
  SessionReplay(true);
  BatchRenewalWire();
  NamedLeaseRenewal();
  InspectLeaseHeads();
  NamespaceListing();
  return 0;
}
}  // namespace kytestore::tests::meta_rpc_receipt
