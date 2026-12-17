#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <stdexcept>

#include "client/coordinator_client.h"
#include "coordinator/coordinator.h"
#include "metaserver/metaserver.h"
#include "protocol/control_socket.h"
#include "protocol/coordinator_rpc.h"
#include "protocol/topology/wire.h"
#include "ut/common/loopback_socket.h"
#include "ut/common/metaserver_fixture.h"
#include "ut/common/plugin_topology_store.h"

#ifdef KYTE_HAS_PHOTON
#include "kytestore/cpp/sdk.h"
#endif

namespace kytestore::tests::peer_connection {
void RunAsync(uint16_t);
void RunCombined(uint16_t, std::atomic<unsigned>&, std::atomic<unsigned>&);
void Run(uint16_t, std::function<void()>, std::atomic<bool>&, std::atomic<unsigned>&);
}  // namespace kytestore::tests::peer_connection
namespace kytestore::tests::plugin_topology {
void Run(uint16_t);
}
namespace kytestore::tests::directory_host {
using namespace kyte::coordinator;
using kyte::protocol::ControlSocket;
using kyte::v2::local::IoDeadline;
using namespace std::chrono_literals;
static const std::string node(32, 'c'), first_disk(32, 'a'), next_disk(32, 'b');

class Store final : public CoordinatorStore {
 public:
  std::atomic<uint64_t> plugin_clock_offset{0};  // Microseconds added to expire membership deterministically.
  std::atomic<bool> fail_list{false};            // Make only membership discovery unavailable, leaving renewals live.
  std::atomic<unsigned> collisions{0};           // Number of upcoming joins rejected for a still-registered endpoint.
  std::atomic<unsigned> heartbeats{0};           // Renewals with a cached topology revision in the counting test.
  std::atomic<unsigned> lists{0};                // Full directory reads, including Coordinator cache fills.
  TopologyFixture plugin_topology;               // Transactional directory for SDKs reaching this Coordinator over TCP.
  Result PluginTopology(const topology::Request& r, topology::Reply& reply) override {
    if (r.group == "heartbeat-count") {
      if (r.op == topology::Op::Renew && r.known_revision) ++heartbeats;
      if (r.op == topology::Op::List) ++lists;
    }
    if (fail_list && r.op == topology::Op::List) return {Code::kUnavailable, "simulated list outage"};
    if (r.op == topology::Op::Join) {
      auto left = collisions.load();
      while (left)
        if (collisions.compare_exchange_weak(left, left - 1)) return {Code::kAlreadyExists, "endpoint still leased"};
    }
    return plugin_topology.Apply(r, reply, SystemUtil::UnixMicros() + plugin_clock_offset.load());
  }
  explicit Store(uint64_t cluster_id) : CoordinatorStore(cluster_id) {}
  Result Schema(SchemaAction action) override {
    assert(action == SchemaAction::Check);
    return schema_ready ? Result{} : Result{Code::kUnavailable, "schema is not ready"};
  }
  Result PublishService(std::string_view role, const ControlServiceReport& r) override {
    assert(role == "rs" || role == "ms");
    std::lock_guard lock(mutex_);
    auto& reports = role == "rs" ? coordinators_ : metas_;
    reports.push_back(r);
    changed_.notify_all();
    if (role == "rs" && reports.size() == 1) return {Code::kUnavailable, "catalog temporarily unavailable"};
    if (role == "rs" && reports.size() == 2) throw std::runtime_error("connection closed during publication");
    return {};
  }
  ControlServiceReport WaitReport(bool coordinator, size_t count) {
    std::unique_lock lock(mutex_);
    const auto& reports = coordinator ? coordinators_ : metas_;
    assert(changed_.wait_for(lock, 8s, [&] { return reports.size() >= count; }));
    return reports[count - 1];
  }
  size_t CoordinatorReports() {
    std::lock_guard lock(mutex_);
    return coordinators_.size();
  }
  Result Inventory(const InventoryPage& q, std::vector<InventoryEntry>& rows) const override {
    ++queries;
    if (q.role == "ms") return {Code::kUnavailable, "role changed during inventory"};
    assert(q.role == "cs" && q.limit == 2);
    if (q.after.empty())
      rows = {{node, first_disk, {"127.0.0.1", 9999}, "", 1, 12, "active", true},
              {node, next_disk, {}, "", 0, 15, "offline", false}};
    return {};
  }
  Result ListMeta(const ChunkServerEndpoint& after, uint64_t limit,
                  std::vector<ChunkServerEndpoint>& out) const override {
    std::lock_guard lock(mutex_);
    out.clear();
    if (limit && after.ip.empty() && !metas_.empty()) out.push_back(metas_.back().endpoint);
    return {};
  }
  Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t) const override { return {}; }
  CoordinatorHeartbeatReply ManageDisk(const DiskPolicyRequest&) override { std::abort(); }
  CoordinatorHeartbeatReply Report(const ChunkServerReport& r, uint64_t session) override {
    assert(r.node_id == node && r.disk_ids.front() == first_disk && r.endpoint.port == 9999);
    if (session && session != 17) return {{Code::kConflict, "superseded session"}};
    return {{}, 17, 0, LeasePolicy::LeaseMicros(r.interval_seconds)};
  }
  Result Resolve(std::string_view, std::string_view, ChunkServerEndpoint&, uint64_t, uint64_t*) const override {
    std::abort();
  }
  std::atomic<bool> schema_ready{false};
  mutable std::atomic<unsigned> queries{0};

 private:
  mutable std::mutex mutex_;
  std::condition_variable changed_;
  std::vector<ControlServiceReport> coordinators_, metas_;
};

static void Inventory(uint16_t port, const InventoryPage& q, uint64_t cluster_id, Code code,
                      std::vector<std::string> expected = {}) {
  CoordinatorWire::Frame frame;
  CoordinatorWire::Request req{};
  req.op = CoordinatorWire::Request::Inventory;
  req.inventory = q;
  req.cluster_id = cluster_id;
  assert(CoordinatorWire::Encode(req, frame).ok());
  auto fd = LoopbackSocket(port);
  IoDeadline deadline(3000000);
  assert(ControlSocket::Transfer(fd.value, frame, true, deadline));
  assert(ControlSocket::Transfer(fd.value, frame, false, deadline));
  auto header = "KRS9\tINVENTORY_REPLY\t" + std::to_string(static_cast<unsigned>(code)) + "\t42\t" +
                std::to_string(expected.size()) + "\t" + client::CodeName(code);
  assert(std::string_view(frame.data()) == header);
  for (const auto& record : expected) {
    assert(ControlSocket::Transfer(fd.value, frame, false, deadline));
    assert(std::string_view(frame.data()) == record);
  }
  char extra;
  assert(::recv(fd.value, &extra, 1, 0) == 0);
}

static void PlacementWire() {
  topology::Request request{topology::Op::Join,
                            UINT64_MAX,
                            UINT16_MAX,
                            std::string(128, 'a'),
                            UINT16_MAX,
                            std::string(32, 'c'),
                            {0, UINT32_MAX, UINT16_MAX, UINT16_MAX - 1, 0, 1},
                            topology::kMaxLeaseMs};
  topology::Wire::Frame frame{};
  topology::Request decoded;
  request.member.capabilities = UINT8_MAX;
  topology::Wire::Encode(request, frame);
  assert(topology::Wire::Decode(frame, decoded) && decoded.Validate().ok());
  assert(decoded.member.capabilities == UINT8_MAX);
  assert(decoded.member.shard_id == UINT16_MAX - 1);
  // A one-based shard number uses every value of uint16_t, including 65535.
  request.member.shard_id = UINT16_MAX;
  topology::Wire::Encode(request, frame);
  assert(!topology::Wire::Decode(frame, decoded));
  request.member.shard_id = 0;
  topology::Wire::Encode(request, frame);
  assert(topology::Wire::Decode(frame, decoded) && !decoded.member.shard_id);
  size_t bytes = 0;
  auto member = request.member;
  member.sdk_id = 11;
  topology::Wire::EncodeMember(member, frame);
  assert(topology::Wire::DecodeMember(frame, decoded.member, bytes) && !decoded.member.shard_id && !bytes);
  member.read_only = 1;
  topology::Wire::EncodeMember(member, frame, 12);
  assert(topology::Wire::DecodeMember(frame, decoded.member, bytes) && decoded.member.read_only && bytes == 12 &&
         decoded.member.capabilities == UINT8_MAX);
  member.read_only = 2;
  topology::Wire::EncodeMember(member, frame);
  assert(!topology::Wire::DecodeMember(frame, decoded.member, bytes));
  member.read_only = 0;
  topology::Wire::EncodeMember(member, frame, topology::MaskBytes(UINT16_MAX) + 1);
  assert(!topology::Wire::DecodeMember(frame, decoded.member, bytes));
}

static void HeartbeatProtocol(CoordinatorClient& client, Store& store) {
  using topology::Op;
  topology::Request reader{Op::Join, 42, 91, "combined", 1, std::string(32, 'b'), {0, 1, 8100, 0, 1, 0}, 30000};
  topology::Reply reply;
  assert(client.PluginTopology(reader, reply, 2000000).ok());
  auto writer = reader;
  writer.incarnation.assign(32, 'd');
  ++writer.member.port;
  writer.member.read_only = 0;
  reader.op = Op::Renew;
  reader.member.sdk_id = reply.member.sdk_id;
  reader.sequence = reader.known_revision = 1;
  assert(client.PluginTopology(reader, reply, 2000000).ok());
  assert(reply.revision == 1 && reply.members.empty() && reply.member.sdk_id == 1);
  assert(client.PluginTopology(writer, reply, 2000000).ok());
  writer.member.sdk_id = reply.member.sdk_id;
  // Discovery may fail after the renewal commits. Neither the old deadline
  // nor an empty topology can be published as a fresh view in this case.
  store.fail_list = true;
  ++reader.sequence;
  assert(client.PluginTopology(reader, reply, 2000000).ok());
  assert(reply.remaining_ms && !reply.revision && reply.members.empty());
  store.fail_list = false;
  const auto remaining = reply.remaining_ms;
  store.plugin_clock_offset += 1000000;
  // Replaying a lost acknowledgement can supply the changed routes but
  // must not grant another lease interval.
  assert(client.PluginTopology(reader, reply, 2000000).ok());
  assert(reply.remaining_ms + 1000 <= remaining && reply.revision == 2 && reply.members.size() == 2);
  assert(reply.members.back().sdk_id == writer.member.sdk_id);
  ++reader.sequence;
  reader.known_revision = reply.revision;
  assert(client.PluginTopology(reader, reply, 2000000).ok() && reply.members.empty() && reply.revision == 2);
  writer.op = Op::Leave;
  assert(client.PluginTopology(writer, reply, 2000000).ok());
  ++reader.sequence;
  assert(client.PluginTopology(reader, reply, 2000000).ok() && reply.members.size() == 1 && reply.revision == 3);
  reader.op = Op::Leave;
  assert(client.PluginTopology(reader, reply, 2000000).code == Code::kInvalidArgument);
  reader.known_revision = 0;
  assert(client.PluginTopology(reader, reply, 2000000).ok());
}
static void TopologyBeforeReady(uint16_t port) {
  PlacementWire();
  topology::Request request{};
  request.op = topology::Op::List;
  request.cluster = 42;
  request.ns = request.shards = 1;
  request.group = "before-ready";
  auto call = [&](const topology::Wire::Frame& input) {
    auto fd = LoopbackSocket(port);
    IoDeadline deadline(1000000);
    auto frame = input;
    assert(ControlSocket::Transfer(fd.value, frame, true, deadline));
    assert(ControlSocket::Transfer(fd.value, frame, false, deadline));
    Result status;
    topology::Reply reply;
    size_t count = 0;
    assert(topology::Wire::Decode(frame, request.cluster, status, reply, count) && !count);
    return status;
  };
  topology::Wire::Frame frame{};
  topology::Wire::Encode(request, frame);
  auto status = call(frame);
  assert(status.code == Code::kUnavailable && status.control_hint.scope == kyte::control::FailureScope::Endpoint);
  ++request.cluster;
  topology::Wire::Encode(request, frame);
  assert(call(frame).code == Code::kClusterMismatch);
  request.cluster = 42;
  frame.fill(0);
  std::string_view("KPT5\tbad").copy(frame.data(), frame.size());
  assert(call(frame).code == Code::kProtocolError);
}
class Registry {
 public:
  Registry() {
    assert(http_
               .Start("127.0.0.1", 0, 1,
                      [this](int fd, unsigned) {
                        IoDeadline deadline(3000000);
                        std::string headers;
                        while (!headers.ends_with("\r\n\r\n")) {
                          char c;
                          assert(headers.size() < 8192 && ControlSocket::Transfer(fd, {&c, 1}, false, deadline));
                          headers += c;
                        }
                        const auto length = headers.find("Content-Length: ");
                        assert(length != headers.npos);
                        std::string body(std::stoul(headers.substr(length + sizeof("Content-Length: ") - 1)), '\0');
                        assert(ControlSocket::Transfer(fd, body, false, deadline));
                        std::lock_guard lock(mutex_);
                        if (headers.starts_with("PUT /v1/agent/service/register ")) {
                          assert(body.find("\"cluster_id\":\"42\"") != body.npos);
                          ++registrations_;
                        } else {
                          assert(
                              headers.starts_with("PUT /v1/agent/service/deregister/kyte-coordinator-42-127.0.0.1-") &&
                              body.empty());
                          ++deregistrations_;
                        }
                        const bool failed = registrations_ == 1 && !deregistrations_;
                        std::string reply = failed ? "HTTP/1.1 503 Service Unavailable\r\n" : "HTTP/1.1 200 OK\r\n";
                        reply += "Content-Length: 0\r\nConnection: close\r\n\r\n";
                        assert(ControlSocket::Transfer(fd, reply, true, deadline));
                        changed_.notify_all();
                      })
               .ok());
  }
  std::string Url() const { return "http://127.0.0.1:" + std::to_string(http_.port()); }
  void Wait(bool stopped) {
    std::unique_lock lock(mutex_);
    assert(changed_.wait_for(lock, 8s, [&] { return stopped ? deregistrations_ == 1 : registrations_ >= 2; }));
  }

 private:
  unsigned registrations_ = 0, deregistrations_ = 0;
  std::mutex mutex_;
  std::condition_variable changed_;
  kyte::protocol::ControlListener http_;
};

#ifdef KYTE_HAS_PHOTON
static void CatalogContract(uint16_t coordinator_port) {
  const auto address = "127.0.0.1:" + std::to_string(coordinator_port);
  Sdk sdk;
  assert(sdk.Initialize({address}).ok());
  BlobId id{}, other{}, found{};
  const std::string name = "catalog/first", alias = "catalog/link", renamed = "catalog/moved";
  assert(sdk.CreateBlob({4096, ReplicaType::Replica, name, {}, 1}, id).ok());
  assert(id.high == 42 && kytestore_blob_namespace_id(id) == 1);
  kytestore_lease_state_t lease{}, observed{};
  assert(sdk.AcquireLease(1, "catalog/head", 92, 30000, lease).ok());
  assert(sdk.RenewLease(1, "catalog/head", 30000, lease).ok());
  assert(sdk.PublishLeaseHead(1, "catalog/head", lease, id).ok());
  const kytestore_lease_renewal_t live{{"catalog/head", 12}, lease.owner, lease.fence};
  const kytestore_lease_renewal_t stale{{"other", 5}, 88, 9};
  std::vector<kytestore_lease_renewal_result_t> renewed;
  assert(sdk.BatchRenewLeases(0, {stale, live}, 30000, 2000, renewed).ok() && renewed.size() == 2);
  assert(renewed.front().code == KYTESTORE_CONFLICT && !renewed.back().code &&
         renewed.back().state.head.low == id.low && renewed.back().state.expires_us >= lease.expires_us);
  assert(sdk.BatchRenewLeases(1, {}, 1234, 99, renewed).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.BatchRenewLeases(1, {live}, 1234, 0, renewed).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.BatchRenewLeases(1, {{}}, 1234, 99, renewed).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.BatchRenewLeases(1, {live, live}, 1234, 500, renewed).code == KYTESTORE_INVALID_ARGUMENT);
  assert(renewed.size() == 2 && renewed.back().state.head.low == id.low);
  assert(kytestore_blob_batch_renew_leases(nullptr, 1, &live, 1, 1, 1, renewed.data()).code == KYTESTORE_CLOSED);
  std::vector<BlobId> heads{id};
  assert(sdk.BindLeaseHeads(1, "catalog/head", lease, "records", {}, heads).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.BindLeaseHeads(1, "catalog/head", lease, "", {0}, heads).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.BindLeaseHeads(1, "catalog/head", lease, "records", {3, 3}, heads).code == KYTESTORE_INVALID_ARGUMENT);
  assert(heads.size() == 1 && heads.front().low == id.low);
  assert(sdk.BindLeaseHeads(0, "catalog/head", lease, "records", {0, UINT64_MAX}, heads).ok());
  assert(heads.size() == 2 && !heads.front().low && !heads.back().low);
  assert(sdk.PublishBoundHead(1, "catalog/head", lease, "records", 0, {}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.PublishBoundHead(1, "catalog/head", lease, "records", UINT64_MAX, id).ok());
  assert(sdk.ReleaseLease(1, "catalog/head", lease).ok());
  assert(sdk.PublishBoundHead(1, "catalog/head", lease, "records", 0, id).code == KYTESTORE_CONFLICT);
  assert(sdk.InspectLeaseHeads(0, "records", {0, 1, UINT64_MAX}, heads).ok());
  assert(heads.size() == 3 && !heads[0].high && !heads[0].low && !heads[1].high && !heads[1].low &&
         heads[2].high == id.high && heads[2].low == id.low);
  assert(sdk.InspectLeaseHeads(1, "records", {}, heads).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.InspectLeaseHeads(1, "records", {1, 1}, heads).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.InspectLeaseHeads(81, "records", {UINT64_MAX}, heads).code == KYTESTORE_NAMESPACE_NOT_FOUND);
  assert(heads.size() == 3 && heads.back().high == id.high && heads.back().low == id.low);
  kytestore_lease_state_t successor{};
  assert(sdk.AcquireLease(1, "next", 93, 30000, successor).ok());
  assert(sdk.BindLeaseHeads(1, "next", successor, "records", {0, UINT64_MAX}, heads).ok());
  assert(heads.size() == 2 && !heads.front().low && heads.back().low == id.low);
  assert(sdk.ReleaseLease(1, "next", successor).ok());
  assert(sdk.InspectLease(1, "catalog/head", observed).ok() && !observed.owner && observed.head.low == id.low);
  assert(sdk.PublishLeaseHead(1, "catalog/head", lease, id).code == KYTESTORE_CONFLICT);
  assert(sdk.LookupBlobId(name, found, 81).code == KYTESTORE_NAMESPACE_NOT_FOUND);
  NamespaceUsage estimate{11, 12};
  assert(sdk.GetNamespaceUsage(81, estimate).code == KYTESTORE_NAMESPACE_NOT_FOUND);
  assert(estimate.logical_bytes == 11 && estimate.physical_bytes == 12);
  assert(sdk.GetNamespaceUsage(0, estimate).ok() && !estimate.logical_bytes && !estimate.physical_bytes);
  assert(sdk.CreateNamespace(81, "retail", "order history").ok());
  assert(sdk.InspectLeaseHeads(81, "records", {UINT64_MAX}, heads).ok());
  assert(heads.size() == 1 && !heads[0].high && !heads[0].low);
  assert(sdk.CreateNamespace(81, "name-collision").code == KYTESTORE_ALREADY_EXISTS);
  assert(sdk.RenameNamespace(81, "sales").ok());
  assert(sdk.SoftDeleteNamespace(81).ok());
  assert(sdk.GetNamespaceUsage(81, estimate).ok() && !estimate.logical_bytes && !estimate.physical_bytes);
  NamespacePage registry;
  assert(sdk.ListNamespaces(0, 1, registry).ok() && registry.entries.size() == 1 && registry.has_more);
  assert(sdk.ListNamespaces(1, 1, registry).ok() && registry.entries.size() == 1 && !registry.has_more);
  const auto& ns = registry.entries[0];
  assert(ns.id == 81 && ns.name == "sales" && ns.description == "order history" && ns.soft_deleted);
  assert(sdk.CreateBlob({4096, ReplicaType::Replica, name, {}, 1, 0, 81}, other).ok());
  assert(kytestore_blob_namespace_id(other) == 81 && sdk.LookupBlobId(name, found, 81).ok() && found.low == other.low);
  BlobListPage scoped;
  assert(sdk.ListBlobs("", "", 1, scoped, 81).ok() && scoped.entries.size() == 1 &&
         scoped.entries[0].id.low == other.low);
  assert(sdk.DeleteBlob(other).ok());
  assert(sdk.CreateBlob({4096, ReplicaType::Replica, name, {}, 1}, other).code == KYTESTORE_ALREADY_EXISTS);
  assert(sdk.LookupBlobId(name, found).ok() && found.high == id.high && found.low == id.low);
  assert(sdk.HardLinkBlob(id, alias).ok());
  BlobNamePage names;
  assert(sdk.ListBlobNames(id, {}, 1, names).ok() && names.names == std::vector<std::string>{name} && names.has_more);
  // The cursor borrows the previous result page.
  assert(sdk.ListBlobNames(id, names.names.back(), 1, names).ok() && names.names == std::vector<std::string>{alias} &&
         !names.has_more);
  BlobListPage blobs;
  assert(sdk.ListBlobs("catalog/", {}, 1, blobs).ok() && blobs.entries.size() == 1 && blobs.has_more);
  assert(sdk.ListBlobs("catalog/", blobs.entries.back().name, 1, blobs).ok() && !blobs.has_more &&
         blobs.entries.front().name == alias);
  BlobStat stat;
  assert(sdk.StatBlob(id, stat).ok() && stat.capacity_bytes == 4096);
  BlobHandle reader;
  assert(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader).ok());
  char data = '#';
  size_t count = 99;
  auto eof = reader.PRead(0, &data, 1, count);
  assert(!count && data == '#' && (eof.ok() || eof.code == KYTESTORE_READ_PAST_END));
  assert(reader.Close().ok());
  assert(sdk.RenameBlob(id, alias, renamed, RenameMode::NoReplace).ok());
  assert(sdk.LookupBlobId(alias, found).code == KYTESTORE_NOT_FOUND);
  assert(sdk.CreateBlob({1024, ReplicaType::Replica, alias, {}, 1}, other).ok());
  assert(sdk.RenameBlob(id, renamed, alias, RenameMode::NoReplace).code == KYTESTORE_ALREADY_EXISTS);
  assert(sdk.RenameBlob(id, renamed, alias, RenameMode::ReplaceExisting).ok());
  assert(sdk.LookupBlobId(alias, found).ok() && found.low == id.low);
  assert(sdk.UnlinkBlob(id, alias).ok());
  assert(sdk.LookupBlobId(name, found).ok());
  assert(sdk.DeleteBlob(id).ok() && sdk.LookupBlobId(name, found).code == KYTESTORE_NOT_FOUND);
  assert(sdk.ListBlobs("catalog/", {}, 2, blobs).ok() && blobs.entries.empty());
}
#endif
int Entry(int, char**) {
  Registry registry;
  kyte::v2::CoordinatorOptions opts;
  opts.metastore.cluster_file = "mock.cluster";
  opts.cluster_id = 42;
  opts.port = 0;
  opts.dashboard.port = 0;
  opts.discovery.url = registry.Url();
  opts.discovery.refresh_seconds = 1;
  kyte::v2::Coordinator coordinator;
  opts.listen_address = "0.0.0.0";
  assert(!coordinator.Initialize(opts).ok());
  opts.listen_address = "127.0.0.1";
  auto invalid = opts;
  invalid.workers = 0;
  assert(!coordinator.Initialize(invalid).ok());
  invalid = opts;
  invalid.disk_admin_token_file = "/dev/null/token";
  assert(!coordinator.Initialize(invalid).ok());
  assert(coordinator.Initialize(opts).ok());
  assert(!coordinator.Start(std::make_unique<Store>(71)).ok());
  auto owned = std::make_unique<Store>(opts.cluster_id);
  auto& store = *owned;
  assert(coordinator.Start(std::move(owned)).ok());
  Inventory(coordinator.port(), {"cs", "", 0, 2}, 0, Code::kUnavailable);
  assert(!store.queries);
  TopologyBeforeReady(coordinator.port());
  store.schema_ready = true;
  const auto first = store.WaitReport(true, 1);
  assert(first.heartbeat_sn == 1 && first.endpoint.port == coordinator.port() && first.dashboard.empty());
  auto route = "127.0.0.1:8080/" + std::string(32, 'a');
  coordinator.SetDashboardRoute(route);
  const auto second = store.WaitReport(true, 2);
  assert(second.instance_id == first.instance_id && second.heartbeat_sn == 2 && second.dashboard == route);
  coordinator.SetDashboardRoute("");
  const auto third = store.WaitReport(true, 3);
  assert(third.instance_id == first.instance_id && third.heartbeat_sn == 3 && third.dashboard.empty());
  registry.Wait(false);
  assert(store.CoordinatorReports() == 3);  // A Consul retry cannot extend the independently scheduled directory lease.
  // A disk can register without a disk administration token. Policy changes must still be rejected.
  CoordinatorClient client({{"127.0.0.1", coordinator.port()}});
  ChunkServerReport report{node, {"127.0.0.1", 9999}, {first_disk}, 5, std::string(32, 'd')};
  const auto lease = client.Report(report, 0);
  assert(lease.status.ok() && lease.session == 17 && lease.remaining_lease_us == LeasePolicy::LeaseMicros(5));
  assert(client.cluster_id() == opts.cluster_id);
  ++report.heartbeat_sn;
  assert(client.Report(report, lease.session - 1).status.code == Code::kConflict);
  assert(client.Report(report, lease.session).status.ok());
  DiskPolicyRequest offline{first_disk, {}, node, DiskAccess::Offline, 0, std::string(32, 'e')};
  assert(client.ManageDisk(offline).status.code == Code::kInvalidArgument);
  Inventory(coordinator.port(), {"cs", "", 0, 2}, 71, Code::kClusterMismatch);
  assert(!store.queries);
  Inventory(coordinator.port(), {"cs", "", 0, 2}, 42, Code::kOk,
            {"KRS9\tTARGET\t" + node + "\t" + first_disk + "\t127.0.0.1\t9999\t\t1\t12\tactive\t1",
             "KRS9\tTARGET\t" + node + "\t" + next_disk + "\t\t0\t\t0\t15\toffline\t0"});
  Inventory(coordinator.port(), {"cs", std::string(32, 'a'), 0, 2}, 0, Code::kOk);
  Inventory(coordinator.port(), {"ms", "", 0, 1}, 42, Code::kUnavailable);
  assert(store.queries == 3);

  kyte::dashboard::Sample sample;
  std::string phase, metrics;
  coordinator.Observe(sample, phase, metrics);
  assert(phase == "serving" &&
         metrics.find("kytestore_coordinator_rpc_decisions_total{operation=\"inventory\"} 5") != metrics.npos);
  assert(metrics.find("kytestore_coordinator_rpc_errors_total{operation=\"inventory\"} 3") != metrics.npos);

  // The real MS publishes only after binding its catalog to the Coordinator cluster. Changing its dashboard wakes the
  // lease.
  meta_fixture::Faults faults;
  meta_fixture::MemoryStore catalog(faults);
  meta_fixture::ChunkClient chunks(faults);
  kyte::v2::MetaServer meta;
  kyte::v2::MetaServerNetworkOptions net;
  net.coordinator_endpoints = {{"127.0.0.1", coordinator.port()}};
  net.port = 0;
  net.workers = 1;
  assert(meta.Initialize(opts.metastore, net, chunks, meta_fixture::Fixture::Options(), &catalog).ok());
  meta.SetDashboardRoute(route);
  assert(meta.Start().ok());
  const auto initial = store.WaitReport(false, 1);
  assert(initial.heartbeat_sn == 1 && initial.endpoint.port == meta.port() && initial.dashboard == route && meta.Api());
  meta.SetDashboardRoute("");
  const auto next = store.WaitReport(false, 2);
  assert(next.heartbeat_sn == 2 && next.instance_id == initial.instance_id && next.dashboard.empty());
  HeartbeatProtocol(client, store);
  peer_connection::RunCombined(coordinator.port(), store.heartbeats, store.lists);
  plugin_topology::Run(coordinator.port());
  peer_connection::RunAsync(coordinator.port());
  peer_connection::Run(
      coordinator.port(), [&] { store.plugin_clock_offset += 180000000; }, store.fail_list, store.collisions);
#ifdef KYTE_HAS_PHOTON
  CatalogContract(coordinator.port());
#endif
  meta.Observe(sample, phase, metrics);
  assert(!metrics.empty());
  meta.Close();
  coordinator.Close();
  registry.Wait(true);
  return 0;
}
}  // namespace kytestore::tests::directory_host
