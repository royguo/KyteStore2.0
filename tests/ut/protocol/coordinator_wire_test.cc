#include <cassert>
#include <cstring>

#include "protocol/coordinator_rpc.h"
#include "protocol/meta_catalog.h"
#include "protocol/meta_heartbeat.h"

namespace kytestore::tests::coordinator_wire {
using namespace kyte::coordinator;
static void InventoryReplies() {
  CoordinatorWire::Frame frame;
  uint64_t scope = 0;
  size_t rows = 0;
  CoordinatorWire::EncodeInventoryReply({}, 7, 128, frame);
  assert(CoordinatorWire::DecodeInventoryReply(frame, scope, 128, rows).ok());
  assert(scope == 7 && rows == 128);
  assert(!CoordinatorWire::DecodeInventoryReply(frame, scope, 127, rows).ok());
  frame.back() = 'x';
  assert(!CoordinatorWire::DecodeInventoryReply(frame, scope, 128, rows).ok());
  for (uint64_t id : {0, 8}) {
    CoordinatorWire::EncodeInventoryReply({}, id, 1, frame);
    assert(CoordinatorWire::DecodeInventoryReply(frame, scope, 128, rows).code == Code::kClusterMismatch);
  }
  CoordinatorWire::EncodeInventoryReply({Code::kBusy, "busy"}, 7, 0, frame);
  assert(CoordinatorWire::DecodeInventoryReply(frame, scope, 128, rows).code == Code::kBusy);
  assert(scope == 7 && rows == 128);

  InventoryEntry target{std::string(32, 'a'),
                        std::string(32, 'b'),
                        {"127.0.0.1", 0, 77},
                        "127.0.0.1:9900/" + std::string(32, 'c'),
                        2000,
                        1234,
                        "active",
                        true};
  InventoryEntry decoded;
  CoordinatorWire::Encode(target, frame);
  assert(CoordinatorWire::Decode(frame, "cs", decoded).ok());
  assert(decoded.rpc == target.rpc && decoded.dashboard == target.dashboard && decoded.accepts);
  assert(decoded.remaining_us == 2000 && decoded.seen_us == 1234 && decoded.access == "active");
  assert(!CoordinatorWire::Decode(frame, "ms", decoded).ok());
  target.rpc = {};
  CoordinatorWire::Encode(target, frame);
  assert(CoordinatorWire::Decode(frame, "cs", decoded).ok() && !decoded.rpc.HasPort());
  target.rpc = {"127.0.0.1", 9700};
  target.disk.clear();
  CoordinatorWire::Encode(target, frame);
  assert(!CoordinatorWire::Decode(frame, "cs", decoded).ok());
  assert(CoordinatorWire::Decode(frame, kCoordinatorRole, decoded).ok());
  assert(CoordinatorWire::Decode(frame, "ms", decoded).ok());
  for (auto invalid : {"127.0.0.1:80/no-boot", "invalid"}) {
    target.dashboard = invalid;
    CoordinatorWire::Encode(target, frame);
    assert(!CoordinatorWire::Decode(frame, "ms", decoded).ok());
  }
  target.dashboard.clear();
  target.remaining_us = UINT64_MAX;
  CoordinatorWire::Encode(target, frame);
  assert(!CoordinatorWire::Decode(frame, "ms", decoded).ok());
  assert(decoded.rpc.port == 9700 && decoded.remaining_us == 2000);
}
int Entry(int, char**) {
  InventoryReplies();
  CoordinatorWire::Request request{
      CoordinatorWire::Request::Report,
      {std::string(32, 'a'), {"127.0.0.1", 12}, {std::string(32, 'b')}, 1, std::string(32, 'c')},
      0};
  request.cluster_id = 7;
  request.report.dashboard = "192.0.2.7:9100/" + std::string(32, 'a');
  request.report.accepts_new_groups = false;
  request.report.endpoint.rdma_port = 65535;
  CoordinatorWire::Request decoded{};
  CoordinatorWire::Frame frame;
  assert(CoordinatorWire::Encode(request, frame).ok());
  assert(CoordinatorWire::Decode(frame, decoded).ok());
  assert(decoded.op == request.op && decoded.report.attempt_id == request.report.attempt_id &&
         decoded.report.endpoint == request.report.endpoint);
  assert(!decoded.report.accepts_new_groups && decoded.report.dashboard == request.report.dashboard);
  auto inventory = CoordinatorWire::Request{};
  inventory.op = CoordinatorWire::Request::Inventory;
  inventory.inventory = {"cs", "", 0, 1};
  assert(CoordinatorWire::Encode(inventory, frame).ok() && CoordinatorWire::Decode(frame, decoded).ok());
  assert(decoded.cluster_id == 0);
  inventory.cluster_id = UINT64_MAX;
  assert(CoordinatorWire::Encode(inventory, frame).ok() && CoordinatorWire::Decode(frame, decoded).ok());
  assert(decoded.cluster_id == UINT64_MAX);
  inventory.inventory.after = "invalid";
  assert(!CoordinatorWire::Encode(inventory, frame).ok());
  assert(!MembershipPolicy::ValidDashboard("0.0.0.0:9100/" + std::string(32, 'a')));
  LiveDisk writable{request.report.node_id, request.report.disk_ids.front(), request.report.endpoint, 7, false, 123};
  LiveDisk listed;
  CoordinatorWire::Encode(writable, frame);
  assert(CoordinatorWire::Decode(frame, listed).ok() && !listed.accepts_new_groups && listed.remaining_lease_us == 123);
  for (const ChunkServerEndpoint endpoint : {ChunkServerEndpoint{"127.0.0.1", 0, 4512}, {"127.0.0.1", 42, 4512}}) {
    writable.endpoint = endpoint;
    CoordinatorWire::Encode(writable, frame);
    assert(CoordinatorWire::Decode(frame, listed).ok() && listed.endpoint == endpoint);
    CoordinatorWire::Reply resolved{}, checked{};
    resolved.cluster_id = request.cluster_id;
    resolved.endpoint = endpoint;
    CoordinatorWire::Encode(resolved, frame);
    assert(CoordinatorWire::Decode(frame, checked).ok() && checked.endpoint == endpoint);
  }
  assert(CoordinatorWire::Encode(request, frame).ok());
  frame.back() = 'x';
  assert(CoordinatorWire::Decode(frame, decoded).code == Code::kProtocolError);
  frame.fill('x');
  assert(CoordinatorWire::Decode(frame, decoded).code == Code::kProtocolError);
  request.report.attempt_id.clear();
  assert(CoordinatorWire::Encode(request, frame).code == Code::kInvalidArgument);
  request.session = UINT64_MAX;
  assert(CoordinatorWire::Encode(request, frame).ok() && CoordinatorWire::Decode(frame, decoded).ok() &&
         decoded.session == UINT64_MAX);
  request.report.endpoint.ip = "0.0.0.0";
  assert(CoordinatorWire::Encode(request, frame).code == Code::kInvalidArgument);

  CoordinatorWire::Reply reply{{{Code::kBusy, std::string(500, 'x') + "\t\n"}, 0, 123}, {}}, parsed{};
  CoordinatorWire::Encode(reply, frame);
  assert(CoordinatorWire::Decode(frame, parsed).ok() && parsed.heartbeat.status.code == Code::kBusy);
  assert(parsed.heartbeat.retry_after_us == 123 && !parsed.heartbeat.status.message.empty());
  assert(frame.back() == '\0' && frame[frame.size() - 2] == 'x');
  reply.heartbeat.status.message = std::string("a\t\0\nb", 5);
  CoordinatorWire::Encode(reply, frame);
  assert(CoordinatorWire::Decode(frame, parsed).ok() && parsed.heartbeat.status.message == "a   b");
  frame.fill(0);
  constexpr char invalid[] = "KRS9\tREPLY\t999\t0\t0\t\t0\tinvalid";
  std::memcpy(frame.data(), invalid, sizeof(invalid));
  assert(CoordinatorWire::Decode(frame, parsed).code == Code::kProtocolError);
  request.op = CoordinatorWire::Request::List;
  request.page = {std::string(32, 'f'), DiskPage::kMaxEntries};
  assert(CoordinatorWire::Encode(request, frame).ok() && CoordinatorWire::Decode(frame, decoded).ok());
  assert(decoded.page.after_disk_id == request.page.after_disk_id && decoded.page.limit == DiskPage::kMaxEntries);
  request.page.limit++;
  assert(!CoordinatorWire::Encode(request, frame).ok());
  LiveDisk disk{std::string(32, 'a'), std::string(32, 'b'), {"127.0.0.1", 65535}, UINT64_MAX}, unpacked;
  CoordinatorWire::Encode(disk, frame);
  assert(CoordinatorWire::Decode(frame, unpacked).ok() && unpacked.disk_id == disk.disk_id &&
         unpacked.session == disk.session);
  // Check the entire fixed-size frame, including padding left after reusing a longer reply.
  std::string expected = "KRS9\tDISK\t" + disk.node_id + '\t' + disk.disk_id +
                         "\t127.0.0.1\t65535\t18446744073709551615\t1\t18446744073709551615\tactive\t0";
  expected.resize(frame.size(), '\0');
  assert(std::memcmp(frame.data(), expected.data(), frame.size()) == 0);
  // An oversized endpoint can end partway through the decimal port. Keep the same wire prefix and terminator.
  for (size_t size = frame.size() - 15; size <= frame.size(); ++size) {
    ChunkServerEndpoint endpoint{std::string(size, 'a'), 65535};
    CoordinatorWire::Encode(endpoint, frame);
    expected = "KRS9\tMS\t" + endpoint.ip + "\t65535";
    expected.resize(frame.size() - 1, '\0');
    expected.push_back('\0');
    assert(std::memcmp(frame.data(), expected.data(), frame.size()) == 0);
  }
  std::vector<ChunkServerEndpoint> endpoints;
  assert(MembershipPolicy::ParseEndpoints("coordinator-a:10,127.0.0.1:65535", endpoints).ok() && endpoints.size() == 2);
  for (auto value : {"x", "x:0", ":1", "x:65536", "x:5,", "x:2,,y:3", "x!:1"})
    assert(MembershipPolicy::ParseEndpoints(value, endpoints).code == Code::kInvalidArgument && endpoints.size() == 2);
  assert(MembershipPolicy::ParseEndpoints("", endpoints).ok() && endpoints.empty());
  using kyte::protocol::MetaHeartbeatWire;
  kyte::protocol::MetaHeartbeat beat{disk.node_id, disk.disk_id, 23, 7}, received;
  assert(MetaHeartbeatWire::Encode(beat, frame).ok() && MetaHeartbeatWire::Decode(frame, received).ok());
  assert(received.session == beat.session && received.disk_id == beat.disk_id);
  const auto pressure = std::string_view(frame.data()).rfind('\t');
  assert(pressure != std::string_view::npos);
  frame[pressure + 1] = '2';
  assert(!MetaHeartbeatWire::Decode(frame, received).ok());
  std::fill(frame.begin() + pressure, frame.end(), 0);
  assert(MetaHeartbeatWire::Decode(frame, received).ok() && received.free_percent == 100);
  beat.free_percent = 7;
  assert(MetaHeartbeatWire::Encode(beat, frame).ok() && MetaHeartbeatWire::Decode(frame, received).ok() &&
         received.free_percent == 7);
  beat.free_percent = 101;
  assert(MetaHeartbeatWire::Encode(beat, frame).code == Code::kInvalidArgument);
  beat.free_percent = 100;
  MetaHeartbeatWire::Reply(7, 23, {}, frame);
  assert(MetaHeartbeatWire::CheckReply(7, 23, frame).ok() && !MetaHeartbeatWire::CheckReply(7, 42, frame).ok());
  MetaHeartbeatWire::Reply(7, 23, {Code::kUnavailable}, frame);
  assert(MetaHeartbeatWire::CheckReply(7, 23, frame).code == Code::kUnavailable);
  using kyte::control::Execution;
  using kyte::control::FailureScope;
  Result db_error{Code::kOutcomeUnknown, "commit reply lost"};
  db_error.cause = Code::kUnavailable;
  reply = {};
  reply.heartbeat.status = db_error;
  CoordinatorWire::Encode(reply, frame);
  assert(CoordinatorWire::Decode(frame, parsed).ok() && parsed.heartbeat.status.cause == Code::kUnavailable &&
         parsed.heartbeat.status.control_hint.execution == Execution::MayHaveApplied);
  MetaHeartbeatWire::Reply(7, 23, db_error, frame);
  bool verified = false;
  auto ack = MetaHeartbeatWire::CheckReply(7, 23, frame, &verified);
  assert(verified && ack.cause == Code::kUnavailable && ack.control_hint.scope == FailureScope::Dependency);
  using Catalog = kyte::protocol::MetaCatalogWire;
  Catalog::NameBuffer names;
  Catalog::Request create{
      Catalog::Op::Create, 7, 1000, 1, 2, {1024, ReplicaType::Replica, "mirrors", {}, 5, 0x0102030405060708ULL}};
  Catalog::Request catalog_request;
  assert(Catalog::Encode(create, frame, names).ok() && Catalog::Decode(frame, {}, catalog_request).ok());
  assert(catalog_request.blob.replica_type == ReplicaType::Replica && catalog_request.blob.replica_count == 5 &&
         catalog_request.blob.blob_name == "mirrors" &&
         catalog_request.blob.expected_blob_size_bytes == 0x0102030405060708ULL);
  frame[3] = '3';
  assert(Catalog::Decode(frame, {}, catalog_request).code == Code::kProtocolError);
  for (size_t size : {296, 297, 304, 305, 1024, 1025}) {
    const std::string name(size, 'n');
    create.blob.blob_name = name;
    const auto status = Catalog::Encode(create, frame, names);
    if (size > 1024) {
      assert(status.code == Code::kInvalidArgument);
      continue;
    }
    auto body = Catalog::NameBody(frame, names);
    assert(status.ok() && body.size() == (size > 296 ? size : 0));
    assert(Catalog::Decode(frame, body, catalog_request).ok() && catalog_request.blob.blob_name == name);
    if (!body.empty()) {
      assert(Catalog::Decode(frame, body.first(size - 1), catalog_request).code == Code::kProtocolError);
      body.back() = 0;
      assert(Catalog::Decode(frame, body, catalog_request).code == Code::kProtocolError);
    }
  }
  Catalog::Reply receipt{7, {Code::kAlreadyExists}};
  receipt.status.control_hint.execution = Execution::OperationDecided;
  Catalog::Encode(receipt, frame);
  assert(Catalog::Decode(frame, receipt).ok() && receipt.status.control_hint.execution == Execution::OperationDecided);
  receipt.status.code = Code::kNamespaceNotFound;
  Catalog::Encode(receipt, frame);
  assert(Catalog::Decode(frame, receipt).ok() && receipt.status.code == Code::kNamespaceNotFound &&
         receipt.status.control_hint.execution == Execution::OperationDecided);
  receipt.status.code = Code::kBusy;  // A transient error cannot decide an earlier mutation.
  Catalog::Encode(receipt, frame);
  assert(Catalog::Decode(frame, receipt).code == Code::kProtocolError);
  return 0;
}
}  // namespace kytestore::tests::coordinator_wire
