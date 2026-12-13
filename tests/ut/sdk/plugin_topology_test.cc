#include <cassert>

#include "kytestore/cpp/topology.h"
#include "ut/common/plugin_topology_store.h"

namespace kytestore::tests::plugin_topology {
namespace topology = kyte::coordinator::topology;
using client::Code;
static void InvalidTickets(Sdk& sdk) {
  const TopologyScope group{1, "invalid-tickets", 1};
  const auto scope = group.Native();
  auto* client = sdk.NativeHandle();
  TopologyTicket ticket{};
  const uint16_t shard = 0;
  const kytestore_shard_placement_t placement{&shard, 1, 0};
  constexpr auto invalid = KYTESTORE_INVALID_ARGUMENT;
  assert(kytestore_blob_topology_join(nullptr, scope, 1, 1, 0, 100, placement, &ticket).code == KYTESTORE_CLOSED);
  assert(kytestore_blob_topology_join(client, scope, 1, 1, 0, 100, placement, nullptr).code == invalid);
  ticket.sdk_id = 1;
  assert(kytestore_blob_topology_join(client, scope, 1, 1, 0, 100, placement, &ticket).code == invalid);
  assert(kytestore_blob_topology_renew(client, scope, &ticket).code == invalid);
  assert(kytestore_blob_topology_leave(client, scope, &ticket).code == invalid);
  ticket = {};
  ticket.incarnation[0] = 'a';
  assert(kytestore_blob_topology_join(client, scope, 1, 1, 0, 100, placement, &ticket).code == invalid);
  ticket = {};
  assert(kytestore_blob_topology_join(client, scope, 1, 1, 2, 100, placement, &ticket).code == invalid);
  assert(kytestore_blob_topology_join(client, scope, 1, 1, 0, UINT32_MAX, placement, &ticket).code == invalid);
  ticket.sdk_id = 1;
  ticket.sequence = UINT64_MAX;
  assert(kytestore_blob_topology_renew(client, scope, &ticket).code == invalid);
  kytestore_topology_snapshot_t raw{1, nullptr, nullptr};
  assert(kytestore_blob_topology_list(client, scope, &raw).code == invalid);
  raw = {};
  assert(kytestore_blob_topology_list(client, scope, &raw).code == KYTESTORE_NOT_FOUND);
  kytestore_blob_topology_snapshot_free(&raw);
  kytestore_blob_topology_snapshot_free(nullptr);
}
static void PlacementContract(Sdk& sdk) {
  constexpr uint32_t ip = 0x7f000001;
  PluginTopology fixed(sdk, {1, "fixed", 3});
  TopologyTicket a{}, b{}, reader{}, zero{};
  TopologySnapshot snapshot;
  for (const auto& bad : {ShardPlacement{}, ShardPlacement{{3}}, ShardPlacement{{1, 1}}, ShardPlacement{{2, 0, 3}},
                          ShardPlacement{{2, 1, 0, 2}}})
    assert(fixed.Join(ip, 8100, false, 30000, a, bad).code == KYTESTORE_INVALID_ARGUMENT);
  assert(!a.incarnation[0] && !a.sdk_id);
  const ShardPlacement requested{{2}, 13};
  assert(fixed.Join(ip, 8100, false, 30000, a, requested).ok() && a.sdk_id == 1 && a.shard_id == 2);
  assert(fixed.Join(ip, 8100, false, 30000, a, requested).ok() && a.sdk_id == 1);
  assert(fixed.Join(ip, 8100, false, 30000, a, {{2}}).code == KYTESTORE_CONFLICT);
  assert(fixed.Join(ip, 8100, false, 30000, a, {{1}, 13}).code == KYTESTORE_CONFLICT);
  assert(fixed.Join(ip, 8101, false, 30000, b, {{0, 2}}).code == KYTESTORE_CONFLICT && !b.sdk_id);
  assert(fixed.Join(ip, 8102, false, 30000, zero, {{0}}).ok() && zero.sdk_id == 2);
  assert(fixed.Join(ip, 8103, true, 30000, reader, {{0, 1, 2}}).ok());
  assert(fixed.Renew(a).ok() && fixed.List(snapshot).ok());
  assert(snapshot.Writer(0)->sdk_id == zero.sdk_id && !snapshot.Writer(1));
  assert(snapshot.Writer(2)->sdk_id == a.sdk_id && snapshot.Writer(2)->capabilities == 13);
  assert(fixed.Leave(a).ok() && fixed.List(snapshot).ok() && !snapshot.Writer(2));
  assert(fixed.Leave(zero).ok() && fixed.Leave(reader).ok());
}
static void MultipleRoles(Sdk& sdk) {
  constexpr uint32_t ip = 0x7f000001;
  PluginTopology t(sdk, {1, "many", UINT16_MAX});
  TopologyTicket a{}, b{}, reader{};
  TopologySnapshot view;
  assert(t.Join(ip, 8000, false, 30000, a, {{65534, 0, 8, 7}}).ok() && !a.shard_id);
  assert(t.Join(ip, 8000, false, 30000, a, {{7, 8, 0, 65534}}).ok());
  assert(t.Join(ip, 8000, false, 30000, a, {{0, 8, 65534}}).code == KYTESTORE_CONFLICT);
  assert(t.Join(ip, 8001, false, 30000, b, {{1}}).ok());
  assert(t.Join(ip, 8002, true, 30000, reader, {{1, 2, 9}, 131}).ok());
  assert(t.Join(ip, 8002, true, 30000, reader, {{1, 2, 9}, 130}).code == KYTESTORE_CONFLICT);
  assert(t.Renew(reader).ok());
  assert(t.Renew(a).ok() && t.List(view).ok() && view.Members().size() == 3);
  assert(view.Find(reader.sdk_id)->capabilities == 131);
  assert(view.Shards(a.sdk_id) == std::vector<uint16_t>({0, 7, 8, 65534}));
  assert(view.Shards(reader.sdk_id) == std::vector<uint16_t>({1, 2, 9}) && view.Shards(100).empty());
  assert(view.Writer(0)->sdk_id == a.sdk_id && view.Writer(1)->sdk_id == b.sdk_id && !view.Writer(2));
  assert(view.Writer(65534)->sdk_id == a.sdk_id && view.Writer(65534)->shard_id == 65534);
  assert(t.Leave(a).ok() && t.List(view).ok());
  assert(!view.Writer(0) && !view.Writer(7) && !view.Writer(65534) && view.Writer(1)->sdk_id == b.sdk_id);
  assert(t.Leave(b).ok() && t.Leave(reader).ok());
}
static void TopologyContract(Sdk& sdk) {
  constexpr uint32_t ip = 0x7f000001;
  PluginTopology topology(sdk, {1, "plugin-a", 2}), isolated(sdk, {42, "plugin-a", 2}), other(sdk, {1, "plugin-b", 2});
  TopologyTicket first{}, second{}, replacement{}, reader{}, foreign{}, independent{};
  TopologySnapshot snapshot;
  assert(topology.List(snapshot).code == KYTESTORE_NOT_FOUND);
  assert(topology.Join(ip, 8010, false, 30000, first, {{0}}).ok() && first.sdk_id == 1 && first.shard_id == 0);
  assert(topology.Join(ip, 8010, false, 30000, first, {{0}}).ok() && first.sdk_id == 1);
  assert(topology.Join(ip, 8011, false, 30000, second, {{1}}).ok() && second.shard_id == 1);
  assert(topology.Join(ip, 8012, false, 30000, replacement, {{0}}).code == KYTESTORE_CONFLICT);
  assert(topology.Join(ip, 8013, true, 30000, reader, {{1}}).ok() && reader.shard_id == 1);
  assert(topology.List(snapshot).ok() && snapshot.Members().size() == 3);
  assert(snapshot.Find(3)->read_only && !snapshot.Find(5) && !snapshot.Writer(2));
  assert(snapshot.Writer(0)->sdk_id == first.sdk_id && snapshot.Writer(1)->sdk_id == second.sdk_id);
  assert(topology.Renew(first).ok() && first.sequence == 1);
  auto replay = first;
  replay.sequence = 0;
  assert(topology.Renew(replay).ok() && replay.sequence == 1);
  assert(topology.Leave(first).ok() && topology.Leave(first).ok());
  assert(topology.Join(ip, 8010, false, 30000, first, {{0}}).code == KYTESTORE_CLOSED);
  assert(topology.List(snapshot).ok() && !snapshot.Writer(0));
  assert(topology.Join(ip, 8012, false, 30000, replacement, {{0}}).ok());
  assert(topology.Leave(second).ok());
  assert(topology.List(snapshot).ok() && !snapshot.Writer(1));
  assert(snapshot.Writer(0)->sdk_id == replacement.sdk_id && snapshot.Find(reader.sdk_id)->shard_id == 1);
  assert(isolated.Join(ip, 8010, false, 30000, foreign, {{0}}).ok() && foreign.sdk_id == 1);
  assert(other.Join(ip, 8010, false, 30000, independent, {{0}}).ok() && independent.sdk_id == 1);
  assert(isolated.Leave(replacement).code == KYTESTORE_CONFLICT);
  assert(PluginTopology(sdk, {1, "plugin-a", 3}).List(snapshot).code == KYTESTORE_CONFLICT);
  assert(topology.Leave(replacement).ok() && topology.List(snapshot).ok() && !snapshot.Writer(0) &&
         !snapshot.Writer(1));
  assert(topology.Leave(reader).ok() && isolated.Leave(foreign).ok() && other.Leave(independent).ok());
  assert(PluginTopology(sdk, {1, "", 2}).List(snapshot).code == KYTESTORE_INVALID_ARGUMENT);
  assert(PluginTopology(sdk, {1, "unused", 0}).List(snapshot).code == KYTESTORE_INVALID_ARGUMENT);
}

void Run(uint16_t coordinator_port) {
  const auto address = "127.0.0.1:" + std::to_string(coordinator_port);
  Sdk sdk;
  assert(sdk.Initialize({address}).ok());
  TopologyFixture clocked;
  topology::Request reg{topology::Op::Join, 42, 1, "clock", 1, std::string(32, 'e'), {0, 1, 21, 0, 0, 0}, 5};
  topology::Reply topology_reply;
  assert(clocked.Apply(reg, topology_reply, 100).ok());
  auto renew = reg;
  renew.op = topology::Op::Renew;
  renew.member.sdk_id = 1;
  renew.sequence = 2;
  assert(clocked.Apply(renew, topology_reply, 200).code == Code::kConflict);
  renew.sequence = 1;
  assert(clocked.Apply(renew, topology_reply, 400).ok());
  assert(clocked.Apply(renew, topology_reply, 5399).ok() && !topology_reply.remaining_ms);
  assert(clocked.Apply(renew, topology_reply, 5400).code == Code::kClosed);
  auto replacement = reg;
  replacement.incarnation.assign(32, 'f');
  ++replacement.member.port;
  assert(clocked.Apply(replacement, topology_reply, 5399).code == Code::kConflict);
  assert(clocked.Apply(replacement, topology_reply, 5400).ok() && topology_reply.member.sdk_id == 2);
  assert(clocked.Apply(reg, topology_reply, 5401).code == Code::kClosed);
  InvalidTickets(sdk);
  PlacementContract(sdk);
  MultipleRoles(sdk);
  TopologyContract(sdk);
}
}  // namespace kytestore::tests::plugin_topology
