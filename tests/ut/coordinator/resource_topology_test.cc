#include "kytestore/cpp/resource_topology.h"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <future>

#include "coordinator/coordinator.h"
#include "protocol/topology/resource_wire.h"
#include "ut/common/plugin_topology_store.h"

namespace kytestore::tests::resource_topology {
using namespace kyte::coordinator;
class Store final : public CoordinatorStore {
 public:
  explicit Store(TopologyFixture& db) : CoordinatorStore(42), db_(db) {}
  Result ResourceTopology(const resources::Request& r, resources::Reply& reply) override {
    if (!r.after.empty() && change_page.exchange(false)) {
      resources::Request change{r.cluster, r.ns, r.directory, r.revision, {}, "between-pages", {{0, "owners", "new"}}};
      resources::Reply result;
      assert(db_.Apply(change, result).ok());
    }
    return db_.Apply(r, reply);
  }
  Result Schema(SchemaAction) override { return {}; }
  Result PublishService(std::string_view, const ControlServiceReport&) override { return {}; }
  Result ListMeta(const ChunkServerEndpoint&, uint64_t, std::vector<ChunkServerEndpoint>&) const override { return {}; }
  Result Inventory(const InventoryPage&, std::vector<InventoryEntry>&) const override { return {Code::kUnsupported}; }
  Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t) const override { return {Code::kUnsupported}; }
  Result Resolve(std::string_view, std::string_view, ChunkServerEndpoint&, uint64_t, uint64_t*) const override {
    return {Code::kUnsupported};
  }
  CoordinatorHeartbeatReply Report(const ChunkServerReport&, uint64_t) override { return {{Code::kUnsupported}}; }
  CoordinatorHeartbeatReply ManageDisk(const DiskPolicyRequest&) override { return {{Code::kUnsupported}}; }
  std::atomic<bool> change_page{false};  // Force a valid commit on a pagination boundary.
 private:
  TopologyFixture& db_;  // Simulates one durable store shared between Coordinator instances.
};
static void Transfers(const Sdk& a, const Sdk& b) {
  ResourceTopology first(a, 0), second(b, 1);
  ResourceSnapshot snapshot;
  assert(first.ReadAssignments(snapshot).ok() && !snapshot.Revision() && snapshot.OwnerGroups().empty());
  std::vector<ResourceChange> seed;
  for (unsigned i = 1; i <= 7; ++i) seed.push_back({i, "", i <= 4 ? "A" : "B"});
  uint64_t committed = 0;
  assert(first.ApplyAssignments(0, "seed", seed, committed).ok() && committed == 1);
  std::vector<ResourceChange> move{{7, "B", "A"}, {5, "B", "A"}, {6, "B", "A"}};
  auto wrong = move;
  wrong[0].from_group = "C";
  assert(second.ApplyAssignments(1, "wrong-source", wrong, committed).code == KYTESTORE_CONFLICT && committed == 1);
  assert(second.ReadAssignments(snapshot).ok() && snapshot.Revision() == 1);
  assert(*snapshot.ResourcesOf("A") == std::vector<uint64_t>({1, 2, 3, 4}) &&
         *snapshot.ResourcesOf("B") == std::vector<uint64_t>({5, 6, 7}));
  assert(second.TransferResources(1, "move", "B", "A", {7, 5, 6}, committed).ok() && committed == 2);
  std::reverse(move.begin(), move.end());
  assert(first.ApplyAssignments(1, "move", move, committed).ok() && committed == 2);
  assert(first.ReadAssignments(snapshot).ok() && snapshot.ResourcesOf("A") &&
         *snapshot.ResourcesOf("A") == std::vector<uint64_t>({1, 2, 3, 4, 5, 6, 7}));
  assert(snapshot.ResourcesOf("B") && snapshot.ResourcesOf("B")->empty() && !snapshot.ResourcesOf("unknown"));
  for (unsigned id = 1; id <= 7; ++id) assert(snapshot.OwnerOf(id) == "A");
  auto left = std::async(std::launch::async, [&] {
    uint64_t rev = 0;
    return first.ApplyAssignments(2, "left", {{5, "A", "L"}, {6, "A", "L"}, {7, "A", "L"}}, rev).code;
  });
  auto right = second.ApplyAssignments(2, "right", {{5, "A", "R"}, {6, "A", "R"}, {7, "A", "R"}}, committed).code;
  auto l = left.get();
  assert((!l && right == KYTESTORE_CONFLICT) || (!right && l == KYTESTORE_CONFLICT));
  assert(first.ReadAssignments(snapshot).ok() && snapshot.Revision() == 3);
  for (auto id : {5, 6, 7}) assert(snapshot.OwnerOf(id) == (l ? "R" : "L"));
  assert(first.ApplyAssignments(1, "move", move, committed).ok() && committed == 2);
  assert(ResourceTopology(b, 42).ReadAssignments(snapshot).ok() && snapshot.OwnerGroups().empty());
  assert(ResourceTopology(b, 1, "other").ReadAssignments(snapshot).ok() && snapshot.OwnerGroups().empty());
}
static void Pages(Store& store, const Sdk& sdk) {
  ResourceTopology map(sdk, 1, "large");
  std::vector<ResourceChange> changes;
  for (size_t i = 0; i < resources::kPageSize + 5; ++i) changes.push_back({i, "", "owners"});
  changes.push_back({UINT64_MAX, "", "last"});
  uint64_t revision;
  assert(map.ApplyAssignments(0, "fill", changes, revision).ok());
  ResourceSnapshot snap;
  assert(map.ReadAssignments(snap).ok() && snap.Revision() == 1 && snap.ResourcesOf("owners") &&
         snap.ResourcesOf("owners")->size() + 1 == changes.size());
  assert(snap.OwnerOf(0) == "owners" && snap.OwnerOf(UINT64_MAX) == "last");
  store.change_page = true;
  assert(map.ReadAssignments(snap).code == KYTESTORE_CONFLICT && snap.Revision() == 1 && snap.OwnerOf(0) == "owners");
  assert(map.ReadAssignments(snap).ok() && snap.Revision() == 2 && snap.OwnerOf(0) == "new");
}
static void EmptyGroups(const Sdk& sdk) {
  std::string directory(KYTESTORE_RESOURCE_NAME_MAX, 'd');
  ResourceTopology map(sdk, 9, directory);
  // A group-only continuation can end partway through names with a shared prefix.
  std::vector<std::string> names;
  names.reserve(resources::kPageSize + 2);
  for (unsigned i = 0; i < resources::kPageSize + 1; ++i) names.push_back("owner/" + std::to_string(i));
  names.emplace_back(KYTESTORE_RESOURCE_NAME_MAX, 'g');
  std::vector<ResourceChange> claims, releases;
  for (size_t i = 0; i < names.size(); ++i) {
    claims.push_back({i, "", names[i]});
    releases.push_back({i, names[i], ""});
  }
  uint64_t rev = 0;
  ResourceSnapshot snap;
  assert(map.ApplyAssignments(0, "claim", claims, rev).ok() && rev == 1);
  assert(map.ReadAssignments(snap).ok() && snap.OwnerGroups().size() == names.size());
  for (size_t i = 0; i < names.size(); ++i) assert(snap.OwnerOf(i) == names[i]);
  assert(map.ApplyAssignments(1, "release", releases, rev).ok() && rev == 2);
  assert(map.ReadAssignments(snap).ok() && snap.OwnerGroups().size() == names.size() && snap.OwnerOf(0).empty());
  for (const auto& name : names) assert(snap.ResourcesOf(name) && snap.ResourcesOf(name)->empty());
}
static void Invalid(const Sdk& sdk) {
  ResourceTopology map(sdk, 1);
  uint64_t rev = 123;
  assert(map.ApplyAssignments(0, "", {{1, "", "A"}}, rev).code == KYTESTORE_INVALID_ARGUMENT);
  assert(map.ApplyAssignments(0, "x", {}, rev).code == KYTESTORE_INVALID_ARGUMENT);
  assert(map.ApplyAssignments(0, "x", {{1, "", "A"}, {1, "A", "B"}}, rev).code == KYTESTORE_INVALID_ARGUMENT);
  assert(map.ApplyAssignments(0, "x", {{1, "A", "A"}}, rev).code == KYTESTORE_INVALID_ARGUMENT);
  assert(map.ApplyAssignments(0, "x", {{1, "", "a\tb"}}, rev).code == KYTESTORE_INVALID_ARGUMENT);
  assert(map.ApplyAssignments(0, "x", {{1, "", std::string(129, 'A')}}, rev).code == KYTESTORE_INVALID_ARGUMENT);
  assert(map.ApplyAssignments(0, std::string(33, 'x'), {{1, "", "A"}}, rev).code == KYTESTORE_INVALID_ARGUMENT &&
         rev == 123);
  assert(map.ApplyAssignments(0, "x", std::vector<ResourceChange>(KYTESTORE_RESOURCE_BATCH_MAX + 1), rev).code ==
         KYTESTORE_INVALID_ARGUMENT);
  kytestore_resource_snapshot_t raw{};
  assert(kytestore_blob_read_assignments(nullptr, {}, &raw).code == KYTESTORE_CLOSED);
  std::vector<uint64_t> too_many(KYTESTORE_RESOURCE_BATCH_MAX + 1);
  assert(map.TransferResources(0, "x", "A", "B", too_many, rev).code == KYTESTORE_INVALID_ARGUMENT);
  raw.group_count = 1;
  assert(kytestore_blob_read_assignments(sdk.NativeHandle(), {}, &raw).code == KYTESTORE_INVALID_ARGUMENT);
  kytestore_blob_resource_snapshot_free(nullptr);
  assert(kytestore_blob_apply_assignments(nullptr, {}, 0, {}, nullptr, 1, &rev).code == KYTESTORE_INVALID_ARGUMENT);
}
static void WireErrors() {
  using resources::Wire;
  resources::Request r{42, 1, "x"};
  resources::Reply out;
  size_t bytes = 0;
  Wire::Frame header{};
  assert(!Wire::Decode(header, r, bytes));
  Wire::Encode(r, 9999999, header);
  assert(!Wire::Decode(header, r, bytes));
  assert(!Wire::DecodeChanges("1\tA\n", r) && !Wire::DecodeChanges("-2\tA\tB\n", r));
  assert(!Wire::DecodePage("1\t\n", r, out) && !Wire::DecodePage("bad\n", r, out));
  out.revision = 1;
  assert(!Wire::DecodePage("2\tA\n1\tB\n", r, out));
  out = {};
  out.more = true;
  assert(!Wire::DecodePage({}, r, out));
  Result status;
  Wire::Encode({Code::kConflict}, 42, {1}, 0, header);
  assert(!Wire::Decode(header, 42, status, out, bytes));
}
int Entry(int, char**) {
  TopologyFixture db;
  kyte::v2::CoordinatorOptions opts;
  opts.metastore.cluster_file = "mock.cluster";
  opts.port = 0;
  opts.cluster_id = 42;
  kyte::v2::Coordinator first, second;
  auto store = std::make_unique<Store>(db);
  auto& probe = *store;
  assert(first.Initialize(opts).ok() && first.Start(std::move(store)).ok());
  assert(second.Initialize(opts).ok() && second.Start(std::make_unique<Store>(db)).ok());
  Sdk a, b;
  assert(a.Initialize({"127.0.0.1:" + std::to_string(first.port()), 2500}).ok());
  assert(b.Initialize({"127.0.0.1:" + std::to_string(second.port()), 2500}).ok());
  Transfers(a, b);
  Pages(probe, a);
  EmptyGroups(a);
  Invalid(a);
  WireErrors();
  return 0;
}
}  // namespace kytestore::tests::resource_topology
