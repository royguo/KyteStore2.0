#include <cassert>

#include "../common/fdb_peer.h"
#include "coordinator/store.h"
#include "metastore/fdb/registry_record.h"
#include "metastore/provider.h"

namespace kytestore::tests::fdb_peer {
using namespace kyte::coordinator;
using kyte::metastore::fdb::Database;
using kyte::metastore::fdb::RegistryRecord;
constexpr uint64_t cluster = 42, now = 200'000'000, session = 17;
const std::string disk(32, 'a'), node(32, 'b'), token(32, 'c'), damaged(32, 'd'), exhausted(32, 'e');
const ChunkServerEndpoint endpoint{"127.0.0.1", 19000, 19500};

// Pin the deployed subspace and inventory role independently of the public service name.
// A key change must not silently create a second catalog or bypass a live owner.
Image InitialImage() {
  const auto scope = Database::Scope(cluster);
  const auto directory = scope + "/rs/";
  const auto key = directory + "disk/" + disk;
  const auto service = directory + "rs/127.0.0.1" + char(0) + Database::Number(9700);
  const auto limit = directory + "disk/" + exhausted;
  RegistryRecord row{node, endpoint, {}, session, 1, 5, now + 1234};
  RegistryRecord holder{node, {"127.0.0.1", 9700}, {}, 0, 1, 5, now + 1234};
  auto at_limit = row;
  at_limit.policy.revision = INT64_MAX;
  return {{scope + "/clock", Database::Number(now)}, {directory + "schema", "2"},
          {service, holder.Encode(service)},         {key, row.Encode(key)},
          {limit, at_limit.Encode(limit)},           {directory + "disk/" + damaged, row.Encode(key)}};
}

static void VerifyDirectory() {
  kyte::metastore::MetaStoreOptions options;
  options.backend = "fdb";
  options.cluster_file = "mock";
  std::unique_ptr<CoordinatorStore> store;
  assert(kyte::metastore::Provider::Open(options, cluster, store).ok());
  ControlServiceReport service{{"127.0.0.1", 9700}, token, 1, 5};
  assert(store->PublishService(kCoordinatorRole, service).code == Code::kBusy);
  service.instance_id = node;
  ++service.heartbeat_sn;
  assert(store->PublishService(kCoordinatorRole, service).ok());

  ChunkServerReport report{node, endpoint, {disk}, 5};
  const auto replay = store->Report(report, session);
  assert(replay.status.ok() && replay.session == session && replay.remaining_lease_us == 1234);
  ++report.heartbeat_sn;
  assert(store->Report(report, session - 1).status.code == Code::kConflict);
  const auto renewed = store->Report(report, session);
  const auto duration = LeasePolicy::LeaseMicros(5);
  assert(renewed.status.ok() && renewed.remaining_lease_us == duration);
  DiskPolicyRequest request{disk, {}, node, DiskAccess::Offline, 0, token};
  auto policy = store->ManageDisk(request);
  assert(policy.status.ok() && policy.policy.revision == 1 && policy.retry_after_us == duration);
  policy = store->ManageDisk(request);
  assert(policy.status.ok() && policy.policy.revision == 1);
  ChunkServerEndpoint resolved;
  assert(store->Resolve(node, disk, resolved, 500000).code == Code::kBusy);
  request.desired = DiskAccess::Active;
  assert(store->ManageDisk(request).status.code == Code::kConflict);
  request.expected_revision = 1;
  policy = store->ManageDisk(request);
  assert(policy.status.ok() && policy.policy.revision == 2 && !policy.retry_after_us);
  uint64_t current = 0;
  assert(store->Resolve(node, disk, resolved, 500000, &current).ok() && resolved == endpoint && current == session);

  request.node_id = token;
  assert(store->ManageDisk(request).status.code == Code::kConflict);
  request.node_id = node;
  request.disk_id = token;
  assert(store->ManageDisk(request).status.code == Code::kNotFound);
  request.disk_id = damaged;
  assert(store->ManageDisk(request).status.code == Code::kCorruption);
  request.disk_id = exhausted;
  request.expected_revision = INT64_MAX;
  request.desired = DiskAccess::NoAllocate;
  assert(store->ManageDisk(request).status.code == Code::kOutOfRange);
}
}  // namespace kytestore::tests::fdb_peer

int main() { kytestore::tests::fdb_peer::VerifyDirectory(); }
