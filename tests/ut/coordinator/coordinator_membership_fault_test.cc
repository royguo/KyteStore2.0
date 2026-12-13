#include "coordinator/sql/store.h"
#include "ut/common/postgres_peer.h"

namespace kytestore::tests::plugin_topology_sql {
void Run();
}
namespace kytestore::tests::coordinator_directory_contract {
void Run();
}
namespace kytestore::tests::coordinator_membership_fault {
using namespace kyte::coordinator;
using postgres_peer::Parameters;
using postgres_peer::Reply;
static const std::string node(32, 'a'), disk(32, 'd');

static void DiskPolicyAfterLostCommit() {
  // Observe the bound SQL values at each commit. A successful compare-and-set followed by a lost reply
  // must be recognizable on a fresh connection without incrementing the revision a second time.
  Parameters row{node, "127.0.0.1", "0", "7", "120", "0"};
  Parameters pending;
  std::atomic<unsigned> updates{0};
  postgres_peer::Peer peer([&](std::string_view sql, const Parameters& args) -> Reply {
    if (sql.starts_with("SELECT CASE")) return {"SELECT 1", {{{"primary"}}}};
    if (sql.starts_with("SELECT CAST")) return {"SELECT 1", {{{"100"}}}};
    if (sql.starts_with("SELECT ") && sql.find("FOR UPDATE") != sql.npos) {
      assert((args == Parameters{"42", disk}));
      return {"SELECT 1", {row}};
    }
    if (sql.starts_with("UPDATE rs_disks SET access_mode=")) {
      ++updates;
      assert(args.size() == 5 && args[3] == "42" && args[4] == disk);
      pending = args;
      return {"UPDATE 1"};
    }
    if (sql == "COMMIT" && !pending.empty()) {
      row[2] = pending[0];
      row[3] = pending[1];
      row[5] = pending[2];
      pending.clear();
      if (updates == 1) return {{}, {}, {}, true};
    }
    assert(sql.starts_with("BEGIN ") || sql == "COMMIT" || sql == "ROLLBACK" || sql == "DISCARD ALL");
    return {std::string(sql.substr(0, sql.find(' ')))};
  });
  SqlCoordinatorStore store(peer.Options(), 42);
  DiskPolicyRequest request{disk, {}, node, DiskAccess::Offline, 7, std::string(32, 'e')};
  const auto missing = store.ManageDisk(request);
  assert(missing.status.code == Code::kOutcomeUnknown && updates == 1);
  auto replay = store.ManageDisk(request);
  assert(replay.status.ok() && replay.policy.access == DiskAccess::Offline && replay.policy.revision == 8);
  assert(replay.retry_after_us == 20 && updates == 1 && peer.connections == 2);
  request.desired = DiskAccess::Active;
  assert(store.ManageDisk(request).status.code == Code::kConflict && updates == 1);
  request.expected_revision = 8;
  request.node_id = std::string(32, 'f');
  assert(store.ManageDisk(request).status.code == Code::kConflict && updates == 1);
  request.node_id = node;
  auto restored = store.ManageDisk(request);
  assert(restored.status.ok() && restored.policy.access == DiskAccess::Active && restored.policy.revision == 9);
  assert(!restored.retry_after_us && updates == 2);
}

static void RouteFailureLeavesNoNewBinding() {
  // Each lookup reads one independent catalog snapshot. Even a well-formed route cannot be used
  // if the catalog is read-only, the disk is isolated, or the live registration has an invalid identity.
  struct Example {
    Parameters row;  // Authority, membership, IP, port, liveness, session, access and fence.
    Code status;     // Status expected by the caller of Resolve.
  };
  const std::array cases{Example{{"primary", "1"}, Code::kCorruption},
                         Example{{"read_only", "1", "127.0.0.1", "9000", "1", "81", "0", "0", "0"}, Code::kUnavailable},
                         Example{{"primary", "0", {}, {}, "0", {}, "0", "0", "0"}, Code::kNotFound},
                         Example{{"primary", "1", "127.0.0.1", "9000", "1", "81", "2", "1", "0"}, Code::kBusy},
                         Example{{"primary", "1", "127.0.0.1", "9000", "1", "81", "2", "0", "0"}, Code::kUnavailable},
                         Example{{"primary", "1", "127.0.0.1", "65536", "1", "81", "0", "0", "0"}, Code::kCorruption},
                         Example{{"primary", "1", "127.0.0.1", "9000", "1", "0", "0", "0", "0"}, Code::kCorruption},
                         Example{{"primary", "1", "127.0.0.1", "9000", "1", "81", "0", "0", "7171"}, Code::kOk}};
  unsigned index = 0;
  postgres_peer::Peer peer([&](std::string_view sql, const Parameters& args) -> Reply {
    if (sql == "DISCARD ALL") return {"DISCARD ALL"};
    assert(sql.starts_with("SELECT ") && sql.find("rs_disks") != sql.npos);
    assert((args == Parameters{"42", disk, node}));
    return {"SELECT 1", {cases.at(index++).row}};
  });
  SqlCoordinatorStore store(peer.Options(), 42);
  for (const auto& example : cases) {
    ChunkServerEndpoint ep{"old", 1};
    uint64_t session = 0;
    assert(store.Resolve(node, disk, ep, 1'000'000, &session).code == example.status);
    if (example.status == Code::kOk) {
      assert(ep.ip == "127.0.0.1" && ep.port == 9000 && ep.rdma_port == 7171 && session == 81);
    } else {
      assert(ep.ip == "old" && ep.port == 1 && !session);
    }
  }
}
int Entry(int, char**) {
  DiskPolicyAfterLostCommit();
  RouteFailureLeavesNoNewBinding();
  coordinator_directory_contract::Run();
  plugin_topology_sql::Run();
  return 0;
}
}  // namespace kytestore::tests::coordinator_membership_fault
