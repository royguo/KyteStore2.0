#include <future>

#include "coordinator/coordinator.h"
#include "coordinator/sql/store.h"
#include "ut/common/postgres_peer.h"

namespace kytestore::tests::inventory_store {
using namespace kyte::coordinator;
using postgres_peer::Parameters;
using postgres_peer::Reply;
using Rows = kyte::metastore::SqlRows;
static const std::string disk(32, 'd'), node(32, 'a'), boot(32, 'b');
static const std::string route = "127.0.0.1:8000/" + boot;

static void PublishInventoryPages() {
  const Parameters live{node, disk, "127.0.0.1", "65535",   route,     "3000000", "3000000",
                        "1",  "1",  "1",         "2999999", "primary", "7171"};
  const Parameters retired{node, disk, {}, {}, "", "0", "123", "1", "2", "0", "123", "primary", "0"};
  const Parameters service{{},        {},  "127.0.0.2", "8888", route,     "2000001",
                           "2000001", "1", {},          "0",    "2000001", "primary"};
  const InventoryPage cs{"cs", disk, 0, 256}, ms{"ms", "127.0.0.1", 65535, 1}, coordinator{"rs", "", 0, 1};
  struct Page {
    InventoryPage request;  // Cursor and page size delivered to the SQL adapter.
    Rows rows;              // Rows returned by the snapshot in database column order.
    Code expected;          // Caller-visible result, including authority and decode failures.
    bool primary = true;    // Authority rechecked separately when the page has no rows.
    bool reject = false;    // Fail the directory SELECT before a row is delivered.
  };
  std::vector<Page> pages{{cs, {live, retired}, Code::kOk},
                          {ms, {service}, Code::kOk},
                          {coordinator, {}, Code::kUnavailable, false},
                          {coordinator, {}, Code::kOk},
                          {cs, {}, Code::kUnavailable, true, true}};
  for (const auto& [column, value] : std::vector<std::pair<size_t, std::optional<std::string>>>{{3, "65536"},
                                                                                                {4, {}},
                                                                                                {5, "-1"},
                                                                                                {6, "oops"},
                                                                                                {7, "86401"},
                                                                                                {8, "3"},
                                                                                                {9, {}},
                                                                                                {9, "2"},
                                                                                                {10, {}},
                                                                                                {11, "read_only"},
                                                                                                {12, "65536"}}) {
    auto bad = live;
    bad[column] = value;
    pages.push_back({cs, {live, std::move(bad)}, column == 11 ? Code::kUnavailable : Code::kCorruption});
  }
  pages.push_back({cs, {Parameters{"short"}}, Code::kCorruption});
  pages.push_back({cs, {live, retired}, Code::kOk});
  size_t next = 0;
  postgres_peer::Peer peer([&](std::string_view sql, const Parameters& args) -> Reply {
    if (sql == "DISCARD ALL") return {"DISCARD ALL"};
    if (sql.starts_with("SELECT CASE")) return {"SELECT 1", {{{pages.at(next - 1).primary ? "primary" : "read_only"}}}};
    const auto& page = pages.at(next++);
    const auto& q = page.request;
    if (q.role == "cs") {
      assert(sql.find("FROM rs_disks") != sql.npos && sql.find("ORDER BY disk_id LIMIT") != sql.npos);
      assert((args == Parameters{"42", q.after, std::to_string(q.limit)}));
    } else {
      assert(sql.find("FROM rs_services") != sql.npos && sql.find("ORDER BY ip,port LIMIT") != sql.npos);
      assert(
          (args == Parameters{"42", q.role, q.after, q.after, std::to_string(q.after_port), std::to_string(q.limit)}));
    }
    if (page.reject) return {{}, {}, "57P01"};
    return {"SELECT " + std::to_string(page.rows.size()), page.rows};
  });
  SqlCoordinatorStore store(peer.Options(), 42);
  for (const auto& page : pages) {
    std::vector<InventoryEntry> out(1);
    out.front().node = "previous page";
    const auto result = store.Inventory(page.request, out);
    assert(result.code == page.expected);
    if (!result.ok()) {
      assert(out.size() == 1 && out.front().node == "previous page");
    } else if (page.rows.empty()) {
      assert(out.empty());
    } else if (page.request.role == "cs") {
      assert(out.size() == 2 && out[0].node == node && out[0].disk == disk && out[0].rpc.port == 65535 &&
             out[0].rpc.rdma_port == 7171);
      assert(out[0].dashboard == route && out[0].access == DiskPolicy::Name(DiskAccess::NoAllocate) && out[0].accepts);
      assert(out[0].remaining_us == 1 && out[0].seen_us == 1000000);
      assert(!out[1].remaining_us && !out[1].seen_us && !out[1].accepts && !out[1].rpc.port &&
             out[1].dashboard.empty() && out[1].access == DiskPolicy::Name(DiskAccess::Offline));
    } else {
      assert(out.size() == 1 && out[0].node.empty() && out[0].disk.empty() && out[0].access.empty());
      assert(out[0].rpc.ip == "127.0.0.2" && out[0].rpc.port == 8888 && !out[0].remaining_us && out[0].seen_us == 1);
    }
  }
  for (const InventoryPage bad : {InventoryPage{"cs", disk, 1, 1},
                                  {"cs", "bad-id", 0, 1},
                                  {"ms", "", 1, 1},
                                  {"rs", "0.0.0.0", 1, 1},
                                  {"ms", "", 0, 257},
                                  {"cs", "", 0, 0},
                                  {"other"}}) {
    std::vector<InventoryEntry> out(1);
    assert(store.Inventory(bad, out).code == Code::kInvalidArgument && out.size() == 1);
  }
}

static void ServiceHeartbeatReplay() {
  Parameters committed{boot, "0", "0", "0", ""}, pending;
  std::atomic<uint64_t> now{100};
  std::atomic<unsigned> changes{0};
  std::atomic<bool> fail_commit{true}, corrupt{false}, demote_before_commit{false};
  postgres_peer::Peer peer([&](std::string_view sql, const Parameters& args) -> Reply {
    if (sql.starts_with("SELECT CASE")) {
      const bool lost = !pending.empty() && demote_before_commit;
      return {"SELECT 1", {{{lost ? "read_only" : "primary"}}}};
    }
    if (sql.starts_with("SELECT CAST")) return {"SELECT 1", {{{std::to_string(now.load())}}}};
    if (sql.starts_with("INSERT INTO rs_services")) {
      assert(args.size() == 5 && args[0] == "42" && args[1] == "ms" && args[2] == "127.0.0.1" && args[3] == "65535");
      return {"INSERT 0 0"};
    }
    if (sql.find("FOR UPDATE") != sql.npos) {
      assert((args == Parameters{"42", "ms", "127.0.0.1", "65535"}));
      if (corrupt) return {"SELECT 1", {{boot, "bad", "1", "20", ""}}};
      return {"SELECT 1", {committed}};
    }
    if (sql.starts_with("UPDATE rs_services")) {
      assert(args.size() == 9 && args[5] == "42" && args[6] == "ms" && args[7] == "127.0.0.1" && args[8] == "65535");
      pending.assign(args.begin(), args.begin() + 5);
      return {"UPDATE 1"};
    }
    if (sql == "COMMIT" && !pending.empty()) {
      committed.swap(pending);
      pending.clear();
      ++changes;
      if (fail_commit.exchange(false)) return {{}, {}, {}, true};
    }
    if (sql == "ROLLBACK") pending.clear();
    assert(sql.starts_with("BEGIN ") || sql == "COMMIT" || sql == "ROLLBACK" || sql == "DISCARD ALL");
    return {std::string(sql.substr(0, sql.find(' ')))};
  });
  SqlCoordinatorStore store(peer.Options(), 42);
  ControlServiceReport heartbeat{{"127.0.0.1", 65535}, boot, 1, 1, route};
  assert(store.PublishService("cs", heartbeat).code == Code::kInvalidArgument && !peer.connections);
  auto invalid = heartbeat;
  invalid.dashboard = "0.0.0.0:1/" + boot;
  assert(store.PublishMeta(invalid).code == Code::kInvalidArgument && !peer.connections);
  assert(store.PublishMeta(heartbeat).code == Code::kOutcomeUnknown && changes == 1);
  now = 100 + LeasePolicy::LeaseMicros(1);
  assert(store.PublishMeta(heartbeat).ok() && peer.connections == 2 && changes == 1);
  auto changed = heartbeat;
  changed.dashboard.clear();
  assert(store.PublishMeta(changed).code == Code::kConflict);
  changed = heartbeat;
  ++changed.interval_seconds;
  assert(store.PublishMeta(changed).code == Code::kConflict);
  changed = heartbeat;
  changed.instance_id = std::string(32, 'e');
  assert(store.PublishMeta(changed).code == Code::kBusy);
  ++now;
  assert(store.PublishMeta(heartbeat).code == Code::kNotFound);
  corrupt = true;
  assert(store.PublishMeta(changed).code == Code::kCorruption);
  corrupt = false;
  demote_before_commit = true;
  assert(store.PublishMeta(changed).code == Code::kUnavailable && changes == 1);
  demote_before_commit = false;
  assert(store.PublishMeta(changed).ok() && changes == 2);
  assert(store.PublishMeta(heartbeat).code == Code::kBusy);
}

static void DiskReceipt(bool previously_known) {
  const auto attempt = std::string(32, 'c');
  const auto duration = std::to_string(LeasePolicy::LeaseMicros(1));
  std::atomic<unsigned> registrations{0}, renewals{0};
  postgres_peer::Peer peer([&](std::string_view sql, const Parameters& args) -> Reply {
    if (sql.starts_with("SELECT CASE")) return {"SELECT 1", {{{"primary"}}}};
    if (sql.starts_with("SELECT CAST")) return {"SELECT 1", {{{"2000000"}}}};
    if (sql.starts_with("INSERT INTO rs_nodes")) return {"INSERT 0 1"};
    if (sql.starts_with("SELECT session,")) {
      assert((args == Parameters{"42", attempt}));
      return registrations ? Reply{"SELECT 1", {{"33", disk}}} : Reply{"SELECT 0"};
    }
    if (sql.find(",access_mode,access_revision FROM rs_disks") != sql.npos)
      return previously_known ? Reply{"SELECT 1", {{node, "1", "4"}}} : Reply{"SELECT 0"};
    if (sql.find("AND session<>0") != sql.npos) return {"SELECT 0"};
    if (sql.starts_with("UPDATE rs_disks SET session=0")) return {"UPDATE 0"};
    if (sql.starts_with("INSERT INTO rs_attempts")) return {"INSERT 0 1"};
    if (sql.starts_with("SELECT currval")) return {"SELECT 1", {{{"33"}}}};
    if (sql.starts_with("INSERT INTO rs_disks") || sql.starts_with("UPDATE rs_disks SET ip=")) {
      assert(previously_known == sql.starts_with("UPDATE"));
      Parameters expected{"127.0.0.1", "9000", "0", "33", "1", "1", "1", route, duration, "42", disk};
      if (!previously_known) expected.emplace_back(node);
      assert(args == expected && ++registrations == 1);
      return {previously_known ? "UPDATE 1" : "INSERT 0 1"};
    }
    if (sql.find(",access_revision,dashboard,COALESCE(rdma_port,0)") != sql.npos) {
      assert((args == Parameters{"42", disk}));
      return {"SELECT 1",
              {{node, "127.0.0.1", "9000", "33", "1", "1", "2000001", "1", previously_known ? "1" : "0",
                previously_known ? "4" : "0", route, "0"}}};
    }
    if (sql.starts_with("UPDATE rs_disks SET renewals=")) {
      assert((args == Parameters{"2", "1", "1", "", duration, "42", disk}));
      return {++renewals == 1 ? "UPDATE 0" : "UPDATE 1"};
    }
    assert(sql.starts_with("BEGIN ") || sql == "COMMIT" || sql == "ROLLBACK" || sql == "DISCARD ALL");
    return {std::string(sql.substr(0, sql.find(' ')))};
  });
  SqlCoordinatorStore store(peer.Options(), 42);
  ChunkServerReport r{node, {"127.0.0.1", 9000}, {disk}, 1, attempt};
  r.dashboard = route;
  const auto installed = store.Report(r, 0);
  assert(installed.status.ok() && installed.session == 33 && installed.policy.revision == (previously_known ? 4 : 0));
  const auto replay = store.Report(r, 0);
  assert(replay.status.ok() && replay.session == 33 && replay.remaining_lease_us == 1);
  assert(store.Report(r, 32).status.code == Code::kConflict);
  r.dashboard.clear();
  assert(store.Report(r, 33).status.code == Code::kConflict && renewals == 0);
  ++r.heartbeat_sn;
  for (const auto expected : {Code::kNotFound, Code::kOk}) {
    const auto result = store.Report(r, 33);
    assert(result.status.code == expected);
    if (result.status.ok()) assert(result.session == 33 && result.remaining_lease_us == LeasePolicy::LeaseMicros(1));
  }
  assert(registrations == 1 && renewals == 2);
}

static void MissingSchemaStaysUnready() {
  std::promise<void> inspected;
  std::atomic<unsigned> checks{0};
  postgres_peer::Peer peer([&](std::string_view sql, const Parameters& args) -> Reply {
    if (sql.starts_with("SELECT CASE")) return {"SELECT 1", {{{"primary"}}}};
    if (sql == "DISCARD ALL") return {"DISCARD ALL"};
    assert(sql.starts_with("SELECT version FROM kyte_schema_versions") && args == Parameters{"rootserver"});
    if (++checks == 1) inspected.set_value();
    return {{}, {}, "42P01"};
  });
  kyte::v2::Coordinator server;
  kyte::v2::CoordinatorOptions options;
  options.metastore = peer.Options();
  options.cluster_id = 42;
  options.port = 0;
  assert(server.Initialize(options).ok() && server.Start().ok());
  assert(inspected.get_future().wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  kyte::dashboard::Sample sample;
  std::string phase, metrics;
  server.Observe(sample, phase, metrics);
  assert(phase == "waiting for metastore schema" && metrics.find("kytestore_coordinator_ready 0\n") != metrics.npos);
  server.Stop();
}

int Entry(int, char**) {
  PublishInventoryPages();
  ServiceHeartbeatReplay();
  DiskReceipt(false);
  DiskReceipt(true);
  MissingSchemaStaysUnready();
  return 0;
}
}  // namespace kytestore::tests::inventory_store
