#include <deque>

#include "coordinator/sql/store.h"
#include "ut/common/postgres_peer.h"
namespace kytestore::tests::coordinator_directory_contract {
using namespace kyte::coordinator;
using postgres_peer::Parameters;
using postgres_peer::Reply;
using Rows = kyte::metastore::SqlRows;
const std::string node(32, 'a'), disk(32, 'b'), boot(32, 'c');

class Catalog {
 public:
  Catalog() : peer([this](auto query, const auto& args) { return Execute(query, args); }), store(peer.Options(), 42) {}
  ~Catalog() { assert(expected.empty()); }
  void Expect(std::string_view match, Rows rows = {}, std::string tag = "SELECT", Parameters params = {}) {
    std::lock_guard lock(mutex);
    expected.push_back({std::string(match), {std::move(tag), std::move(rows)}, std::move(params)});
  }

 private:
  Reply Execute(std::string_view q, const Parameters& p) {
    if (q.starts_with("BEGIN") || q == "ROLLBACK" || q == "COMMIT" || q == "DISCARD ALL")
      return {std::string(q.substr(0, q.find(' ')))};
    if (q.starts_with("SELECT CASE") && q.find("rs_") == q.npos) return {"SELECT 1", {{"primary"}}};
    std::lock_guard lock(mutex);
    assert(!expected.empty());
    auto next = std::move(expected.front());
    expected.pop_front();
    if (q.find(next.match) == q.npos || (!next.params.empty() && p != next.params)) {
      std::fprintf(stderr, "expected %s, received %.*s\n", next.match.c_str(), int(q.size()), q.data());
      std::abort();
    }
    return next.reply;
  }
  struct Step {
    std::string match;
    Reply reply;
    Parameters params;
  };
  std::mutex mutex;
  std::deque<Step> expected;
  postgres_peer::Peer peer;

 public:
  SqlCoordinatorStore store;
};

static void DirectoryPages(Catalog& db) {
  Parameters active{"primary", node, disk, "127.0.0.1", "9876", "34", "1", "100", "140", "0", "5", "3245"};
  const auto offline_id = std::string(32, 'd');
  Parameters dormant{"primary", node, offline_id, {}, {}, "0", "0", "100", "99", "2", "6", "0"};
  std::vector<LiveDisk> out;
  DiskPage request{"", 2, DiskPage::View::WithOffline};
  db.Expect("OR access_mode=2", {active, dormant}, "SELECT 2", {"42", "", "2"});
  assert(db.store.ListDisks(request, out, 500000).ok() && out.size() == 2);
  assert(out[0].session == 34 && out[0].accepts_new_groups && out[0].remaining_lease_us == 40 &&
         out[0].endpoint.rdma_port == 3245);
  assert(out[1].disk_id == offline_id && !out[1].endpoint.port && !out[1].session && out[1].policy_revision == 6 &&
         !out[1].accepts_new_groups);
  request.view = DiskPage::View::Restricted;
  for (size_t n :
       {size_t{1}, size_t{2}, size_t{4}, size_t{6}, size_t{7}, size_t{8}, size_t{9}, size_t{10}, size_t{11}}) {
    auto bad = active;
    bad[n] = "invalid";
    db.Expect("access_mode IN (1,2)", {active, bad});
    assert(db.store.ListDisks(request, out, 500000).code == Code::kCorruption);
    assert(out.size() == 2 && out[1].disk_id == offline_id);
  }
  auto bad = active;
  bad.emplace_back("extra");
  db.Expect("access_mode IN (1,2)", {bad});
  assert(db.store.ListDisks(request, out, 500000).code == Code::kCorruption);
  request.view = DiskPage::View::Live;
  request.after_disk_id = disk;
  Parameters empty(12);
  empty.front() = "primary";
  db.Expect("session<>0", {active, empty});
  assert(db.store.ListDisks(request, out, 500000).code == Code::kCorruption && out.size() == 2);
  db.Expect("session<>0", {empty}, "SELECT 1", {"42", disk, "2"});
  assert(db.store.ListDisks(request, out, 500000).ok() && out.empty());
  assert(db.store.ListDisks(request, out, 0).code == Code::kDeadlineExceeded);
  std::vector<ChunkServerEndpoint> meta;
  const ChunkServerEndpoint after{"127.0.0.1", 8000};
  db.Expect("role='ms'", {{"primary", "127.0.0.1", "8001"}, {"primary", "127.0.0.2", "8000"}}, "SELECT 2",
            {"42", after.ip, after.ip, "8000", "2"});
  assert(db.store.ListMeta(after, 2, meta).ok() && meta.size() == 2 && meta[0].port == 8001);
  for (const Parameters& invalid : Rows{{"primary", "127.0.0.1", "65536"},
                                        {"primary", "invalid", "81"},
                                        {"primary", "127.0.0.1", "0"},
                                        {"primary", "127.0.0.1", "1", "extra"}}) {
    db.Expect("role='ms'", {invalid});
    assert(db.store.ListMeta(after, 2, meta).code == Code::kCorruption && meta.size() == 2 && meta[0].port == 8001);
  }
  db.Expect("role='ms'", {{"primary", {}, "81"}});
  assert(db.store.ListMeta(after, 2, meta).code == Code::kCorruption && meta.size() == 2);
  db.Expect("role='ms'", {{"primary", {}, {}}});
  assert(db.store.ListMeta(after, 2, meta).ok() && meta.empty());
}

static void ServiceLease(Catalog& db) {
  ControlServiceReport report{{"127.0.0.1", 9000}, boot, 5, 1};
  const auto incumbent = [&](Parameters row) {
    db.Expect("INSERT INTO rs_services", {}, "INSERT 0 0", {"42", "ms", "127.0.0.1", "9000", boot});
    db.Expect("FOR UPDATE", {row});
  };
  const auto clock = [&](uint64_t time) { db.Expect("SELECT CAST", {{std::to_string(time)}}); };
  incumbent({boot, "5", "1", "200", ""});
  clock(195);
  assert(db.store.PublishService("ms", report).ok());
  incumbent({boot, "5", "1", "200", ""});
  clock(201);
  assert(db.store.PublishService("ms", report).code == Code::kNotFound);
  incumbent({boot, "6", "1", "200", ""});
  clock(195);
  assert(db.store.PublishService("ms", report).code == Code::kConflict);
  incumbent({node, "4", "1", "200", ""});
  clock(195);
  assert(db.store.PublishService("ms", report).code == Code::kBusy);
  incumbent({node, "4", "1", "200", ""});
  clock(201);
  db.Expect("UPDATE rs_services SET", {}, "UPDATE 1", {boot, "5", "1", "2000201", "", "42", "ms", "127.0.0.1", "9000"});
  assert(db.store.PublishService("ms", report).ok());
  incumbent({node, "4", "1", "200", "", "extra"});
  assert(db.store.PublishService("ms", report).code == Code::kCorruption);
}
static void Registration(Catalog& db) {
  ChunkServerReport report{node, {"127.0.0.1", 9000}, {disk}, 1, boot};
  const auto attempt = [&](Rows rows) {
    db.Expect("INSERT INTO rs_nodes", {}, "INSERT 0 1", {"42", node});
    db.Expect("FROM rs_attempts", std::move(rows), "SELECT", {"42", boot});
  };
  const auto binding = [&](Rows rows) { db.Expect("access_mode,access_revision FROM rs_disks", std::move(rows)); };
  const auto competing = [&](Rows rows) { db.Expect("renewals,period_s,expires_us", std::move(rows)); };
  const auto finish = [&](bool known) {
    db.Expect("ip=NULL", {}, "UPDATE 0");
    db.Expect("INSERT INTO rs_attempts", {}, "INSERT 0 1");
    db.Expect("SELECT currval", {{"73"}});
    db.Expect(known ? "UPDATE rs_disks SET ip=" : "INSERT INTO rs_disks", {}, known ? "UPDATE 1" : "INSERT 0 1");
  };
  attempt({});
  binding({});
  competing({});
  finish(false);
  auto receipt = db.store.Report(report, 0);
  assert(receipt.status.ok() && receipt.session == 73 && receipt.remaining_lease_us == 2'000'000);
  attempt({});
  binding({{node, "1", "9"}});
  competing({});
  finish(true);
  assert(db.store.Report(report, 0).policy.revision == 9);
  attempt({});
  binding({{node, "1", "9"}});
  competing({{disk, "72", "11", "1", "240"}});
  db.Expect("SELECT CAST", {{"100"}});
  auto busy = db.store.Report(report, 0);
  assert(busy.status.code == Code::kBusy && busy.retry_after_us >= 141);
  attempt({{"73", node}});
  assert(db.store.Report(report, 0).status.code == Code::kConflict);
  const Parameters current{node, "127.0.0.1", "9000", "73", "1", "1", "240", "1", "1", "9", "", "0"};
  const auto renewal = [&](Parameters row) { db.Expect("heartbeat_sn,period_s,expires_us", {row}); };
  attempt({{"73", disk}});
  renewal(current);
  db.Expect("SELECT CAST", {{"100"}});
  receipt = db.store.Report(report, 0);
  assert(receipt.status.ok() && receipt.session == 73 && receipt.remaining_lease_us == 140 &&
         receipt.policy.access == DiskAccess::NoAllocate);
  renewal(current);
  db.Expect("SELECT CAST", {{"241"}});
  assert(db.store.Report(report, 73).status.code == Code::kNotFound);
  report.heartbeat_sn = 2;
  renewal(current);
  db.Expect("renewals=renewals+1", {}, "UPDATE 0");
  assert(db.store.Report(report, 73).status.code == Code::kNotFound);
  renewal(current);
  db.Expect("renewals=renewals+1", {}, "UPDATE 1");
  assert(db.store.Report(report, 73).remaining_lease_us == 2'000'000);
}
void Run() {
  Catalog db;
  DirectoryPages(db);
  ServiceLease(db);
  Registration(db);
}
}  // namespace kytestore::tests::coordinator_directory_contract
