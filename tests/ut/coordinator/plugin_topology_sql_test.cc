#include <atomic>
#include <map>
#include <mutex>

#include "coordinator/sql/store.h"
#include "coordinator/topology/record.h"
#include "ut/common/plugin_topology_contract.h"
#include "ut/common/postgres_peer.h"
#include "ut/common/resource_topology_contract.h"

namespace kytestore::tests::plugin_topology_sql {
using namespace kyte::coordinator;
using postgres_peer::Parameters;
using postgres_peer::Reply;
class Catalog {
 public:
  Reply Answer(std::string_view sql, const Parameters& p) {
    std::lock_guard guard(mutex_);
    if (sql.starts_with("BEGIN ")) {
      snapshot = sql == "BEGIN ISOLATION LEVEL REPEATABLE READ";
      assert(snapshot || sql == "BEGIN ISOLATION LEVEL SERIALIZABLE");
      work_ = rows_;
      return {"BEGIN"};
    }
    if (sql == "ROLLBACK" || sql == "DISCARD ALL") return {std::string(sql.substr(0, sql.find(' ')))};
    if (sql == "COMMIT") {
      if (abort_commit.exchange(false)) return {"", {}, "40001"};
      rows_ = work_;
      return {"COMMIT"};
    }
    if (sql.starts_with("SELECT CASE")) return {"SELECT 1", {{"primary"}}};
    if (sql.starts_with("SELECT CAST")) return {"SELECT 1", {{std::to_string(now.load())}}};
    assert(sql.find("rs_plugin_topology") != sql.npos && p.size() >= 2 && p[0] == "42");
    const auto& key = *p[1];
    if (sql.starts_with("INSERT") || sql.starts_with("DELETE")) assert(!snapshot);
    if (sql.starts_with("INSERT")) {
      if (fail_write_after && --fail_write_after == 0) return {"", {}, "XX000"};
      work_[key] = *p.at(2);
      return {"INSERT 0 1"};
    }
    if (sql.starts_with("DELETE")) {
      work_.erase(key);
      return {"DELETE 1"};
    }
    assert(sql.starts_with("SELECT value_bytes") || sql.starts_with("SELECT record_key,value_bytes"));
    Reply result{"SELECT", {}, "", false, 17, true};
    if (p.size() == 2) {
      auto it = work_.find(key);
      if (it != work_.end()) result.rows.push_back({it->second});
      if (null_cell.exchange(false)) result.rows = {{std::nullopt}};
    } else {
      assert(p.size() == 3);
      if (key.ends_with("m")) ++scans;
      if (null_cell.exchange(false)) return {"SELECT", {{key, std::nullopt}}, "", false, 17, true};
      for (auto it = work_.lower_bound(key); it != work_.end() && it->first < *p[2]; ++it)
        result.rows.push_back({it->first, it->second});
    }
    return result;
  }
  void Damage(const std::string& key, const std::string& value) {
    std::lock_guard lock(mutex_);
    rows_[key] = value;
  }
  std::atomic<unsigned> scans{0};             // Range scans across all member records.
  std::atomic<bool> snapshot{false};          // The last transaction used one repeatable-read membership snapshot.
  std::atomic<bool> abort_commit{true};       // Force a serialization abort on the first join.
  std::atomic<bool> null_cell{false};         // Simulate a corrupt returned record.
  std::atomic<unsigned> fail_write_after{0};  // Reject the Nth INSERT within a batch once.
  std::atomic<uint64_t> now{2000};            // Store clock in microseconds.
 private:
  std::mutex mutex_;
  std::map<std::string, std::string> work_, rows_;
};
static void MisplacedMember(Catalog& db, SqlCoordinatorStore& first, SqlCoordinatorStore& second) {
  using namespace kyte::coordinator::topology;
  Request member{Op::Join, 42, 1, "misplaced-member", 2, std::string(32, 'a'), {0, 1, 8123, 0, 0, 0}, 100};
  topology::Reply out;
  assert(first.PluginTopology(member, out).ok() && out.member.sdk_id == 1);
  member.incarnation.assign(32, 'b');
  ++member.member.port;
  member.member.shard_id = 1;
  assert(second.PluginTopology(member, out).ok() && out.member.sdk_id == 2);

  // A valid but misplaced expired value in row 1 must never authorize deletion of live row 2.
  Record expired{out.member, member.incarnation, 1, db.now.load(), 0};
  db.Damage(Directory::Prefix(member) + "m00000000000000000001", RecordCodec::Store(expired));
  auto request = member;
  request.op = Op::List;
  const auto list = first.PluginTopology(request, out);
  request.op = Op::Join;
  request.incarnation.assign(32, 'c');
  ++request.member.port;
  const auto join = first.PluginTopology(request, out);
  assert(second.PluginTopology(member, out).ok() && out.member.sdk_id == 2);
  assert(list.code == Code::kCorruption && join.code == Code::kCorruption);
}
static void ResourceFaults(Catalog& db, SqlCoordinatorStore& first, SqlCoordinatorStore& second) {
  using namespace kyte::coordinator::resources;
  Request read{42, 1, "resource-faults"};
  resources::Reply reply;
  auto seed = read;
  seed.id = "seed";
  seed.changes = {{5, "", "B"}, {6, "", "B"}, {7, "", "B"}};
  assert(first.ResourceTopology(seed, reply).ok());
  auto move = read;
  move.id = "move";
  move.revision = 1;
  move.changes = {{5, "B", "A"}, {6, "B", "A"}, {7, "B", "A"}};
  db.fail_write_after = 3;
  assert(!first.ResourceTopology(move, reply).ok() && !db.fail_write_after);
  assert(second.ResourceTopology(read, reply).ok() && reply.revision == 1 &&
         reply.groups == std::vector<std::string>{"B"});
  for (const auto& e : reply.entries) assert(e.group == "B");
  db.abort_commit = true;
  assert(second.ResourceTopology(move, reply).ok() && reply.revision == 2 && !db.abort_commit);
  assert(first.ResourceTopology(move, reply).ok() && reply.revision == 2);
  const auto scope = resources::Directory::Prefix(read);
  db.Damage(scope + "imove", "damaged");
  assert(first.ResourceTopology(move, reply).code == Code::kCorruption);
  db.Damage(scope + ResourceKey(5), "invalid");
  assert(first.ResourceTopology(read, reply).code == Code::kCorruption);
  move.id = "damaged-record";
  move.revision = 2;
  assert(first.ResourceTopology(move, reply).code == Code::kCorruption);
  db.Damage(scope + GroupKey("A"), "missing-marker");
  assert(second.ResourceTopology(read, reply).code == Code::kCorruption);
  db.Damage(scope + "v", "V1/invalid");
  assert(first.ResourceTopology(read, reply).code == Code::kCorruption);
}
static void PositionHandoff(Catalog& db, SqlCoordinatorStore& a, SqlCoordinatorStore& b) {
  using topology::Op;
  using topology::Request;
  Request writer{Op::Join, 42, 11, "live-positions", UINT16_MAX, std::string(32, 'd'), {0, 1, 9001, 1, 0, 0}, 1000};
  topology::Reply reply;
  assert(a.PluginTopology(writer, reply).ok());
  Request list{Op::List, 42, 11, writer.group, writer.shards};
  Request update{Op::PositionUpdate, 42, 11, writer.group, writer.shards, writer.incarnation};
  update.member.sdk_id = 1;
  update.member.shard_id = 1;
  update.sequence = 9;
  update.position_state = KYTESTORE_POSITION_READY;
  db.fail_write_after = 2;
  assert(!a.PluginTopology(update, reply).ok() && !db.fail_write_after);
  assert(b.PluginTopology(list, reply).ok() && reply.revision == 1 && reply.positions.empty());
  db.abort_commit = true;
  assert(b.PluginTopology(update, reply).ok() && !db.abort_commit);
  assert(a.PluginTopology(update, reply).ok());
  auto poll = writer;
  poll.op = Op::Renew;
  poll.member.sdk_id = 1;
  auto refresh = [&](uint64_t previous, uint64_t expected) {
    poll.known_revision = previous;
    ++poll.sequence;
    assert(a.PluginTopology(poll, reply).ok());
    a.AttachRoutes(poll, reply);
    assert(reply.revision == expected);
  };
  refresh(1, 2);
  assert(reply.positions.size() == 1 && reply.positions.front().epoch == 9);
  update.position_state = KYTESTORE_POSITION_WITHDRAWN;
  assert(b.PluginTopology(update, reply).ok() && a.PluginTopology(update, reply).ok());
  refresh(2, 3);
  assert(reply.positions.size() == 1 && reply.positions.front().state == KYTESTORE_POSITION_WITHDRAWN);
  update.position_state = KYTESTORE_POSITION_READY;
  assert(a.PluginTopology(update, reply).code == Code::kConflict);
  ++update.sequence;
  assert(a.PluginTopology(update, reply).ok());
  update.position_state = KYTESTORE_POSITION_WITHDRAWN;
  --update.sequence;
  assert(b.PluginTopology(update, reply).code == Code::kConflict);
  update.member.shard_id = UINT16_MAX - 1;
  assert(b.PluginTopology(update, reply).ok());
  refresh(3, 5);
  assert(reply.positions.size() == 2 && reply.positions[0].epoch == 10 &&
         reply.positions[1].shard_id == UINT16_MAX - 1);
  refresh(5, 5);
  assert(reply.positions.empty() && reply.members.empty());
  update.incarnation.assign(32, 'e');
  assert(b.PluginTopology(update, reply).code == Code::kConflict);
  update.incarnation = writer.incarnation;
  poll.op = Op::Leave;
  poll.known_revision = 0;
  assert(b.PluginTopology(poll, reply).ok());
  assert(a.PluginTopology(update, reply).code == Code::kClosed);
  assert(a.PluginTopology(list, reply).ok() && reply.revision == 6 && reply.positions.empty());

  // Expiry hides temporary claims immediately. A later join prunes the
  // pages, including positions outside the member's preferred set.
  writer.incarnation.assign(32, 'e');
  assert(a.PluginTopology(writer, reply).ok());
  update.incarnation = writer.incarnation;
  update.member.sdk_id = reply.member.sdk_id;
  assert(b.PluginTopology(update, reply).ok());
  auto now = db.now.load();
  db.now = now + 1000000;
  assert(a.PluginTopology(update, reply).code == Code::kClosed);
  assert(b.PluginTopology(list, reply).ok() && reply.positions.empty());
  writer.incarnation.assign(32, 'f');
  writer.member.read_only = 1;
  assert(a.PluginTopology(writer, reply).ok());
  update.member.sdk_id = reply.member.sdk_id;
  update.incarnation = writer.incarnation;
  assert(b.PluginTopology(update, reply).code == Code::kConflict);
  assert(a.PluginTopology(list, reply).ok() && reply.positions.empty());
  db.Damage(topology::Directory::Prefix(list) + "h/positions", "KTP1/7/1");
  assert(a.PluginTopology(list, reply).code == Code::kCorruption);
  db.now = now;
}
static void ConditionalRoutes(Catalog& db, SqlCoordinatorStore& a, SqlCoordinatorStore& b) {
  using topology::Op;
  using topology::Request;
  const auto start = db.now.load();
  Request reader{Op::Join, 42, 11, "cache-check", 1, std::string(32, 'a'), {0, 1, 9001, 0, 1, 0}, 1000};
  auto writer = reader;
  writer.incarnation.assign(32, 'b');
  writer.member.read_only = 0;
  writer.member.port++;
  writer.ttl_ms = 10;
  topology::Reply reply;
  assert(a.PluginTopology(reader, reply).ok());
  reader.op = Op::Renew;
  reader.member.sdk_id = 1;
  reader.known_revision = 1;
  const auto heartbeat = [&] {
    ++reader.sequence;
    assert(a.PluginTopology(reader, reply).ok());
    assert(!db.snapshot && reply.remaining_ms == reader.ttl_ms);
    a.AttachRoutes(reader, reply);
  };
  heartbeat();
  assert(reply.revision == 1 && reply.members.empty());
  auto scans = db.scans.load();
  for (unsigned i = 0; i < 10; ++i) {
    heartbeat();
    assert(reply.revision == 1 && reply.members.empty() && reply.masks.empty());
  }
  assert(db.scans == scans);  // Renewals never enumerate members on an unchanged, unexpired snapshot.

  assert(b.PluginTopology(writer, reply).ok());
  scans = db.scans.load();  // Join itself enumerated the group to reject conflicting writers.
  writer.member.sdk_id = reply.member.sdk_id;
  heartbeat();
  assert(db.scans == scans + 1 && reply.revision == 2 && reply.members.size() == 2);
  reader.known_revision = reply.revision;
  // Renew a different member on a second Coordinator. At the original
  // expiry the first Coordinator must recheck but not send identical routes.
  db.now = start + 5000;
  writer.op = Op::Renew;
  writer.sequence = 1;
  assert(b.PluginTopology(writer, reply).ok());
  db.now = start + 10000;
  heartbeat();
  assert(db.scans == scans + 2 && reply.revision == 2 && reply.members.empty());
  db.now = start + 14999;
  heartbeat();
  assert(db.scans == scans + 2 && reply.revision == 2);
  db.now = start + 15000;
  heartbeat();
  assert(db.scans == scans + 3 && reply.revision == 3 && reply.members.size() == 1);
  reader.known_revision = reply.revision;
  // A delayed Leave cleans an already invisible row without counting it twice.
  writer.op = Op::Leave;
  assert(b.PluginTopology(writer, reply).ok() && b.PluginTopology(writer, reply).ok());
  heartbeat();
  assert(reply.revision == 3 && reply.members.empty());

  writer.op = Op::Join;
  writer.incarnation.assign(32, 'c');
  writer.member.sdk_id = writer.sequence = 0;
  assert(b.PluginTopology(writer, reply).ok() && reply.member.sdk_id == 3);
  writer.member.sdk_id = 3;
  heartbeat();
  assert(reply.revision == 4 && reply.members.back().sdk_id == 3);
  writer.op = Op::Leave;
  assert(b.PluginTopology(writer, reply).ok());
  reader.known_revision = 4;
  heartbeat();
  assert(reply.revision == 5 && reply.members.size() == 1);
  const auto prefix = topology::Directory::Prefix(reader);
  db.Damage(prefix + "h/left", "KTL1/3");
  reader.op = Op::List;
  reader.known_revision = 0;
  assert(a.PluginTopology(reader, reply).code == Code::kCorruption);
  db.Damage(prefix + "h/left", "KTL1/4");
  assert(a.PluginTopology(reader, reply).code == Code::kCorruption);
  db.now = start;
}
static void PlacementRecords() {
  using namespace kyte::coordinator::topology;
  Record writer{{1, 1, 8123, 0, 0, 255}, std::string(32, 'b'), 2, 6000, 0};
  Record decoded{};
  writer.mask = std::string("\1\0\1", 3);
  const auto multi = RecordCodec::Store(writer);
  assert(RecordCodec::Load(multi, decoded) && decoded.mask == writer.mask && decoded.member.capabilities == 255);
  writer.mask.clear();
  writer.member.capabilities = 0;
  const auto single = RecordCodec::Store(writer);
  assert(RecordCodec::Load(single, decoded) && decoded.mask.empty() && !decoded.member.capabilities);
  assert(!RecordCodec::Load(single.substr(0, single.rfind('\t')), decoded));
  assert(!RecordCodec::Load(single + 'x', decoded));
  assert(!RecordCodec::Load(single + char{0}, decoded));
  assert(!RecordCodec::Load(single + std::string(MaskBytes(UINT16_MAX) + 2, 0), decoded));
  writer.member.read_only = 2;
  assert(!RecordCodec::Load(RecordCodec::Store(writer), decoded));
}
void Run() {
  PlacementRecords();
  Catalog db;
  postgres_peer::Peer peer([&](auto q, const auto& p) { return db.Answer(q, p); }, 2);
  SqlCoordinatorStore a(peer.Options(), 42), b(peer.Options(), 42);
  PluginTopologyContract(a, b);
  ConditionalRoutes(db, a, b);
  PositionHandoff(db, a, b);
  MisplacedMember(db, a, b);
  ResourceTopologyContract(a, b);
  ResourceFaults(db, a, b);
  topology::Request r{};
  r.op = topology::Op::Join;
  r.cluster = 42;
  r.ns = 1;
  r.group = "faults";
  r.shards = 2;
  r.incarnation.assign(32, 'a');
  r.ttl_ms = 2;
  r.member = {0, 1, 8123, 0, 0, 0};
  topology::Reply out;
  assert(a.PluginTopology(r, out).ok() && out.member.sdk_id == 1);
  auto moved = r;
  moved.member.port++;
  assert(b.PluginTopology(moved, out).code == Code::kConflict);
  moved = r;
  moved.incarnation.assign(32, 'b');
  assert(b.PluginTopology(moved, out).code == Code::kAlreadyExists);
  db.now = 4000;
  assert(b.PluginTopology(r, out).code == Code::kClosed);
  assert(b.PluginTopology(moved, out).ok() && out.member.sdk_id == 2);
  auto list = r;
  list.op = topology::Op::List;
  assert(a.PluginTopology(list, out).ok() && db.snapshot && out.members.size() == 1);
  assert(b.PluginTopology(moved, out).ok() && !db.snapshot && out.member.sdk_id == 2);
  db.null_cell = true;
  assert(a.PluginTopology(list, out).code == Code::kCorruption);
  const auto prefix = topology::Directory::Prefix(r);
  const auto member_key = prefix + "m00000000000000000002";
  topology::Record malformed{{2, 1, 8123, 0, 0, 0}, "damaged-incarnation", 2, 6000, 0};
  db.Damage(member_key, topology::RecordCodec::Store(malformed));
  assert(b.PluginTopology(list, out).code == Code::kCorruption);
  malformed.incarnation = moved.incarnation;
  malformed.ttl_ms = UINT32_MAX;
  db.Damage(member_key, topology::RecordCodec::Store(malformed));
  assert(b.PluginTopology(list, out).code == Code::kCorruption);
  db.Damage(member_key, "incomplete");
  assert(b.PluginTopology(list, out).code == Code::kCorruption);
  assert(b.PluginTopology(moved, out).code == Code::kCorruption);
  db.Damage(prefix + "i" + r.incarnation, "3");
  assert(a.PluginTopology(r, out).code == Code::kCorruption);
  db.Damage(prefix + "h", "KTG1/65536/4");
  assert(a.PluginTopology(list, out).code == Code::kCorruption);
}
}  // namespace kytestore::tests::plugin_topology_sql
