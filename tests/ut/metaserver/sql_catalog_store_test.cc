#include <cassert>
#include <map>
#include <mutex>

#include "metaserver/row_codec.h"
#include "metaserver/sql/postgres_create.h"
#include "metaserver/sql_store.h"
#include "protocol/openmetrics_counters.h"
#include "ut/common/metaserver_fixture.h"
#include "ut/common/postgres_peer.h"
#include "ut/common/scripted_sql.h"

namespace kytestore::tests::sql_catalog_store {
using namespace kyte::meta;
using postgres_peer::Parameters;
using postgres_peer::Reply;
using Rows = kyte::metastore::SqlRows;
enum class Fault { None, DuplicateGroup, ExtraColumn, BadBody, ZeroColumns, HighWater, EmptyWater };

// Implement the record table and transaction/savepoint visibility that the scenarios observe. The mock
// sends real bytea wire results, including malformed rows a healthy PostgreSQL server would never return.
class Records {
 public:
  static std::vector<std::string> BinaryArray(std::string_view input) {
    auto word = [&] {
      assert(input.size() >= 4);
      uint32_t n = 0;
      for (unsigned char c : input.substr(0, 4)) n = n * 256 + c;
      input.remove_prefix(4);
      return n;
    };
    assert(word() == 1 && word() == 0 && word() == 17);
    const auto count = word();
    assert(word() == 1);
    std::vector<std::string> values;
    for (unsigned i = 0; i < count; ++i) {
      const auto length = word();
      assert(length <= input.size());
      values.emplace_back(input.substr(0, length));
      input.remove_prefix(length);
    }
    assert(input.empty());
    return values;
  }
  Reply Execute(std::string_view q, const Parameters& p) {
    std::lock_guard guard(mutex_);
    if (q.starts_with("BEGIN ")) {
      assert(p.empty());
      pending_ = committed_;
      return {"BEGIN"};
    }
    if (q == "COMMIT") {
      committed_ = pending_;
      return {"COMMIT"};
    }
    if (q == "ROLLBACK") return {"ROLLBACK"};
    if (q == "DISCARD ALL") return {"DISCARD ALL"};
    if (q.starts_with("SAVEPOINT ")) {
      saved_ = pending_;
      return {"SAVEPOINT"};
    }
    if (q.starts_with("ROLLBACK TO SAVEPOINT")) {
      pending_ = saved_;
      return {"ROLLBACK"};
    }
    const auto version = std::to_string(SqlMetadataStore::kPostgresSchemaVersion);
    if (q.find("SELECT body FROM public.ms_records") != q.npos) {
      assert(p.size() == 2 && p[0] == "7");
      auto row = committed_.find(*p[1]);
      std::optional<std::string> value;
      if (row != committed_.end()) value = fault == Fault::BadBody ? "bad" : row->second;
      return {"SELECT 1", {{"primary", version, value}}};
    }
    if (q.find("kyte_schema_versions") != q.npos) {
      if (q.find("enable_bitmapscan") != q.npos) return {"SELECT 1", {{"primary", version, "471", "off"}}};
      return {"SELECT 1", {{"primary", version}}};
    }
    if (q.find("statement_timestamp()") != q.npos) return {"SELECT 1", {{"471"}}};
    if (q.starts_with("WITH removed AS (DELETE FROM ms_records")) {
      assert(p.size() == 2 && p[0] == "7");
      Rows removed;
      for (auto& key : BinaryArray(*p[1]))
        if (pending_.erase(key)) removed.push_back({key});
      return {"SELECT " + std::to_string(removed.size()), removed};
    }
    if (q.starts_with("WITH idle AS")) {
      assert(p.size() == 11 && p[1] == "7");
      return {"SELECT 1", {{"1", "1"}}};
    }
    if (q.starts_with("WITH ready AS")) {
      assert(p.size() == 8 && p[0] == "{4,8}" && p[6] == "7");
      return {"SELECT 1", {{"4"}}};
    }
    if (q.starts_with("UPDATE ms_task_gc")) return {"UPDATE 1"};
    assert((!p.empty() && p[0] == "7") || q.starts_with("UPDATE ms_id_allocator"));
    if (q.starts_with("INSERT INTO ms_task_catalog_maintenance") ||
        q.starts_with("DELETE FROM ms_task_catalog_maintenance"))
      return {q.starts_with("INSERT") ? "INSERT 0 1" : "DELETE 1"};
    if (q.starts_with("INSERT INTO ms_records") && q.find("unnest(") != q.npos) {
      assert(p.size() == 3);
      auto keys = BinaryArray(*p[1]), bodies = BinaryArray(*p[2]);
      assert(!keys.empty() && keys.size() == bodies.size());
      for (size_t i = 0; i < keys.size(); ++i) {
        if (q.find("DO UPDATE") == q.npos && pending_.contains(keys[i])) return {"", {}, "23505"};
        pending_[keys[i]] = bodies[i];
      }
      return {"INSERT 0 " + std::to_string(keys.size())};
    }
    if (q.starts_with("INSERT INTO ms_id_allocator")) return {"INSERT 0 0"};
    if (q.starts_with("SELECT reserved_through")) {
      if (fault == Fault::EmptyWater) return {"SELECT 1", {Parameters{}}};
      return {"SELECT 1", {{fault == Fault::HighWater ? "18446744073709551615" : std::to_string(high_)}}};
    }
    if (q.starts_with("UPDATE ms_id_allocator")) {
      assert(p.size() == 3 && p[1] == "7");
      high_ = std::stoull(*p[0]);
      return {"UPDATE 1"};
    }
    if (q.starts_with("INSERT INTO ms_records")) {
      assert(p.size() == 3);
      auto [it, inserted] = pending_.emplace(*p[1], *p[2]);
      const bool upsert = q.find("DO UPDATE") != q.npos;
      if (upsert) it->second = *p[2];
      return {inserted || upsert ? "INSERT 0 1" : "INSERT 0 0"};
    }
    if (q.starts_with("DELETE FROM ms_records")) {
      assert(p.size() == 2);
      return {pending_.erase(*p[1]) ? "DELETE 1" : "DELETE 0"};
    }
    if (q.find("ms_task_") != q.npos && q.starts_with("SELECT ")) return {"SELECT 0"};
    if (q.starts_with("SELECT ") && q.find("FROM ms_records") != q.npos) {
      Rows rows;
      const bool point = q.starts_with("SELECT body");
      const bool keys = q.starts_with("SELECT record_key FROM");
      const bool range = q.find(" BETWEEN ") != q.npos;
      for (const auto& [key, value] : pending_) {
        bool match = range ? key >= *p[1] && key <= *p[2] : std::find(p.begin() + 1, p.end(), key) != p.end();
        if (!match) continue;
        auto& r = rows.emplace_back();
        if (!point) r.push_back(key);
        if (!keys) r.push_back(fault == Fault::BadBody ? "invalid" : value);
      }
      if (q.find(" DESC") != q.npos) std::reverse(rows.begin(), rows.end());
      if (range && rows.size() > std::stoul(*p[3])) rows.resize(std::stoul(*p[3]));
      if (q.find("SKIP LOCKED") != q.npos && rows.size() > 1) rows.resize(1);
      if (fault == Fault::DuplicateGroup && rows.size() == 2) rows[1] = rows[0];
      if (fault == Fault::ExtraColumn)
        for (auto& r : rows) r.emplace_back("extra");
      if (fault == Fault::ZeroColumns && !rows.empty())
        for (auto& r : rows) r.clear();
      return {"SELECT " + std::to_string(rows.size()), rows, {}, false, 17, true};
    }
    throw std::logic_error("unexpected catalog SQL: " + std::string(q));
  }
  std::atomic<Fault> fault{Fault::None};

 private:
  std::mutex mutex_;
  std::map<std::string, std::string> committed_, pending_, saved_;
  uint64_t high_ = 9;
};
static void AtomicCreation() {
  using namespace kyte::metastore;
  scripted_sql::Session ddl;
  ddl.Expect("OUT inserted boolean");
  assert(sql::PostgresCreate::Install(ddl).ok());
  ddl.Expect("to_regprocedure", {{"0"}});
  assert(sql::PostgresCreate::Verify(ddl).code == Code::kConflict);
  ddl.Expect("to_regprocedure", {{"1", "extra"}});
  assert(sql::PostgresCreate::Verify(ddl).code == Code::kConflict);
  ddl.Expect("to_regprocedure", {{"1"}});
  assert(sql::PostgresCreate::Verify(ddl).ok());
  BlobCreateRows rows;
  rows.operation = {{Table::Operation, 0, 9}, OperationRecord{}};
  rows.name = {{Table::Name, 0, 0, "name"}, uint64_t(85)};
  BlobRecord blob;
  blob.state.blob = {7, 85};
  rows.blob = {{Table::Blob, 85}, blob};
  rows.alias = {{Table::Alias, 85, 0, "name"}, uint64_t(85)};
  std::atomic<unsigned> calls{0};
  postgres_peer::Peer peer([&](std::string_view q, const Parameters& args) -> Reply {
    if (q == "DISCARD ALL") return {"DISCARD ALL"};
    assert(q.starts_with("CALL ") && args.size() == 10 && args.front() == "7" && std::stoull(*args.back()) > 0);
    size_t at = 1;
    for (const auto* row : {&rows.operation, &rows.name, &rows.blob, &rows.alias}) {
      assert(args[at] == RowCodec::Key(row->first));
      assert(RowCodec::Decode(7, *args[at], *args[at + 1]).index() == row->second.index());
      at += 2;
    }
    switch (++calls) {
      case 1:
        return {"CALL", {{"f"}}, {}, false, 16};
      case 2:
        return {"CALL", {{"?"}}, {}, false, 16};
      case 3:
        return {"CALL", {{"true"}}, {}, false, 16};
      case 4:
        return {"CALL", {{"t"}}};
      case 5:
        return {"CALL", {}, {}, true};
      default:
        return {"CALL", {{"t"}}, {}, false, 16};
    }
  });
  SqlMetadataStore store(peer.Options(), 7);
  assert(store.TryCreateBlob({8, 1000}, rows)->code == KYTESTORE_CLUSTER_MISMATCH);
  assert(store.TryCreateBlob({7, 0}, rows)->code == KYTESTORE_DEADLINE_EXCEEDED && !calls);
  Call call{7, 2'000'000};
  assert(!store.TryCreateBlob(call, rows));
  for (unsigned i = 2; i <= 5; ++i) {
    const auto result = store.TryCreateBlob(call, rows);
    assert(result && result->code == KYTESTORE_OUTCOME_UNKNOWN && calls == i);
  }
  assert(store.TryCreateBlob(call, rows)->ok() && calls == 6);
}
static void LeaseHeadBatches(SqlMetadataStore& store, const Call& call, Records& db) {
  const StoreKey first{Table::LeaseHead, 1, 0, "slots"}, gap{Table::LeaseHead, 1, 3, "slots"};
  const StoreKey last{Table::LeaseHead, 1, 4, "slots"}, tail{Table::LeaseHead, 1, UINT64_MAX, "slots"};
  const std::array keys{first, gap, last, tail};
  const LeaseHeadRecord original{"left", 7, {7, (uint64_t{1} << 48) | 9}}, next{"right", 5, original.head};
  auto seed = [&](Transaction& tx) -> Status {
    tx.PrefetchLeaseRows(keys);
    for (const auto& key : keys) assert(!tx.Find(key));
    tx.SaveLeaseRows({{first, original}, {last, original}}, {});
    return {};
  };
  assert(store.Run(call, true, seed).ok());
  auto load = [&](Transaction& tx) -> Status {
    tx.PrefetchLeaseRows(keys);
    assert(tx.Get<LeaseHeadRecord>(first)->fence == 7 && !tx.Find(gap));
    assert(tx.Get<LeaseHeadRecord>(last)->parent == "left" && !tx.Find(tail));
    return {};
  };
  for (auto fault : {Fault::DuplicateGroup, Fault::BadBody, Fault::ExtraColumn}) {
    db.fault = fault;
    assert(store.Run(call, true, load).code == KYTESTORE_CORRUPTION);
  }
  db.fault = Fault::None;
  // Simulate a concurrent insert in the middle of a batch. Roll back even the free prefix.
  auto collide = [&](Transaction& tx) -> Status {
    tx.SaveLeaseRows({{gap, next}, {last, next}}, {});
    return {};
  };
  assert(store.Run(call, true, collide).code == KYTESTORE_BUSY);
  auto transfer = [&](Transaction& tx) -> Status {
    assert(load(tx).ok());
    tx.SaveLeaseRows({{gap, next}}, {{first, next}});
    return {};
  };
  assert(store.Run(call, true, transfer).ok());
  auto verify = [&](Transaction& tx) -> Status {
    tx.PrefetchLeaseRows(keys);
    assert(tx.Get<LeaseHeadRecord>(first)->parent == "right");
    assert(tx.Get<LeaseHeadRecord>(gap)->head.low == original.head.low);
    assert(tx.Get<LeaseHeadRecord>(last)->parent == "left" && !tx.Find(tail));
    return {};
  };
  assert(store.Run(call, true, verify).ok());
}

static void BlobPointReads() {
  Records db;
  enum class Guard { Healthy, Standby, WrongSchema, LostTail };
  std::atomic<Guard> guard{Guard::Healthy};
  std::atomic<unsigned> probes{}, begins{};
  postgres_peer::Peer peer(
      [&](std::string_view sql, const Parameters& args) {
        auto reply = db.Execute(sql, args);
        if (sql.starts_with("BEGIN ")) ++begins;
        if (sql.find("SELECT body FROM public.ms_records") == sql.npos) return reply;
        ++probes;
        if (guard == Guard::Standby) reply.rows[0][0] = "read_only";
        if (guard == Guard::WrongSchema) reply.rows[0][1] = "0";
        if (guard == Guard::LostTail) {
          // The writer closed before the fallback transaction started. Never join this old row to a new Group.
          auto prior = std::get<BlobRecord>(RowCodec::Decode(7, *args[1], *reply.rows[0][2]));
          prior.active = 800;
          prior.state.capacity_bytes = 8192;
          reply.rows[0][2] = RowCodec::Encode(7, *args[1], prior);
        }
        return reply;
      },
      4);
  SqlMetadataStore store(peer.Options(), 7);
  meta_fixture::Fixture f(store, store, 7);
  const BlobId id{7, 101};
  const StoreKey key{Table::Blob, id.low};
  BlobRecord b;
  b.state.blob = id;
  b.state.capacity_bytes = 4096;
  b.state.map_version = 5;
  b.state.replica_count = 3;
  auto put = [&] {
    assert(store
               .Run(f.call, true,
                    [&](Transaction& tx) -> Status {
                      tx.Put(key, b);
                      if (b.active) {
                        GroupRecord g;
                        g.state = GroupState::Active;
                        g.chunk.plan.key.chunk_id = b.active;
                        g.confirmed = 37;
                        tx.Put({Table::Group, b.active}, g);
                      }
                      return {};
                    })
               .ok());
  };
  BlobState state;
  assert(f.a->StatBlob({7, 0}, id, state).code == KYTESTORE_DEADLINE_EXCEEDED);
  assert(f.a->StatBlob({8, 1000}, id, state).code == KYTESTORE_CLUSTER_MISMATCH);
  assert(f.a->StatBlob(f.call, {8, id.low}, state).code == KYTESTORE_INVALID_ARGUMENT);
  assert(!begins && !probes);
  assert(f.a->StatBlob(f.call, id, state).code == KYTESTORE_NOT_FOUND);
  put();
  begins = probes = 0;
  assert(f.a->StatBlob(f.call, id, state).ok() && state.capacity_bytes == 4096 && !state.open_tail);
  bool same = false;
  BlobReadMap map;
  assert(f.a->ReadMapIfChanged(f.call, {id, 0, 0, 5}, map, same).ok() && same);
  assert(probes == 2 && !begins);
  for (auto fault : {Guard::Standby, Guard::WrongSchema}) {
    guard = fault;
    kyte::control::ReplyHint hint;
    auto call = f.call;
    call.reply_hint = &hint;
    assert(f.a->StatBlob(call, id, state).code == KYTESTORE_UNAVAILABLE && !state.blob.low);
    assert(hint.scope == kyte::control::FailureScope::Dependency);
    assert(f.a->ReadMapIfChanged(call, {id, 0, 0, 5}, map, same).code == KYTESTORE_UNAVAILABLE && !same);
  }
  guard = Guard::Healthy;
  db.fault = Fault::BadBody;
  assert(f.a->StatBlob(f.call, id, state).code == KYTESTORE_CORRUPTION && !begins);
  db.fault = Fault::None;
  guard = Guard::LostTail;
  assert(f.a->StatBlob(f.call, id, state).ok() && !state.open_tail && state.capacity_bytes == 4096 && begins == 1);
  guard = Guard::Healthy;
  b.active = 801;
  put();
  probes = begins = 0;
  for (int i = 0; i < 2; ++i) {
    assert(f.a->StatBlob(f.call, id, state).ok() && state.open_tail && state.open_tail->checkin_length == 37);
  }
  // The first active lookup falls back, subsequent ones go straight to the authoritative transaction.
  assert(probes == 1 && begins == 2);
  b.active = 0;
  put();
  assert(f.a->StatBlob(f.call, id, state).ok() && !state.open_tail && probes == 1);
  assert(f.a->StatBlob(f.call, id, state).ok() && probes == 2);
  b.deleted = true;
  put();
  assert(f.a->StatBlob(f.call, id, state).code == KYTESTORE_NOT_FOUND && !state.blob.low);
  b.deleted = false;
  ++b.state.blob.low;
  put();
  assert(f.a->StatBlob(f.call, id, state).code == KYTESTORE_CORRUPTION);
}

int Entry(int, char**) {
  BlobPointReads();
  AtomicCreation();
  Records db;
  postgres_peer::Peer peer([&](auto q, const auto& p) { return db.Execute(q, p); }, 4);
  SqlMetadataStore store(peer.Options(), 7);
  Call call{7, 3'000'000};
  const StoreKey a{Table::Sequence, 0, 0, "a"}, b{Table::Sequence, 0, 0, "b"};
  const std::array<StoreKey, 2> keys{a, b};
  const std::array<uint64_t, 2> group_ids{19, 17};
  auto write = store.Run(call, true, [&](Transaction& tx) -> Status {
    assert(!tx.Find(a));
    assert(tx.InsertIfAbsent(a, uint64_t(12)) && !tx.InsertIfAbsent(a, uint64_t(13)));
    tx.Put(b, uint64_t(2));
    assert((tx.ExistingKeys(keys) == std::vector<bool>{true, true}));
    tx.DiscardWrites();
    assert(!tx.Find(a) && !tx.Find(b));
    tx.Put(a, uint64_t(24));
    for (auto id : group_ids) {
      GroupRecord group;
      group.chunk.plan.key.chunk_id = id;
      tx.Put({Table::Group, id}, group);
    }
    return {};
  });
  assert(write.ok());
  const auto read = [&](Transaction& tx) -> Status {
    assert(tx.DerivedTaskIndexes() && tx.NowMicros() == 471);
    assert((tx.ExistingKeys(keys) == std::vector<bool>{true, false}));
    auto page = tx.Range(a, b, 2, true);
    assert(page.size() == 1 && std::get<uint64_t>(page.front().second) == 24);
    assert(tx.Keys(a, b, 1, false) == std::vector<StoreKey>{a});
    assert(*tx.Get<uint64_t>(a) == 24 && !tx.Find(b));
    auto groups = tx.ReadGroups(group_ids);
    assert(groups.size() == 2 && groups[0].chunk.plan.key.chunk_id == 19 && groups[1].chunk.plan.key.chunk_id == 17);
    assert(tx.ReadBytes() > 0);
    return {};
  };
  std::optional<StoreRow> value;
  assert(store.ReadOne(call, a, value).ok() && std::get<uint64_t>(*value) == 24);
  assert(store.ReadOne(call, b, value).ok() && !value);
  assert(store.ReadOne({7, 0}, a, value).code == KYTESTORE_DEADLINE_EXCEEDED && !value);
  assert(store.ReadOne({8, 1000}, a, value).code == KYTESTORE_CLUSTER_MISMATCH && !value);
  db.fault = Fault::BadBody;
  assert(store.ReadOne(call, a, value).code == KYTESTORE_CORRUPTION && !value);
  db.fault = Fault::None;
  assert(store.ReadMapSnapshot(call, read).ok());
  assert(store.Background(call, false, read).ok());
  // Neither a point read nor a projected scan may expose a partial row from the failed snapshot.
  for (auto malformed : {Fault::ExtraColumn, Fault::ZeroColumns}) {
    db.fault = malformed;
    const auto point = store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
      tx.Find(a);
      return {};
    });
    assert(point.code == KYTESTORE_CORRUPTION);
    for (bool keys_only : {false, true}) {
      const auto scan = store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
        if (keys_only)
          tx.Keys(a, b, 2, false);
        else
          tx.Range(a, b, 2, false);
        return {};
      });
      assert(scan.code == KYTESTORE_CORRUPTION);
    }
    db.fault = Fault::None;
    assert(store.ReadMapSnapshot(call, read).ok());
  }
  for (auto fault : {Fault::DuplicateGroup, Fault::ExtraColumn, Fault::ZeroColumns, Fault::BadBody}) {
    db.fault = fault;
    const auto status = store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
      tx.ReadGroups(group_ids);
      return {};
    });
    assert(status.code == KYTESTORE_CORRUPTION);
  }
  db.fault = Fault::None;
  assert(store.ReadMapSnapshot(call, read).ok());
  assert(store
             .Run(call, false,
                  [&](Transaction& tx) -> Status {
                    tx.Put(a, uint64_t(3));
                    return {};
                  })
             .code == KYTESTORE_CONFLICT);
  IdRange range;
  assert(store.ReserveIds(call, IdKind::Blob, 3, range).ok() && range.remaining == 3 && range.Take() == 10);
  db.fault = Fault::HighWater;
  assert(store.ReserveIds(call, IdKind::Blob, 1, range).code == KYTESTORE_METADATA_LIMIT_EXCEEDED && !range.remaining);
  db.fault = Fault::EmptyWater;
  assert(store.ReserveIds(call, IdKind::Blob, 1, range).code == KYTESTORE_CORRUPTION && !range.remaining);
  db.fault = Fault::None;
  assert(store.ReserveIds(call, IdKind::Blob, 1, range).ok() && range.Take() == 13);
  const auto empty = [&](Transaction& tx) -> Status {
    assert(tx.ReadyPage({Table::Ready, 1}, {Table::Ready, 2}, 3, 0).empty());
    assert(tx.NowMicros() == 471);
    assert(tx.Range({Table::Group, 21}, {Table::Group, 19}, 2).empty());
    return {};
  };
  assert(store.RunGcPage(call, empty).ok());
  assert(store.RunWorkClaim(call, empty).ok());
  assert(store.RunUnitReceipts(call, empty).ok());
  assert(store.RunCatalogMaintenance(call, empty).ok());
  assert(store.RunWriterPublication(call, empty).ok());
  assert(store.RunWorkResult(call, empty).ok());
  const StoreKey first{Table::Group, 17}, second{Table::Group, 19};
  const std::array<StoreKey, 2> groups{first, second};
  assert(store
             .RunWorkResult(call,
                            [&](Transaction& tx) -> Status {
                              auto records = tx.ReadGroups(group_ids);
                              tx.SaveGroups(records);
                              tx.SaveGroups(records);
                              assert(tx.PrefetchWorkRows(Table::Group, groups, false).empty());
                              assert(tx.Get<GroupRecord>(first)->chunk.plan.key.chunk_id == 17);
                              return {};
                            })
             .ok());
  assert(peer.prepared == 1);
  assert(store
             .RunWorkClaim(call,
                           [&](Transaction& tx) -> Status {
                             assert(tx.PrefetchWorkRows(Table::Group, groups, true) == std::vector<StoreKey>{second});
                             return {};
                           })
             .ok());
  const StoreKey newrow{Table::Sequence, 0, 0, "new"};
  const StoreKey expiry{Table::SessionExpiry, 22, 4};
  assert(store
             .Run(call, true,
                  [&](Transaction& tx) -> Status {
                    tx.InsertNew({{newrow, uint64_t(55)}, {expiry, uint64_t(2)}});
                    assert(*tx.Get<uint64_t>(newrow) == 55);
                    tx.Erase(expiry);
                    tx.Erase(newrow);
                    assert(!tx.Find(newrow));
                    return {};
                  })
             .ok());
  assert(store
             .RunWriterPublication(call,
                                   [&](Transaction& tx) -> Status {
                                     assert(tx.CloseIdleSession(4, {22, 8, false}));
                                     assert(tx.Get<SessionRecord>({Table::Session, 4})->closed);
                                     assert(!tx.CloseIdleSession(4, {22, 8, true}));
                                     return {};
                                   })
             .ok());
  assert(
      store
          .RunGcPage(
              call,
              [&](Transaction& tx) -> Status {
                const std::string kind(1, char(Table::Session));
                StorePage due{{{Table::GcDue, 22, 4, kind}, uint64_t(8)}, {{Table::GcDue, 23, 8, kind}, uint64_t(1)}};
                assert(tx.CollectIdleSessions(due) == 1 && due.size() == 1 && due[0].first.index == 8);
                auto later = due[0].first;
                later.owner = 65;
                tx.RescheduleCatalog(due.front().first, later, 4);
                tx.EraseGroupKeys(groups, 4);
                assert(!tx.Find(first) && !tx.Find(second));
                return {};
              })
          .ok());
  assert(store
             .Run(call, false,
                  [&](Transaction& tx) -> Status {
                    assert(tx.Range({Table::Mapping}, {Table::GcState}, 8).empty());
                    assert(tx.Keys({Table::Mapping}, {Table::GcState}, 8, true).empty());
                    return {};
                  })
             .ok());
  LeaseHeadBatches(store, call, db);
  kyte::protocol::OpenMetricsCounters metrics;
  store.Metrics(metrics);
  assert(metrics.Finish().find("pool=\"physical\"") != std::string::npos);
  return 0;
}
}  // namespace kytestore::tests::sql_catalog_store
