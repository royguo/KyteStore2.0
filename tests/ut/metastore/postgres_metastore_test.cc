#include <libpq-fe.h>
#include <sys/socket.h>

#include <array>
#include <barrier>
#include <cassert>
#include <chrono>
#include <future>
#include <iostream>
#include <map>
#include <thread>

#include "coordinator/store.h"
#include "metaserver/background/work_claim.h"
#include "metaserver/metadata_gc.h"
#include "metaserver/row_codec.h"
#include "metaserver/sql/physical_tasks.h"
#include "metastore/provider.h"
#include "metastore/sql.h"
#include "ut/common/active_group_fixture.h"
#include "ut/common/metaserver_fixture.h"
#include "ut/common/plugin_topology_contract.h"
#include "ut/common/postgres_test_hooks.h"
#include "ut/common/resource_topology_contract.h"
#include "ut/common/sql_transactions.h"
#include "ut/common/stderr_capture.h"

namespace kytestore::tests::postgres_metastore_driver {
using namespace kyte::metastore;
using namespace meta_fixture;
thread_local bool lose_commit_reply = false;
static thread_local bool lose_create_reply = false;
thread_local unsigned* command_count = nullptr;
thread_local unsigned* begin_count = nullptr;
struct BatchCalls {
  unsigned prepares = 0;    // Server-side Parse requests made by the caller under observation.
  unsigned executions = 0;  // Named three-parameter writes made by that caller.
};
static thread_local BatchCalls* batch_calls = nullptr;

static void PreparedCatalogWrites(MetaStoreOptions config) {
  config.pool_size = 1;
  constexpr uint64_t scope = 7473;
  const Call call{scope, 3'000'000};
  SqlMetadataStore store(config, scope), peer(config, scope);
  const StoreKey first{Table::Name, 0, 0, "first"}, second{Table::Name, 0, 0, "second"},
      third{Table::Name, 0, 0, "third"}, sibling{Table::Name, 0, 0, "sibling"};
  const auto insert = [&](StorePage rows) {
    return store.Run(call, true, [&](Transaction& tx) -> Status {
      tx.InsertNew(std::move(rows));
      return {};
    });
  };
  BatchCalls calls;
  batch_calls = &calls;
  Ok(insert({}));
  assert(!calls.prepares && !calls.executions);
  Ok(insert({{first, uint64_t(1)}}));
  Ok(insert({{second, uint64_t(2)}, {third, uint64_t(3)}}));
  assert(calls.prepares == 1 && calls.executions == 2);
  // The sibling comes first. A later duplicate must roll back the whole named write, including the sibling.
  assert(insert({{sibling, uint64_t(4)}, {first, uint64_t(5)}}).code == KYTESTORE_CORRUPTION);
  Ok(peer.Run(call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Find(sibling) && tx.Required<uint64_t>(first) == 1 && tx.Required<uint64_t>(third) == 3);
    return {};
  }));
  // Rollback resets the backend. A lost COMMIT reply retires it and never replays the statement implicitly.
  lose_commit_reply = true;
  assert(insert({{sibling, uint64_t(4)}}).code == KYTESTORE_OUTCOME_UNKNOWN && !lose_commit_reply);
  assert(calls.prepares == 2 && calls.executions == 4);
  Ok(peer.Run(call, false, [&](Transaction& tx) -> Status {
    assert(tx.Required<uint64_t>(sibling) == 4);
    return {};
  }));
  Ok(insert({{{Table::Name, 0, 0, "after-reconnect"}, uint64_t(6)}}));
  assert(calls.prepares == 3 && calls.executions == 5);
  batch_calls = nullptr;

  // A guarded writer has no business savepoint. A partial rollback must fail the transaction,
  // including an already inserted row. A peer can then commit the same key cleanly.
  const StoreKey tentative{Table::Name, 0, 0, "tentative-publication"};
  assert(store
             .RunWriterPublication(call,
                                   [&](Transaction& tx) -> Status {
                                     tx.InsertNew({{tentative, uint64_t(7)}});
                                     tx.DiscardWrites();
                                     return {};
                                   })
             .code == KYTESTORE_INTERNAL);
  Ok(peer.Run(call, true, [&](Transaction& tx) -> Status {
    assert(!tx.Find(tentative) && tx.InsertIfAbsent(tentative, uint64_t(8)));
    return {};
  }));
}

static void PreparedBinaryColumns(MetaStoreOptions config) {
  config.pool_size = 1;
  SqlPool pool(config);
  std::unique_ptr<SqlSession> db;
  Ok(pool.Acquire(db));
  Ok(db->Admin("CREATE TABLE batch_probe(scope NUMERIC(20),k BYTEA,v BYTEA NOT NULL,PRIMARY KEY(scope,k))"));
  db.reset();
  const SqlKeyValueStatement insert("INSERT INTO batch_probe(scope,k,v)");
  const SqlKeyValueStatement upsert("INSERT INTO batch_probe(scope,k,v)",
                                    " ON CONFLICT(scope,k) DO UPDATE SET v=excluded.v");
  const std::string binary("\0\xff'?", 4);
  const SqlKeyValue initial[]{{"", binary}, {binary, ""}};
  const SqlKeyValue updated[]{{binary, "changed"}};
  constexpr uint64_t scope = UINT64_MAX;
  Ok(pool.Acquire(db));
  assert(db->WriteKeyValues(insert, scope, initial).code == Code::kConflict);
  Ok(db->Begin());
  Ok(db->WriteKeyValues(insert, scope, initial));
  SqlRows rows;
  Ok(db->QueryBytes("SELECT v FROM batch_probe WHERE scope=? AND k=?", {scope, SqlBytes{binary}}, rows));
  assert(rows.size() == 1 && rows[0][0] == "");
  Ok(db->WriteKeyValues(upsert, scope, updated));
  Ok(db->CommitTransactionLocal());
  db.reset();
  Ok(pool.Acquire(db));
  Ok(db->Begin());
  Ok(db->WriteKeyValues(upsert, scope, updated));
  Ok(
      db->Query("SELECT sum(generic_plans+custom_plans),count(*) FROM pg_prepared_statements WHERE "
                "parameter_types=ARRAY['numeric'::regtype,'bytea[]'::regtype,'bytea[]'::regtype]",
                {}, rows));
  assert(rows.size() == 1 && rows[0][0] == "3" && rows[0][1] == "2");
  Ok(db->QueryBytes("SELECT k,v FROM batch_probe WHERE scope=? ORDER BY k", {scope}, rows));
  assert(rows.size() == 2 && rows[0][0] == "" && rows[0][1] == binary && rows[1][0] == binary &&
         rows[1][1] == "changed");
  // An ordinary caller can change session state on the same backend. Its generic commit must clean every resource.
  Ok(db->Query("SELECT set_config('application_name','batch_probe',false),pg_advisory_lock(719)", {}, rows));
  Ok(db->Commit());
  db.reset();
  Ok(pool.Acquire(db));
  Ok(
      db->Query("SELECT current_setting('application_name'),(SELECT count(*) FROM pg_prepared_statements),"
                "(SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid())",
                {}, rows));
  assert(rows.size() == 1 && rows[0][0] == "kytestore" && rows[0][1] == "0" && rows[0][2] == "0");
}

static void PhysicalTaskAuthority(MetaStoreOptions config) {
  constexpr uint64_t scope = UINT64_MAX - 27;
  SqlMetadataStore writer(config, scope), claimant(config, scope);
  Fixture f(writer, claimant, scope);
  f.SeedSealedGroup("ticket-authority");
  SqlPool pool(config);
  std::unique_ptr<SqlSession> db;
  Ok(pool.Acquire(db));
  SqlRows rows;
  Ok(db->Query("SELECT task_id,unique_id FROM ms_task_chunk_lifecycle WHERE cluster_id=? ORDER BY task_id LIMIT 1",
               {scope}, rows));
  assert(rows.size() == 1 && rows.front()[0] && rows.front()[1]);
  const auto id = *rows.front()[0], uid = *rows.front()[1];
  Ok(db->Write("UPDATE ms_task_chunk_lifecycle SET unique_id=0 WHERE cluster_id=? AND task_id=?", {scope, id}));
  std::vector<ReplicaWork> claimed;
  // A valid action body copied to a different incarnation must never produce even one dispatch from this page.
  assert(f.b->ClaimWork(f.call, "worker", 3, claimed).code == KYTESTORE_CORRUPTION && claimed.empty());
  Ok(db->Write("UPDATE ms_task_chunk_lifecycle SET unique_id=? WHERE cluster_id=? AND task_id=?", {uid, scope, id}));
  Ok(db->Write("UPDATE ms_task_chunk_lifecycle SET claim_bucket=claim_bucket+1 WHERE cluster_id=? AND task_id=?",
               {scope, id}));
  assert(f.b->ClaimWork(f.call, "worker", 3, claimed).code == KYTESTORE_CORRUPTION && claimed.empty());
  Ok(db->Write("UPDATE ms_task_chunk_lifecycle SET claim_bucket=claim_bucket-1 WHERE cluster_id=? AND task_id=?",
               {scope, id}));
  Ok(f.b->ClaimWork(f.call, "worker", 3, claimed));
  assert(claimed.size() == 3);
  for (const auto& item : claimed) assert(item.ticket.claim_generation == 1);
  // A large action is eligible for Group GC without materializing the entire page of payloads. Its
  // complete unsigned identity must still be accessible when the visitor actually reaches that ticket.
  constexpr uint64_t id_max = UINT64_MAX;
  TaskRecord high{claimed.front(), 1};
  auto& w = high.work;
  w.blob.low = id_max - 1;
  w.target.chunk = {id_max - 2, 7, id_max - 3};
  w.target.replica.unit_chunk_id = id_max - 4;
  w.target.replica.unique_id = id_max - 5;
  w.ticket = {id_max, 0, id_max - 6};
  TrimDecision trim{id_max - 6};
  for (uint32_t page = 0; page < 12'000; page += 2) trim.ranges.push_back({page, 1});
  w.action = trim;
  const auto member = MetadataGc::MemberKey(w.blob.low, w.target.chunk.chunk_id, id_max);
  Ok(writer.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.SaveTask(nullptr, high);
    return {};
  }));
  Ok(claimant.Background(f.call, true, [&](Transaction& tx) -> Status {
    const auto found = tx.Range(member, member, 1);
    assert(found.size() == 1 && found.front().first == member && std::get<uint64_t>(found.front().second) == id_max);
    assert(tx.ReadBytes() == 0);
    const auto& stored = tx.Required<TaskRecord>({Table::Work, id_max}).work;
    assert(stored.blob.high == scope && stored.blob.low == w.blob.low && stored.ticket.task_id == id_max &&
           stored.target.chunk == w.target.chunk && stored.target.replica == w.target.replica &&
           stored.ticket.decision_revision == w.ticket.decision_revision &&
           std::get<TrimDecision>(stored.action).ranges == trim.ranges);
    assert(tx.ReadBytes() > MetadataGc::kBodyBudget / MetadataGc::kTaskPage);
    return {};
  }));
}

static void ClaimBatchReuse(MetaStoreOptions config) {
  constexpr uint64_t scope = 7474;
  config.pool_size = 1;
  SqlMetadataStore writer(config, scope), claimant(config, scope);
  Fixture f(writer, claimant, scope);
  f.options.claim_lease_us = 30'000'000;
  f.Restart();
  const auto blob = f.SeedSealedGroup("claim-batch");
  ReadView view;
  Ok(f.a->GetChunks(f.call, blob, {0, 1}, view));
  const auto group = view.chunks.at(0).plan.key.chunk_id;
  // The due scan locks the tickets themselves. Both batch sizes must fit the same exchange budget.
  const auto claim = [&](uint32_t limit, size_t expected_tickets, unsigned maximum_exchanges) {
    std::vector<ReplicaWork> tickets;
    unsigned commands = 0;
    command_count = &commands;
    auto result = f.b->ClaimWork(f.call, "worker", limit, tickets);
    command_count = nullptr;
    Ok(result);
    assert(commands && commands <= maximum_exchanges && tickets.size() == expected_tickets);
    for (const auto& task : tickets) assert(task.ticket.claim_generation == 1);
  };
  // A Trim observer reads the ownership index, then its Work rows. Force a worker commit between those reads.
  // Both collections must reflect the same snapshot, even when the worker has already advanced a generation.
  const auto observe = [&](bool claim_during_read) {
    Ok(writer.ReadMapSnapshot(f.call, [&](Transaction& tx) -> Status {
      const auto members =
          tx.Range(MetadataGc::MemberKey(blob.low, group, 1), MetadataGc::MemberKey(blob.low, group, UINT64_MAX), 3);
      assert(members.size() == 3);
      if (claim_during_read) claim(2, 2, 8);
      for (const auto& member : members) {
        const auto& task = tx.Required<TaskRecord>({Table::Work, std::get<uint64_t>(member.second)});
        assert(task.work.ticket.claim_generation == (claim_during_read ? 0U : 1U));
      }
      return {};
    }));
  };
  observe(true);
  claim(1, 1, 8);
  claim(1, 0, 6);
  observe(false);
}

// A hot Group or task must leave other decisions claimable. The blocked ticket retains its original
// generation until release. Missing dependencies are a catalog error and roll back the whole page.
static void IndependentWorkClaims(MetaStoreOptions config) {
  config.pool_size = 1;
  using namespace std::chrono_literals;
  for (auto table : {Table::Group, Table::Work}) {
    const uint64_t scope = table == Table::Group ? 175 : 176;
    SqlMetadataStore writer(config, scope), claimant(config, scope);
    Fixture f(writer, claimant, scope);
    f.call.timeout_us = 10'000'000;
    f.options.claim_lease_us = 30'000'000;
    f.options.id_batch_size = 1024;
    f.options.id_low_watermark = 1;
    f.Restart();
    const auto blob = f.SeedSealedGroup("locked");
    f.Restart();  // The second Group receives a fresh ID range in a different catalog bucket.
    const auto other_blob = f.SeedSealedGroup("independent");
    ReadView view;
    Ok(f.a->GetChunks(f.call, blob, {0, 1}, view));
    if (table == Table::Group) {
      ReadView other;
      Ok(f.a->GetChunks(f.call, other_blob, {0, 1}, other));
      const auto left = GroupClaimPolicy::Bucket(view.chunks.front().plan.key.chunk_id);
      const auto right = GroupClaimPolicy::Bucket(other.chunks.front().plan.key.chunk_id);
      assert(left != right);
      // Keep the first page locked while a separate MS scans both buckets. Filtering after the
      // global FOR UPDATE would inadvertently hide the second Group from this independent caller.
      Ok(writer.RunWorkClaim(f.call, [&](Transaction& first) -> Status {
        const StoreKey start{Table::Ready}, end{Table::Ready, first.NowMicros(), UINT64_MAX};
        assert(first.ReadyPage(start, end, 64, left).size() == 3);
        return claimant.RunWorkClaim(f.call, [&](Transaction& peer) -> Status {
          assert(peer.ReadyPage(start, end, 64, left).empty());
          assert(peer.ReadyPage(start, end, 64, right).size() == 3);
          return {};
        });
      }));
    }
    StoreKey target{table, view.chunks.front().plan.key.chunk_id};
    if (table == Table::Work)
      Ok(writer.Run(f.call, false, [&](Transaction& tx) -> Status {
        target.owner = tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 1).front().index;
        return {};
      }));
    std::promise<void> locked, release;
    auto unblock = release.get_future();
    auto holding = std::async(std::launch::async, [&] {
      return writer.Run(f.call, true, [&](Transaction& tx) -> Status {
        assert(tx.Find(target));
        locked.set_value();
        unblock.wait();
        return {};
      });
    });
    locked.get_future().wait();
    std::vector<ReplicaWork> free, deferred;
    auto claim = std::async(std::launch::async, [&] {
      // Also claim using the same instance whose only foreground connection is held by the writer.
      auto& service = table == Table::Group ? *f.b : *f.a;
      return service.ClaimWork(f.call, "second", 6, free);
    });
    const bool independent = claim.wait_for(3s) == std::future_status::ready;
    release.set_value();
    Ok(holding.get());
    Ok(claim.get());
    assert(independent && free.size() == (table == Table::Group ? 3 : 5));
    Ok(f.a->ClaimWork(f.call, "first", 6, deferred));
    assert(deferred.size() + free.size() == 6);
    for (const auto& w : deferred) {
      assert((table == Table::Group ? w.target.chunk.chunk_id : w.ticket.task_id) == target.owner);
      assert(w.ticket.claim_generation == 1);
    }
    // A saved cursor beyond the corrected database time should wrap without seeing a currently leased task.
    WorkClaimWindow future;
    future.free_lanes = 6;
    future.next = {Table::Ready, UINT64_MAX - 1};
    future.through_us = UINT64_MAX;
    bool advanced = true;
    Ok(f.a->ClaimReady(f.call, "clock-correction", 6, free, advanced, &future));
    assert(free.empty() && !advanced && future.next == StoreKey{Table::Ready} && !future.through_us);
    // The due index is derived from the durable ticket. No transaction may publish an orphan queue entry.
    auto orphan = writer.Run(f.call, true, [&](Transaction& tx) -> Status {
      tx.Put({Table::Ready, 0, UINT64_MAX}, UINT64_MAX);
      return {};
    });
    assert(orphan.code == KYTESTORE_CORRUPTION);
    Ok(f.a->ClaimWork(f.call, "empty", 6, free));
    assert(free.empty());
  }
}

// A lost grant COMMIT reply leaves no dispatchable tickets. Another MS must still see a durable owner and the
// matching Ready key for each of those grants, and must leave them alone until the lease expires.
static void LostClaimAcknowledgement(MetaStoreOptions config) {
  constexpr uint64_t scope = 7475;
  SqlMetadataStore writer(config, scope), peer(config, scope);
  Fixture f(writer, peer, scope);
  f.options.claim_lease_us = 30'000'000;
  f.Restart();
  const auto blob = f.SeedSealedGroup("lost-claim");
  ReadView view;
  Ok(f.a->GetChunks(f.call, blob, {0, 1}, view));
  PhysicalAdmission admission(2);
  WorkClaimWindow window;
  window.free_lanes = 3;
  window.admission = &admission;
  window.bucket = GroupClaimPolicy::Bucket(view.chunks.front().plan.key.chunk_id);
  std::vector<ReplicaWork> tickets;
  bool advanced = true;
  lose_commit_reply = true;
  assert(f.a->ClaimReady(f.call, "unconfirmed", 3, tickets, advanced, &window).code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(tickets.empty() && !lose_commit_reply && !advanced && window.packets.empty());
  // The uncertain grant stays in PostgreSQL, but it cannot consume local disk capacity without a dispatch.
  for (const auto& slot : view.chunks.front().plan.replicas) {
    auto first = admission.TryReserve(slot.target);
    assert(first && admission.TryReserve(slot.target));
  }
  Ok(f.b->ClaimWork(f.call, "peer", 3, tickets));
  assert(tickets.empty());
  Ok(peer.ReadMapSnapshot(f.call, [&](Transaction& tx) -> Status {
    const auto ready = tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 4);
    assert(ready.size() == 3);
    for (const auto& key : ready) {
      const auto& r = tx.Required<TaskRecord>({Table::Work, key.index});
      assert(!r.Completed() && r.work.ticket.claim_generation == 1 && r.claim_owner == "unconfirmed");
      assert(r.expires == key.owner);
    }
    return {};
  }));
}

// Count the changed catalog rows by their PostgreSQL row versions. All observations use the normal MS receipt API.
static void SealReceiptWrites(MetaStoreOptions config) {
  constexpr uint64_t scope = 7476;
  SqlMetadataStore writer(config, scope), peer(config, scope);
  Fixture f(writer, peer, scope);
  f.options.claim_lease_us = 30'000'000;
  f.Restart();
  SqlPool admin(config);
  std::unique_ptr<SqlSession> db;
  Ok(admin.Acquire(db));
  // Force the serialization loss seen when a background ID refill won during setup. A sequence survives
  // rollback so the retry can succeed. The receipt assertions below still count the exact changed rows.
  Ok(db->Admin("CREATE SEQUENCE seed_group_attempt"));
  Ok(
      db->Admin("CREATE FUNCTION abort_first_seed_group() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                "IF nextval('seed_group_attempt')=1 THEN RAISE EXCEPTION USING ERRCODE='40001', "
                "MESSAGE='could not serialize access due to concurrent update'; END IF; RETURN NEW; END $$"));
  Ok(
      db->Admin("CREATE TRIGGER abort_seed_group BEFORE UPDATE ON ms_records FOR EACH ROW "
                "WHEN (NEW.cluster_id=7476 AND get_byte(NEW.record_key,0)=6) "
                "EXECUTE FUNCTION abort_first_seed_group()"));
  f.SeedSealedGroup("seal-receipt-writes");
  SqlRows attempts;
  Ok(db->Query("SELECT last_value FROM seed_group_attempt", {}, attempts));
  assert(attempts.size() == 1 && std::stoull(*attempts.front().front()) >= 2 && f.chunks.units.size() == 3);
  Ok(db->Admin("ALTER TABLE ms_records DISABLE TRIGGER abort_seed_group"));
  std::vector<ReplicaWork> work;
  Ok(f.a->ClaimWork(f.call, "owner", 3, work));
  assert(work.size() == 3);
  const auto group = work.front().target.chunk.chunk_id;
  auto versions = [&] {
    SqlRows rows;
    Ok(
        db->Query("SELECT encode(record_key,'hex'),xmin::text FROM ms_records WHERE cluster_id=? UNION ALL "
                  "SELECT 'task/'||task_id::text,xmin::text FROM ms_task_chunk_lifecycle WHERE cluster_id=?",
                  {scope, scope}, rows));
    std::map<std::string, std::string> by_key;
    for (const auto& row : rows) by_key.emplace(row[0].value(), row[1].value());
    return by_key;
  };
  auto report = [&](const ReplicaWork& w, size_t copies, size_t updated, size_t removed) {
    WorkEvidence proof;
    Ok(f.chunks.ApplyWork(f.call, w, proof));
    std::vector<WorkResult> page(copies, {w, {}, proof});
    auto before = versions();
    Ok(f.b->ReportResults(f.call, page));
    size_t changed = 0;
    for (const auto& [key, version] : versions()) {
      changed += before.at(key) != version;
      before.erase(key);
    }
    assert(changed == updated && before.size() == removed);
  };
  report(work[0], 2, 2, 0);  // Two copies publish the donor and finish one physical ticket.
  report(work[0], 1, 0, 0);
  Ok(writer.Run(f.call, true, [&](Transaction& tx) -> Status {
    const StoreKey key{Table::Group, group};
    auto g = tx.Required<GroupRecord>(key);
    // An independent decision has already durably confirmed the same bound unit.
    g.durable[work[1].target.replica.slot] = true;
    g.source_revision = g.NextDecision();
    tx.Put(key, std::move(g));
    return {};
  }));
  report(work[1], 1, 1, 0);  // A confirmed donor updates only the physical ticket.
  report(work[1], 2, 0, 0);
  Ok(peer.ReadMapSnapshot(f.call, [&](Transaction& tx) -> Status {
    const auto& g = tx.Required<GroupRecord>({Table::Group, group});
    assert(g.source_revision == 3 && g.durable[work[0].target.replica.slot] && g.durable[work[1].target.replica.slot]);
    assert(tx.Required<TaskRecord>({Table::Work, work[1].ticket.task_id}).Completed());
    // The worker has no receipt for the third ticket. Its grant and Ready key survive its siblings' completion.
    const auto& pending = tx.Required<TaskRecord>({Table::Work, work[2].ticket.task_id});
    assert(!pending.Completed() && pending.claim_owner == "owner");
    assert(pending.work.ticket.claim_generation == work[2].ticket.claim_generation);
    assert(pending.work.ticket.decision_revision == work[2].ticket.decision_revision);
    const auto ready = tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 3);
    assert(ready.size() == 1 && ready[0].index == work[2].ticket.task_id && ready[0].owner == pending.expires);
    return {};
  }));
  assert(f.b->WorkMetricsText().find("kytestore_metaserver_batched_seal_receipts_total 2\n") != std::string::npos);

  WorkEvidence proof;
  Ok(f.chunks.ApplyWork(f.call, work[2], proof));
  WorkResult uncertain{work[2], {}, proof};
  lose_commit_reply = true;
  assert(f.b->ReportResults(f.call, {&uncertain, 1}).code == KYTESTORE_OUTCOME_UNKNOWN && !lose_commit_reply);
  report(work[2], 1, 0, 0);
  Ok(writer.ReadMapSnapshot(f.call, [&](Transaction& tx) -> Status {
    const auto& g = tx.Required<GroupRecord>({Table::Group, group});
    assert(g.source_revision == 4 && std::ranges::all_of(g.durable, [](bool set) { return set; }));
    assert(tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 1).empty());
    return {};
  }));
}

static void AtomicCreateContract(MetaStoreOptions config) {
  constexpr uint64_t scope = 71;
  config.pool_size = 1;
  SqlMetadataStore first(config, scope), second(config, scope);
  Fixture f(first, second, scope);
  const auto options = [](std::string_view name) {
    return BlobCreateOptions{65536, ReplicaType::Replica, name, {}, 1};
  };
  BlobId id{}, replay{};
  Ok(f.a->CreateBlob(f.Mut(), options("warm-a"), id));
  Ok(f.b->CreateBlob(f.Mut(), options("warm-b"), replay));
  // Count every libpq execution on the caller thread, including checkout/return. Demand-refill runs elsewhere.
  unsigned commands = 0;
  const auto op = f.Mut();
  command_count = &commands;
  auto status = f.a->CreateBlob(op, options("fresh"), id);
  command_count = nullptr;
  Ok(status);
  assert(commands == 1 && id.high == scope);
  Ok(f.b->CreateBlob(op, options("fresh"), replay));
  assert(replay.low == id.low);
  assert(f.b->CreateBlob(op, options("changed"), replay).code == KYTESTORE_CONFLICT && !replay.low);

  const auto refused = f.Mut();
  assert(f.a->CreateBlob(refused, options("fresh"), replay).code == KYTESTORE_ALREADY_EXISTS && !replay.low);
  Decision<std::monostate> renamed;
  Ok(f.b->RenameBlob(f.Mut(), id, "fresh", "renamed-fresh", RenameMode::NoReplace, renamed));
  assert(f.b->CreateBlob(refused, options("fresh"), replay).code == KYTESTORE_ALREADY_EXISTS);
  Ok(f.b->CreateBlob(f.Mut(), options("fresh"), replay));
  assert(replay.low != id.low);
  Ok(f.b->CreateBlob(op, options("fresh"), replay));
  assert(replay.low == id.low);

  const auto lost = f.Mut();
  lose_create_reply = true;
  assert(f.a->CreateBlob(lost, options("lost"), id).code == KYTESTORE_OUTCOME_UNKNOWN && !id.low);
  assert(!lose_create_reply);
  Ok(f.b->LookupBlobId(f.call, "lost", id));
  Ok(f.b->CreateBlob(lost, options("lost"), replay));
  assert(replay.low == id.low);

  // A reverse-index collision is not a duplicate name. Both paths must roll back the other three rows.
  Ok(f.a->CreateBlob(f.Mut(), options("before-collision"), id));
  const uint64_t collision = id.low + 1;
  Ok(first.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Put({Table::Alias, collision, 0, "collision"}, collision);
    return {};
  }));
  const auto corrupt = f.Mut();
  assert(f.a->CreateBlob(corrupt, options("collision"), id).code == KYTESTORE_CORRUPTION && !id.low);
  Ok(second.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Find({Table::Name, KYTESTORE_DEFAULT_NAMESPACE_ID, 0, "collision"}) &&
           !tx.Find({Table::Blob, collision}));
    return {};
  }));
  OperationState receipt;
  Ok(f.b->QueryOperation(
      f.call, {corrupt.operation_id, MutationMethod::CreateBlob, {}, Arguments().Add(options("collision")).Hash()},
      receipt));
  assert(std::holds_alternative<OperationNotRecorded>(receipt));

  SqlPool admin(config);
  std::unique_ptr<SqlSession> db;
  Ok(admin.Acquire(db));
  // A concurrent writer can abort Create with SQLSTATE 40001. Reject the alias insert and verify
  // that a second MS can replay the same request without a stray name or operation receipt.
  Ok(
      db->Admin("CREATE FUNCTION reject_create_conflict() RETURNS trigger LANGUAGE plpgsql AS "
                "$$ BEGIN RAISE EXCEPTION 'test Create conflict' USING ERRCODE='40001'; END $$"));
  Ok(
      db->Admin("CREATE TRIGGER reject_create_conflict AFTER INSERT ON ms_records FOR EACH ROW "
                "WHEN (NEW.cluster_id=71 AND get_byte(NEW.record_key,0)=" +
                std::to_string(static_cast<unsigned>(Table::Alias)) + ") EXECUTE FUNCTION reject_create_conflict()"));
  const auto competing = f.Mut();
  const auto retry_options = options("serialization-retry");
  const auto create_rows = [&] {
    // Compare all four record families from one independent snapshot, including a Blob or alias with no visible name.
    constexpr std::array families{Table::Operation, Table::Blob, Table::Name, Table::Alias};
    std::array<size_t, families.size()> counts{};
    Ok(second.ReadMapSnapshot(f.call, [&](Transaction& tx) -> Status {
      for (size_t i = 0; i < families.size(); ++i) {
        counts[i] = tx.Keys({families[i]}, {families[i], UINT64_MAX, UINT64_MAX}, 64).size();
        assert(counts[i] < 64);
      }
      return {};
    }));
    return counts;
  };
  const auto before_conflict = create_rows();
  const auto rejected = f.a->CreateBlob(competing, retry_options, id);
  assert(rejected.code == KYTESTORE_BUSY && rejected.cause_code == KYTESTORE_CONFLICT && !id.low);
  assert(create_rows() == before_conflict);
  assert(f.b->LookupBlobId(f.call, retry_options.blob_name, replay).code == KYTESTORE_NOT_FOUND);
  Ok(f.b->QueryOperation(
      f.call, {competing.operation_id, MutationMethod::CreateBlob, {}, Arguments().Add(retry_options).Hash()},
      receipt));
  assert(std::holds_alternative<OperationNotRecorded>(receipt));
  Ok(db->Admin("ALTER TABLE ms_records DISABLE TRIGGER reject_create_conflict"));
  Ok(f.b->CreateBlob(competing, retry_options, replay));
  Ok(f.a->CreateBlob(competing, retry_options, id));
  assert(id.high == scope && id.low && replay.high == id.high && replay.low == id.low);
  auto expected = before_conflict;
  for (auto& count : expected) ++count;
  assert(create_rows() == expected);

  // Hold the schema pin past the caller's budget. The client may lose the reply; a late server cannot publish it.
  SqlRows versions;
  constexpr auto pin = "SELECT version FROM kyte_schema_versions WHERE component='metaserver' FOR UPDATE";
  Ok(db->Begin());
  Ok(db->Query(pin, {}, versions));
  auto expired = f.Mut();
  expired.call.timeout_us = 20000;
  const auto timed = f.a->CreateBlob(expired, options("waited-too-long"), id);
  assert((timed.code == KYTESTORE_OUTCOME_UNKNOWN || timed.code == KYTESTORE_DEADLINE_EXCEEDED) && !id.low);
  Ok(db->Commit());
  Ok(db->Begin());
  Ok(db->Query(pin, {}, versions));
  Ok(db->Commit());
  assert(f.b->LookupBlobId(f.call, "waited-too-long", id).code == KYTESTORE_NOT_FOUND);
  expired.call.timeout_us = f.call.timeout_us;
  Ok(f.b->CreateBlob(expired, options("waited-too-long"), id));
  Ok(f.a->CreateBlob(expired, options("waited-too-long"), replay));
  assert(id.low == replay.low);

  // A transaction-local settings change during the INSERT exercises the second authority check.
  Ok(
      db->Admin("CREATE FUNCTION weaken_test_commit() RETURNS trigger LANGUAGE plpgsql AS "
                "$$ BEGIN PERFORM set_config('synchronous_commit','off',true); RETURN NULL; END $$"));
  Ok(
      db->Admin("CREATE TRIGGER weaken_test_commit AFTER INSERT ON ms_records FOR EACH STATEMENT "
                "EXECUTE FUNCTION weaken_test_commit()"));
  assert(f.a->CreateBlob(f.Mut(), options("unsafe"), id).code == KYTESTORE_UNAVAILABLE && !id.low);
  Ok(
      db->Admin("CREATE OR REPLACE FUNCTION weaken_test_commit() RETURNS trigger LANGUAGE plpgsql AS "
                "$$ BEGIN RAISE unique_violation USING SCHEMA='public',TABLE='ms_records',"
                "CONSTRAINT='unexpected_test_constraint'; END $$"));
  assert(f.a->CreateBlob(f.Mut(), options("unexpected-constraint"), id).code == KYTESTORE_CORRUPTION && !id.low);
  Ok(db->Admin("ALTER TABLE ms_records DISABLE TRIGGER weaken_test_commit"));
  assert(f.b->LookupBlobId(f.call, "unsafe", id).code == KYTESTORE_NOT_FOUND);
  assert(f.b->LookupBlobId(f.call, "unexpected-constraint", id).code == KYTESTORE_NOT_FOUND);
  Ok(
      db->Admin("CREATE FUNCTION skip_test_alias() RETURNS trigger LANGUAGE plpgsql AS "
                "$$ BEGIN IF get_byte(NEW.record_key,0)=" +
                std::to_string(static_cast<unsigned>(Table::Alias)) + " THEN RETURN NULL; END IF; RETURN NEW; END $$"));
  Ok(
      db->Admin("CREATE TRIGGER skip_test_alias BEFORE INSERT ON ms_records FOR EACH ROW "
                "EXECUTE FUNCTION skip_test_alias()"));
  assert(f.a->CreateBlob(f.Mut(), options("incomplete-batch"), id).code == KYTESTORE_CORRUPTION && !id.low);
  Ok(db->Admin("ALTER TABLE ms_records DISABLE TRIGGER skip_test_alias"));
  assert(f.b->LookupBlobId(f.call, "incomplete-batch", id).code == KYTESTORE_NOT_FOUND);
  Ok(db->Write("UPDATE kyte_schema_versions SET version=? WHERE component='metaserver'",
               {uint64_t(SqlMetadataStore::kPostgresSchemaVersion - 1)}));
  assert(f.a->CreateBlob(f.Mut(), options("old-schema"), id).code == KYTESTORE_UNAVAILABLE && !id.low);
  assert(first.ApplySchema().code == KYTESTORE_CONFLICT && second.CheckSchema().code == KYTESTORE_CONFLICT);
  Ok(db->Write("UPDATE kyte_schema_versions SET version=" + std::to_string(SqlMetadataStore::kPostgresSchemaVersion) +
               " WHERE component='metaserver'"));
  Ok(second.CheckSchema());
  // Schema check must also reject a routine with the right name and signature but different execution privileges.
  Ok(db->Admin("ALTER PROCEDURE public.kyte_ms_create_blob_v1 SECURITY DEFINER"));
  assert(first.CheckSchema().code == KYTESTORE_CONFLICT);
  Ok(db->Admin("ALTER PROCEDURE public.kyte_ms_create_blob_v1 SECURITY INVOKER"));
  Ok(first.CheckSchema());
  assert(f.b->LookupBlobId(f.call, "old-schema", id).code == KYTESTORE_NOT_FOUND);
  Ok(f.a->CreateBlob(f.Mut(), options("healthy"), id));
  metaserver_service::ContentionContract(f);
}

static void FenceDuringPlacement(Fixture& f, const PrepareChunkGroupRequest& replacement, SqlSession& admin,
                                 SqlMetadataStore& store) {
  const auto& owner = replacement.position.owner;
  Ok(f.a->RefreshPlacement(f.call));
  SqlRows rows;
  Ok(admin.Begin());
  Ok(admin.Query("SELECT reserved_through FROM ms_id_allocator WHERE cluster_id=? AND id_kind=? FOR UPDATE",
                 {owner.blob.high, uint64_t(IdKind::Chunk)}, rows));
  assert(rows.size() == 1);

  // Hold the cold peer's external refill so the writer can lose its lease before registration resumes.
  const auto mutation = f.Mut();
  PreparedChunkGroup candidate;
  Status status;
  std::thread prepare([&] { status = f.a->PrepareChunkGroup(mutation, replacement, candidate); });
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  do {
    Ok(admin.Query("SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)) LIMIT 1",
                   {}, rows));
    if (!rows.empty()) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  } while (std::chrono::steady_clock::now() < deadline);
  assert(!rows.empty());
  Ok(f.b->CloseSession(f.Mut(), owner.session_id));
  Ok(admin.Commit());
  prepare.join();
  assert(status.code == KYTESTORE_CONFLICT && !candidate.plan.key.chunk_id);
  Ok(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(tx.Required<BlobRecord>({Table::Blob, owner.blob.low}).prepared == replacement.replace_candidate->chunk_id);
    return {};
  }));
}

static void SuccessorPrepareRetry(Fixture& f, const Writer& owner, const CommittedChunkGroup& current,
                                  SqlMetadataStore& store, SqlSession& admin) {
  WriterPosition pos{owner, current.map_version, current.active.blob_start};
  const PrepareChunkGroupRequest request{pos, current.active.key};
  const auto op = f.Mut();
  PreparedChunkGroup next;
  // The previous receipt replay left a Coordinator failure armed. A cold peer must release its connection
  // before discovery and leave neither a decision nor a candidate on a failed refresh.
  auto status = f.b->PrepareChunkGroup(op, request, next);
  assert(status.code == KYTESTORE_UNAVAILABLE && !next.plan.key.chunk_id);
  OperationState state;
  Ok(f.a->QueryOperation(f.call,
                         {op.operation_id, MutationMethod::PrepareChunkGroup, owner.blob,
                          Arguments()
                              .Add(pos)
                              .Add(request.predecessor)
                              .Add(request.replace_candidate)
                              .Add(request.failed_create_slots)
                              .Hash()},
                         state));
  assert(std::holds_alternative<OperationNotRecorded>(state));
  Ok(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Required<BlobRecord>({Table::Blob, owner.blob.low}).prepared);
    return {};
  }));

  f.Restart();
  Ok(f.b->RefreshPlacement(f.call));  // Directory hit, empty local ID range, one connection per MS.
  auto retry = op;
  kyte::control::ReplyHint hint;
  retry.call.reply_hint = &hint;
  unsigned transactions = 0;
  begin_count = &transactions;
  status = f.b->PrepareChunkGroup(retry, request, next);
  begin_count = nullptr;
  Ok(status);
  assert(transactions == 2 && next.creation_tag && hint.scope == kyte::control::FailureScope::Request &&
         hint.execution == kyte::control::Execution::OperationDecided);
  CommittedChunkGroup committed;
  Ok(f.b->CommitChunkGroup(
      f.Mut(),
      {{pos, f.chunks.Write(current.active, "more")}, next.plan.key, current.active.key, f.chunks.CreateUnits(next)},
      committed));
  pos = {owner, committed.map_version, committed.active.blob_start};
  const PrepareChunkGroupRequest successor{pos, committed.active.key};
  const auto lost = f.Mut();
  transactions = 0;
  begin_count = &transactions;
  lose_commit_reply = true;
  status = f.b->PrepareChunkGroup(lost, successor, next);
  begin_count = nullptr;
  assert(!lose_commit_reply && transactions == 1 && status.code == KYTESTORE_OUTCOME_UNKNOWN &&
         !next.plan.key.chunk_id);
  const auto lists = f.coordinator.list_calls.load();
  Ok(f.a->PrepareChunkGroup(lost, successor, next));
  assert(f.coordinator.list_calls == lists && next.creation_tag && next.predecessor == successor.predecessor);
  Ok(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    const auto group_id = next.plan.key.chunk_id;
    assert(tx.Required<BlobRecord>({Table::Blob, owner.blob.low}).prepared == group_id);
    assert(tx.Required<GroupRecord>({Table::Group, group_id}).creation_tag == next.creation_tag);
    for (const auto& slot : next.plan.replicas)
      assert(tx.Required<uint64_t>({Table::Physical, slot.unit_chunk_id}) == group_id);
    return {};
  }));
  auto replacement = successor;
  replacement.replace_candidate = next.plan.key;
  auto stale = successor;
  ++stale.position.owner.epoch;
  assert(f.a->PrepareChunkGroup(f.Mut(), stale, next).code == KYTESTORE_CONFLICT && !next.plan.key.chunk_id &&
         f.coordinator.list_calls == lists);
  FenceDuringPlacement(f, replacement, admin, store);
}

static void GroupPublicationRetry(MetaStoreOptions config) {
  constexpr uint64_t scope = 72;
  config.pool_size = 1;
  SqlMetadataStore first(config, scope), second(config, scope);
  Fixture f(first, second, scope);
  // OpenWrite is measured on a ready server. Production initializes the cluster key before advertising MS.
  Ok(f.a->LoadCreationAuthority(f.call));
  Ok(f.b->LoadCreationAuthority(f.call));
  BlobId id{};
  Ok(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "rotate", {}, 3}, id));
  SessionLease lease;
  Ok(f.a->CreateSession(f.Mut(), "writer", lease));
  Decision<WriteView> open;
  const auto open_op = f.Mut();
  unsigned transactions = 0;
  begin_count = &transactions;
  auto opened = f.a->OpenWrite(open_op, id, lease.session_id, open);
  begin_count = nullptr;
  Ok(opened);
  assert(transactions == 2);  // Placement inputs, then the publishing transaction.
  const auto& view = std::get<WriteView>(open);
  const auto& initial = view.candidate.value();
  WriterPosition pos{view.owner, view.view.state.map_version, 0};
  CommittedChunkGroup active;
  Ok(f.a->CommitChunkGroup(f.Mut(), {{pos, {}}, initial.plan.key, {}, f.chunks.CreateUnits(initial)}, active));
  pos.map_version = active.map_version;
  PreparedChunkGroup next;
  const auto prepare_op = f.Mut();
  transactions = 0;
  begin_count = &transactions;
  auto prepared = f.a->PrepareChunkGroup(prepare_op, {pos, active.active.key}, next);
  begin_count = nullptr;
  Ok(prepared);
  assert(transactions == 1);  // A healthy successor uses the cached directory and Chunk ID range.

  // A peer with no cached placement must return durable receipts even when its Coordinator is unavailable.
  const auto list_calls = f.coordinator.list_calls.load();
  f.faults.Once("ms.coordinator.list", KYTESTORE_UNAVAILABLE);
  Decision<WriteView> prior;
  Ok(f.b->OpenWrite(open_op, id, lease.session_id, prior));
  PreparedChunkGroup repeated;
  Ok(f.b->PrepareChunkGroup(prepare_op, {pos, active.active.key}, repeated));
  assert(std::get<WriteView>(prior).candidate->plan.key == initial.plan.key && repeated.plan.key == next.plan.key &&
         f.coordinator.list_calls == list_calls);
  const auto op = f.Mut();
  const CommitChunkGroupRequest request{
      {pos, f.chunks.Write(active.active, "hello")}, next.plan.key, active.active.key, f.chunks.CreateUnits(next)};
  // Reject the candidate after validating the old EOF. Only the rejection may survive the savepoint rollback.
  auto bad = request;
  std::get<std::vector<uint64_t>>(bad.staged).front() = 0;
  const auto bad_op = f.Mut();
  CommittedChunkGroup committed;
  const auto invalid = f.a->CommitChunkGroup(bad_op, bad, committed);
  assert(invalid.code == KYTESTORE_CONFLICT && !committed.active.key.chunk_id);

  // Fail while inserting Seal work, after the transaction has claimed the receipt and accepted the old tail.
  SqlPool admin(config);
  std::unique_ptr<SqlSession> db;
  Ok(admin.Acquire(db));
  Ok(
      db->Admin("CREATE FUNCTION abort_test_seal() RETURNS trigger LANGUAGE plpgsql AS "
                "$$ BEGIN RAISE EXCEPTION 'test Seal serialization' USING ERRCODE='40001'; END $$"));
  Ok(
      db->Admin("CREATE TRIGGER abort_test_seal BEFORE INSERT ON ms_task_chunk_lifecycle "
                "FOR EACH ROW EXECUTE FUNCTION abort_test_seal()"));
  auto publish = [&](Service& ms) {
    return RetryConcurrentUpdate([&] { return ms.CommitChunkGroup(op, request, committed); });
  };
  const auto rejected = publish(*f.a);
  assert(rejected.code == KYTESTORE_BUSY && rejected.cause_code == KYTESTORE_CONFLICT &&
         rejected.message.find("test Seal serialization") != std::string::npos && !committed.active.key.chunk_id);
  const auto metrics = f.a->WorkMetricsText();
  const std::string foreground =
      "kytestore_metaserver_postgres_rejections_total{pool=\"foreground\",sqlstate=\"40001\"} ";
  const auto position = metrics.find(foreground);
  assert(position != std::string::npos && std::stoull(metrics.substr(position + foreground.size())) >= 1);
  assert(metrics.find("kytestore_metaserver_postgres_rejections_total{pool=\"physical\",sqlstate=\"40001\"} 0\n") !=
         std::string::npos);
  assert(metrics.find("kytestore_metaserver_metastore_pool_waits_total{pool=\"catalog\"} 0\n") != std::string::npos);
  OperationState state;
  Ok(f.b->QueryOperation(
      f.call, {op.operation_id, MutationMethod::CommitChunkGroup, id, Arguments().Add(request).Hash()}, state));
  assert(std::holds_alternative<OperationNotRecorded>(state));
  const auto verify = [&](bool published) {
    BlobReadMap map;
    Ok(f.b->OpenRead(f.call, id, map));
    assert(map.Valid(id) && map.info.eof == (published ? 5u : 0u) &&
           map.info.map_version == active.map_version + unsigned(published));
    Ok(second.Run(f.call, false, [&](Transaction& tx) -> Status {
      const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
      assert(b.active == (published ? next.plan.key.chunk_id : active.active.key.chunk_id) &&
             b.prepared == (published ? 0 : next.plan.key.chunk_id));
      const auto& old = tx.Required<GroupRecord>({Table::Group, active.active.key.chunk_id});
      assert(old.confirmed == (published ? 5u : 0u) && old.last_decision_revision == uint64_t(published) &&
             old.chunk.seal_revision == old.last_decision_revision);
      // Independent Blobs must never contend on a cluster-wide Seal counter.
      assert(!tx.Find({Table::Sequence, 0, 0, "decision"}));
      for (auto table : {Table::Work, Table::Ready, Table::GcMember})
        assert(tx.Keys({table}, {table, UINT64_MAX}, 4).size() == (published ? 3u : 0u));
      return {};
    }));
  };
  verify(false);
  // A transaction can lose its durable settings after the entry check. The final guard must roll back the
  // provisional decision and its work, leaving the same operation eligible for a healthy retry.
  Ok(
      db->Admin("CREATE OR REPLACE FUNCTION abort_test_seal() RETURNS trigger LANGUAGE plpgsql AS "
                "$$ BEGIN PERFORM set_config('synchronous_commit','off',true); RETURN NEW; END $$"));
  assert(publish(*f.b).code == KYTESTORE_UNAVAILABLE);
  Ok(f.a->QueryOperation(
      f.call, {op.operation_id, MutationMethod::CommitChunkGroup, id, Arguments().Add(request).Hash()}, state));
  assert(std::holds_alternative<OperationNotRecorded>(state));
  verify(false);
  Ok(db->Admin("ALTER TABLE ms_task_chunk_lifecycle DISABLE TRIGGER abort_test_seal"));
  lose_commit_reply = true;
  assert(publish(*f.b).code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(!lose_commit_reply && !committed.active.key.chunk_id);
  Ok(f.a->CommitChunkGroup(op, request, committed));
  CommittedChunkGroup replay;
  Ok(f.b->CommitChunkGroup(op, request, replay));
  assert(replay.active.key == next.plan.key && replay.map_version == committed.map_version &&
         replay.append_offset == 5);
  const auto repeated_error = f.b->CommitChunkGroup(bad_op, bad, replay);
  assert(repeated_error.code == invalid.code && repeated_error.message == invalid.message &&
         !replay.active.key.chunk_id);
  assert(second
             .Run(f.call, true,
                  [&](Transaction& tx) -> Status {
                    auto old = tx.Required<GroupRecord>({Table::Group, active.active.key.chunk_id});
                    old.last_decision_revision = 0;
                    tx.Put({Table::Group, active.active.key.chunk_id}, std::move(old));
                    return {};
                  })
             .code == KYTESTORE_CORRUPTION);
  verify(true);
  SuccessorPrepareRetry(f, view.owner, committed, second, *db);
}

uint64_t WaitForBlockedBackend(SqlSession& db, uint64_t blocker, uint64_t exclude) {
  SqlRows rows;
  const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  do {
    Ok(db.Query(
        "SELECT pid FROM pg_locks WHERE NOT granted AND ?::int=ANY(pg_blocking_pids(pid)) AND pid<>?::int LIMIT 1",
        {blocker, exclude}, rows));
    if (!rows.empty()) return std::stoull(*rows[0][0]);
    std::this_thread::yield();
  } while (std::chrono::steady_clock::now() < until);
  return 0ULL;
}

enum class TailInspection { Healthy, BeforeClose, Concurrent };

static void ClosePublishedTail(const MetaStoreOptions& config, TailInspection inspection) {
  const uint64_t scope = 7520 + static_cast<unsigned>(inspection);
  const bool damaged = inspection != TailInspection::Healthy;
  SqlMetadataStore writer(config, scope), peer(config, scope);
  Fixture f(writer, peer, scope);
  f.options.writer_group_window = 1;
  f.Restart();
  BlobId id;
  Ok(f.a->CreateBlob(f.Mut(), {f.options.unit_capacity, ReplicaType::Replica, "published-tail", {}, 3}, id));
  SessionLease session;
  Ok(f.a->CreateSession(f.Mut(), "writer", session));
  Decision<WriteView> opened;
  Ok(f.a->OpenWrite(f.Mut(), id, session.session_id, opened));
  const auto& view = std::get<WriteView>(opened);
  const auto& grant = view.grant->groups.at(0);
  f.chunks.CreateUnits(grant);
  WriterProgress progress{{view.owner, view.view.state.map_version, 0}, f.chunks.Write(grant.plan, "abc")};
  progress.unpublished.emplace();
  progress.unpublished->started = 1;
  Decision<PublishedEnd> synced;
  Ok(f.a->SyncWriter(f.Mut(), progress, 3, synced));
  progress.position.map_version = std::get<PublishedEnd>(synced).map_version;
  BlobReadMap map;
  Ok(f.b->OpenRead(f.call, id, map));
  assert(map.info.eof == 3 && map.Locate(0, 3).eligible_slots == 7);
  auto stale = progress;
  ++stale.position.owner.epoch;
  WriterCloseReply ignored;
  assert(f.b->CloseHandle(f.Mut(), stale, ignored).code == KYTESTORE_CONFLICT && ignored.seals.empty());
  Ok(f.a->OpenRead(f.call, id, map));
  assert(map.info.eof == 3);

  // A peer's committed observation changes the same Group that Close will lock. The serializable
  // path must retain the bad slot and create its repair work alongside the physical Seals.
  const auto disk = f.coordinator.SessionFor(grant.plan.replicas[0].target);
  ReplicaObservation observation;
  if (damaged) {
    ChunkInventoryPage inventory;
    Ok(f.b->InspectInventory(f.call, disk, {}, 1, inventory));
    assert(inventory.units.at(0).id == grant.plan.replicas[0].unit_chunk_id);
    observation = f.chunks.Observe(grant.plan.replicas[0]);
    observation.info.disposition.health = kytestore::ReplicaHealth::BrokenReadOnly;
    observation.info.damage_reasons = KYTESTORE_DAMAGE_MISSING_SUFFIX;
  }
  const auto report = [&] {
    uint64_t accepted = 0;
    Ok(RetrySerialization([&] { return f.b->ReportReplicaState(f.call, disk, 1, {&observation, 1}, accepted); }));
    assert(accepted == 1);
  };
  std::barrier start(2);
  std::future<void> background;
  if (inspection == TailInspection::BeforeClose) report();
  if (inspection == TailInspection::Concurrent)
    background = std::async(std::launch::async, [&] {
      start.arrive_and_wait();
      report();
    });
  const auto operation = f.Mut();
  WriterCloseReply closed;
  unsigned begins = 0;
  begin_count = &begins;
  lose_commit_reply = !damaged;
  if (background.valid()) start.arrive_and_wait();
  const auto status = RetrySerialization([&] {
    // Count the successful serialization attempt independently of transactions PostgreSQL aborted.
    begins = 0;
    return f.a->CloseHandle(operation, progress, closed);
  });
  begin_count = nullptr;
  if (background.valid()) background.get();
  if (damaged) {
    Ok(status);
    if (inspection == TailInspection::BeforeClose) assert(begins == 2 && closed.seals.empty());
  } else {
    assert(status.code == KYTESTORE_OUTCOME_UNKNOWN && !lose_commit_reply && begins == 1);
  }
  f.Restart();
  Ok(f.b->CloseHandle(operation, progress, closed));
  assert(std::get<AdoptedEnd>(closed.decision).adopted_end == 3 && closed.seals.empty());
  Ok(f.b->OpenRead(f.call, id, map));
  assert(map.info.eof == 3 && map.Locate(0, 3).eligible_slots == (damaged ? 6u : 7u));
  std::vector<ReplicaWork> work;
  Ok(f.b->ClaimWork(f.call, "verifier", 16, work));
  assert(std::ranges::count_if(work, [](const auto& item) { return item.Operation() == ReplicaWork::Seal; }) == 3);
  assert(std::ranges::count_if(work, [](const auto& item) { return item.Operation() == ReplicaWork::Repair; }) ==
         int(damaged));
}

// A Sync spanning two SQL batches keeps the previously published map readable until the whole
// decision commits. A lost reply must replay that same EOF without allocating another set of Seal tickets.
static void SyncAcrossGroupBatches(const MetaStoreOptions& config) {
  constexpr uint64_t scope = 7541;
  constexpr size_t count = 17;
  SqlMetadataStore writer(config, scope), reader(config, scope);
  Fixture f(writer, reader, scope);
  f.options.writer_group_window = count;
  f.Restart();
  BlobId id;
  Ok(f.a->CreateBlob(f.Mut(), {count * f.options.unit_capacity, ReplicaType::Replica, "batch-sync", {}, 3}, id));
  SessionLease session;
  Ok(f.a->CreateSession(f.Mut(), "owner", session));
  Decision<WriteView> opened;
  Ok(f.a->OpenWrite(f.Mut(), id, session.session_id, opened));
  const auto& view = std::get<WriteView>(opened);
  const auto& grants = view.grant->groups;
  assert(grants.size() == count);
  WriterProgress w{{view.owner, view.view.state.map_version, 0}};
  Decision<PublishedEnd> result;
  w.unpublished.emplace();
  for (size_t i = 0; i < count; ++i) {
    if (w.tail) w.unpublished->completed.push_back(std::move(*w.tail));
    f.chunks.CreateUnits(grants[i]);
    w.tail = f.chunks.Write(grants[i].plan, "x");
    ++w.unpublished->started;
    if (i == 0) {
      Ok(f.a->SyncWriter(f.Mut(), w, 1, result));
      w.position.map_version = std::get<PublishedEnd>(result).map_version;
    }
  }
  auto check_map = [&](size_t length) {
    BlobReadMap map;
    Ok(f.b->OpenRead(f.call, id, map));
    assert(map.info.eof == length);
    for (size_t i = 0; i < length; ++i) assert(map.Locate(i, 1).group_id == grants[i].plan.key.chunk_id);
    Ok(reader.ReadMapSnapshot(f.call, [&](Transaction& tx) -> Status {
      assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, count * 3).size() == (length - 1) * 3);
      return {};
    }));
  };
  // Reject the last proof after the first batch has written rows. Only a full rollback can retain the old map.
  auto invalid = w;
  ++invalid.tail->key.index;
  const auto rejected = f.Mut();
  unsigned begins = 0;
  begin_count = &begins;
  auto status = RetrySerialization([&] {
    begins = 0;
    return f.a->SyncWriter(rejected, invalid, count, result);
  });
  begin_count = nullptr;
  assert(status.code == KYTESTORE_CONFLICT && begins == 2);
  check_map(1);
  assert(f.b->SyncWriter(rejected, w, count, result).code == KYTESTORE_CONFLICT);
  auto stale = w;
  ++stale.position.owner.epoch;
  assert(f.b->SyncWriter(f.Mut(), stale, count, result).code == KYTESTORE_CONFLICT);

  SqlPool pool(config);
  std::unique_ptr<SqlSession> lock;
  SqlRows rows;
  Ok(pool.Acquire(lock));
  Ok(lock->Begin());
  const auto key = kyte::meta::RowCodec::Key({Table::Group, grants.back().plan.key.chunk_id});
  Ok(lock->Query("SELECT pg_backend_pid() FROM ms_records WHERE cluster_id=? AND record_key=? FOR UPDATE",
                 {scope, SqlBytes{key}}, rows));
  assert(rows.size() == 1);
  const auto blocker = std::stoull(*rows[0][0]);
  const auto sync = f.Mut();
  auto publishing = std::async(std::launch::async, [&] {
    lose_commit_reply = true;
    return f.a->SyncWriter(sync, w, count, result);
  });
  assert(WaitForBlockedBackend(*lock, blocker));
  check_map(1);
  Ok(lock->Commit());
  assert(publishing.get().code == KYTESTORE_OUTCOME_UNKNOWN);
  f.Restart();
  Ok(f.b->SyncWriter(sync, w, count, result));
  assert(std::get<PublishedEnd>(result).published_end == count);
  check_map(count);
  auto close = w;
  close.position = {w.position.owner, std::get<PublishedEnd>(result).map_version, count - 1};
  close.unpublished.emplace().started = 1;
  WriterCloseReply closed;
  Ok(f.b->CloseHandle(f.Mut(), close, closed));
  assert(std::get<AdoptedEnd>(closed.decision).adopted_end == count);
  Ok(reader.ReadMapSnapshot(f.call, [&](Transaction& tx) -> Status {
    assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, count * 3 + 1).size() == count * 3);
    return {};
  }));
}

static void AtomicPrivateGroupPublication(const MetaStoreOptions& config, bool close_handle) {
  const uint64_t scope = close_handle ? 751 : 75;
  constexpr size_t count = 17;  // One full Group batch and one Group in the second statement.
  SqlMetadataStore first(config, scope), peer(config, scope);
  Fixture f(first, peer, scope);
  f.options.writer_group_window = count;
  f.Restart();
  BlobId id;
  Ok(f.a->CreateBlob(f.Mut(), {2U << 20, ReplicaType::Replica, "private-publication", {}, 3}, id));
  SessionLease lease;
  Decision<WriteView> opened;
  Ok(f.a->CreateSession(f.Mut(), "owner", lease));
  Ok(f.a->OpenWrite(f.Mut(), id, lease.session_id, opened));
  const auto& view = std::get<WriteView>(opened);
  assert(view.grant && view.grant->groups.size() == count);
  WriterProgress w{{view.owner, view.view.state.map_version, 0}};
  w.unpublished.emplace();
  w.unpublished->started = count;
  for (const auto& group : view.grant->groups) {
    f.chunks.CreateUnits(group);
    w.unpublished->completed.push_back(f.chunks.Write(group.plan, "x"));
  }
  const auto close_writer = [&](Service& ms, const Mutation& op, const WriterProgress& progress,
                                Decision<AdoptedEnd>& result) {
    return RetrySerialization([&] {
      WriterCloseReply reply;
      auto status = close_handle ? ms.CloseHandle(op, progress, reply) : ms.CloseWriter(op, progress, result);
      if (close_handle) {
        // Every success below replays the intentionally lost reply. Hints belong only to its original commit.
        assert(reply.seals.empty());
        result = std::move(reply.decision);
      }
      return status;
    });
  };
  Decision<AdoptedEnd> closed;
  ++w.unpublished->completed.back().key.index;
  assert(close_writer(*f.a, f.Mut(), w, closed).code == KYTESTORE_CONFLICT);
  Ok(peer.Run(f.call, false, [&](Transaction& tx) -> Status {
    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
    assert(b.state.sealed_prefix_end == 0 && b.grants.size() == count);
    assert(tx.Required<GroupRecord>({Table::Group, b.grants.front()}).state == GroupState::Prepared);
    assert(tx.Keys({Table::Mapping, id.low}, {Table::Mapping, id.low, UINT64_MAX}, 1).empty());
    assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, 1).empty());
    return {};
  }));
  // Drop the actual PostgreSQL COMMIT reply after the server has committed. Another MS must return that decision.
  --w.unpublished->completed.back().key.index;
  const auto close = f.Mut();
  lose_commit_reply = true;
  assert(close_writer(*f.a, close, w, closed).code == KYTESTORE_OUTCOME_UNKNOWN && !lose_commit_reply);
  Ok(close_writer(*f.b, close, w, closed));
  assert(std::get<AdoptedEnd>(closed).adopted_end == count);
  // Replaying a reserved Close operation must validate its original arguments, even after another
  // MS has published the decision. A conflicting replay cannot create more physical tickets.
  auto conflicting = w;
  ++conflicting.position.map_version;
  Decision<AdoptedEnd> rejected;
  assert(close_writer(*f.b, close, conflicting, rejected).code == KYTESTORE_CONFLICT);
  Ok(close_writer(*f.a, close, w, closed));
  assert(std::get<AdoptedEnd>(closed).adopted_end == count);
  Ok(peer.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(tx.Keys({Table::Mapping, id.low}, {Table::Mapping, id.low, UINT64_MAX}, count + 1).size() == count);
    assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, count * 3 + 1).size() == count * 3);
    return {};
  }));
  SqlPool pool(config);
  std::unique_ptr<SqlSession> db;
  SqlRows rows;
  Ok(pool.Acquire(db));
  // Closing the writer publishes one physical row per slot. Neither due entries nor positive
  // ownership references consume separate catalog rows. A retired Group can still own its zero anchor.
  Ok(
      db->Query("SELECT (SELECT count(*) FROM ms_task_chunk_lifecycle WHERE cluster_id=?),"
                "(SELECT count(*) FROM ms_records WHERE cluster_id=? AND (get_byte(record_key,0) IN (10,11) OR "
                "(get_byte(record_key,0)=17 AND substring(record_key from 18)<>decode('0000000000000000','hex'))))",
                {scope, scope}, rows));
  assert(rows.size() == 1 && rows[0][0] == std::to_string(count * 3) && rows[0][1] == "0");
}

// Hold the second OpenWrite after it owns the Session row and before its OwnerBlob is visible.
// A waiting Close must see the committed sibling before deciding whether to retire this session.
static void CloseWhileOpeningSharedSession(const MetaStoreOptions& config) {
  constexpr uint64_t scope = 752;
  SqlMetadataStore store(config, scope), peer(config, scope);
  Fixture f(store, peer, scope);
  f.options.writer_group_window = 2;
  f.Restart();
  const auto setup = [&](const auto& apply) {
    const auto operation = f.Mut();
    Ok(RetrySerialization([&] { return apply(operation); }));
  };
  SessionLease session, contender;
  BlobId first, sibling;
  setup([&](const Mutation& operation) { return f.b->CreateSession(operation, "competing-writer", contender); });
  setup([&](const Mutation& operation) { return f.a->CreateSession(operation, "shared-close-session", session); });
  setup([&](const Mutation& operation) {
    return f.a->CreateBlob(operation, {65536, ReplicaType::Replica, "first", {}, 3}, first);
  });
  setup([&](const Mutation& operation) {
    return f.a->CreateBlob(operation, {65536, ReplicaType::Replica, "sibling", {}, 3}, sibling);
  });
  Decision<WriteView> opened, next;
  setup([&](const Mutation& operation) { return f.a->OpenWrite(operation, first, session.session_id, opened); });
  const auto& view = std::get<WriteView>(opened);
  const auto& group = view.grant->groups.front();
  f.chunks.CreateUnits(group);
  WriterProgress w{{view.owner, view.view.state.map_version, 0}};
  w.unpublished.emplace().started = 1;
  w.tail = f.chunks.Write(group.plan, "x");

  SqlPool pool(config);
  std::unique_ptr<SqlSession> db;
  SqlRows rows;
  Ok(pool.Acquire(db));
  Ok(
      db->Admin("CREATE FUNCTION pause_shared_open() RETURNS trigger LANGUAGE plpgsql AS "
                "$$ BEGIN PERFORM pg_advisory_xact_lock(752); RETURN NEW; END $$"));
  Ok(
      db->Admin("CREATE TRIGGER pause_shared_open AFTER INSERT ON ms_records FOR EACH ROW "
                "WHEN (NEW.cluster_id=752 AND get_byte(NEW.record_key,0)=5) EXECUTE FUNCTION pause_shared_open()"));
  Ok(db->Query("SELECT pg_advisory_lock(752)", {}, rows));
  Ok(db->Query("SELECT pg_backend_pid()", {}, rows));
  const auto observer = std::stoull(*rows[0][0]);
  const auto open_op = f.Mut(), close_op = f.Mut(), race_op = f.Mut();
  WriterCloseReply closed;
  auto open = std::async(std::launch::async, [&] {
    return RetrySerialization([&] { return f.b->OpenWrite(open_op, sibling, session.session_id, next); });
  });
  const auto opening = WaitForBlockedBackend(*db, observer);
  auto close = std::async(std::launch::async,
                          [&] { return RetrySerialization([&] { return f.a->CloseHandle(close_op, w, closed); }); });
  const auto closing = opening ? WaitForBlockedBackend(*db, opening) : 0;
  // A competing Session starts OpenWrite before the first grant commits. Only one may acquire the Blob.
  Decision<WriteView> rejected;
  auto competing = std::async(std::launch::async, [&] {
    return RetrySerialization([&] { return f.a->OpenWrite(race_op, sibling, contender.session_id, rejected); });
  });
  const auto contender_wait = opening && closing ? WaitForBlockedBackend(*db, opening, closing) : 0;
  Ok(db->Query("SELECT pg_advisory_unlock(752)", {}, rows));
  assert(opening && closing && contender_wait);
  Ok(open.get());
  Ok(close.get());
  assert(competing.get().code == KYTESTORE_BUSY);
  Decision<WriteView> replay;
  Ok(RetrySerialization([&] { return f.a->OpenWrite(open_op, sibling, session.session_id, replay); }));
  const auto& winner = std::get<WriteView>(next);
  const auto& grant = std::get<WriteView>(replay);
  assert(grant.owner.blob.high == sibling.high && grant.owner.blob.low == sibling.low &&
         grant.owner.session_id == session.session_id && grant.owner.epoch == winner.owner.epoch &&
         grant.grant->groups.front().plan.key == winner.grant->groups.front().plan.key);
  assert(!closed.seals.empty() && std::get<AdoptedEnd>(closed.decision).adopted_end == 1);
  Ok(peer.Run(f.call, false, [&](Transaction& tx) -> Status {
    const auto record = tx.Required<SessionRecord>({Table::Session, session.session_id});
    assert(!record.closed && tx.Find({Table::SessionExpiry, record.expires, session.session_id}));
    assert(!tx.Find(MetadataGc::DueKey(Table::Session, session.session_id, record.expires)));
    assert(!tx.Find({Table::OwnerBlob, session.session_id, first.low}));
    assert(tx.Find({Table::OwnerBlob, session.session_id, sibling.low}));
    assert(tx.Required<BlobRecord>({Table::Blob, first.low}).grants.empty());
    return {};
  }));
  const auto& other = std::get<WriteView>(next);
  WriterProgress empty{{other.owner, other.view.state.map_version, 0}};
  empty.unpublished.emplace();
  setup([&](const Mutation& operation) { return f.b->CloseHandle(operation, empty, closed); });
  Ok(peer.Run(f.call, false, [&](Transaction& tx) -> Status {
    const auto record = tx.Required<SessionRecord>({Table::Session, session.session_id});
    assert(record.closed && !tx.Find({Table::SessionExpiry, record.expires, session.session_id}));
    assert(tx.Required<uint64_t>(MetadataGc::DueKey(Table::Session, session.session_id, record.expires)) ==
           record.renew_sn);
    return {};
  }));
  Ok(db->Admin("ALTER TABLE ms_records DISABLE TRIGGER pause_shared_open"));
}

static void RemovalLogContract(const MetaStoreOptions& config) {
  constexpr uint64_t scope = 77;
  SqlMetadataStore store(config, scope), peer(config, scope);
  Fixture f(store, peer, scope);
  metaserver_service::PostgresCatalogTaskContract(f, store);
  metaserver_service::MetadataGcContract(f, store);
  SqlMetadataStore deletes(config, 77499);
  Fixture deletion(deletes, deletes, 77499);
  metaserver_service::DeleteReceiptContract(deletion, deletes, [] { lose_commit_reply = true; });
  assert(!lose_commit_reply);

  const StoreKey key{Table::Sequence, 0, 0, "commit-reply"};
  auto put = [&] {
    Ok(store.Run(f.call, true, [&](Transaction& tx) -> Status {
      tx.Put(key, uint64_t{1});
      return {};
    }));
  };
  auto remove = [&] {
    return store.Run(f.call, true, [&](Transaction& tx) -> Status {
      tx.Erase(key);
      return {};
    });
  };
  put();
  StderrCapture uncertain;
  lose_commit_reply = true;
  assert(remove().code == KYTESTORE_OUTCOME_UNKNOWN && !lose_commit_reply);
  Ok(remove());
  assert(uncertain.Finish().find("event=metadata_removed ") == std::string::npos);
  put();
  unsigned commands = 0;
  command_count = &commands;
  auto status = remove();
  command_count = nullptr;
  Ok(status);
  // BEGIN, authority, SAVEPOINT, DELETE, authority, COMMIT and pool reset. Logging issues no SQL.
  assert(commands == 7);

  SqlPool pool(config);
  std::unique_ptr<SqlSession> db;
  Ok(pool.Acquire(db));
  SqlRows rows;
  Ok(db->Query("SELECT count(*) FROM ms_records WHERE cluster_id=? AND get_byte(record_key,0)>?",
               {scope, uint64_t(Table::Last)}, rows));
  assert(rows.size() == 1 && rows[0][0] == "0");
}

static void ReplaceBindingContract(const MetaStoreOptions& config) {
  constexpr uint64_t scope = 7491;
  SqlMetadataStore primary(config, scope), peer(config, scope);
  Fixture f(primary, peer, scope);
  constexpr size_t rounds = 12;
  std::array<BlobId, 2 * rounds + 1> ids{};
  const auto temporary = [](size_t i) { return "publish/" + std::to_string(i); };
  std::array<Mutation, 2 * rounds> ops{};
  for (size_t i = 0; i < ids.size(); ++i) {
    const auto name = i == ops.size() ? std::string("MANIFEST") : temporary(i);
    Ok(f.a->CreateBlob(f.Mut(), {8192, ReplicaType::Replica, name, {}, 1}, ids[i]));
    if (i < ops.size()) ops[i] = f.Mut();
  }
  // Lose the COMMIT acknowledgement on an occupied name and replay via a different MS connection.
  BlobId staged{}, previous{}, found{};
  Ok(f.a->CreateBlob(f.Mut(), {8192, ReplicaType::Replica, "ack.tmp", {}, 1}, staged));
  Ok(f.a->CreateBlob(f.Mut(), {8192, ReplicaType::Replica, "ack", {}, 1}, previous));
  const auto lost = f.Mut();
  Decision<std::monostate> acknowledged;
  lose_commit_reply = true;
  assert(f.a->RenameBlob(lost, staged, "ack.tmp", "ack", RenameMode::ReplaceExisting, acknowledged).code ==
             KYTESTORE_OUTCOME_UNKNOWN &&
         !lose_commit_reply);
  Ok(f.b->RenameBlob(lost, staged, "ack.tmp", "ack", RenameMode::ReplaceExisting, acknowledged));
  Ok(f.b->LookupBlobId(f.call, "ack", found));
  assert(found.low == staged.low);
  BlobState retired;
  assert(f.a->StatBlob(f.call, previous, retired).code == KYTESTORE_NOT_FOUND);
  // Each round races two independent MS connections against a lookup in a third transaction.
  // A publisher that lost serialization retries the same operation. Every lookup must resolve a live binding.
  std::barrier round(3);
  const auto publish = [&](size_t side, Service& ms) {
    for (size_t r = 0; r < rounds; ++r) {
      const auto i = 2 * r + side;
      const auto name = temporary(i);
      Decision<std::monostate> result;
      round.arrive_and_wait();
      Status status;
      for (unsigned attempt = 0; attempt < 6; ++attempt) {
        status = ms.RenameBlob(ops[i], ids[i], name, "MANIFEST", RenameMode::ReplaceExisting, result);
        if (status.code != KYTESTORE_BUSY) break;
      }
      Ok(status);
      assert(std::holds_alternative<std::monostate>(result));
      round.arrive_and_wait();
    }
  };
  std::thread left(publish, 0, std::ref(*f.a)), right(publish, 1, std::ref(*f.b));
  BlobId observed{};
  for (size_t r = 0; r < rounds; ++r) {
    round.arrive_and_wait();
    for (int read = 0; read < 5; ++read) {
      Ok(f.b->LookupBlobId(f.call, "MANIFEST", observed));
      assert(observed.high == scope && std::ranges::any_of(ids, [&](auto id) { return id.low == observed.low; }));
    }
    round.arrive_and_wait();
    Ok(f.a->LookupBlobId(f.call, "MANIFEST", observed));
    assert(observed.low == ids[2 * r].low || observed.low == ids[2 * r + 1].low);
  }
  left.join();
  right.join();
  BlobState state;
  for (const auto& id : ids) {
    auto s = f.b->StatBlob(f.call, id, state);
    assert(id.low == observed.low ? s.ok() && state.link_count == 1 : s.code == KYTESTORE_NOT_FOUND);
  }
}

// NamespaceContract leaves B with an allocated Blob ID range and the tombstoned maximum ID in cache.
static void NamespaceExchangeContract(Fixture& f) {
  const auto exchanges = [](auto request, kytestore_status_t expected = KYTESTORE_OK) {
    unsigned commands = 0;
    command_count = &commands;
    auto status = request();
    command_count = nullptr;
    assert(status.code == expected);
    return commands;
  };
  constexpr std::array<uint16_t, 2> scopes{KYTESTORE_DEFAULT_NAMESPACE_ID, UINT16_MAX};
  std::array<BlobId, 2> ids;
  for (size_t i = 0; i < scopes.size(); ++i) {
    BlobCreateOptions opt{4096, ReplicaType::Replica, "budget/first", {}, 1, 0, scopes[i]};
    assert(exchanges([&] { return f.b->CreateBlob(f.Mut(), opt, ids[i]); }) == 1);
    assert(kytestore_blob_namespace_id(ids[i]) == scopes[i]);
  }
  // Warm the default writer's session, allocator and placement on a fresh MS. Business IDs remain cold.
  f.Restart();
  SessionLease lease;
  Ok(f.b->CreateSession(f.Mut(), "budget writer", lease));
  BlobId warm{};
  Decision<WriteView> writer;
  Ok(f.b->CreateBlob(f.Mut(), {4096, ReplicaType::Replica, "warm-writer", {}, 1}, warm));
  Ok(f.b->OpenWrite(f.Mut(), warm, lease.session_id, writer));
  std::array<unsigned, 2> stat, open, open_write, lookup, listing;
  for (size_t i = 0; i < scopes.size(); ++i) {
    BlobState state;
    BlobReadMap map;
    stat[i] = exchanges([&] { return f.b->StatBlob(f.call, ids[i], state); });
    open[i] = exchanges([&] { return f.b->OpenRead(f.call, ids[i], map); });
    open_write[i] = exchanges([&] { return f.b->OpenWrite(f.Mut(), ids[i], lease.session_id, writer); });
    assert(state.blob.low == ids[i].low && map.info.blob.low == ids[i].low);
    assert(std::get<WriteView>(writer).owner.blob.low == ids[i].low);
  }
  // The primary and schema guards share one statement with Stat, followed by session cleanup.
  assert(stat[0] == 2 && stat[0] == stat[1]);
  assert(open[0] && open[0] <= 6 && open[0] == open[1]);
  assert(open_write[0] && open_write[0] <= 23 && open_write[0] == open_write[1]);
  BlobId found{};
  unsigned cold = 0;
  for (size_t i = 0; i < scopes.size(); ++i) {
    auto find = [&] { return f.b->LookupBlobId(f.call, "budget/first", found, scopes[i]); };
    if (i) cold = exchanges(find);
    lookup[i] = exchanges(find);
    assert(found.low == ids[i].low && lookup[i] == 2);
    kytestore::BlobListPage page;
    listing[i] = exchanges([&] { return f.b->ListBlobs(f.call, "budget/", "", 1, page, scopes[i]); });
    assert(!page.has_more && page.entries.size() == 1 && page.entries.front().id.low == ids[i].low);
  }
  auto unknown =
      exchanges([&] { return f.b->LookupBlobId(f.call, "budget/first", found, 333); }, KYTESTORE_NAMESPACE_NOT_FOUND);
  assert(listing[0] && listing[0] <= 6 && listing[0] == listing[1]);
  assert(!found.low && unknown && unknown <= 6 && cold == unknown + lookup[1]);
  std::cout << "namespace SQL exchanges: create=1 lookup=" << lookup[1] << " list=" << listing[1] << " stat=" << stat[1]
            << " open_empty_reader=" << open[1] << " open_writer=" << open_write[1] << " cold_lookup=" << cold
            << " unknown_lookup=" << unknown << '\n';
}

static void ReadMapExchangeContract(const MetaStoreOptions& config) {
  constexpr uint64_t scope = 7478;
  SqlMetadataStore writer(config, scope), peer(config, scope);
  Fixture f(writer, peer, scope);
  const auto id = f.SeedSealedGroup("read-map-budget");
  BlobReadMap map;
  bool same = false;
  const auto read = [&](ReadMapStamp stamp, bool bypass = false, uint64_t eof = 4096) {
    unsigned commands = 0;
    command_count = &commands;
    auto status = f.b->ReadMapIfChanged(f.call, stamp, map, same, bypass);
    command_count = nullptr;
    Ok(status);
    assert(map.Valid(id) && map.info.eof == eof);
    return commands;
  };
  const auto cold = read({id});
  assert(!same && cold == 8);
  const ReadMapStamp stamp{id, map.info.first, map.info.eof, map.info.map_version};
  assert(read({id}) == 2 && !same);
  assert(read({id, stamp.first, stamp.eof - 1, stamp.map_version}) == 2 && !same);
  assert(read(stamp) == 2 && same);
  // A source failure must fetch both Mapping and Group even with a matching candidate.
  assert(read(stamp, true) == cold && !same);
  Decision<AdoptedEnd> end;
  Ok(f.a->TruncateBlob(f.Mut(), id, 1024, f.Guard(id), end));
  // A stale stamp and stale server cache pay for a point read and one complete transaction.
  assert(read(stamp, false, 1024) == cold + 2 && !same && map.info.map_version > stamp.map_version);
  assert(read(stamp, false, 1024) == 2 && !same);
  // The first open after a writer resumes must discard the speculative point result.
  ActiveGroupFixture active(f, id);
  active.Checkin(128);
  assert(read({id}, false, 1152) == cold + 3 && !same);
  active.Checkin(256);
  assert(read({id}, false, 1280) == 7 && !same);
  assert(read({id}, true, 1280) == cold + 1 && !same);
  active.Close();
  assert(read({id}, false, 1280) == cold && !same);
  assert(read({id}, false, 1280) == 2 && !same);
  // Guard and existence errors on a warm hit must never be hidden by the candidate.
  SqlPool admin(config);
  std::unique_ptr<SqlSession> db;
  Ok(admin.Acquire(db));
  Ok(db->Write("UPDATE kyte_schema_versions SET version=0 WHERE component='metaserver'"));
  assert(f.b->OpenRead(f.call, id, map).code == KYTESTORE_UNAVAILABLE && map.info.eof == 1280);
  Ok(db->Write("UPDATE kyte_schema_versions SET version=? WHERE component='metaserver'",
               {uint64_t(SqlMetadataStore::kPostgresSchemaVersion)}));
  Decision<std::monostate> deleted;
  Ok(f.a->DeleteBlob(f.Mut(), id, deleted));
  assert(f.b->OpenRead(f.call, id, map).code == KYTESTORE_NOT_FOUND && map.info.eof == 1280);
}

static void NameLookupContract(const MetaStoreOptions& config) {
  constexpr uint64_t scope = 73;
  SqlMetadataStore store(config, scope);
  Fixture f(store, store, scope);
  BlobId created{}, found{};
  Ok(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "point-name", {}, 1}, created));
  unsigned commands = 0;
  command_count = &commands;
  auto status = f.b->LookupBlobId(f.call, "point-name", found);
  command_count = nullptr;
  Ok(status);
  assert(found.high == scope && found.low == created.low && commands == 2);  // Guarded SELECT and DISCARD ALL.

  SqlPool admin(config);
  std::unique_ptr<SqlSession> db;
  Ok(admin.Acquire(db));
  // The last committed binding remains visible throughout an uncommitted removal.
  Ok(db->Begin());
  Ok(db->Write("DELETE FROM ms_records WHERE cluster_id=? AND get_byte(record_key,0)=?",
               {scope, uint64_t(Table::Name)}));
  Ok(f.b->LookupBlobId(f.call, "point-name", found));
  assert(found.high == scope && found.low == created.low);
  Ok(db->Rollback());
  Ok(db->Begin());
  Ok(db->Write("UPDATE kyte_schema_versions SET version=0 WHERE component='metaserver'"));
  Ok(db->Commit());
  for (const auto* name : {"point-name", "missing"})
    assert(f.b->LookupBlobId(f.call, name, found).code == KYTESTORE_UNAVAILABLE && !found.low);
  Ok(db->Write("UPDATE kyte_schema_versions SET version=? WHERE component='metaserver'",
               {uint64_t(SqlMetadataStore::kPostgresSchemaVersion)}));

  // Read-only primaries can serve SELECT successfully. Their positive and negative answers must both be rejected.
  SqlRows names;
  Ok(db->Query("SELECT quote_ident(current_database())", {}, names));
  const auto alter = "ALTER DATABASE " + names.at(0).at(0).value();
  Ok(db->Admin(alter + " SET default_transaction_read_only=on"));
  {
    SqlMetadataStore read_only(config, scope);
    Fixture peer(read_only, read_only, scope);
    for (const auto* name : {"point-name", "missing"})
      assert(peer.a->LookupBlobId(peer.call, name, found).code == KYTESTORE_UNAVAILABLE && !found.low);
  }
  Ok(db->Admin(alter + " RESET default_transaction_read_only"));
  Ok(f.b->LookupBlobId(f.call, "point-name", found));
  assert(f.b->LookupBlobId(f.call, "missing", found).code == KYTESTORE_NOT_FOUND && !found.low);
  const auto expired = Call{scope, 0};
  assert(f.a->LookupBlobId(expired, "point-name", found).code == KYTESTORE_DEADLINE_EXCEEDED && !found.low);

  uint64_t affected = 0;
  Ok(db->Write("UPDATE ms_records SET body=set_byte(body,0,0) WHERE cluster_id=? AND get_byte(record_key,0)=?",
               {scope, uint64_t(Table::Name)}, &affected));
  assert(affected == 1 && f.a->LookupBlobId(f.call, "point-name", found).code == KYTESTORE_CORRUPTION && !found.low);
}

static void DriverContract(MetaStoreOptions config) {
  config.pool_size = 2;
  config.pool_wait = std::chrono::milliseconds(30);
  SqlPool pool(config);
  std::unique_ptr<SqlSession> a, b, extra;
  Ok(pool.Acquire(a));
  Ok(pool.Acquire(b));
  assert(!pool.Stats().waits && !pool.Stats().wait_us);
  assert(pool.Stats().active == config.pool_size && pool.Stats().capacity == config.pool_size && !pool.Stats().waiting);
  assert(pool.Acquire(extra).code == Code::kBusy);
  const auto waited = pool.Stats();
  assert(waited.peak_waiting == 1 && waited.waiting == 0 && waited.active == config.pool_size);
  assert(waited.waits == 1 && waited.wait_us > 0 && waited.timeouts == 1);
  Ok(a->CheckAuthority());
  SqlRows rows;
  Ok(
      a->Admin("CREATE FUNCTION pg_temp.reject_test_statement(text) RETURNS void LANGUAGE plpgsql AS "
               "$$ BEGIN RAISE EXCEPTION 'test rejection' USING ERRCODE=$1; END $$"));
  for (auto code : {"40001", "40P01", "55P03"}) {
    auto rejected = a->Query("SELECT pg_temp.reject_test_statement(?)", {std::string_view(code)}, rows);
    assert(rejected.code == Code::kBusy);
  }
  assert(pool.Stats().serialization_failures == 1 && pool.Stats().deadlocks == 1);
  const std::string bytes("k\0\xff", 3);
  Ok(a->Query("SELECT '?'::text,?::bytea,?::bytea,?::text,?::numeric",
              {SqlBytes{bytes}, SqlBytes{""}, nullptr, UINT64_MAX}, rows));
  assert(rows.size() == 1 && rows[0][0] == "?" && rows[0][1] == bytes && rows[0][2] == "" && !rows[0][3] &&
         rows[0][4] == "18446744073709551615");
  Ok(a->QueryBytes("SELECT ?::bytea,?::bytea,NULL::bytea", {SqlBytes{bytes}, SqlBytes{""}}, rows));
  assert(rows.size() == 1 && rows[0][0] == bytes && rows[0][1] == "" && !rows[0][2]);
  assert(a->QueryBytes("SELECT 1", {}, rows).code == Code::kProtocolError);
  Ok(a->Admin("CREATE TABLE probe(id integer PRIMARY KEY,v bytea)"));
  // An explicit server-side memory rejection aborts the write. A peer can safely use the same key.
  Ok(a->Begin());
  auto oom = a->Write("INSERT INTO probe SELECT 0,NULL FROM pg_temp.reject_test_statement('53200')");
  assert(oom.code == Code::kOutOfMemory);
  Ok(a->Rollback());
  Ok(b->Write("INSERT INTO probe VALUES(0,NULL)"));
  Ok(b->Write("DELETE FROM probe WHERE id=0"));
  Ok(a->Begin());
  Ok(a->Write("INSERT INTO probe VALUES(1,?)", {SqlBytes{bytes}}));
  Ok(a->Savepoint());
  Ok(a->Write("INSERT INTO probe VALUES(2,NULL)"));
  Ok(a->RollbackToSavepoint());
  Ok(a->Commit());
  Ok(b->Begin(SqlSession::Isolation::RepeatableRead));
  Ok(b->Query("SELECT id,v FROM probe ORDER BY id", {}, rows));
  assert(rows.size() == 1 && rows[0][1] == bytes);
  Ok(a->Write("INSERT INTO probe VALUES(2,NULL)"));
  Ok(b->Query("SELECT id FROM probe", {}, rows));
  assert(rows.size() == 1);
  Ok(b->Commit());
  Ok(a->Begin());
  assert(a->Write("INSERT INTO probe VALUES(2,NULL)").code == Code::kAlreadyExists);
  assert(a->Commit().code == Code::kConflict);
  Ok(a->Rollback());
  Ok(a->Query("SELECT set_config('synchronous_commit','off',false)", {}, rows));
  assert(a->CheckAuthority().code == Code::kUnavailable);
  a.reset();
  Ok(pool.Acquire(a));
  Ok(a->CheckAuthority());
  Ok(a->Query("SELECT set_config('default_transaction_read_only','on',false)", {}, rows));
  assert(a->CheckAuthority().code == Code::kUnavailable);
  a.reset();
  Ok(pool.Acquire(a));
  Ok(a->Begin());
  Ok(a->Write("INSERT INTO probe VALUES(3,NULL)"));
  Ok(a->Query("SELECT pg_backend_pid()", {}, rows));
  const auto pid = *rows.at(0).at(0);
  Ok(b->Query("SELECT pg_terminate_backend(?::int,2000)", {pid}, rows));
  assert(a->Commit().code == Code::kOutcomeUnknown);
  a.reset();
  Ok(pool.Acquire(a));
  Ok(a->Query("SELECT id FROM probe ORDER BY id", {}, rows));
  assert(rows.size() == 2 && rows.back()[0] == "2");
}
static void MembershipContract(const MetaStoreOptions& config, uint64_t scope) {
  using namespace kyte::coordinator;
  std::unique_ptr<CoordinatorStore> first, second;
  Ok(kyte::metastore::Provider::Open(config, scope, first));
  Ok(first->Schema(CoordinatorStore::SchemaAction::Apply));
  Ok(kyte::metastore::Provider::Open(config, scope, second));
  Ok(second->Schema(CoordinatorStore::SchemaAction::Check));
  kytestore::tests::PluginTopologyContract(*first, *second);
  kytestore::tests::ResourceTopologyContract(*first, *second);
  ChunkServerReport report{std::string(32, '1'), {"127.0.0.1", 6001}, {std::string(32, '2')}, 60, std::string(32, '3')};
  std::barrier start(2);
  CoordinatorHeartbeatReply a, b;
  std::thread peer([&] {
    start.arrive_and_wait();
    b = second->Report(report, 0);
  });
  start.arrive_and_wait();
  a = first->Report(report, 0);
  peer.join();
  Ok(a.status);
  Ok(b.status);
  assert(a.session && a.session == b.session);
  ChunkServerEndpoint route;
  uint64_t session = 0;
  Ok(second->Resolve(report.node_id, report.disk_ids[0], route, 1000000, &session));
  assert(route == report.endpoint && session == a.session);
  ++report.heartbeat_sn;
  report.accepts_new_groups = false;
  Ok(second->Report(report, session).status);
  std::vector<LiveDisk> disks;
  Ok(first->ListDisks({}, disks, 1000000));
  assert(disks.size() == 1 && !disks[0].accepts_new_groups && disks[0].session == session);
  report.node_id = std::string(32, '4');
  report.attempt_id = std::string(32, '5');
  assert(first->Report(report, 0).status.code == Code::kConflict);
}
int Entry(int, char**) {
  MetaStoreOptions config;
  Ok(MetaStoreOptions::FromEnvironment(config));
  assert(config.backend == "postgres");
  DriverContract(config);
  constexpr uint64_t cluster_id = UINT64_MAX;
  const Call call{cluster_id, 30000000, 197};
  SqlMetadataStore first(config, cluster_id), second(config, cluster_id);
  assert(!first.CheckSchema().ok());
  Ok(first.ApplySchema());
  Ok(second.CheckSchema());
  PreparedBinaryColumns(config);
  PreparedCatalogWrites(config);
  PhysicalTaskAuthority(config);
  {
    constexpr uint64_t scope = 74814;
    std::unique_ptr<MetadataStore> writer, peer;
    Ok(Provider::Open(config, scope, 1, writer));
    Ok(Provider::Open(config, scope, 1, peer));
    Ok(peer->CheckSchema());
    Fixture f(*writer, *peer, scope);
    metaserver_service::CatalogReplayContract(f);
    metaserver_service::SdkCreateReceiptContract(f);
  }
  {
    constexpr uint64_t scope = 74813;
    SqlMetadataStore a(config, scope), b(config, scope);
    Fixture f(a, b, scope);
    SqlPool admin(config);
    std::unique_ptr<SqlSession> db;
    Ok(admin.Acquire(db));
    // A cold foreground Session or task reservation can lose its snapshot to an allocator refill.
    // Abort each business transaction once, independently of which allocator thread runs first.
    Ok(db->Admin("CREATE SEQUENCE probe_session_attempt"));
    Ok(db->Admin("CREATE SEQUENCE probe_task_attempt"));
    Ok(
        db->Admin("CREATE FUNCTION reject_first_probe_change() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                  "IF nextval(TG_ARGV[0]::regclass)=1 THEN RAISE EXCEPTION USING ERRCODE='40001', "
                  "MESSAGE='could not serialize access due to concurrent update'; END IF; RETURN NEW; END $$"));
    Ok(
        db->Admin("CREATE TRIGGER reject_probe_session BEFORE INSERT ON ms_records FOR EACH ROW "
                  "WHEN (NEW.cluster_id=74813 AND get_byte(NEW.record_key,0)=1) "
                  "EXECUTE FUNCTION reject_first_probe_change('probe_session_attempt')"));
    Ok(
        db->Admin("CREATE TRIGGER reject_probe_task BEFORE INSERT ON ms_task_chunk_lifecycle FOR EACH ROW "
                  "WHEN (NEW.cluster_id=74813) EXECUTE FUNCTION reject_first_probe_change('probe_task_attempt')"));
    metaserver_service::CreationProbeHandoff(f, a);
    SqlRows attempts;
    Ok(db->Query("SELECT s.last_value,t.last_value FROM probe_session_attempt s,probe_task_attempt t", {}, attempts));
    assert(attempts.size() == 1 && std::stoull(*attempts[0][0]) >= 2 && std::stoull(*attempts[0][1]) >= 2);
    Ok(db->Admin("ALTER TABLE ms_task_chunk_lifecycle DISABLE TRIGGER reject_probe_task"));
    Ok(db->Admin("ALTER TABLE ms_records DISABLE TRIGGER reject_probe_session"));
  }
  ClaimBatchReuse(config);
  IndependentWorkClaims(config);
  {
    constexpr uint64_t scope = 7477;
    SqlMetadataStore writer(config, scope, 3), peer(config, scope);
    Fixture f(writer, peer, scope);
    metaserver_service::GroupBucketClaimContract(f, writer);
  }
  LostClaimAcknowledgement(config);
  SealReceiptWrites(config);
  AtomicCreateContract(config);
  GroupPublicationRetry(config);
  ClosePublishedTail(config, TailInspection::Healthy);
  ClosePublishedTail(config, TailInspection::BeforeClose);
  ClosePublishedTail(config, TailInspection::Concurrent);
  SyncAcrossGroupBatches(config);
  AtomicPrivateGroupPublication(config, false);
  AtomicPrivateGroupPublication(config, true);
  CloseWhileOpeningSharedSession(config);
  {
    constexpr uint64_t scope = 74;
    SqlMetadataStore writer(config, scope), peer(config, scope);
    Fixture f(writer, peer, scope);
    // Reproduce a native serialization loss during Trim while Seal receipts can update the same Group.
    // PostgreSQL sequences survive rollback, so only the first transaction aborts.
    SqlPool admin(config);
    std::unique_ptr<SqlSession> db;
    Ok(admin.Acquire(db));
    Ok(db->Admin("CREATE SEQUENCE trim_attempt"));
    Ok(
        db->Admin("CREATE FUNCTION abort_first_trim() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                  "IF nextval('trim_attempt')=1 THEN RAISE EXCEPTION USING ERRCODE='40001', "
                  "MESSAGE='could not serialize access due to concurrent update'; END IF; RETURN NEW; END $$"));
    Ok(
        db->Admin("CREATE TRIGGER abort_first_trim BEFORE INSERT ON ms_task_chunk_lifecycle FOR EACH ROW "
                  "WHEN (NEW.cluster_id=74 AND NEW.action=" +
                  std::to_string(ReplicaWork::Trim) + ") EXECUTE FUNCTION abort_first_trim()"));
    metaserver_service::GroupDecisionContract(f, writer);
    SqlRows attempts;
    Ok(db->Query("SELECT last_value FROM trim_attempt", {}, attempts));
    assert(attempts.size() == 1 && std::stoull(*attempts.front().front()) >= 2);
    Ok(db->Admin("ALTER TABLE ms_task_chunk_lifecycle DISABLE TRIGGER abort_first_trim"));
  }
  {
    constexpr uint64_t scope = 7402;
    SqlMetadataStore writer(config, scope), peer(config, scope);
    Fixture f(writer, peer, scope);
    metaserver_service::ConcurrentWorkerSealContract(f, writer);
  }
  SessionGcContract(config);
  NameLookupContract(config);
  ReadMapExchangeContract(config);
  {
    constexpr uint64_t scope = 7403;
    SqlMetadataStore writer(config, scope), peer(config, scope);
    Fixture registry(writer, peer, scope);
    metaserver_service::NamespaceContract(registry);
    NamespaceExchangeContract(registry);
    metaserver_service::ConcurrentNamedLeaseContract(registry);
  }
  ReplaceBindingContract(config);
  RemovalLogContract(config);
  TransactionContract(first, second, call);
  IdRange ids;
  Ok(first.ReserveIds(call, IdKind::Chunk, UINT64_MAX, ids));
  assert(ids.last == UINT64_MAX);
  assert(second.ReserveIds(call, IdKind::Chunk, 1, ids).code == KYTESTORE_METADATA_LIMIT_EXCEEDED);
  // Independent MS instances may both cold-start the same allocator. Each grant owns a distinct committed range.
  IdRange left, right;
  std::barrier start(2);
  auto reserve = [&](SqlMetadataStore& db, IdRange& range) {
    start.arrive_and_wait();
    Ok(db.ReserveIds(call, IdKind::Blob, 1000000, range));
  };
  std::thread peer(reserve, std::ref(second), std::ref(right));
  reserve(first, left);
  peer.join();
  assert(std::min(left.last, right.last) == 1000000 && std::max(left.last, right.last) == 2000000);
  // Cut the reply after the actual primary commits. The first MS must withhold the grant, and the next
  // reservation must start beyond the durable high-water mark even when it comes from a different MS.
  lose_commit_reply = true;
  auto unknown = first.ReserveIds(call, IdKind::Task, 9, ids);
  assert(!lose_commit_reply && unknown.code == KYTESTORE_OUTCOME_UNKNOWN && !ids.remaining);
  Ok(second.ReserveIds(call, IdKind::Task, 3, ids));
  assert(ids.Take() == 10 && ids.last == 12);
  MembershipContract(config, cluster_id);
  SqlPool pool(config);
  std::unique_ptr<SqlSession> session;
  Ok(pool.Acquire(session));
  // An index with the right columns can still hide pending tickets. Schema verification must reject it.
  auto wrong_schema = kyte::meta::sql::PhysicalTasks::Schema();
  std::vector<SqlIndex> wrong_indexes(wrong_schema.indexes.begin(), wrong_schema.indexes.end());
  auto due = std::ranges::find(wrong_indexes, "due", &SqlIndex::name);
  assert(due != wrong_indexes.end());
  due->postgres_predicate = "available_at_us IS NULL";
  wrong_schema.indexes = wrong_indexes;
  SqlSchemaBackend verifier(*session);
  assert(verifier.VerifyTable(wrong_schema).code == Code::kConflict);
  Ok(first.CheckSchema());
  Ok(session->Admin("ALTER TABLE ms_records SET UNLOGGED"));
  assert(first.CheckSchema().code == KYTESTORE_CONFLICT);
  Ok(session->Admin("ALTER TABLE ms_records SET LOGGED"));
  Ok(first.CheckSchema());
  Ok(session->Admin("ALTER TABLE ms_records DROP CONSTRAINT ms_records_record_key_check"));
  assert(first.CheckSchema().code == KYTESTORE_CONFLICT);
  return 0;
}
}  // namespace kytestore::tests::postgres_metastore_driver

extern "C" PGresult* __real_PQgetResult(PGconn*);
extern "C" PGresult* __wrap_PQgetResult(PGconn* conn) {
  using namespace kytestore::tests::postgres_metastore_driver;
  auto* result = __real_PQgetResult(conn);
  if (result && ((lose_commit_reply && std::string_view(PQcmdStatus(result)) == "COMMIT") ||
                 (lose_create_reply && std::string_view(PQcmdStatus(result)) == "CALL"))) {
    lose_commit_reply = false;
    lose_create_reply = false;
    shutdown(PQsocket(conn), SHUT_RDWR);
    PQclear(result);
    return nullptr;
  }
  return result;
}

extern "C" int __real_PQsendQueryParams(PGconn*, const char*, int, const Oid*, const char* const*, const int*,
                                        const int*, int);
extern "C" int __wrap_PQsendQueryParams(PGconn* c, const char* sql, int n, const Oid* types, const char* const* values,
                                        const int* lengths, const int* formats, int result_format) {
  if (auto* count = kytestore::tests::postgres_metastore_driver::command_count) ++*count;
  if (auto* count = kytestore::tests::postgres_metastore_driver::begin_count;
      count && std::string_view(sql).starts_with("BEGIN "))
    ++*count;
  return __real_PQsendQueryParams(c, sql, n, types, values, lengths, formats, result_format);
}

extern "C" int __real_PQsendPrepare(PGconn*, const char*, const char*, int, const Oid*);
extern "C" int __wrap_PQsendPrepare(PGconn* c, const char* name, const char* sql, int n, const Oid* types) {
  using namespace kytestore::tests::postgres_metastore_driver;
  if (command_count) ++*command_count;
  if (batch_calls) {
    assert(n == 3 && types[0] == 1700 && types[1] == 1001 && types[2] == 1001);
    ++batch_calls->prepares;
  }
  return __real_PQsendPrepare(c, name, sql, n, types);
}
extern "C" int __real_PQsendQueryPrepared(PGconn*, const char*, int, const char* const*, const int*, const int*, int);
extern "C" int __wrap_PQsendQueryPrepared(PGconn* c, const char* name, int n, const char* const* values,
                                          const int* lengths, const int* formats, int result_format) {
  using namespace kytestore::tests::postgres_metastore_driver;
  if (command_count) ++*command_count;
  if (batch_calls) {
    assert(n == 3 && formats[0] == 0 && formats[1] == 1 && formats[2] == 1);
    ++batch_calls->executions;
  }
  return __real_PQsendQueryPrepared(c, name, n, values, lengths, formats, result_format);
}
