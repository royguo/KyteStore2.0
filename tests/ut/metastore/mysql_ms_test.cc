#include <barrier>
#include <cassert>
#include <cstring>
#include <future>
#include <iostream>
#include <thread>
#include <utility>

#include "client/coordinator_client.h"
#include "coordinator/coordinator.h"
#include "kytestore/cpp/sdk.h"
#include "metaserver/metaserver.h"
#include "metaserver/sql_store.h"
#include "metastore/mysql.h"
#include "metastore/provider.h"
#include "protocol/control_socket.h"
#include "protocol/meta_heartbeat.h"
#include "protocol/native_control.h"
#include "ut/common/metaserver_fixture.h"
#include "ut/common/sql_transactions.h"

struct st_mysql;
extern "C" int __real_mysql_query(st_mysql*, const char*);

namespace kytestore::tests::mysql_ms_driver {
using namespace meta_fixture;
using kyte::metastore::MetaStoreOptions;
using kyte::metastore::MysqlPool;
using kyte::metastore::MysqlSession;
using kyte::metastore::SqlRows;

class Driver {
 public:
  static inline thread_local bool stop_at_commit = false;
  static inline thread_local std::barrier<>* hold_commit = nullptr;
  static inline thread_local std::barrier<>* before_receipt = nullptr;
  static void Pause(const char* stage) {
    std::cout << stage << std::endl;
    std::string acknowledgement;
    assert(std::getline(std::cin, acknowledgement) && acknowledgement == "continue");
  }
  static constexpr uint64_t kClusterId = 70;
  static constexpr Call call{kClusterId, 30000000, 906};
  static constexpr Mutation create{call, {940, 1}};
  static constexpr BlobCreateOptions options{16384, ReplicaType::Replica, "receipt"};
  static OperationQuery Receipt() {
    return {create.operation_id, MutationMethod::CreateBlob, {}, Arguments().Add(options).Hash()};
  }
  static void GcLockPriority(SqlMetadataStore& store, const Call& call) {
    const StoreKey key{Table::Sequence, 0, 0, "gc-lock"};
    Ok(store.Run(call, true, [&](Transaction& tx) -> Status {
      tx.Put(key, uint64_t{1});
      return {};
    }));
    std::barrier stage(2);
    std::thread holder([&] {
      Ok(store.Run(call, true, [&](Transaction& tx) -> Status {
        assert(tx.Find(key));
        stage.arrive_and_wait();
        stage.arrive_and_wait();
        return {};
      }));
    });
    stage.arrive_and_wait();
    Ok(store.Background(call, false, [&](Transaction& tx) -> Status {
      assert(tx.Keys(key, key, 1) == std::vector<StoreKey>{key});
      return {};
    }));
    auto blocked = store.Background(call, true, [&](Transaction& tx) -> Status {
      tx.Find(key);
      return {};
    });
    stage.arrive_and_wait();
    holder.join();
    assert(blocked.code == KYTESTORE_BUSY && blocked.message.find("3572") != std::string::npos);
  }
  static void WorkQueueLocks(MetaStoreOptions config) {
    constexpr auto cluster_id = kClusterId + 5;
    config.pool_size = 1;
    SqlMetadataStore first(config, cluster_id), second(config, cluster_id);
    Fixture f(first, second, cluster_id);
    const StoreKey begin{Table::Ready}, end{Table::Ready, UINT64_MAX, UINT64_MAX};
    const auto while_locked = [&](std::optional<StoreKey> expected, auto compete) {
      std::barrier stage(2);
      std::thread worker([&] {
        Ok(first.RunWorkClaim(f.call, [&](Transaction& tx) -> Status {
          const auto ready = tx.Range(begin, end, 1);
          assert(expected ? (ready.size() == 1 && ready.front().first == *expected) : ready.empty());
          stage.arrive_and_wait();
          stage.arrive_and_wait();
          return {};
        }));
      });
      stage.arrive_and_wait();
      auto contender = std::async(std::launch::async, compete);
      const bool independent = contender.wait_for(std::chrono::seconds(3)) == std::future_status::ready;
      stage.arrive_and_wait();
      worker.join();
      contender.get();
      assert(independent);
    };

    // A row-logged primary can poll without holding the final gap in a sparse cluster.
    MysqlPool inspector(config);
    std::unique_ptr<MysqlSession> db;
    SqlRows settings;
    Ok(inspector.Acquire(db));
    Ok(db->Query("SELECT @@log_bin AND @@session.binlog_format='STATEMENT'", {}, settings));
    BlobId old, next;
    Ok(f.a->CreateBlob({f.call, {100, 1}}, {65536, ReplicaType::Replica, "old", {}, 3}, old));
    if (settings.at(0).at(0) == "0") {
      while_locked({}, [&] {
        Ok(f.b->CreateBlob({f.call, {101, 1}}, {65536, ReplicaType::Replica, "new", {}, 3}, next));
      });
      assert(old.high == cluster_id && next.high == cluster_id && next.low == old.low + f.options.id_batch_size);
    }

    const StoreKey head{Table::Ready, 1, 901}, tail{Table::Ready, 1, 902};
    Ok(first.Run(f.call, true, [&](Transaction& tx) -> Status {
      tx.Put(head, head.index);
      tx.Put(tail, tail.index);
      return {};
    }));
    // A second worker can lock the next ticket while the first still holds the head.
    while_locked(head, [&] {
      Ok(second.RunWorkClaim(f.call, [&](Transaction& tx) -> Status {
        const auto ready = tx.Range(begin, end, 1);
        assert(ready.size() == 1 && ready.front().first == tail);
        tx.Erase(tail);
        return {};
      }));
    });
    Ok(second.Run(f.call, false, [&](Transaction& tx) -> Status {
      assert(tx.Find(head) && !tx.Find(tail));
      return {};
    }));
  }
  static void RoutingSnapshot(MetaStoreOptions config) {
    constexpr auto cluster_id = kClusterId + 6;
    config.pool_size = 1;
    SqlMetadataStore first(config, cluster_id), second(config, cluster_id);
    Fixture f(first, second, cluster_id);
    const auto id = f.SeedSealedGroup("snapshot");
    BlobReadMap old;
    Ok(f.a->OpenRead(f.call, id, old));
    const auto& route = old.blocks.at(0).groups.at(0);
    assert(old.info.eof == 4096 && (route.eligible_slots & 1));
    const StoreKey blob{Table::Blob, id.low}, group{Table::Group, route.group_id}, mapping{Table::Mapping, id.low, 0};
    std::promise<void> staged, release, committed, pinned;
    auto allow_commit = release.get_future(), did_commit = committed.get_future();
    std::thread writer([&] {
      Ok(second.Run(f.call, true, [&](Transaction& tx) -> Status {
        auto b = tx.Required<BlobRecord>(blob);
        auto g = tx.Required<GroupRecord>(group);
        ++b.state.map_version;
        g.isolated_slots |= 1;
        tx.Put(blob, b);
        tx.Put(group, g);
        // Rewriting the mapping to the same value also holds its primary-key lock across the snapshot.
        tx.Put(mapping, route.group_id);
        staged.set_value();
        allow_commit.wait();
        return {};
      }));
      committed.set_value();
    });
    staged.get_future().wait();
    std::thread reader([&] {
      Ok(first.ReadMapSnapshot(f.call, [&](Transaction& tx) -> Status {
        assert(tx.Required<BlobRecord>(blob).state.map_version == old.info.map_version);
        pinned.set_value();
        did_commit.wait();
        auto rows = tx.Range(mapping, mapping, 1);
        assert(rows.size() == 1 && std::get<uint64_t>(rows[0].second) == route.group_id);
        auto groups = tx.ReadGroups(std::array{route.group_id});
        assert(groups.size() == 1 && !(groups[0].isolated_slots & 1));
        return {};
      }));
    });
    const bool independent = pinned.get_future().wait_for(std::chrono::seconds(3)) == std::future_status::ready;
    release.set_value();
    writer.join();
    reader.join();
    assert(independent);
    BlobReadMap fresh;
    Ok(f.a->OpenRead(f.call, id, fresh));
    assert(fresh.info.map_version == old.info.map_version + 1 && fresh.info.eof == old.info.eof);
    assert(fresh.blocks.at(0).groups.at(0).eligible_slots == (route.eligible_slots & ~UINT64_C(1)));
  }
  static void RangeDeadlock(SqlMetadataStore& first, SqlMetadataStore& second) {
    const StoreKey low{Table::Mapping, 871, 1}, high{Table::Mapping, 871, 2};
    Ok(first.Run(call, true, [&](Transaction& tx) -> Status {
      tx.Put(low, uint64_t(1));
      tx.Put(high, uint64_t(2));
      return {};
    }));
    std::barrier held(2);
    std::thread heavyweight([&] {
      Ok(first.Run(call, true, [&](Transaction& tx) -> Status {
        tx.Put(high, uint64_t(3));
        // InnoDB chooses the cheaper reader as victim. These writes keep the victim deterministic.
        for (unsigned i = 1; i <= 16; ++i) tx.Put({Table::Mapping, 872, i}, uint64_t(i));
        held.arrive_and_wait();
        assert(tx.Required<uint64_t>(low) == 1);
        return {};
      }));
    });
    auto outcome = second.Run(call, true, [&](Transaction& tx) -> Status {
      assert(tx.Required<uint64_t>(low) == 1);
      held.arrive_and_wait();
      (void)tx.Range(low, high, 2);
      return {};
    });
    heavyweight.join();
    assert(outcome.code == KYTESTORE_BUSY && outcome.message.find("1213") != std::string::npos);
  }
  static void IndependentCreates(const MetaStoreOptions& config) {
    constexpr auto cluster_id = kClusterId + 42;
    SqlMetadataStore a(config, cluster_id), b(config, cluster_id);
    Fixture f(a, b, cluster_id);
    BlobId first, second;
    Ok(f.a->CreateBlob(f.Mut(), {16384, ReplicaType::Replica, "prime-a"}, first));
    Ok(f.b->CreateBlob(f.Mut(), {16384, ReplicaType::Replica, "prime-b"}, second));
    const auto one = f.Mut(), two = f.Mut();
    std::barrier stage(2);
    std::thread holder([&] {
      hold_commit = &stage;
      Ok(f.a->CreateBlob(one, {16384, ReplicaType::Replica, "held"}, first));
    });
    stage.arrive_and_wait();
    auto concurrent = std::async(std::launch::async, [&] {
      return f.b->CreateBlob(two, {16384, ReplicaType::Replica, "independent"}, second);
    });
    const bool finished = concurrent.wait_for(std::chrono::seconds(3)) == std::future_status::ready;
    stage.arrive_and_wait();
    holder.join();
    Ok(concurrent.get());
    assert(finished && first.low != second.low);

    // Preserve an existing object even if its ID unexpectedly overlaps a locally held range.
    const BlobId collision{cluster_id, first.low + 1};
    Ok(a.Run(f.call, true, [&](Transaction& tx) -> Status {
      BlobRecord old;
      old.state.blob = collision;
      old.state.capacity_bytes = 32768;
      tx.Put({Table::Blob, collision.low}, old);
      return {};
    }));
    BlobId denied;
    const auto bad = f.Mut();
    const BlobCreateOptions spec{8192, ReplicaType::Replica, "collision", {}, 1};
    assert(f.a->CreateBlob(bad, spec, denied).code == KYTESTORE_CORRUPTION && !denied.low);
    assert(f.b->LookupBlobId(f.call, "collision", denied).code == KYTESTORE_NOT_FOUND);
    OperationState result;
    Ok(f.b->QueryOperation(f.call, {bad.operation_id, MutationMethod::CreateBlob, {}, Arguments().Add(spec).Hash()},
                           result));
    assert(std::holds_alternative<OperationNotRecorded>(result));
    Ok(b.Run(f.call, false, [&](Transaction& tx) -> Status {
      assert(tx.Required<BlobRecord>({Table::Blob, collision.low}).state.capacity_bytes == 32768);
      return {};
    }));
  }
  static void RejectedGroupReplay(const MetaStoreOptions& config) {
    constexpr auto cluster_id = kClusterId + 8;
    SqlMetadataStore first(config, cluster_id), second(config, cluster_id);
    Fixture f(first, second, cluster_id);
    BlobId id;
    Ok(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "rejected-replay", {}, 1}, id));
    const auto op = f.Mut();
    CommitChunkGroupRequest invalid{};
    invalid.writer.position.owner.blob = id;  // The writer has no lease.
    auto other = invalid;
    other.keep_sealed_tail = !invalid.keep_sealed_tail;
    const auto key = StoreKey::Operation(id.low, op.operation_id);
    const OperationRecord winner{MutationMethod::CommitChunkGroup, Arguments().Add(other).Hash(),
                                 CompletedOperation{{KYTESTORE_CONFLICT, "peer rejected the other request"}, {}}};
    std::barrier gate(2);
    Status rejected;
    std::thread losing([&] {
      before_receipt = &gate;
      CommittedChunkGroup out;
      rejected = f.a->CommitChunkGroup(op, invalid, out);
      assert(!before_receipt && "the rejected operation never reached its receipt write");
    });
    gate.arrive_and_wait();
    // The missing lease rejects the request without writing anything. The first savepoint precedes
    // the receipt write. Race a peer at that point while InnoDB can still hold the gap lock.
    std::barrier contest(2);
    bool inserted = false;
    const auto claim = [&](bool synchronize) {
      return second.Run(f.call, true, [&](Transaction& tx) -> Status {
        if (synchronize) contest.arrive_and_wait();
        inserted = tx.InsertIfAbsent(key, winner);
        return {};
      });
    };
    Status peer;
    std::thread competing([&] { peer = claim(true); });
    contest.arrive_and_wait();
    gate.arrive_and_wait();
    losing.join();
    competing.join();
    if (peer.code == KYTESTORE_BUSY) peer = claim(false);
    Ok(peer);
    if (rejected.code == KYTESTORE_BUSY) {
      CommittedChunkGroup out;
      rejected = f.a->CommitChunkGroup(op, invalid, out);
    }
    assert(rejected.code == KYTESTORE_CONFLICT);
    OperationState record;
    const auto original = Arguments().Add(invalid).Hash();
    const auto& accepted = inserted ? winner.arguments : original;
    const auto& denied = inserted ? original : winner.arguments;
    Ok(f.b->QueryOperation(f.call, {op.operation_id, winner.method, id, accepted}, record));
    const auto& durable = std::get<CompletedOperation>(record).status;
    assert(durable.code == KYTESTORE_CONFLICT);
    assert((durable.message == "peer rejected the other request") == inserted);
    assert(f.b->QueryOperation(f.call, {op.operation_id, winner.method, id, denied}, record).code ==
           KYTESTORE_CONFLICT);
  }
  static void Contracts(const MetaStoreOptions& config) {
    {
      constexpr uint64_t scope = kClusterId + 41;
      SqlMetadataStore primary(config, scope), peer(config, scope);
      Fixture sdk(primary, peer, scope);
      metaserver_service::SdkCreateReceiptContract(sdk);
    }
    IndependentCreates(config);
    WorkQueueLocks(config);
    RoutingSnapshot(config);
    RejectedGroupReplay(config);
    for (unsigned i : {1, 2, 7, 9}) {
      uint64_t cluster_id = kClusterId + i;
      SqlMetadataStore a(config, cluster_id), b(config, cluster_id);
      Ok(a.CheckSchema());
      Fixture fixture(a, b, cluster_id);
      if (i == 1) metaserver_service::ContentionContract(fixture);
      if (i == 2) metaserver_service::ReplicaContract(fixture);
      if (i == 7) metaserver_service::GroupBatchContract(fixture, a);
      if (i == 9) metaserver_service::NamespaceContract(fixture);
    }
    SqlMetadataStore a(config, kClusterId), b(config, kClusterId);
    TransactionContract(a, b, call);
    RangeDeadlock(a, b);
    // Exercise the store-owning host entry point and cross-pool resolution.
    Fixture f(a, b, kClusterId);
    kyte::v2::MetaServer server;
    Ok(server.Initialize(config, f.coordinator, f.chunks, f.options));
    Ok(server.Start());
    BlobId id{}, found{};
    Ok(server.Api()->CreateBlob(f.Mut(), {32768, ReplicaType::Replica, "owned", {}, 1}, id));
    Ok(f.b->LookupBlobId(call, "owned", found));
    assert(found.high == id.high && found.low == id.low);
  }
  static void Names(Sdk& sdk, Sdk& other_cluster, const std::string& address) {
    BlobId a{}, b{}, found{};
    Ok(sdk.CreateBlob({4096, ReplicaType::Replica, "names/first", {}, 1}, a));
    Ok(sdk.CreateBlob({4096, ReplicaType::Replica, "names/second", {}, 1}, b));
    Sdk peer;
    Ok(peer.Initialize({address}));
    std::barrier start(2);
    Status concurrent;
    std::thread contender([&] {
      start.arrive_and_wait();
      concurrent = peer.HardLinkBlob(b, "names/race");
    });
    start.arrive_and_wait();
    auto local = sdk.HardLinkBlob(a, "names/race");
    contender.join();
    assert((local.ok() && concurrent.code == KYTESTORE_ALREADY_EXISTS) ||
           (concurrent.ok() && local.code == KYTESTORE_ALREADY_EXISTS));
    const auto owner = local.ok() ? a : b;
    const auto other = local.ok() ? b : a;
    Ok(sdk.LookupBlobId("names/race", found));
    assert(found.low == owner.low && found.high == owner.high);
    assert(sdk.UnlinkBlob(other, "names/race").code == KYTESTORE_CONFLICT);
    assert(sdk.DeleteBlob(owner).code == KYTESTORE_CONFLICT);
    assert(sdk.RenameBlob(owner, "names/race", "names/second").code == KYTESTORE_ALREADY_EXISTS);
    Ok(sdk.RenameBlob(owner, "names/race", "names/race"));
    assert(other_cluster.HardLinkBlob(owner, "names/foreign").code == KYTESTORE_CLUSTER_MISMATCH);

    // Lose both replies on the first endpoint after each commit. The peer must
    // return the original decision even when the original name is already gone.
    auto replay = [&](auto mutate, const char* site = "ms.names.drop_reply") {
#ifdef KYTE_ENABLE_FAULT_INJECTION
      kytestore::fault::Configure(7, {{site, 1000000, 0, 2, client::Code::kUnavailable}});
#endif
      Sdk fresh;
      Ok(fresh.Initialize({address}));
      Ok(mutate(fresh));
#ifdef KYTE_ENABLE_FAULT_INJECTION
      assert(kytestore::fault::Snapshot().front().hits == 2);
      kytestore::fault::Reset();
#endif
    };
    replay([&](Sdk& s) { return s.TruncateBlob(a, 0); }, "ms.extent.drop_reply");
    uint64_t first = 9;
    replay([&](Sdk& s) { return s.FTruncateBlob(a, 0, first); }, "ms.extent.drop_reply");
    assert(!first);
    replay([&](Sdk& s) { return s.HardLinkBlob(a, "names/replay"); });
    replay([&](Sdk& s) { return s.RenameBlob(a, "names/replay", "names/moved"); });
    assert(sdk.LookupBlobId("names/replay", found).code == KYTESTORE_NOT_FOUND);
    replay([&](Sdk& s) { return s.UnlinkBlob(a, "names/moved"); });
    Ok(sdk.UnlinkBlob(owner, "names/race"));
    BlobStat stat;
    Ok(sdk.StatBlob(a, stat));
    assert(stat.link_count == 1);
    replay([&](Sdk& s) { return s.DeleteBlob(b); });
    assert(sdk.StatBlob(b, stat).code == KYTESTORE_NOT_FOUND);
    replay([&](Sdk& s) { return s.UnlinkBlob(a, "names/first"); });
    BlobId replaced{};
    Ok(sdk.CreateBlob({4096, ReplicaType::Replica, "names/first", {}, 1}, replaced));
    assert(replaced.low != a.low && sdk.UnlinkBlob(a, "names/first").code == KYTESTORE_NOT_FOUND);
    Ok(sdk.LookupBlobId("names/first", found));
    assert(found.low == replaced.low);
#ifdef KYTE_ENABLE_FAULT_INJECTION
    kytestore::fault::Configure(8, {{"ms.names.drop_reply", 1000000, 0, UINT64_MAX, client::Code::kUnavailable}});
    auto unknown = sdk.RenameBlob(replaced, "names/first", "names/unconfirmed");
    kytestore::fault::Reset();
    assert(unknown.code == KYTESTORE_OUTCOME_UNKNOWN);
    Ok(peer.LookupBlobId("names/unconfirmed", found));
    assert(found.low == replaced.low);
#endif
  }

  static void NamePages(Sdk& sdk, const std::string& address) {
    BlobId id{};
    Ok(sdk.CreateBlob({4096, ReplicaType::Replica, "~last", {}, 1}, id));
    std::vector<std::string> aliases;
    std::string prefix(KYTESTORE_BLOB_NAME_MAX_BYTES - 4, char(0xff));
    prefix.front() = 'p';
    for (uint32_t i = 0; i < KYTESTORE_BLOB_NAME_PAGE_MAX; ++i) {
      auto& alias = aliases.emplace_back(prefix + std::to_string(1000 + i));
      Ok(sdk.HardLinkBlob(id, alias));
    }
    kytestore_blob_client_t* client = nullptr;
    kytestore_blob_sdk_options_t opts{};
    opts.coordinator_endpoints = {address.data(), address.size()};
    assert(kytestore_blob_client_init(opts, &client).code == KYTESTORE_OK);
    std::vector<kytestore_blob_name_entry_t> slots(aliases.size());
    uint32_t count = 0;
    uint8_t more = 0;
    assert(kytestore_blob_list_names(client, id, {}, slots.size(), slots.data(), &count, &more).code == KYTESTORE_OK);
    assert(count == aliases.size() && more);
    for (size_t i = 0; i < slots.size(); ++i)
      assert(slots[i].data[slots[i].size] == 0 && std::string_view(slots[i].data, slots[i].size) == aliases[i]);
    const std::string source = prefix + "name", link = prefix + "link", target = prefix + "move";
    const kytestore_blob_string_view_t first{source.data(), source.size()}, alias{link.data(), link.size()},
        moved{target.data(), target.size()};
    kytestore_blob_create_options_t create{};
    create.capacity_bytes = 4096;
    create.replica_type = KYTESTORE_REPLICA;
    create.blob_name = first;
    kytestore_blob_id_t object{};
    assert(kytestore_blob_create(client, create, &object).code == KYTESTORE_OK);
    assert(kytestore_blob_hard_link(client, object, alias).code == KYTESTORE_OK);
    assert(kytestore_blob_rename(client, object, alias, moved).code == KYTESTORE_OK);
    kytestore_blob_id_t found{};
    assert(kytestore_blob_lookup_id(client, moved, &found).code == KYTESTORE_OK && found.high == object.high &&
           found.low == object.low);
    assert(kytestore_blob_lookup_id(client, alias, &found).code == KYTESTORE_NOT_FOUND);
    assert(kytestore_blob_delete(client, object).code == KYTESTORE_CONFLICT);
    assert(kytestore_blob_unlink(client, object, first).code == KYTESTORE_OK);
    assert(kytestore_blob_delete(client, object).code == KYTESTORE_OK);
    assert(kytestore_blob_list_names(client, object, {}, 1, slots.data(), &count, &more).code == KYTESTORE_NOT_FOUND);
    assert(count == 0 && more == 0);
    kytestore_blob_client_release(client);
    BlobNamePage page;
    Ok(sdk.ListBlobNames(id, {}, KYTESTORE_BLOB_NAME_PAGE_MAX, page));
    assert(page.names == aliases && page.has_more);
    Ok(sdk.ListBlobNames(id, page.names.back(), 1, page));
    assert(page.names == std::vector<std::string>{"~last"} && !page.has_more);
    Ok(sdk.ListBlobNames(id, page.names.back(), 1, page));
    assert(page.names.empty() && !page.has_more);
    Ok(sdk.UnlinkBlob(id, aliases.front()));
    Ok(sdk.ListBlobNames(id, aliases.front(), 1, page));
    assert(page.names == std::vector<std::string>{aliases[1]} && page.has_more);
  }

  static void Discovery(const MetaStoreOptions& db) {
    using namespace kyte;
    using namespace kyte::coordinator;
    constexpr uint64_t a = 7401, b = 7402;
    std::unique_ptr<CoordinatorStore> registry;
    for (auto cluster : {a, b}) {
      Ok(kyte::metastore::Provider::Open(db, cluster, registry));
      Ok(registry->Schema(CoordinatorStore::SchemaAction::Apply));
    }
    v2::CoordinatorOptions opts;
    opts.cluster_id = a;
    opts.port = 0;
    opts.metastore = db;
    v2::Coordinator coordinator_a, coordinator_b;
    Ok(coordinator_a.Initialize(opts));
    Ok(coordinator_a.Start());
    opts.cluster_id = b;
    Ok(coordinator_b.Initialize(opts));
    Ok(coordinator_b.Start());
    const ChunkServerEndpoint ep_a{"127.0.0.1", coordinator_a.port()}, ep_b{"127.0.0.1", coordinator_b.port()};
    kyte::coordinator::CoordinatorClient client_a({ep_a}), client_b({ep_b});
    ServiceDirectory da, dbview;
    const auto wait = [](auto&& predicate) {
      const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(10);
      while (!predicate()) {
        assert(std::chrono::steady_clock::now() < end);
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
      }
    };
    wait([&] { return client_a.Discover(da).ok() && client_b.Discover(dbview).ok(); });
    assert(da.cluster_id == a && dbview.cluster_id == b && da.metaservers.empty() && dbview.metaservers.empty());
    ChunkServerReport report{
        std::string(32, 'a'), {"127.0.0.1", 32122}, {std::string(32, 'b')}, 60, std::string(32, 'c')};
    auto first = client_a.Report(report, 0);
    Ok(first.status);
    ChunkServerEndpoint route;
    assert(client_b.Resolve(report.node_id, report.disk_ids.front(), route).code == Code::kNotFound);
    auto other = client_b.Report(report, 0);
    Ok(other.status);
    assert(first.session != other.session);
    ++report.heartbeat_sn;
    assert(client_b.Report(report, first.session).status.code == Code::kConflict);
    Ok(client_a.Report(report, first.session).status);

    Faults faults;
    ChunkClient chunks(faults);
    v2::MetaServerNetworkOptions net;
    net.coordinator_endpoints = {ep_a};
    net.port = 0;
    net.heartbeat_interval_seconds = 1;
    v2::MetaServer msa, peer, msb;
    Ok(msa.Initialize(db, net, chunks));
    Ok(peer.Initialize(db, net, chunks));
    net.coordinator_endpoints = {ep_b};
    Ok(msb.Initialize(db, net, chunks));
    Ok(msa.Start());
    Ok(peer.Start());
    Ok(msb.Start());
    wait([&] {
      return client_a.Discover(da).ok() && da.metaservers.size() == 2 && client_b.Discover(dbview).ok() &&
             dbview.metaservers.size() == 1;
    });
    const auto beat = [&](uint64_t cluster_id, uint64_t token) {
      kyte::protocol::MetaHeartbeatWire::Frame frame;
      Ok(kyte::protocol::MetaHeartbeatWire::Encode({report.node_id, report.disk_ids[0], token, cluster_id}, frame));
      v2::local::IoDeadline deadline(1000000);
      bool sent = false;
      return kyte::protocol::NativeControl::Send(da.metaservers.front(), frame, deadline, sent, [&](int fd) {
        assert(kyte::protocol::ControlSocket::Transfer(fd, frame, false, deadline));
        return kyte::protocol::MetaHeartbeatWire::CheckReply(cluster_id, token, frame);
      });
    };
    Ok(beat(a, first.session));
    assert(beat(a, other.session).code == Code::kConflict);
    assert(beat(b, other.session).code == Code::kClusterMismatch);
    const auto addr = [](const ChunkServerEndpoint& e) { return e.ip + ":" + std::to_string(e.port); };
    Sdk sdk_a, sdk_b;
    Ok(sdk_a.Initialize({addr(ep_a)}));
    Ok(sdk_b.Initialize({addr(ep_b)}));
    std::string name(KYTESTORE_BLOB_NAME_MAX_BYTES, 'z');
    name[1] = '\t';
    name[2] = '\n';
    name[3] = char(0xff);
    BlobCreateOptions spec{4096, ReplicaType::Replica, name, {}, 1};
    BlobId left{}, right{}, found{};
    Ok(sdk_a.CreateBlob(spec, left));
    assert(sdk_a.CreateBlob(spec, found).code == KYTESTORE_ALREADY_EXISTS && !found.high && !found.low);
    assert(sdk_b.LookupBlobId(name, found).code == KYTESTORE_NOT_FOUND);
    Ok(sdk_b.CreateBlob(spec, right));
    assert(left.high == a && right.high == b && left.low == right.low);
    Names(sdk_a, sdk_b, addr(ep_a));
    NamePages(sdk_a, addr(ep_a));
#ifdef KYTE_ENABLE_FAULT_INJECTION
    // A lost successful response is resolved by reading the original decision on a peer.
    BlobCreateOptions replay{4096, ReplicaType::Replica, "lost-create-reply", {}, 1};
    fault::Configure(1, {{"ms.catalog.drop_create_reply", 1000000, 0, 2, Code::kUnavailable}});
    Ok(sdk_a.CreateBlob(replay, found));
    const auto recovered = found;
    Ok(sdk_a.LookupBlobId(replay.blob_name, found));
    assert(found.high == a && found.low == recovered.low && fault::Snapshot().front().hits == 1);
    replay.blob_name = "unconfirmed-create";
    fault::Configure(2, {{"ms.catalog.drop_create_reply", 1000000, 0, UINT64_MAX, Code::kUnavailable},
                         {"ms.catalog.drop_resolve_create_reply", 1000000, 0, UINT64_MAX, Code::kUnavailable}});
    assert(sdk_a.CreateBlob(replay, found).code == KYTESTORE_OUTCOME_UNKNOWN && !found.low);
    fault::Reset();
    Ok(sdk_a.LookupBlobId(replay.blob_name, found));
    assert(found.high == a && found.low != recovered.low);
#endif
    SessionLease lease;
    assert(msa.Api()->CreateSession({{0, 1000000}, {42, 1}}, "client", lease).code == KYTESTORE_CLUSTER_MISMATCH);
    assert(msa.Api()->CreateBlob({{b, 1000000}, {42, 2}}, spec, found).code == KYTESTORE_CLUSTER_MISMATCH);
    msa.Stop();
    wait([&] { return client_a.Discover(da).ok() && da.metaservers.size() == 1; });
    Ok(sdk_a.LookupBlobId(name, found));
    assert(found.high == left.high && found.low == left.low);
    // The warm catalog still works through the peer MS when Coordinator is down.
    coordinator_a.Stop();
    Ok(sdk_a.LookupBlobId(name, found));
    assert(found.high == left.high);
    v2::MetaServer late;
    net.coordinator_endpoints = {ep_a};
    Ok(late.Initialize(db, net, chunks));
    Ok(late.Start());
    assert(!late.Api());
    opts.port = ep_a.port;
    v2::Coordinator moved;
    Ok(moved.Initialize(opts));
    Ok(moved.Start());
    wait([&] { return client_a.Discover(da).code == Code::kClusterMismatch; });
    assert(client_a.Report(report, 0).status.code == Code::kClusterMismatch);
    wait([&] { return late.Api() != nullptr; });
    net.coordinator_endpoints = {ep_b};
    // A stale directory may lead to a live address now serving another cluster.
    auto old_ms_port = peer.port();
    peer.Stop();
    v2::MetaServer foreign;
    net.port = old_ms_port;
    Ok(foreign.Initialize(db, net, chunks));
    Ok(foreign.Start());
    wait([&] { return foreign.Api() != nullptr; });
    spec.blob_name = "never-create-abroad";
    assert(sdk_a.CreateBlob(spec, found).code == KYTESTORE_CLUSTER_MISMATCH && !found.low);
    assert(sdk_b.LookupBlobId(spec.blob_name, found).code == KYTESTORE_NOT_FOUND);
  }
  static int Run(std::string_view mode) {
    MetaStoreOptions config;
    Ok(MetaStoreOptions::FromEnvironment(config));
    // Allow provisioning to finish its DDL. Fault probes use shorter transport timeouts.
    config.io_timeout_seconds = mode == "schema" ? 30 : 3;
    SqlMetadataStore store(config, kClusterId);
    Fixture f(store, store, kClusterId);
    if (mode == "schema") {
      Ok(store.ApplySchema());
      Ok(store.CheckSchema());
    } else if (mode == "gc") {
      SqlMetadataStore primary(config, kClusterId + 4), peer(config, kClusterId + 4);
      Fixture gc(primary, peer, kClusterId + 4);
      GcLockPriority(primary, gc.call);
      metaserver_service::MetadataGcContract(gc, primary);
    } else if (mode == "discovery")
      Discovery(config);
    else if (mode == "contracts")
      Contracts(config);
    else if (mode == "uaw_commit") {
      SqlMetadataStore primary(config, kClusterId + 3), peer(config, kClusterId + 3);
      Fixture uaw(primary, peer, kClusterId + 3);
      metaserver_service::UawContract(uaw, [] { stop_at_commit = true; });
    } else if (mode == "reserve_blob_commit" || mode == "reserve_chunk_commit") {
      SqlMetadataStore isolated(config, kClusterId + 40);
      auto c = call;
      c.cluster_id += 40;
      IdRange range{99, 99};
      const auto kind = mode == "reserve_blob_commit" ? IdKind::Blob : IdKind::Chunk;
      stop_at_commit = true;
      auto result = isolated.ReserveIds(c, kind, 17, range);
      assert(result.code == KYTESTORE_OUTCOME_UNKNOWN && !range.remaining);
      Ok(isolated.ReserveIds(c, kind, 17, range));
      assert(range.Take() == 18 && range.last == 34);
    } else if (mode == "schema_reject") {
      assert(store.ApplySchema().code == KYTESTORE_CONFLICT && store.CheckSchema().code == KYTESTORE_CONFLICT);
    } else if (mode == "allocator_domains") {
      auto c = call;
      c.cluster_id += 400;
      SqlMetadataStore first(config, c.cluster_id), peer(config, c.cluster_id);
      IdRange range;
      for (auto kind : {IdKind::Blob, IdKind::Chunk, IdKind::Task, IdKind::Session}) {
        Ok(first.ReserveIds(c, kind, 17, range));
        assert(range.Take(17) == 1);
        Ok(peer.ReserveIds(c, kind, 3, range));
        assert(range.Take(3) == 18);
      }
      // Hold a Chunk refill open while a second MS commits a Blob refill in the same cluster.
      MysqlPool pool(config);
      std::unique_ptr<MysqlSession> holder;
      Ok(pool.Acquire(holder));
      Ok(holder->Begin());
      SqlRows rows;
      Ok(holder->Query("SELECT reserved_through FROM ms_id_allocator WHERE cluster_id=? AND id_kind=? FOR UPDATE",
                       {c.cluster_id, uint64_t(IdKind::Chunk)}, rows));
      assert(rows.size() == 1 && rows[0][0] == "20");
      Ok(peer.ReserveIds(c, IdKind::Blob, 1, range));
      assert(range.Take() == 21);
      Ok(holder->Rollback());
      Ok(first.ReserveIds(c, IdKind::Chunk, UINT64_MAX, range));
      assert(range.remaining == UINT64_MAX - 20 && range.last == UINT64_MAX);
      assert(peer.ReserveIds(c, IdKind::Chunk, 1, range).code == KYTESTORE_METADATA_LIMIT_EXCEEDED && !range.remaining);
      Ok(peer.ReserveIds(c, IdKind::Blob, 1, range));
      assert(range.Take() == 22);
    } else if (mode == "commit") {
      BlobId id{99, 99};
      Ok(f.a->CreateBlob({call, {941, 1000}}, {8192, ReplicaType::Replica, "prime-range", {}, 1}, id));
      stop_at_commit = true;
      auto result = f.a->CreateBlob(create, options, id);
      assert(result.code == KYTESTORE_OUTCOME_UNKNOWN && result.cause_code == KYTESTORE_UNAVAILABLE && !id.low);
    } else if (mode == "partial") {
      auto r = store.Run(call, true, [](Transaction& tx) -> Status {
        tx.Put({Table::Sequence, 0, 0, "partial"}, uint64_t(16));
        Pause("PARTIAL");
        tx.Put({Table::Sequence, 0, 0, "other"}, uint64_t(32));
        return {};
      });
      assert(r.code == KYTESTORE_UNAVAILABLE || r.code == KYTESTORE_IO_ERROR);
    } else if (mode == "lockwait") {
      MysqlPool pool(config);
      std::unique_ptr<MysqlSession> holder, waiter;
      Ok(pool.Acquire(holder));
      Ok(pool.Acquire(waiter));
      Ok(holder->Admin("CREATE TABLE wait_fixture(id INT PRIMARY KEY) ENGINE=InnoDB"));
      Ok(holder->Write("INSERT INTO wait_fixture VALUES(1)"));
      Ok(holder->Begin());
      SqlRows rows;
      Ok(holder->Query("SELECT id FROM wait_fixture WHERE id=1 FOR UPDATE", {}, rows));
      Ok(waiter->Begin());
      Ok(waiter->Write("INSERT INTO wait_fixture VALUES(2)"));
      assert(waiter->Write("DELETE FROM wait_fixture WHERE id=1").code == client::Code::kBusy);
      assert(!waiter->Commit().ok());
      waiter.reset();
      Ok(holder->Rollback());
      Ok(holder->Query("SELECT id FROM wait_fixture", {}, rows));
      assert(rows.size() == 1 && rows[0][0] == "1");
    } else if (mode == "verify") {
      OperationState original;
      Ok(f.b->QueryOperation(call, Receipt(), original));
      auto expected = std::get<BlobId>(std::get<CompletedOperation>(original).value);
      BlobId found{}, replay{};
      Ok(f.b->LookupBlobId(call, options.blob_name, found));
      Ok(f.b->CreateBlob(create, options, replay));
      assert(found.high == expected.high && found.low == expected.low && replay.low == found.low);
      Ok(store.Run(call, false, [](Transaction& tx) -> Status {
        assert(!tx.Find({Table::Sequence, 0, 0, "partial"}) && !tx.Find({Table::Sequence, 0, 0, "other"}));
        return {};
      }));
    } else if (mode == "outage" || mode == "readonly" || mode == "missing" || mode == "unsafe") {
      for (unsigned i = 0; i < 80; ++i) {
        BlobId out{99, 99};
        auto result = f.a->LookupBlobId(call, options.blob_name, out);
        assert(result.code == KYTESTORE_UNAVAILABLE && !out.low);
        auto attempt = create;
        attempt.operation_id.low = 101;
        // An empty local allocator waits through a primary outage until the RPC deadline.
        attempt.call.timeout_us = 20000;
        result = f.a->CreateBlob(attempt, {8192, ReplicaType::Replica, "unavailable", {}, 1}, out);
        assert((result.code == KYTESTORE_DEADLINE_EXCEEDED || result.code == KYTESTORE_UNAVAILABLE) && !out.low);
      }
      if (mode == "outage") {
        Pause("RESTORE");
        BlobId restored{};
        Ok(f.a->LookupBlobId(call, options.blob_name, restored));
        assert(restored.high == kClusterId && restored.low);
      }
    } else if (mode == "missing_alias") {
      BlobId id{}, unchanged{};
      Ok(f.b->LookupBlobId(call, "owned", id));
      Decision<std::monostate> removed;
      assert(f.a->DeleteBlob({call, {940, 5}}, id, removed).code == KYTESTORE_CORRUPTION);
      Ok(f.b->LookupBlobId(call, "owned", unchanged));
      assert(id.high == unchanged.high && id.low == unchanged.low);
    } else if (mode == "corrupt") {
      BlobId id{99, 99};
      assert(f.b->LookupBlobId(call, options.blob_name, id).code == KYTESTORE_CORRUPTION && !id.low);
    } else
      return 2;
    return 0;
  }
};
int Entry(int argc, char** argv) { return argc == 2 ? Driver::Run(argv[1]) : 2; }
}  // namespace kytestore::tests::mysql_ms_driver

// Synchronize the test executable at the real connector's savepoint and COMMIT boundaries.
extern "C" int __wrap_mysql_query(st_mysql* db, const char* sql) {
  using kytestore::tests::mysql_ms_driver::Driver;
  if (Driver::before_receipt && std::strcmp(sql, "SAVEPOINT kyte_changes") == 0) {
    const int result = __real_mysql_query(db, sql);
    auto* gate = std::exchange(Driver::before_receipt, nullptr);
    gate->arrive_and_wait();
    gate->arrive_and_wait();
    return result;
  }
  if (Driver::hold_commit && std::strcmp(sql, "COMMIT") == 0) {
    auto* gate = std::exchange(Driver::hold_commit, nullptr);
    gate->arrive_and_wait();
    gate->arrive_and_wait();
  }
  if (Driver::stop_at_commit && std::strcmp(sql, "COMMIT") == 0) {
    Driver::stop_at_commit = false;
    Driver::Pause("COMMIT");
  }
  return __real_mysql_query(db, sql);
}
