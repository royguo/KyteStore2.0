#define FDB_API_VERSION 730
#include <foundationdb/fdb_c.h>

#include <cassert>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <thread>

#include "../../../tools/bench_tool/metastore_bench_backend.h"
#include "../../../tools/bench_tool/metastore_profile.h"
#include "../common/active_group_fixture.h"
#include "../common/metaserver_open_fixture.h"
#include "metastore/fdb/receipt_layout.h"
#ifdef KYTE_TEST_FDB_PROVIDER
#include "coordinator/store.h"
#include "metastore/fdb/database.h"
#include "metastore/provider.h"
#include "ut/common/plugin_topology_contract.h"
#include "ut/common/resource_topology_contract.h"
#endif
#include "metaserver/row_codec.h"

namespace kytestore::tests::fdb_catalog_driver {
using namespace kyte::meta;
using namespace meta_fixture;
using namespace benchmarks::metaserver;
using kyte::metastore::fdb::ReceiptLayout;

// Inspect the private physical keys independently of the logical adapter. The test controls this cluster exclusively.
class NativeProbe {
 public:
  NativeProbe() { Check(fdb_create_database(std::getenv("KYTE_BENCH_FDB_CLUSTER_FILE"), &db_)); }
  ~NativeProbe() { fdb_database_destroy(db_); }

  std::optional<std::string> Get(const std::string& key) {
    auto tx = Begin();
    Future value(fdb_transaction_get(tx.get(), Bytes(key), key.size(), false), fdb_future_destroy);
    Check(Result(value));
    fdb_bool_t present;
    const uint8_t* bytes;
    int size;
    Check(fdb_future_get_value(value.get(), &present, &bytes, &size));
    if (!present) return {};
    return std::string(reinterpret_cast<const char*>(bytes), size);
  }
  void Replace(const std::string& key, const std::optional<std::string>& value) {
    auto tx = Begin();
    if (value)
      fdb_transaction_set(tx.get(), Bytes(key), key.size(), Bytes(*value), value->size());
    else
      fdb_transaction_clear(tx.get(), Bytes(key), key.size());
    Future done(fdb_transaction_commit(tx.get()), fdb_future_destroy);
    Check(Result(done));
  }
  void AwaitExpiredVersion(const std::string& key) {
    auto tx = Begin();
    Future read(fdb_transaction_get_read_version(tx.get()), fdb_future_destroy);
    Check(Result(read));
    int64_t version;
    Check(fdb_future_get_int64(read.get(), &version));
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(25);
    do {
      Replace(key, "advance");
      auto old = Begin();
      fdb_transaction_set_read_version(old.get(), version);
      Future value(fdb_transaction_get(old.get(), Bytes(key), key.size(), false), fdb_future_destroy);
      const auto error = Result(value);
      if (error == 1007) return;  // The server has discarded this version and every earlier version.
      Check(error);
      std::this_thread::sleep_for(std::chrono::milliseconds(250));
    } while (std::chrono::steady_clock::now() < until);
    throw std::runtime_error("FDB retained the old version past the test deadline");
  }

 private:
  using Future = std::unique_ptr<FDBFuture, decltype(&fdb_future_destroy)>;
  using TransactionHandle = std::unique_ptr<FDBTransaction, decltype(&fdb_transaction_destroy)>;
  static const uint8_t* Bytes(const std::string& bytes) { return reinterpret_cast<const uint8_t*>(bytes.data()); }
  static void Check(fdb_error_t error) {
    if (error) throw std::runtime_error(fdb_get_error(error));
  }
  static fdb_error_t Result(const Future& future) {
    Check(fdb_future_block_until_ready(future.get()));
    return fdb_future_get_error(future.get());
  }
  TransactionHandle Begin() {
    FDBTransaction* tx;
    Check(fdb_database_create_transaction(db_, &tx));
    return {tx, fdb_transaction_destroy};
  }
  FDBDatabase* db_ = nullptr;  // Native connection to the integration fixture's private loopback cluster.
};

static OperationRecord DecisionWithText(size_t size, char byte) {
  return {MutationMethod::OpenWrite, {}, CompletedOperation{{KYTESTORE_IO_ERROR, std::string(size, byte)}, {}}};
}

static void PhysicalRows(MetadataStore& store, NativeProbe& probe, const Call& c, const std::string& prefix) {
  const StoreKey a{Table::Operation, 42, 1, "a"}, ab{Table::Operation, 42, 1, "ab"};
  const auto encoded = RowCodec::Key(a);
  const auto parts = ReceiptLayout::PartPrefix(prefix, encoded);
  const auto root = prefix + char(1) + encoded;
  constexpr size_t unit = ReceiptLayout::kValueBytes;
  // Include all codec overhead when generating payloads exactly at the physical boundary.
  const auto overhead = RowCodec::Encode(c.cluster_id, encoded, DecisionWithText(0, 'a')).size();
  const auto write = [&](const StoreKey& key, size_t size, char byte) {
    RequireCatalogSuccess(store.Run(c, true, [&](Transaction& tx) -> Status {
      tx.Put(key, DecisionWithText(size - overhead, byte));
      return {};
    }));
  };
  const auto check = [&](const StoreKey& key, size_t size, char byte) {
    std::optional<StoreRow> found;
    auto s = store.ReadOne(c, key, found);
    if (!s.ok()) return s.code;
    const auto& op = std::get<OperationRecord>(found.value());
    assert(std::get<CompletedOperation>(op.state).status.message == std::string(size - overhead, byte));
    return s.code;
  };
  write(a, unit, 'a');
  assert(probe.Get(root)->size() == unit && !probe.Get(parts + char(0)));
  write(a, 2 * unit + 1, 'a');
  write(ab, unit + 1, 'b');
  assert(ReceiptLayout::Size(c.cluster_id, encoded, *probe.Get(root)) == 2 * unit + 1);
  assert(probe.Get(parts + char(2))->size() == 1);
  RequireCatalogSuccess(store.Run(c, false, [&](Transaction& tx) -> Status {
    for (bool reverse : {false, true}) {
      const auto rows = tx.Range(a, ab, 2, reverse);
      assert(rows.size() == 2 && rows.front().first == (reverse ? ab : a));
      const auto& message =
          std::get<CompletedOperation>(std::get<OperationRecord>(rows.front().second).state).status.message;
      assert(message.size() == (reverse ? unit + 1 : 2 * unit + 1) - overhead);
    }
    return {};
  }));
  auto original = probe.Get(parts + char(1));
  probe.Replace(parts + char(1), {});
  assert(check(a, 2 * unit + 1, 'a') == KYTESTORE_CORRUPTION);
  auto damaged = *original;
  damaged.front() ^= 1;
  probe.Replace(parts + char(1), damaged);
  assert(check(a, 2 * unit + 1, 'a') == KYTESTORE_CORRUPTION);
  probe.Replace(parts + char(1), original);
  write(a, unit + 1, 'c');
  assert(check(a, unit + 1, 'c') == KYTESTORE_OK && !probe.Get(parts + char(2)));

  // Each new row fits separately. FDB must abort the combined transaction, including the replacement of a.
  const StoreKey missing{Table::Operation, 42, 2, "new"};
  auto s = store.Run(c, true, [&](Transaction& tx) -> Status {
    tx.Put(a, DecisionWithText(5'100'000, 'd'));
    tx.Put(missing, DecisionWithText(5'100'000, 'e'));
    return {};
  });
  assert(s.code == KYTESTORE_METADATA_LIMIT_EXCEEDED);
  std::optional<StoreRow> absent;
  RequireCatalogSuccess(store.ReadOne(c, missing, absent));
  assert(!absent && check(a, unit + 1, 'c') == KYTESTORE_OK);
  assert(!probe.Get(ReceiptLayout::PartPrefix(prefix, RowCodec::Key(missing)) + char(0)));
  write(a, unit, 'z');
  assert(!probe.Get(parts + char(0)) && !probe.Get(parts + char(1)));
  write(a, unit + 1, 'a');
  RequireCatalogSuccess(store.Run(c, true, [&](Transaction& tx) -> Status {
    tx.Erase(a);
    return {};
  }));
  assert(!probe.Get(root) && !probe.Get(parts + char(0)) && !probe.Get(parts + char(1)));
  assert(check(ab, unit + 1, 'b') == KYTESTORE_OK);
}

static void IssuedCreateContract(Fixture& f) {
  uint64_t issuer = 0, peer_issuer = 0;
  RequireCatalogSuccess(f.a->AcquireOperationIssuer(f.call, issuer));
  RequireCatalogSuccess(f.b->AcquireOperationIssuer(f.call, peer_issuer));
  assert(issuer && peer_issuer && issuer != peer_issuer);
  const auto options = [](std::string_view name) {
    return BlobCreateOptions{65536, ReplicaType::Replica, name, {}, 3};
  };
  BlobId warm, original, replay;
  RequireCatalogSuccess(f.b->CreateBlob({f.call, {issuer, 9}}, options("issuer/warm"), warm));
  StageCost ordinary;
  current_stage = &ordinary;
  for (uint64_t sn : {10, 255, 256}) {
    const auto name = "issuer/" + std::to_string(sn);
    RequireCatalogSuccess(f.b->CreateBlob({f.call, {issuer, sn}}, options(name), replay));
  }
  current_stage = nullptr;
  assert(ordinary.gets == 3 && ordinary.receipt_gets == 0 && ordinary.issuer_creates == 3 && ordinary.commits == 3);
  const Mutation request{f.call, {issuer, 257}}, collision{f.call, {peer_issuer, 1}};
  RequireCatalogSuccess(f.a->CreateBlob(request, options("issuer/lost"), original));
  assert(f.a->CreateBlob(collision, options("issuer/lost"), replay).code == KYTESTORE_ALREADY_EXISTS);
  Decision<std::monostate> moved;
  RequireCatalogSuccess(
      f.a->RenameBlob({f.call, {issuer, 258}}, original, "issuer/lost", "issuer/moved", RenameMode::NoReplace, moved));
  RequireCatalogSuccess(f.b->ResolveCreate(request, options("issuer/lost"), replay));
  assert(replay.low == original.low && replay.high == original.high);
  assert(f.b->ResolveCreate(collision, options("issuer/lost"), replay).code == KYTESTORE_ALREADY_EXISTS && !replay.low);
  assert(f.b->ResolveCreate({f.call, {issuer, 259}}, options("issuer/new"), replay).code == KYTESTORE_NOT_FOUND);
  // Even a direct replay that skipped resolution cannot resurrect the released name or overwrite its original decision.
  RequireCatalogSuccess(f.b->CreateBlob(request, options("issuer/lost"), replay));
  assert(replay.low == original.low && f.b->LookupBlobId(f.call, "issuer/lost", warm).code == KYTESTORE_NOT_FOUND);
  assert(f.b->CreateBlob(request, options("issuer/changed"), warm).code == KYTESTORE_CONFLICT && !warm.low);
  assert(f.b->ResolveCreate(request, options("issuer/changed"), warm).code == KYTESTORE_CONFLICT);
  // Delivery order differs from sequence order. An unused sequence below the observed maximum still succeeds once.
  auto fresh_stores = OpenBenchStores(2, f.call.cluster_id);
  Fixture fresh(*fresh_stores.first, *fresh_stores.second, f.call.cluster_id);
  RequireCatalogSuccess(fresh.b->CreateBlob({f.call, {UINT64_MAX, 1}}, options("issuer/other"), warm));
  StageCost delayed;
  current_stage = &delayed;
  RequireCatalogSuccess(fresh.b->CreateBlob({f.call, {issuer, 22}}, options("issuer/delayed"), warm));
  current_stage = nullptr;
  assert(warm.low != original.low && delayed.receipt_gets == 0 && delayed.ranges == 5 && delayed.issuer_creates == 1);
  f.Restart();
  uint64_t restarted = 0;
  RequireCatalogSuccess(f.b->AcquireOperationIssuer(f.call, restarted));
  assert(restarted != issuer && restarted != peer_issuer);
  RequireCatalogSuccess(f.b->ResolveCreate(request, options("issuer/lost"), replay));
  assert(replay.low == original.low);
}

#ifdef KYTE_TEST_FDB_PROVIDER
static void RenewalContract(NativeProbe& probe, const kyte::metastore::MetaStoreOptions& options) {
  using namespace kyte::coordinator;
  using kyte::metastore::Provider;
  using kyte::metastore::fdb::Database;
  constexpr uint64_t cluster = 918;
  std::unique_ptr<CoordinatorStore> a, b;
  assert(Provider::Open(options, cluster, a).ok() && Provider::Open(options, cluster, b).ok());
  assert(a->Schema(CoordinatorStore::SchemaAction::Apply).ok() &&
         b->Schema(CoordinatorStore::SchemaAction::Check).ok());
  kytestore::tests::PluginTopologyContract(*a, *b);
  kytestore::tests::ResourceTopologyContract(*a, *b);
  ChunkServerReport r;
  r.node_id.assign(32, '1');
  r.disk_ids.front().assign(32, '2');
  r.attempt_id.assign(32, '3');
  r.endpoint = {"127.0.0.1", 0, 19700};
  const auto disk = Database::Scope(cluster) + "/rs/disk/" + r.disk_ids.front();
  const auto marker = Database::Scope(cluster) + "/rs/schema";
  auto registered = a->Report(r, 0);
  assert(registered.status.ok() && registered.session);
  auto token = registered.session;
  ChunkServerEndpoint resolved;
  assert(b->Resolve(r.node_id, r.disk_ids.front(), resolved, 1'000'000).ok() && resolved == r.endpoint);
  ++r.heartbeat_sn;
  assert(a->Report(r, token).status.ok());
  // Another Coordinator changes policy between two new sequence numbers. A delayed renewal must retain that
  // policy, while duplicate and out-of-order requests must not change a byte of the disk record.
  auto changed = b->ManageDisk({r.disk_ids.front(), {}, r.node_id, DiskAccess::NoAllocate, 0, std::string(32, '5')});
  assert(changed.status.ok());
  ++r.heartbeat_sn;
  auto renewed = a->Report(r, token);
  assert(renewed.status.ok() && renewed.policy.access == DiskAccess::NoAllocate && renewed.policy.revision == 1);
  auto saved = probe.Get(disk);
  assert(saved && b->Report(r, token).status.ok() && saved == probe.Get(disk));
  auto changed_replay = r;
  changed_replay.accepts_new_groups = !r.accepts_new_groups;
  assert(a->Report(changed_replay, token).status.code == Code::kConflict && saved == probe.Get(disk));
  --r.heartbeat_sn;
  assert(a->Report(r, token).status.code == Code::kConflict && saved == probe.Get(disk));
  // Re-registering the same route issues a new session. The old owner must fail and the new one must renew.
  r.attempt_id.assign(32, '4');
  r.heartbeat_sn = 1;
  auto swapped = b->Report(r, 0);
  assert(swapped.status.ok() && swapped.session != token);
  r.heartbeat_sn = 4;
  assert(a->Report(r, token).status.code == Code::kConflict);
  token = swapped.session;
  assert(a->Report(r, token).status.ok());
  saved = probe.Get(disk);
  ++r.heartbeat_sn;
  const auto schema = probe.Get(marker).value();
  probe.Replace(marker, "incompatible");
  assert(a->Report(r, token).status.code == Code::kConflict && saved == probe.Get(disk));
  probe.Replace(marker, schema);
  assert(a->Report(r, token).status.ok());
  saved = probe.Get(disk);
  const auto clock = Database::Scope(cluster) + "/clock";
  const auto past_expiry = Database::DecodeNumber(*probe.Get(clock)) + 2 * LeasePolicy::LeaseMicros(r.interval_seconds);
  probe.Replace(clock, Database::Number(past_expiry));
  assert(a->Report(r, token).status.code == Code::kNotFound);
  ++r.heartbeat_sn;
  assert(a->Report(r, token).status.code == Code::kNotFound && saved == probe.Get(disk));
}

static void NameIntervalContract(Fixture& f, NativeProbe& probe, const std::string& marker) {
  // Fixture mutations use issuer one. Give the simulated SDK a separate durable prefix.
  uint64_t fixture_issuer = 0, issuer = 0;
  RequireCatalogSuccess(f.a->AcquireOperationIssuer(f.call, fixture_issuer));
  RequireCatalogSuccess(f.a->AcquireOperationIssuer(f.call, issuer));
  assert(issuer != 1 && issuer != fixture_issuer);
  const auto request = [&](uint64_t seq) { return Mutation{f.call, {issuer, seq}}; };
  const auto options = [](std::string_view name) {
    return BlobCreateOptions{65536, ReplicaType::Replica, name, {}, 3};
  };
  BlobId owner, first, result;
  RequireCatalogSuccess(f.b->CreateBlob(f.Mut(), options("proof/z"), owner));
  RequireCatalogSuccess(f.a->CreateBlob(request(1), options("proof/a"), first));
  // This issuer's cached interval ends just before z. Its interior needs an exact conflict fence even
  // when a different MS acquired the name via Link rather than Create.
  Decision<std::monostate> changed;
  RequireCatalogSuccess(f.b->HardLinkBlob(f.Mut(), owner, "proof/m"));
  assert(f.a->CreateBlob(request(2), options("proof/m"), result).code == KYTESTORE_ALREADY_EXISTS);
  RequireCatalogSuccess(f.a->LookupBlobId(f.call, "proof/m", result));
  assert(result.low == owner.low && result.high == owner.high);
  assert(f.a->CreateBlob(request(3), options("proof/z"), result).code == KYTESTORE_ALREADY_EXISTS);
  RequireCatalogSuccess(f.b->RenameBlob(f.Mut(), owner, "proof/m", "proof/n", RenameMode::NoReplace, changed));
  RequireCatalogSuccess(f.a->CreateBlob(request(4), options("proof/m"), result));
  assert(result.low != owner.low);
  StageCost cost;
  current_stage = &cost;
  RequireCatalogSuccess(f.a->CreateBlob(request(5), options("proof/s"), result));
  current_stage = nullptr;
  assert(cost.certified_creates == 1 && cost.receipt_gets == 0 && cost.gets == 0 && cost.ranges == 0 &&
         cost.commits == 1);
  // Even restoring the same marker changes its write version. An older proof must conflict and the
  // checked transaction can resume writing only after the operator restores the schema.
  const auto fresh = options("proof/t");
  const auto original_marker = probe.Get(marker);
  assert(original_marker);
  probe.Replace(marker, "revoked");
  assert(f.a->CreateBlob(request(6), fresh, result).code == KYTESTORE_CONFLICT);
  probe.Replace(marker, original_marker);
  assert(f.b->LookupBlobId(f.call, "proof/t", result).code == KYTESTORE_NOT_FOUND);
  RequireCatalogSuccess(f.a->CreateBlob(request(7), options("proof/x"), result));
  RequireCatalogSuccess(f.b->ResolveCreate(request(7), options("proof/x"), first));
  assert(result.low == first.low && result.high == first.high);
}

static void NamespacedCreateContract(Fixture& f) {
  constexpr uint16_t left = 41, right = 42;
  RequireCatalogSuccess(f.a->CreateNamespace(f.Mut(), left, "left", {}));
  RequireCatalogSuccess(f.b->CreateNamespace(f.Mut(), right, "right", {}));
  auto options = [](uint16_t ns, std::string_view name) {
    BlobCreateOptions value{65536, ReplicaType::Replica, name, {}, 1};
    value.namespace_id = ns;
    return value;
  };
  uint64_t issuer = 0;
  RequireCatalogSuccess(f.a->AcquireOperationIssuer(f.call, issuer));
  if (issuer == 1) RequireCatalogSuccess(f.a->AcquireOperationIssuer(f.call, issuer));
  BlobId existing, first, found;
  // This name predates the empty interval sampled in a different namespace by the same SDK.
  // Fencing a key only detects writes after the snapshot. Reusing the wrong interval would replace its owner.
  const auto occupied = options(right, "proof/m");
  RequireCatalogSuccess(f.b->CreateBlob(f.Mut(), occupied, existing));
  RequireCatalogSuccess(f.a->CreateBlob({f.call, {issuer, 1}}, options(left, "proof/a"), first));
  const Mutation collision{f.call, {issuer, 2}};
  assert(f.a->CreateBlob(collision, occupied, found).code == KYTESTORE_ALREADY_EXISTS);
  assert(f.b->ResolveCreate(collision, occupied, found).code == KYTESTORE_ALREADY_EXISTS);
  RequireCatalogSuccess(f.b->LookupBlobId(f.call, occupied.blob_name, found, right));
  assert(found.high == existing.high && found.low == existing.low);
  RequireCatalogSuccess(f.a->CreateBlob({f.call, {issuer, 3}}, options(left, occupied.blob_name), first));
  RequireCatalogSuccess(f.b->LookupBlobId(f.call, occupied.blob_name, found, left));
  assert(found.low == first.low && first.low != existing.low);
}

static BlobRecord OccupiedBlob(BlobId id) {
  BlobRecord old;
  old.state.blob = id;
  old.state.capacity_bytes = 32768;
  old.state.replica_type = ReplicaType::Replica;
  old.state.replica_count = 1;
  old.state.map_version = BlobState::kInitialMapVersion;
  old.state.link_count = 1;
  return old;
}

static void OccupiedAfterRefill(Fixture& f, MetadataStore& peer) {
  const auto cluster = f.call.cluster_id;
  // A peer installs complete bindings after this MS has cached both the grant and the issuer snapshot.
  // The next fresh Create must fail, while replaying an earlier success must still return its original ID.
  const auto original = f.Mut();
  const BlobCreateOptions base{65536, ReplicaType::Replica, "id-probe/base", {}, 1};
  const BlobCreateOptions fresh{8192, ReplicaType::Replica, "id-probe/target", {}, 1};
  BlobId first, result;
  RequireCatalogSuccess(f.a->CreateBlob(original, base, first));
  const BlobId clash{cluster, first.low + 1}, replay_candidate{cluster, first.low + 2};
  const StoreKey orphan{Table::Alias, first.low + 3, 0, "id-probe/orphan"};
  const BlobId unlinked{cluster, first.low + 4};
  const auto install = [&](Transaction& tx, BlobId id, const std::string& name) {
    tx.Put({Table::Blob, id.low}, OccupiedBlob(id));
    tx.Put({Table::Name, base.namespace_id, 0, name}, id.low);
    tx.Put({Table::Alias, id.low, 0, name}, id.low);
  };
  RequireCatalogSuccess(peer.Run(f.call, true, [&](Transaction& tx) -> Status {
    install(tx, clash, "id-probe/old");
    install(tx, replay_candidate, "id-probe/other");
    tx.Put(orphan, orphan.owner);
    tx.Put({Table::Blob, unlinked.low}, OccupiedBlob(unlinked));
    return {};
  }));
  const auto attempt = f.Mut();
  assert(f.a->CreateBlob(attempt, fresh, result).code == KYTESTORE_CORRUPTION && !result.high && !result.low);
  RequireCatalogSuccess(f.a->CreateBlob(original, base, result));
  assert(result.high == first.high && result.low == first.low);
  // Retry the very same operation on the two one-sided collisions. The alias has a different
  // suffix from the proposed name. Neither an orphan alias nor an unlinked Blob may be reused.
  for (int i = 0; i < 2; ++i)
    assert(f.a->CreateBlob(attempt, fresh, result).code == KYTESTORE_CORRUPTION && !result.high && !result.low);
  assert(f.b->LookupBlobId(f.call, fresh.blob_name, result).code == KYTESTORE_NOT_FOUND);
  RequireCatalogSuccess(f.b->LookupBlobId(f.call, "id-probe/old", result));
  assert(result.high == cluster && result.low == clash.low);
  RequireCatalogSuccess(peer.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Find(StoreKey::Operation(0, attempt.operation_id)));
    assert(!tx.Find({Table::Alias, clash.low, 0, std::string(fresh.blob_name)}));
    assert(tx.Required<uint64_t>({Table::Alias, clash.low, 0, "id-probe/old"}) == clash.low);
    assert(tx.Required<BlobRecord>({Table::Blob, clash.low}).state.capacity_bytes == 32768);
    assert(tx.Required<BlobRecord>({Table::Blob, replay_candidate.low}).state.capacity_bytes == 32768);
    assert(tx.Required<uint64_t>(orphan) == orphan.owner && !tx.Find({Table::Blob, orphan.owner}));
    assert(tx.Required<BlobRecord>({Table::Blob, unlinked.low}).state.capacity_bytes == 32768);
    return {};
  }));
  RequireCatalogSuccess(f.a->CreateBlob(attempt, fresh, result));
  assert(result.low == first.low + 5);
}

static void BoundedRefill(Fixture& f, MetadataStore& store) {
  // A recovered catalog may have owners in many namespaces. The refill must bound its
  // selector count even when each seek finds an old sequence in the next namespace.
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    for (uint64_t ns = 2; ns <= 32; ++ns) {
      const BlobId old{f.call.cluster_id, (ns << KYTESTORE_BLOB_SEQUENCE_BITS) | (ns + 32)};
      tx.Put({Table::Blob, old.low}, OccupiedBlob(old));
    }
    return {};
  }));
  IdRange range;
  StageCost refill;
  current_stage = &refill;
  RequireCatalogSuccess(store.ReserveIds(f.call, IdKind::Blob, 1, range));
  current_stage = nullptr;
  assert(refill.ranges > 0 && refill.ranges <= 16 && refill.commits == 1);

  // The cold peer's first candidate is already occupied beyond the preflight budget.
  // Its first attempt must reject this ID, then a retry may use the next one in that grant.
  const BlobId last{f.call.cluster_id, (uint64_t{UINT16_MAX} << KYTESTORE_BLOB_SEQUENCE_BITS) | (range.last + 1)};
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Put({Table::Blob, last.low}, OccupiedBlob(last));
    return {};
  }));
  const auto op = f.Mut();
  const BlobCreateOptions options{8192, ReplicaType::Replica, "id-probe/last", {}, 1, 0, UINT16_MAX};
  BlobId result;
  assert(f.b->CreateBlob(op, options, result).code == KYTESTORE_CORRUPTION && !result.low);
  RequireCatalogSuccess(f.b->CreateBlob(op, options, result));
  assert(result.low == last.low + 1);
  RequireCatalogSuccess(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(tx.Required<BlobRecord>({Table::Blob, last.low}).state.capacity_bytes == 32768);
    return {};
  }));
}

static void BlobReservationContract(NativeProbe& probe, const kyte::metastore::MetaStoreOptions& options) {
  using kyte::metastore::Provider;
  using kyte::metastore::fdb::Database;
  constexpr uint64_t cluster = 919;
  std::unique_ptr<MetadataStore> primary, peer;
  assert(Provider::Open(options, cluster, 1, primary).ok() && Provider::Open(options, cluster, 1, peer).ok());
  RequireCatalogSuccess(primary->ApplySchema());
  RequireCatalogSuccess(peer->CheckSchema());
  Fixture f(*primary, *peer, cluster);
  RequireCatalogSuccess(f.a->CreateNamespace(f.Mut(), UINT16_MAX, "last", {}));
  const auto prefix = ReceiptLayout::ClusterPrefix(Database::Scope(cluster) + "/ms/", cluster);
  const auto counter = prefix + char(0) + static_cast<char>(IdKind::Blob);
  IdRange range;
  RequireCatalogSuccess(primary->ReserveIds(f.call, IdKind::Blob, 3, range));
  assert(range.last == 3 && range.remaining == 3 && probe.Get(counter) == Database::Number(3));

  // The same cluster-wide grant covers every namespace, including the implicit default.
  // The bounds of [4, 9] must also cover nonempty alias suffixes on the final owner.
  constexpr IdKind independent[]{IdKind::Chunk, IdKind::Task, IdKind::Session, IdKind::OperationIssuer};
  size_t other = 0;
  for (uint16_t ns : {uint16_t{KYTESTORE_DEFAULT_NAMESPACE_ID}, uint16_t{UINT16_MAX}}) {
    for (Table table : {Table::Blob, Table::Alias}) {
      const uint64_t sequence = table == Table::Blob ? 6 : 9;
      const BlobId id{cluster, (uint64_t{ns} << KYTESTORE_BLOB_SEQUENCE_BITS) | sequence};
      const StoreKey existing{table, id.low, 0, table == Table::Blob ? "" : "orphan"};
      RequireCatalogSuccess(peer->Run(f.call, true, [&](Transaction& tx) -> Status {
        if (table == Table::Blob)
          tx.Put(existing, OccupiedBlob(id));
        else
          tx.Put(existing, id.low);
        return {};
      }));
      range = {42, 42};
      assert(primary->ReserveIds(f.call, IdKind::Blob, 6, range).code == KYTESTORE_CORRUPTION);
      assert(!range.last && !range.remaining && probe.Get(counter) == Database::Number(3));
      // A different allocator can still grant the same numeric sequence while this row exists.
      RequireCatalogSuccess(primary->ReserveIds(f.call, independent[other++], 9, range));
      assert(range.last == 9 && range.remaining == 9);
      RequireCatalogSuccess(peer->Run(f.call, true, [&](Transaction& tx) -> Status {
        assert(tx.Find(existing));
        tx.Erase(existing);
        return {};
      }));
    }
  }
  RequireCatalogSuccess(primary->ReserveIds(f.call, IdKind::Blob, 6, range));
  assert(range.last == 9 && range.remaining == 6 && probe.Get(counter) == Database::Number(9));

  OccupiedAfterRefill(f, *peer);
  BoundedRefill(f, *primary);
}

static void WriterHintConflicts(MetadataStore& primary, MetadataStore& peer, const Call& call, BlobId blob) {
  const StoreKey session{Table::Session, 8001}, touched{Table::Blob, blob.low};
  enum class Race { UnusedSession, Session, Blob };
  for (const auto race : {Race::UnusedSession, Race::Session, Race::Blob}) {
    const StoreKey effect{Table::Physical, 8002 + uint64_t(race)};
    auto result = primary.Run(call, true, [&](Transaction& tx) -> Status {
      tx.HintWriterInputs(blob, session.owner);
      (void)tx.Required<BlobRecord>(touched);
      if (race == Race::Session) assert(tx.Required<SessionRecord>(session).expires == 123);
      RequireCatalogSuccess(peer.Run(call, true, [&](Transaction& concurrent) -> Status {
        if (race == Race::Blob) {
          auto b = concurrent.Required<BlobRecord>(touched);
          ++b.state.map_version;
          concurrent.Put(touched, std::move(b));
        } else {
          concurrent.Put(session, SessionRecord{race == Race::UnusedSession ? 123u : 456u});
        }
        return {};
      }));
      tx.Put(effect, uint64_t{42});
      return {};
    });
    // A consumed Session or Blob must fence a concurrent update. An unused hint leaves the
    // transaction free to commit even when the other MS has just created that Session.
    if (race == Race::UnusedSession)
      RequireCatalogSuccess(result);
    else
      assert(result.code == KYTESTORE_BUSY && result.cause_code == KYTESTORE_CONFLICT);
    std::optional<StoreRow> value;
    RequireCatalogSuccess(peer.ReadOne(call, effect, value));
    assert(value.has_value() == (race == Race::UnusedSession));
  }
}

static void ActiveReadContract(NativeProbe& probe, const kyte::metastore::MetaStoreOptions& options) {
  namespace storage = kyte::metastore;
  constexpr uint64_t cluster = 927;
  std::unique_ptr<MetadataStore> first, second;
  assert(storage::Provider::Open(options, cluster, 1, first).ok());
  assert(storage::Provider::Open(options, cluster, 1, second).ok());
  RequireCatalogSuccess(first->ApplySchema());
  RequireCatalogSuccess(second->CheckSchema());
  Fixture f(*first, *second, cluster);
  const auto id = f.SeedSealedGroup("read-ahead");
  ActiveGroupFixture writer(f, id);
  writer.Checkin(128);
  const auto observe = [&](auto fn, unsigned hints, unsigned gets, unsigned scans) {
    storage::fdb::IoCounters counters;
    storage::fdb::current_stage = &counters;
    auto status = fn();
    storage::fdb::current_stage = nullptr;
    RequireCatalogSuccess(status);
    assert(counters.transactions == 1 && counters.read_group_hints == hints);
    assert(counters.gets == gets && counters.ranges == scans && !counters.commits);
  };
  BlobState state;
  const auto stat = [&] { return f.b->StatBlob(f.call, id, state); };
  observe(stat, 0, 2, 0);
  observe(stat, 1, 2, 0);
  BlobReadMap map;
  const auto open = [&] { return f.b->OpenRead(f.call, id, map); };
  observe(open, 1, 3, 1);
  assert(map.Valid(id) && map.info.eof == 4224);
  writer.Checkin(256);
  observe(open, 1, 2, 0);
  assert(map.info.eof == 4352);
  const auto previous = writer.Active().key.chunk_id;
  writer.Rotate();
  writer.Checkin(32);
  // The old hint now refers to a sealed Group. Stat needs only the new active row.
  // Even a corrupt speculative result must remain unobserved until actually requested.
  const auto key = ReceiptLayout::ClusterPrefix(storage::fdb::Database::Scope(cluster) + "/ms/", cluster) + char(1) +
                   RowCodec::Key({Table::Group, previous});
  const auto saved = probe.Get(key);
  assert(saved && !saved->empty());
  probe.Replace(key, "malformed");
  observe(stat, 1, 3, 0);
  assert(state.open_tail && state.open_tail->plan.key.chunk_id == writer.Active().key.chunk_id);
  assert(open().code == KYTESTORE_CORRUPTION && map.info.eof == 4352);
  probe.Replace(key, saved);
  observe(open, 1, 4, 1);
  assert(map.Valid(id) && map.info.eof == 4384);
  bool same = true;
  observe([&] { return f.b->ReadMapIfChanged(f.call, {id}, map, same, true); }, 0, 4, 1);
  assert(!same && map.Valid(id));
  writer.Close();
  observe(stat, 1, 2, 0);
  assert(!state.open_tail && state.sealed_prefix_end == 4384);
  observe(stat, 0, 1, 0);
}

static void LiveProviderContract(NativeProbe& probe) {
  namespace storage = kyte::metastore;
  constexpr uint64_t cluster = 915;
  storage::MetaStoreOptions options;
  options.backend = "fdb";
  options.cluster_file = std::getenv("KYTE_BENCH_FDB_CLUSTER_FILE");
  RenewalContract(probe, options);
  BlobReservationContract(probe, options);
  ActiveReadContract(probe, options);
  std::unique_ptr<MetadataStore> first, second, other;
  assert(storage::Provider::Open(options, cluster, 1, first).ok());
  assert(storage::Provider::Open(options, cluster, 1, second).ok());
  assert(storage::Provider::Open(options, cluster + 1, 1, other).ok());
  assert(first->CheckSchema().code == KYTESTORE_CONFLICT);
  const auto prefix = storage::fdb::Database::Scope(cluster) + "/ms/";
  probe.Replace(prefix + "orphan", "orphan");
  assert(first->ApplySchema().code == KYTESTORE_CORRUPTION);
  probe.Replace(prefix + "orphan", {});
  RequireCatalogSuccess(first->ApplySchema());
  RequireCatalogSuccess(second->CheckSchema());
  RequireCatalogSuccess(other->ApplySchema());
  // Blob sequences use only the low 48 bits. Consume a disposable cluster's last two allocations.
  const Call limited{cluster + 1, 5'000'000};
  IdRange allocation;
  RequireCatalogSuccess(other->ReserveIds(limited, IdKind::Blob, kytestore::kMaxBlobSequence - 1, allocation));
  RequireCatalogSuccess(other->ReserveIds(limited, IdKind::Blob, 100, allocation));
  assert(allocation.remaining == 1 && allocation.last == kytestore::kMaxBlobSequence);
  assert(other->ReserveIds(limited, IdKind::Blob, 1, allocation).code == KYTESTORE_METADATA_LIMIT_EXCEEDED);
  Fixture f(*first, *second, cluster);
  NamespacedCreateContract(f);
  NameIntervalContract(f, probe, prefix + "schema");
  metaserver_service::CatalogReplayContract(f);
  metaserver_service::SdkCreateReceiptContract(f);
  const auto id = f.SeedSealedGroup("retire");
  auto erase = f.Mut();
  Decision<std::monostate> deleted;
  RequireCatalogSuccess(f.a->DeleteBlob(erase, id, deleted));
  f.Restart();
  RequireCatalogSuccess(f.b->DeleteBlob(erase, id, deleted));
  BlobId replacement;
  RequireCatalogSuccess(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "retire", {}, 3}, replacement));
  assert(replacement.high == cluster && replacement.low != id.low);
  WriterHintConflicts(*first, *second, f.call, replacement);
  Fixture foreign(*other, *other, cluster + 1);
  BlobId found;
  assert(foreign.a->LookupBlobId(f.call, "retire", found).code == KYTESTORE_CLUSTER_MISMATCH);
  const auto clock = storage::fdb::Database::Scope(cluster) + "/clock";
  assert(probe.Get(clock));
  const auto original_marker = probe.Get(prefix + "schema");
  assert(original_marker);
  probe.Replace(prefix + "schema", "1");  // Previous MS layout used a cluster-wide name index.
  assert(first->ApplySchema().code == KYTESTORE_CONFLICT);
  assert(second->CheckSchema().code == KYTESTORE_CONFLICT);
  assert(f.b->LookupBlobId(f.call, "retire", found).code == KYTESTORE_CONFLICT);
  probe.Replace(prefix + "schema", original_marker);
  RequireCatalogSuccess(second->CheckSchema());
}
#endif

int Entry(int, char**) {
  constexpr uint64_t ns = 7;
  const std::string root = std::string("kyte-benchmark/") + std::getenv("KYTE_BENCH_FDB_RUN_ID") + "/";
  auto stores = OpenBenchStores(2, ns);
  NativeProbe probe;
#ifdef KYTE_TEST_FDB_PROVIDER
  using kyte::metastore::Code;
  using kyte::metastore::fdb::Database;
  using kyte::metastore::fdb::TransactionPhase;
  using namespace std::chrono_literals;
  uint64_t estimate = Database::AdvanceClock(0, 1'000'000, 4s);
  // Each observed peer tick lags this publisher by 50 ms. Reanchoring on every tick loses half the lease time.
  for (int i = 0; i < 20; ++i) estimate = Database::AdvanceClock(estimate, estimate + 50'000, 100ms);
  assert(estimate == 3'000'000);
  assert(Database::AdvanceClock(estimate, estimate + 200'000, 100ms) == estimate + 200'000);
  assert(Database::AdvanceClock(estimate, estimate, 30s) == estimate + 250'000);
  assert(Database::AdvanceClock(0, estimate, 30s) == estimate);
  assert(Database::Error(1031).code == Code::kDeadlineExceeded);
  for (int error : {1004, 1025, 1031, 1101})
    assert(Database::Error(error, TransactionPhase::kCommitSubmitted).code == Code::kOutcomeUnknown);
  assert(Database::Error(1020, TransactionPhase::kCommitSubmitted).cause == Code::kConflict);
  LiveProviderContract(probe);
#endif
  Fixture f(*stores.first, *stores.second, ns);
  // Identical mutations and names can receive local ID 1 independently under two physical clusters.
  auto foreign = OpenBenchStores(2, ns + 1);
  Fixture other(*foreign.first, *foreign.second, ns + 1);
  const BlobCreateOptions options{65536, ReplicaType::Replica, "same-name", {}, 3};
  BlobId first, second, found;
  RequireCatalogSuccess(f.a->CreateBlob(f.Mut(), options, first));
  RequireCatalogSuccess(other.a->CreateBlob(other.Mut(), options, second));
  assert(first.low == second.low && first.high == ns && second.high == ns + 1);
  RequireCatalogSuccess(f.b->LookupBlobId(f.call, options.blob_name, found));
  assert(found.high == ns && found.low == first.low);
  // Exercise the optional two-key read-version experiment alongside the default issuer path.
  setenv("KYTE_BENCH_FDB_CREATE_CHECK", "two", 1);
  auto baseline = OpenBenchStores(2, ns + 3);
  unsetenv("KYTE_BENCH_FDB_CREATE_CHECK");
  Fixture pinned(*baseline.first, *baseline.second, ns + 3);
  RequireCatalogSuccess(pinned.a->CreateBlob(pinned.Mut(), options, found));
  // Wait for the actual storage engine to reject a version newer than the adapter's last confirmed Create.
  probe.AwaitExpiredVersion(root + "tick");
  StageCost cost;
  current_stage = &cost;
  BlobId fresh;
  RequireCatalogSuccess(
      pinned.a->CreateBlob(pinned.Mut(), {65536, ReplicaType::Replica, "after-expiry", {}, 3}, fresh));
  current_stage = nullptr;
  assert(cost.transactions >= 2 && fresh.low != found.low);
  auto issued = OpenBenchStores(2, ns + 4);
  Fixture tested(*issued.first, *issued.second, ns + 4);
  IssuedCreateContract(tested);
  metaserver_service::SdkCreateReceiptContract(tested);
  PhysicalRows(*stores.first, probe, f.call, ReceiptLayout::ClusterPrefix(root, ns));
  // Use a fresh namespace so that the seed fixture owns its independently generated IDs.
  auto writers = OpenBenchStores(2, ns + 2);
  const auto bytes = WriterOpenFixture::VerifyReplay(*writers.first, *writers.second, ns + 2);
  assert(bytes > ReceiptLayout::kValueBytes);
  size_t encoded_bytes = 0;
  RequireCatalogSuccess(writers.first->Run({ns + 2, f.call.timeout_us}, false, [&](Transaction& tx) -> Status {
    for (const auto& [key, row] : tx.Range({Table::Operation}, {Table::Operation, UINT64_MAX}, 16)) {
      if (std::get<OperationRecord>(row).method != MutationMethod::OpenWrite) continue;
      const auto encoded = RowCodec::Key(key);
      const auto manifest = probe.Get(ReceiptLayout::ClusterPrefix(root, ns + 2) + char(1) + encoded);
      assert(manifest && ReceiptLayout::IsManifest(*manifest));
      encoded_bytes = ReceiptLayout::Size(ns + 2, encoded, *manifest);
      assert(encoded_bytes == RowCodec::Encode(ns + 2, encoded, row).size());
    }
    return {};
  }));
  assert(encoded_bytes > bytes);
  std::cout << "OpenWrite receipt bytes=" << encoded_bytes << " parts=" << ReceiptLayout::Parts(encoded_bytes) << '\n';
  return 0;
}
}  // namespace kytestore::tests::fdb_catalog_driver
