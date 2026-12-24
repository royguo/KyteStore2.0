#include <photon/common/alog.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <algorithm>
#include <cassert>
#include <future>
#include <initializer_list>
#include <iostream>
#include <set>
#include <span>
#include <thread>

#include "client/coordinator_client.h"
#include "client/internal_chunk_client.h"
#include "common/system_util.h"
#include "kytestore/c/io_limits.h"
#include "kytestore/chunk_sdk.h"
#include "kytestore/cpp/sdk.h"
#include "metaserver/chunk_control.h"
#include "metaserver/service.h"
#include "metaserver/sql_store.h"
#include "protocol/uaw_redo.h"
#include "ut/common/blob_test_client.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::blob_cluster_driver {
using namespace kyte::meta;
class Cluster {
 public:
  // Outage cases deliberately stop services across multiple source attempts. Give data and control calls
  // the scenario budget. Individual queue-expiry cases set their own short deadline.
  static SdkOptions OutageOptions(SdkOptions options) {
    options.read_timeout_ms = options.write_timeout_ms = options.request_timeout_ms;
    return options;
  }
  Cluster(std::string address) : address_(std::move(address)) { Ok(sdk_.Initialize(OutageOptions({address_, 3000}))); }
  static void Ok(const auto& s, unsigned line = __builtin_LINE()) {
    if (!s.ok()) {
      std::cerr << "unexpected status at line " << line << " code=" << int(s.code) << " " << s.message;
      if constexpr (requires { s.cause_code; }) std::cerr << " cause=" << s.cause_code;
      std::cerr << std::endl;
    }
    assert(s.ok());
  }
  static void Pause(std::string label) {
    std::cout << label << std::endl;
    std::string reply;
    assert(std::getline(std::cin, reply) && reply == "continue");
  }
  static std::string Payload(size_t n) {
    std::string s(n, '\0');
    uint64_t state = 123456789;
    for (char& c : s) {
      state = state * 6364136223846793005ULL + 1;
      c = char(state >> 56);
    }
    return s;
  }
  static void ReadInto(BlobHandle& h, uint64_t at, std::span<char> out, std::string_view expected, unsigned line,
                       std::chrono::steady_clock::time_point deadline) {
    for (;;) {
      size_t got = SIZE_MAX;
      const auto result = h.PRead(at, out.data(), out.size(), got);
      const auto s = CheckReadback(result, {out.data(), std::min(got, out.size())}, got, expected);
      if (s.ok()) return;
      const bool transient =
          s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_IO_TIMEOUT || s.code == KYTESTORE_DEADLINE_EXCEEDED;
      if (!transient || std::chrono::steady_clock::now() >= deadline) {
        std::cerr << "PRead verification offset=" << at << " requested=" << out.size()
                  << " expected=" << expected.size() << " returned=" << got << std::endl;
        Ok(s, line);
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }
  static void Read(BlobHandle& h, uint64_t at, std::string_view expected, unsigned line = __builtin_LINE(),
                   std::chrono::steady_clock::time_point deadline = {}) {
    std::string out(expected.size() + 1, '?');
    ReadInto(h, at, {out.data(), expected.size()}, expected, line, deadline);
  }
  static void Write(BlobHandle& h, std::string_view bytes, uint64_t at, unsigned line = __builtin_LINE()) {
    BlobAppendResult result{};
    Ok(h.Append(bytes, result), line);
    assert(result.offset == at && result.length == bytes.size());
  }
  static void WriteAlignedTail(BlobHandle& writer, std::string_view payload, size_t at, size_t end) {
    while (at < end) {
      const auto n = std::min(end - at, 4096 - at % 4096);
      Write(writer, payload.substr(at, n), at);
      at += n;
    }
  }
  class Completion final : public BlobCompletion {
   public:
    void Done(Status s) noexcept override { promise.set_value(std::move(s)); }
    std::promise<Status> promise;
  };
  static constexpr uint64_t kScaleChunkCount = (UINT64_C(1) << 60) / client::ChunkCreateProfile::kDefaultCapacityBytes;
  void SeedLargeIds() {
    // This fixture owns a fresh cluster. Start its physical IDs at the number of
    // default-size chunks on 1 EiB of media, then use the normal wire and storage paths.
    kyte::metastore::MetaStoreOptions config;
    Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(config));
    std::vector<ChunkServerEndpoint> seeds;
    Ok(kyte::coordinator::MembershipPolicy::ParseEndpoints(address_, seeds));
    kyte::coordinator::CoordinatorClient coordinators(seeds);
    kyte::coordinator::ServiceDirectory view;
    Ok(coordinators.Discover(view));
    SqlMetadataStore store(config, view.cluster_id);
    for (auto kind : {IdKind::Blob, IdKind::Chunk}) {
      IdRange skipped;
      Ok(store.ReserveIds({view.cluster_id, 1'000'000}, kind, kScaleChunkCount - 1, skipped));
      assert(skipped.last == kScaleChunkCount - 1);
    }
  }
  // Outage scenarios can reacquire a fresh handle before sending any user data. Keep the caller in diagnostics.
  void OpenWriterWithRetry(BlobId id, BlobHandle& handle, unsigned line = __builtin_LINE()) {
    const auto deadline = SystemUtil::MonotonicMicros() + 30'000'000;
    Ok(AwaitControlReady([&] { return sdk_.OpenBlob(id, BlobOpenMode::Append, handle); },
                         [&](const Status&) {
                           if (SystemUtil::MonotonicMicros() >= deadline) return false;
                           std::this_thread::sleep_for(std::chrono::milliseconds(100));
                           return true;
                         },
                         ControlAttempt::FreshWriter),
       line);
  }
  void ReconcileLateCreates(ReplicaType type) {
    const bool ec = type != ReplicaType::Replica;
    BlobId id;
    Ok(sdk_.CreateBlob({8U << 20, type, "inventory/" + std::to_string(static_cast<unsigned>(type)),
                        ec ? EcLayout{4, 2, 16384} : EcLayout{}, static_cast<uint16_t>(ec ? 0 : 3), 4U << 20},
                       id));
    BlobHandle writer;
    OpenWriterWithRetry(id, writer);
    kyte::metastore::MetaStoreOptions config;
    Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(config));
    SqlMetadataStore store(config, id.high);
    GroupRecord grant;
    const Call call{id.high, 3'000'000};
    Ok(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
      const auto& blob = tx.Required<BlobRecord>({Table::Blob, id.low});
      assert(blob.grants.size() >= 2);
      grant = tx.Required<GroupRecord>({Table::Group, blob.grants.back()});
      return {};
    }));
    // Deliver one independent Create before Close and one delayed managed Create after Close.
    // Both use real grant unit IDs on identity-bound disks.
    std::array<ChunkSdk, 3> disks;
    std::array<uint64_t, 3> uids{};
    const auto create = [&](size_t i, uint64_t tag) {
      const auto& slot = grant.chunk.plan.replicas[i];
      ChunkSdkOptions opts;
      opts.host = slot.endpoint.ip;
      opts.port = slot.endpoint.port;
      opts.target = slot.target;
      Ok(disks[i].Open(opts));
      Ok(disks[i].CreateUnit(slot.unit_chunk_id, grant.chunk.plan.unit_capacity_bytes, type,
                             ec ? slot.slot : KYTESTORE_NO_EC_SHARD, uids[i], tag));
    };
    const auto& mine = grant.chunk.plan.replicas.front();
    const auto& foreign = grant.chunk.plan.replicas[1];
    const auto& private_unit = grant.chunk.plan.replicas[2];
    create(2, grant.creation_tag);
    uint64_t check_from = 0;
    Ok(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
      check_from = tx.NowMicros();
      assert(!tx.Find({Table::Physical, private_unit.unit_chunk_id}));
      return {};
    }));
    // A completed watermark is the start of a fully checked walk. Observe the disks that own
    // these units in one snapshot. Polling GetInfo while MS is still walking gives no coverage evidence.
    const auto await_walk = [&](uint64_t after, std::initializer_list<size_t> slots) {
      const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(20);
      for (;;) {
        const bool expired = std::chrono::steady_clock::now() >= until;
        bool covered = true;
        Ok(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
          covered = true;
          for (auto i : slots) {
            const auto& unit = grant.chunk.plan.replicas[i];
            const auto* scan = tx.Get<DiskInventoryRecord>({Table::Inventory, 0, 0, unit.target.disk_id});
            if (scan && scan->completed >= after) continue;
            covered = false;
            if (expired)
              std::cerr << "inventory deadline type=" << static_cast<unsigned>(type) << " disk=" << unit.target.disk_id
                        << " chunk=" << unit.unit_chunk_id << " generation=" << (scan ? scan->generation : 0)
                        << " required=" << after << " completed=" << (scan ? scan->completed : 0)
                        << " started=" << (scan ? scan->started : 0) << " due=" << (scan ? scan->next_due : 0)
                        << " lease_until=" << (scan ? scan->lease_until : 0) << " now=" << tx.NowMicros() << '\n';
          }
          return {};
        }));
        if (covered) return;
        assert(!expired && "target disk did not finish a new inventory walk");
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    };
    await_walk(check_from, {2});
    ChunkInfo private_info{};
    Ok(disks[2].InspectCreation(private_unit.unit_chunk_id, grant.creation_tag, private_info));
    assert(private_info.unique_id == uids[2] && private_info.phase == KYTESTORE_PHASE_UNSEALED);
    Ok(disks[2].AppendChunk(private_unit.unit_chunk_id, uids[2], 0, "frozen orphan"));
    Ok(disks[2].FreezeChunk(private_unit.unit_chunk_id, uids[2], {7, 13}, private_info));
    assert(private_info.phase == KYTESTORE_PHASE_FROZEN);
    create(1, grant.creation_tag ^ 1);  // Independent incarnation sharing a physical ID.
    Ok(disks[1].AppendChunk(foreign.unit_chunk_id, uids[1], 0, "keep"));
    Ok(writer.Close());
    Ok(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
      assert(!tx.Find({Table::Group, grant.chunk.plan.key.chunk_id}) &&
             !tx.Find({Table::Physical, mine.unit_chunk_id}));
      return {};
    }));
    // Deliver the old Create on a real SPDK AIO disk after its catalog authority has been collected.
    create(0, grant.creation_tag);
    Ok(store.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
      check_from = tx.NowMicros();
      return {};
    }));
    await_walk(check_from, {0, 2});
    for (size_t i : {0, 2}) {
      ChunkInfo state{};
      const auto s = disks[i].GetChunkInfo(grant.chunk.plan.replicas[i].unit_chunk_id, state);
      if (s.code == KYTESTORE_NOT_FOUND) continue;
      Ok(s);
      assert(state.phase == KYTESTORE_PHASE_LOGICAL_DELETED && "managed orphan survived a post-Create inventory walk");
    }
    ChunkInfo keep{};
    Ok(disks[1].GetChunkInfo(foreign.unit_chunk_id, keep));
    assert(keep.unique_id == uids[1] && keep.observed_size == 4 && keep.phase == KYTESTORE_PHASE_UNSEALED);
    std::string preserved;
    Ok(disks[1].ReadChunk(foreign.unit_chunk_id, 0, 4, preserved));
    assert(preserved == "keep");
    Ok(disks[1].DeleteChunk(foreign.unit_chunk_id, uids[1]));
  }
  void PrivateGroups() {
    for (const auto type : {ReplicaType::Replica, ReplicaType::EcAw, ReplicaType::EcUaw}) {
      const bool ec = type != ReplicaType::Replica;
      const auto name = "private-window/" + std::to_string(static_cast<unsigned>(type));
      const auto group = (128U << 10) * (ec ? 4 : 1);
      const auto bytes = Payload(5 * group + (type == ReplicaType::EcAw ? 16384 : 3541));
      BlobId id;
      Ok(sdk_.CreateBlob(
          {8U << 20, type, name, ec ? EcLayout{4, 2, 16384} : EcLayout{}, static_cast<uint16_t>(ec ? 0 : 3), group + 1},
          id));
      BlobHandle writer, reader;
      Ok(sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, reader));
      OpenWriterWithRetry(id, writer);
      kyte::metastore::MetaStoreOptions config;
      Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(config));
      SqlMetadataStore store(config, id.high);
      Ok(store.Run({id.high, 3'000'000}, false, [&](Transaction& tx) -> Status {
        const auto& blob = tx.Required<BlobRecord>({Table::Blob, id.low});
        assert(blob.expected_blob_size_bytes == group + 1 && blob.grants.size() == 2 && !blob.staged);
        return {};
      }));
      Write(writer, bytes, 0);
      Read(writer, group - 29, std::string_view(bytes).substr(group - 29, 70));
      BlobStat stat;
      Ok(sdk_.StatBlob(id, stat));
      assert(stat.used_size_bytes == 0);
      uint64_t end = 0;
      Ok(writer.SyncBlobMeta(end));
      assert(end == bytes.size());
      Read(reader, 0, bytes);
      Ok(writer.SyncBlobMeta(end));
      uint64_t active_group = 0;
      auto check_active = [&](uint64_t visible) {
        Ok(store.Run({id.high, 3'000'000}, false, [&](Transaction& tx) -> Status {
          const auto& blob = tx.Required<BlobRecord>({Table::Blob, id.low});
          assert(blob.active && !blob.grants.empty() && blob.grants.front() == blob.active);
          if (!active_group) active_group = blob.active;
          const auto& group = tx.Required<GroupRecord>({Table::Group, active_group});
          assert(blob.active == active_group && group.state == GroupState::Active);
          assert(blob.state.published_end == visible && blob.state.sealed_prefix_end + group.confirmed == visible);
          assert(std::ranges::none_of(group.durable, [](bool sealed) { return sealed; }));
          return {};
        }));
      };
      check_active(end);
      const std::string more(type == ReplicaType::EcAw ? 16384 : 4096, 'z');
      Write(writer, more, end);
      const auto original_end = end;
      Ok(writer.SyncBlobMeta(end));
      check_active(original_end + more.size());
      Read(reader, original_end, more);
      Ok(writer.Close());
      Read(reader, original_end, more);
      FreshRead(id, bytes + more);
      Ok(reader.Close());
      ReconcileLateCreates(type);
    }
  }
  // Observe the automatic closer directly. Repeated OpenWrite calls start new sessions and can themselves
  // initiate recovery, making it impossible to tell which component released the crashed writer.
  static void AwaitPrivateRecovery(BlobId id, uint64_t acknowledged) {
    kyte::metastore::MetaStoreOptions options;
    Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(options));
    SqlMetadataStore store(options, id.high);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(42);
    uint64_t owner = 0, active = 0, prefix = 0;
    size_t grants = 0;
    bool recovering = false;
    for (;;) {
      Ok(store.ReadMapSnapshot({id.high, 3'000'000}, [&](Transaction& tx) -> Status {
        const auto& blob = tx.Required<BlobRecord>({Table::Blob, id.low});
        owner = blob.owner;
        active = blob.active;
        grants = blob.grants.size();
        recovering = blob.recovering;
        prefix = blob.state.sealed_prefix_end;
        return {};
      }));
      if (!owner && !active && !recovering) {
        assert(prefix == acknowledged && !grants);
        return;
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        std::cerr << "private recovery timed out blob=" << id.low << " owner=" << owner << " active=" << active
                  << " grants=" << grants << " recovering=" << recovering << " sealed_prefix=" << prefix
                  << " acknowledged=" << acknowledged << std::endl;
        assert(false);
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }
  void LostPrivate(bool recover, bool stop_unused_group) {
    const auto bytes = Payload(5 * (512U << 10) + 3741);
    const auto* name = stop_unused_group ? "private-unused-first-data" : "private-ack-before-exit";
    BlobId id;
    BlobHandle writer;
    if (!recover) {
      Ok(sdk_.CreateBlob({16U << 20, ReplicaType::EcUaw, name, {4, 2, 16384}, 0, 4 * (512U << 10)}, id));
      OpenWriterWithRetry(id, writer);
      Write(writer, bytes, 0);
      // The fixture kills this process before a barrier. No destructor or clean Close may run.
      kyte::metastore::MetaStoreOptions options;
      Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(options));
      SqlMetadataStore store(options, id.high);
      std::string disk;
      Ok(store.Run({id.high, 3'000'000}, false, [&](Transaction& tx) -> Status {
        const auto& blob = tx.Required<BlobRecord>({Table::Blob, id.low});
        assert(blob.staged == 4 && blob.staged_end == 4 * (512U << 10) && blob.grants.size() == 32 &&
               !blob.state.sealed_prefix_end);
        // The sixth Group contains the acknowledged tail. The seventh is the first unused reservation.
        const auto group = blob.grants[stop_unused_group ? 6 : 5];
        disk = tx.Required<GroupRecord>({Table::Group, group}).chunk.plan.replicas[0].target.disk_id;
        return {};
      }));
      Pause("ACK_PRIVATE " + disk);
      std::abort();
    }
    Ok(sdk_.LookupBlobId(name, id));
    AwaitPrivateRecovery(id, bytes.size());
    Pause("FENCED_PRIVATE");
    OpenWriterWithRetry(id, writer);
    // The old unit stays offline through this assertion. A bounded second read can use a cooled route.
    Read(writer, 0, bytes, __LINE__, std::chrono::steady_clock::now() + std::chrono::seconds(15));
    Pause("RECOVERED_PRIVATE");
    // With exactly eight targets the old prefix is readable before a new 4+2 UAW placement is possible.
    // The caller can retry a rejected allocation once the returning disk has renewed its Coordinator membership.
    const auto placement_deadline = SystemUtil::MonotonicMicros() + 15'000'000;
    BlobAppendResult appended{};
    for (;;) {
      auto s = writer.Append("verified", appended);
      if (s.ok()) break;
      if (s.code != KYTESTORE_UNAVAILABLE || SystemUtil::MonotonicMicros() >= placement_deadline) Ok(s);
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    assert(appended.offset == bytes.size() && appended.length == 8);
    Ok(writer.Close());
    FreshRead(id, bytes + "verified");
  }
  void VerifyDiskPolicy() {
    Pause("EMPTY");
    BlobId id;
    Ok(sdk_.CreateBlob({16384, ReplicaType::Replica, "operator-disk-policy", {}, 3}, id));
    BlobHandle writer;
    OpenWriterWithRetry(id, writer);
    const auto payload = Payload(8192);
    Write(writer, payload.substr(0, 4096), 0);
    const auto original = Groups(id).front().plan;
    std::vector<ChunkServerEndpoint> seeds;
    Ok(kyte::coordinator::MembershipPolicy::ParseEndpoints(address_, seeds));
    kyte::coordinator::CoordinatorClient coordinator(seeds);
    std::vector<kyte::coordinator::LiveDisk> disks;
    Ok(coordinator.ListDisks({}, disks));
    const auto slot = std::ranges::find_if(original.replicas, [&](const auto& unit) {
      return std::ranges::count(disks, unit.target.node_id, &kyte::coordinator::LiveDisk::node_id) == 2;
    });
    assert(slot != original.replicas.end());
    const auto old = *slot;
    ChunkSdkOptions config;
    config.host = old.endpoint.ip;
    config.port = old.endpoint.port;
    config.target = old.target;
    ChunkSdk warm;
    Ok(warm.Open(config));
    std::string data;
    Ok(warm.ReadChunk(old.unit_chunk_id, 0, 4096, data));
    Pause("POLICY " + old.target.disk_id + " no-allocate");
    assert(warm.CreateChunk(UINT64_C(0x7000000000000001), {131072, false}).code == KYTESTORE_UNAVAILABLE);
    Write(writer, payload.substr(4096), 4096);
    Ok(warm.ReadChunk(old.unit_chunk_id, 0, payload.size(), data));
    assert(data == payload);
    Ok(writer.Close());
    kyte::metastore::MetaStoreOptions pg;
    Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(pg));
    SqlMetadataStore catalog(pg, id.high);
    WaitForPhysicalSeals(catalog, {id.high, 3000000}, {Table::Group, original.key.chunk_id},
                         std::chrono::steady_clock::now() + std::chrono::seconds(20));
    Pause("POLICY " + old.target.disk_id + " offline");
    // Requests on an identity-bound warm connection see the new gate, independently of SDK map refresh.
    assert(warm.ReadChunk(old.unit_chunk_id, 0, 1, data).code == KYTESTORE_UNAVAILABLE);
    assert(warm.AppendChunk(old.unit_chunk_id, old.unique_id, payload.size(), "x").code == KYTESTORE_UNAVAILABLE);
    // Poll the catalog only. There is no reader hint, pending Seal or process outage to start this repair.
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(65);
    ReplicaSlot replacement;
    do {
      replacement = Groups(id).front().plan.replicas.at(old.slot);
      if (replacement.target != old.target && replacement.unique_id) break;
      assert(std::chrono::steady_clock::now() < until);
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    } while (true);
    assert(replacement.unit_chunk_id != old.unit_chunk_id && replacement.target.node_id == old.target.node_id);
    assert(replacement.target.disk_id != old.target.disk_id);
    config.target = replacement.target;
    config.host = replacement.endpoint.ip;
    config.port = replacement.endpoint.port;
    ChunkSdk spare;
    Ok(spare.Open(config));
    Ok(spare.ReadChunk(replacement.unit_chunk_id, 0, payload.size(), data));
    assert(data == payload);
    Pause("POLICY " + old.target.disk_id + " active");
    assert(Groups(id).front().plan.replicas.at(old.slot).unique_id == replacement.unique_id);
    FreshRead(id, payload);
  }
  void Run() {
    SeedLargeIds();
    const auto bytes = Payload(2 * 1024 * 1024 + 511);
    BlobId id;
    Ok(sdk_.CreateBlob({4U << 20, ReplicaType::EcUaw, "eight"}, id));
    BlobStat stat;
    Ok(sdk_.StatBlob(id, stat));
    assert(!stat.used_size_bytes && !stat.replica_count && stat.ec.data_units == 8 && stat.ec.parity_units == 3 &&
           stat.ec.stripe_size_bytes == (512U << 10));
    BlobHandle follower;
    Ok(sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, follower));
    VerifyPrefixUnlink();
    Pause("EMPTY");
    const auto mirror = VerifyReplicaCounts();
    VerifyRelocation(ReplicaType::Replica, "move-mirror", 7965);
    VerifyRelocation(ReplicaType::EcAw, "move-aw", 8192);
    VerifyRelocation(ReplicaType::EcUaw, "move-uaw-tail", 8192 + 2111);
    BlobHandle writer;
    Ok(sdk_.OpenBlob(id, BlobOpenMode::Append, writer));
    BlobHandle second;
    assert(sdk_.OpenBlob(id, BlobOpenMode::Append, second).code == KYTESTORE_BUSY);
    Pause("PAUSE_CONTROL");
    constexpr size_t packet = 65536, stripe = 8 * packet;
    auto payload = std::string_view(bytes);
    Write(writer, payload.substr(0, 4096), 0);
    Write(writer, payload.substr(4096, 7 * packet - 4096), 4096);
    Read(writer, packet - 9, payload.substr(packet - 9, 41));
    Write(writer, payload.substr(7 * packet, packet), 7 * packet);
    Write(writer, payload.substr(stripe, stripe), stripe);
    Read(writer, stripe - 7, payload.substr(stripe - 7, 31));
    VerifySparseRead(writer, payload, sdk_);
    Pause("RESUME_CONTROL");
    Write(writer, payload.substr(2 * stripe, 8193), 2 * stripe);
    // An idle writer must renew its lease independently of the application.
    std::this_thread::sleep_for(std::chrono::seconds(7));
    FreshRead(id, payload.substr(0, 2 * stripe + 8193));
    Read(follower, 0, payload.substr(0, 31));  // The offset equals the old empty EOF.
    Write(writer, payload.substr(2 * stripe + 8193, 3), 2 * stripe + 8193);
    Ok(writer.Close());
    Ok(writer.Close());
    Read(follower, 2 * stripe + 8194, payload.substr(2 * stripe + 8194, 2));  // Beyond the old EOF.
    size_t got = 9;
    char byte{};
    assert(follower.PRead(2 * stripe + 8197, &byte, 1, got).code == KYTESTORE_OUT_OF_RANGE && !got);
    Ok(follower.Close());
    for (const auto& group : Groups(id)) {
      assert(group.plan.replicas.size() == 14 && group.plan.key.chunk_id >= kScaleChunkCount);
      std::set<std::string> nodes;
      for (const auto& slot : group.plan.replicas)
        assert(slot.unit_chunk_id >= kScaleChunkCount && nodes.insert(slot.target.node_id).second);
    }
    // The same opened route table serves both groups after a failed refresh.
    Sdk offline;
    Ok(offline.Initialize(OutageOptions({address_, 500})));
    BlobHandle cached;
    Ok(offline.OpenBlob(id, BlobOpenMode::ReadOnly, cached));
    Pause("PAUSE_CONTROL");
    Read(cached, 2 * stripe, payload.substr(2 * stripe, 9));
    Read(cached, 0, payload.substr(0, 9));
    char suffix[2]{};
    const auto unavailable = cached.PRead(2 * stripe + 8195, suffix, sizeof(suffix), got);
    assert(!got && (unavailable.code == KYTESTORE_UNAVAILABLE || unavailable.code == KYTESTORE_DEADLINE_EXCEEDED ||
                    unavailable.code == KYTESTORE_IO_TIMEOUT));
    char known = 0;
    BlobReadRange offline_ranges[] = {{2 * stripe + 8195, suffix, 2}, {11, &known, 1}};
    assert(!cached.MultiPRead(offline_ranges, 2).ok());
    assert(offline_ranges[0].status.code && !offline_ranges[0].bytes_read);
    assert(!offline_ranges[1].status.code && offline_ranges[1].bytes_read == 1 && known == payload[11]);
    Read(cached, 2 * stripe - 3, payload.substr(2 * stripe - 3, 12));
    assert(Metric(offline, "kytestore_sdk_blob_parallel_read_groups_total") >= 2);
    Pause("RESUME_CONTROL");
    Ok(cached.Close());
    VerifyParity(id, payload.substr(0, 2 * stripe));
    FreshRead(id, payload.substr(0, 2 * stripe + 8196));
    VerifyRedo(id, payload);
    VerifyStaleEndpoint(id);
    BlobHandle reopened;
    OpenWriterWithRetry(id, reopened);
    Write(reopened, "xyz", 2 * stripe + 8196);
    Ok(reopened.Close());

    for (auto ec : {EcLayout{4, 2, 256U << 10}, EcLayout{8, 3, 1U << 20}}) {
      BlobId other;
      Ok(sdk_.CreateBlob({8U << 20, ReplicaType::EcUaw, ec.data_units == 4 ? "four" : "large-stripe", ec}, other));
      // Sparse traffic across eight or fourteen disks must fit the default budget with the default per-disk ceiling.
      auto options = OutageOptions({address_, 3000});
      options.connections_per_disk = 0;
      Sdk fanout;
      Ok(fanout.Initialize(options));
      BlobHandle w;
      Ok(fanout.OpenBlob(other, BlobOpenMode::Append, w));
      Completion first, second;
      BlobAppendResult a{}, b{};
      const size_t size = ec.stripe_size_bytes;
      Ok(w.AppendAsync(payload.substr(0, size + 11), a, first));
      Ok(w.AppendAsync(payload.substr(size + 11, 77), b, second));
      Ok(first.promise.get_future().get());
      Ok(second.promise.get_future().get());
      assert(a.offset == 0 && a.length == size + 11 && b.offset == a.length && b.length == 77);
      Ok(w.Close());
      FreshRead(other, payload.substr(0, size + 88));
      VerifyParity(other, payload.substr(0, size));
    }
    // Exhaust the redo stream while some user bytes still live in the current tail.
    BlobId small;
    Ok(sdk_.CreateBlob({1U << 20, ReplicaType::EcUaw, "redo-roll", {4, 2, 256U << 10}}, small));
    BlobHandle history;
    OpenWriterWithRetry(small, history);
    size_t cursor = 0;
    while (cursor < 200000) {
      const size_t n = std::min<size_t>(15000, 200000 - cursor);
      Write(history, payload.substr(cursor, n), cursor);
      cursor += n;
    }
    Ok(history.Close());
    FreshRead(small, payload.substr(0, cursor));
    // The two mirror phases share affinity. Each other fault scenario starts with its own disk observations.
    Sdk mirror_reader;
    Ok(mirror_reader.Initialize(OutageOptions({address_, 3000})));
    constexpr std::string_view routes[] = {"direct", "alternate", "ec_full", "ec_tail"};
    std::set<std::string_view> observed_routes;
    auto degraded = [&](BlobId blob, size_t group, std::initializer_list<size_t> slots, uint64_t at,
                        std::string_view expected, bool readable = true, unsigned calls = 1,
                        unsigned line = __builtin_LINE()) {
      Sdk independent;
      const bool mirror_phase = blob.high == mirror.high && blob.low == mirror.low;
      Sdk& readers = mirror_phase ? mirror_reader : independent;
      if (!mirror_phase) Ok(readers.Initialize(OutageOptions({address_, 3000})));
      BlobHandle reader;
      Ok(readers.OpenBlob(blob, BlobOpenMode::ReadOnly, reader));
      const auto plan = Groups(blob).at(group).plan;
      std::string command = "STOP_UNITS";
      for (auto slot : slots) command += " " + plan.replicas.at(slot).target.disk_id;
      const std::string exhausted = "kytestore_sdk_blob_read_map_refreshes_total{reason=\"sources_exhausted\"}";
      const auto refreshes = Metric(readers, exhausted);
      Pause(command);
      if (readable) {
        for (unsigned i = 0; i < calls; ++i) Read(reader, at, expected, line);
        assert(Metric(readers, exhausted) == refreshes);
      } else {
        size_t got = 1;
        std::string buffer(expected.size(), '?');
        assert(!reader.PRead(at, buffer.data(), buffer.size(), got).ok() && !got);
      }
      Pause("RESUME_UNIT");
      Ok(reader.Close());
      for (auto path : routes) {
        const auto metric = "kytestore_sdk_blob_read_extents_total{route=\"" + std::string(path) + "\"}";
        if (Metric(readers, metric)) observed_routes.insert(path);
      }
    };
    // The two outages partition the eligible set, so at least one forces failover.
    degraded(mirror, 0, {0, 1, 2, 3}, 0, "mirror", true, 2);
    degraded(mirror, 0, {4}, 0, "mirror");
    VerifyCatalogDecisions();
    VerifyPublishedEof();
    VerifySdkSharingAndBatching();
    VerifyUawSpare();
    VerifyReplacement(mirror, "mirror");
    VerifyConcurrentRepair();
    VerifyBoundPrimary();
    VerifyRotation(payload);
    VerifyPrivateUnits();

    BlobId interrupted;
    Ok(sdk_.CreateBlob({16384, ReplicaType::Replica, "interrupted-create"}, interrupted));
    Pause("STOP_ALL_UNITS");
    BlobHandle retry;
    assert(!sdk_.OpenBlob(interrupted, BlobOpenMode::Append, retry).ok());
    assert(Groups(interrupted).empty());
    Pause("RESUME_UNIT");
    // Resuming sixteen stopped servers can finish earlier private Creates after their callers timed out.
    // Opening a writer has sent no Blob payload. Retry transient admission or transport outcomes within the bound.
    const auto expiry = std::chrono::steady_clock::now() + std::chrono::seconds(35);
    for (;;) {
      auto opened = sdk_.OpenBlob(interrupted, BlobOpenMode::Append, retry);
      if (opened.ok()) break;
      const bool transient = opened.code == KYTESTORE_BUSY || opened.code == KYTESTORE_UNAVAILABLE ||
                             opened.code == KYTESTORE_IO_TIMEOUT || opened.code == KYTESTORE_DEADLINE_EXCEEDED ||
                             opened.code == KYTESTORE_OUTCOME_UNKNOWN;
      if (!transient || std::chrono::steady_clock::now() >= expiry) Ok(opened);
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    Write(retry, "first", 0);
    Ok(retry.Close());
    FreshRead(interrupted, "first");
    assert(Groups(interrupted).size() == 1);
    degraded(id, 0, {0, 1, 2}, 17, payload.substr(17, 97));
    degraded(id, 1, {0, 1, 2}, 2 * stripe + 17, payload.substr(2 * stripe + 17, 97));
    for (auto geometry : {EcLayout{3, 1, 3 * 32768}, EcLayout{8, 3, 8 * 65536}}) {
      BlobId aw;
      const std::string name = "aligned-" + std::to_string(geometry.data_units);
      const size_t n = geometry.stripe_size_bytes;
      Ok(sdk_.CreateBlob({4 * n + 31, ReplicaType::EcAw, name, geometry}, aw));
      BlobHandle aligned;
      OpenWriterWithRetry(aw, aligned);
      BlobAppendResult bad{};
      assert(aligned.Append("unaligned", bad).code == KYTESTORE_INVALID_ARGUMENT && !bad.length);
      Write(aligned, payload.substr(0, 3 * n), 0);
      Read(aligned, n - 17, payload.substr(n - 17, 97));
      Ok(aligned.Close());
      FreshRead(aw, payload.substr(0, 3 * n));
      const auto group = Groups(aw).front();
      assert(group.plan.replicas.size() == size_t(geometry.data_units + geometry.parity_units));
      VerifyParity(aw, payload.substr(0, group.mapped_length));
      degraded(aw, 0, {0}, 17, payload.substr(17, 97));
      if (geometry.parity_units == 1) {
        degraded(aw, 0, {0, 1}, 17, payload.substr(17, 97), false);
        degraded(aw, 0, {0, 1}, 13, payload.substr(13, n + 91), false);
        VerifyReplacement(aw, payload.substr(0, 3 * n));
      }
    }
    BlobId stalled;
    Ok(sdk_.CreateBlob({1U << 20, ReplicaType::EcAw, "stalled-ec-range", {4, 2, 16384}}, stalled));
    BlobHandle extent;
    OpenWriterWithRetry(stalled, extent);
    Write(extent, payload.substr(0, 256U << 10), 0);
    Ok(extent.Close());
    // Measure the healthy four-column plan before the cooldown case suspends a source disk.
    VerifyPlannedRead(stalled, payload.substr(17, (256U << 10) - 36));
    VerifySharedCooldown(stalled, payload.substr(0, 4096));
    degraded(stalled, 0, {0, 1}, 0, payload.substr(0, 256U << 10));
    BlobId snapshot;
    Ok(sdk_.CreateBlob({2 * stripe, ReplicaType::EcUaw, "snapshot-tail", {5, 2, 5 * 32768}}, snapshot));
    BlobHandle partial;
    OpenWriterWithRetry(snapshot, partial);
    constexpr size_t tail_start = 5 * 32768;
    Write(partial, payload.substr(0, tail_start + 65539), 0);
    Write(partial, payload.substr(tail_start + 65539, 17), tail_start + 65539);
    constexpr size_t tail_end = tail_start + 3 * 32768 + 8192;
    WriteAlignedTail(partial, payload, tail_start + 65556, tail_end);
    Ok(partial.Close());
    const auto sealed = Groups(snapshot).front();
    assert(sealed.uaw->units.back().valid_end - sealed.uaw->redo_window_start >
           2 * sealed.plan.packet_bytes + kyte::protocol::UawRedo::kBytes);
    degraded(snapshot, 0, {0, 1}, tail_start + 17, payload.substr(tail_start + 17, 97));
    degraded(snapshot, 0, {0}, tail_start - 91, payload.substr(tail_start - 91, 91 + 65553));
    VerifyReplacement(snapshot, payload.substr(0, tail_end));

    VerifyPartialFailure({2U << 20, ReplicaType::EcUaw, "lost-parity"}, 7 * packet, 10, packet, payload);
    VerifyPartialFailure({2U << 20, ReplicaType::EcUaw, "lost-data"}, 7 * packet, 7, 31, payload);
    VerifyPartialFailure({2U << 20, ReplicaType::EcUaw, "lost-redo"}, 7 * packet, 13, 31, payload);
    VerifyPartialFailure({16384, ReplicaType::Replica, "lost-copy", {}, 4}, 64, 3, 31, payload);
    VerifyLeaseCloser();
    std::string metrics;
    Ok(sdk_.GetMetricsText(metrics));
    assert(metrics.ends_with("# EOF\n"));
    for (auto path : routes) {
      const auto metric = "kytestore_sdk_blob_read_extents_total{route=\"" + std::string(path) + "\"}";
      if (!observed_routes.contains(path) && !Metric(sdk_, metric)) {
        std::cerr << "missing read route " << path << '\n' << metrics;
        std::abort();
      }
    }
  }

  static constexpr size_t kLostStripe = 128U << 10, kLostEnd = kLostStripe + 65536 + 68;
  void CreatingWriter() {
    Sdk isolated;
    Ok(isolated.Initialize(OutageOptions({address_, 20000})));
    BlobId id;
    Ok(isolated.LookupBlobId("private-orphan", id));
    BlobHandle handle;
    isolated.OpenBlob(id, BlobOpenMode::Append, handle);
  }

  void VerifyRotation(std::string_view bytes) {
    constexpr size_t group = 131072;
    for (bool partial : {false, true}) {
      // Isolate the temporary control outage from the cooldowns of earlier
      // fault cases. The writer's six-second lease must cover the outage.
      Sdk sdk;
      Ok(sdk.Initialize(OutageOptions({address_, 1200})));
      BlobId id;
      Ok(sdk.CreateBlob({3 * group, ReplicaType::Replica, partial ? "partial-rotation" : "clean-rotation", {}, 2}, id));
      BlobHandle writer;
      Ok(sdk.OpenBlob(id, BlobOpenMode::Append, writer));
      Write(writer, bytes.substr(0, group - size_t(partial)), 0);
      Pause("PAUSE_CONTROL");
      BlobAppendResult result{};
      auto status = writer.Append("xy", result);
      assert(!status.ok() && !result.length);
      Pause("RESUME_CONTROL");
      if (partial) {
        assert(status.code == KYTESTORE_OUTCOME_UNKNOWN);
        assert(writer.Append("xy", result).code == KYTESTORE_OUTCOME_UNKNOWN);
      } else {
        assert(status.code == KYTESTORE_UNAVAILABLE || status.code == KYTESTORE_DEADLINE_EXCEEDED ||
               status.code == KYTESTORE_IO_TIMEOUT);
        const auto limit = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        do {
          status = writer.Append("xy", result);
          if (status.ok()) break;
          const bool retry = status.code == KYTESTORE_BUSY || status.code == KYTESTORE_UNAVAILABLE ||
                             status.code == KYTESTORE_IO_TIMEOUT || status.code == KYTESTORE_DEADLINE_EXCEEDED;
          if (!retry || std::chrono::steady_clock::now() >= limit) Ok(status);
          assert(!result.length);
          std::this_thread::sleep_for(std::chrono::milliseconds(50));
        } while (true);
        assert(result.offset == group && result.length == 2);
        Ok(writer.Close());
        FreshRead(id, std::string(bytes.substr(0, group)) + "xy");
      }
    }

    Sdk sdk;
    Ok(sdk.Initialize(OutageOptions({address_, 3000})));
    BlobId id;
    Ok(sdk.CreateBlob({2 * group, ReplicaType::Replica, "async-rotation", {}, 2}, id));
    BlobHandle writer;
    Ok(sdk.OpenBlob(id, BlobOpenMode::Append, writer));
    Write(writer, bytes.substr(0, group - 1), 0);
    Pause("PAUSE_CONTROL");
    // The last byte belongs to the active group and can complete with only the data plane available.
    Write(writer, bytes.substr(group - 1, 1), group - 1);
    Completion done;
    auto completed = done.promise.get_future();
    BlobAppendResult result{};
    Ok(writer.AppendAsync(bytes.substr(group, 1), result, done));
    const auto pending = completed.wait_for(std::chrono::milliseconds(50));
    Pause("RESUME_CONTROL");
    assert(pending == std::future_status::timeout);
    Ok(completed.get());
    assert(result.offset == group && result.length == 1);
    Ok(writer.Close());
    FreshRead(id, bytes.substr(0, group + 1));
  }

  void VerifyPrivateUnits() {
    using Clock = std::chrono::steady_clock;
    BlobId id;
    Ok(sdk_.CreateBlob({1U << 20, ReplicaType::Replica, "private-orphan", {}, 3}, id));
    Pause("STOP_ALL_UNITS");
    Pause("START_CREATING");
    kyte::metastore::MetaStoreOptions options;
    Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(options));
    SqlMetadataStore store(options, id.high);
    GroupRecord g;
    auto until = Clock::now() + std::chrono::seconds(10);
    auto wait = [&](auto ready) {
      while (!ready()) {
        assert(Clock::now() < until);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
    };
    wait([&] {
      Ok(store.ReadMapSnapshot({id.high, 1000000}, [&](Transaction& tx) -> Status {
        auto b = tx.Required<BlobRecord>({Table::Blob, id.low});
        if (b.prepared) g = tx.Required<GroupRecord>({Table::Group, b.prepared});
        return {};
      }));
      return g.creation_tag != 0;
    });
    assert(g.chunk.plan.replicas.size() == 3);
    // The candidate is now durable. Hold only its third unit, independent of other groups.
    Pause("RESUME_EXCEPT " + g.chunk.plan.replicas.back().target.disk_id);
    std::array<ChunkSdk, 2> disks;
    const auto chunk = g.chunk.plan.key.chunk_id;
    std::array<ChunkInfo, 2> receipts{};
    for (size_t i = 0; i < disks.size(); ++i) {
      const auto& slot = g.chunk.plan.replicas[i];
      assert(!slot.unique_id);
      ChunkSdkOptions opts;
      opts.host = slot.endpoint.ip;
      opts.port = slot.endpoint.port;
      opts.target = slot.target;
      Ok(disks[i].Open(opts));
      wait([&] {
        auto s = disks[i].InspectCreation(chunk, g.creation_tag, receipts[i]);
        if (s.code == KYTESTORE_NOT_FOUND || s.code == KYTESTORE_BUSY) return false;
        Ok(s);
        return true;
      });
    }
    Pause("PAUSE_CONTROL");
    Pause("STOP_CREATING");
    Pause("RESUME_UNIT");
    Ok(disks[1].DeleteChunk(chunk, receipts[1].unique_id));
    until = Clock::now() + std::chrono::seconds(20);
    wait([&] {
      auto s = disks[1].CreateChunk(chunk, {131072, false});
      if (s.code == KYTESTORE_BUSY || s.code == KYTESTORE_ALREADY_EXISTS) return false;
      Ok(s);
      return true;
    });
    ChunkInfo replacement{};
    Ok(disks[1].GetChunkInfo(chunk, replacement));
    assert(replacement.unique_id != receipts[1].unique_id);
    Ok(disks[1].AppendChunk(chunk, replacement.unique_id, 0, "independent"));
    Pause("RESUME_CONTROL");
    until = Clock::now() + std::chrono::seconds(35);
    wait([&] {
      ChunkInfo info{};
      return disks[0].GetChunkInfo(chunk, info).code == KYTESTORE_NOT_FOUND;
    });
    // The returning units can still be finishing an earlier Create. Acquire a writer before issuing any payload.
    BlobHandle successor;
    OpenWriterWithRetry(id, successor);
    Write(successor, "later", 0);
    Ok(successor.Close());
    FreshRead(id, "later");
    ChunkInfo check{};
    assert(disks[1].InspectCreation(chunk, g.creation_tag, check).code == KYTESTORE_CONFLICT);
    Ok(disks[1].GetChunkInfo(chunk, check));
    assert(check.unique_id == replacement.unique_id);
    std::string data;
    Ok(disks[1].ReadChunk(chunk, 0, 11, data));
    assert(data == "independent");
  }

  void LostWriter() {
    BlobId id;
    Ok(sdk_.CreateBlob({2U << 20, ReplicaType::EcUaw, "lost-process", {8, 3, kLostStripe}}, id));
    BlobHandle writer;
    OpenWriterWithRetry(id, writer);
    const auto units = Groups(id);
    assert(!units.empty() && !units.front().plan.replicas.empty());
    Pause("ARM " + units.front().plan.replicas.back().target.disk_id);
    const auto bytes = Payload(kLostEnd);
    Write(writer, std::string_view(bytes).substr(0, kLostStripe), 0);
    // The frozen redo history exceeds the old two-fragment probe. MS has no check-in for this writer.
    WriteAlignedTail(writer, bytes, kLostStripe, kLostEnd - 31);
    Write(writer, std::string_view(bytes).substr(kLostEnd - 31), kLostEnd - 31);
    Pause("ACK");  // The fixture kills this process before any Checkin or Close.
  }
  void VerifyLeaseCloser() {
    Pause("LOSE_WRITER");
    BlobId id;
    Ok(sdk_.LookupBlobId("lost-process", id));
    kyte::metastore::MetaStoreOptions config;
    Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(config));
    SqlMetadataStore db(config, id.high);
    auto wait = [&](bool final) {
      const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(45);
      while (std::chrono::steady_clock::now() < until) {
        bool ready = false;
        auto status = db.ReadMapSnapshot({id.high, 1000000}, [&](Transaction& tx) -> Status {
          const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
          if (final)
            ready = !b.owner && !b.active && b.state.sealed_prefix_end == kLostEnd;
          else if (!b.active)
            ready = !b.owner && b.state.sealed_prefix_end == kLostEnd;
          else {
            assert(b.owner && b.active);
            auto g = tx.Required<GroupRecord>({Table::Group, b.active});
            assert(!g.confirmed);
            ready = g.freeze_operation_id &&
                    std::any_of(g.fences.begin(), g.fences.end(), [](const auto& f) { return bool(f); });
          }
          return {};
        });
        if (status.ok() && ready) return;
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
      assert(false && "timed out waiting for automatic writer recovery");
    };
    wait(false);
    Pause("REPLACE_MS");
    wait(true);
    // The fixture holds a donor offline until both reads finish. Each successful call must return the
    // complete acknowledged bytes even if an earlier call timed out during the route change.
    FreshRead(id, Payload(kLostEnd), std::chrono::steady_clock::now() + std::chrono::seconds(15));
    BlobHandle successor;
    OpenWriterWithRetry(id, successor);
    Write(successor, "next", kLostEnd);
    Ok(successor.Close());
    FreshRead(id, Payload(kLostEnd) + "next", std::chrono::steady_clock::now() + std::chrono::seconds(15));
    Pause("RETURN_FROZEN_DISK");
    // SIGCONT can precede the returning disk's RPC readiness. The same readback contract spans both transitions.
    FreshRead(id, Payload(kLostEnd) + "next", std::chrono::steady_clock::now() + std::chrono::seconds(15));
  }

 private:
  void VerifyPrefixUnlink() {
    constexpr uint16_t ns = 42;
    constexpr std::string_view prefix = "jobs/1/";
    Ok(sdk_.CreateNamespace(ns, "jobs"));
    BlobId shared{}, sibling{}, last{}, other{}, found{};
    Ok(sdk_.CreateBlob({4096, ReplicaType::Replica, "jobs/1/a", {}, 1, 0, ns}, shared));
    Ok(sdk_.HardLinkBlob(shared, "archive/a"));
    Ok(sdk_.CreateBlob({4096, ReplicaType::Replica, "jobs/10/a", {}, 1, 0, ns}, sibling));
    Ok(sdk_.HardLinkBlob(sibling, "jobs/1/b"));
    Ok(sdk_.CreateBlob({4096, ReplicaType::Replica, "jobs/1/c", {}, 1, 0, ns}, last));
    Ok(sdk_.CreateBlob({4096, ReplicaType::Replica, "jobs/1/a", {}, 1, 0, KYTESTORE_DEFAULT_NAMESPACE_ID}, other));

    UnlinkOptions options;
    options.page_size = 2;
    options.max_pages = 1;
    options.check_page = [] { return Status{KYTESTORE_CANCELLED, "lost lease"}; };
    UnlinkResult first;
    assert(sdk_.UnlinkBlobsByPrefix(ns, prefix, options, first).code == KYTESTORE_CANCELLED);
    assert(!first.unlinked && !first.missing && !first.failed && first.next_after.empty());
    options.check_page = {};
    Ok(sdk_.UnlinkBlobsByPrefix(ns, prefix, options, first));
    assert(first.unlinked == 2 && !first.missing && !first.failed && first.has_more && first.next_after == "jobs/1/b");

    // A new binding at the exclusive cursor belongs to the next full scan.
    Ok(sdk_.HardLinkBlob(shared, "jobs/1/b"));
    options.after_name = first.next_after;
    UnlinkResult result;
    Ok(sdk_.UnlinkBlobsByPrefix(ns, prefix, options, result));
    assert(result.unlinked == 1 && !result.missing && !result.failed && !result.has_more);
    BlobStat stat;
    assert(sdk_.StatBlob(last, stat).code == KYTESTORE_NOT_FOUND);

    // Change the owner after listing. The stale unlink must leave the new binding intact.
    options.after_name = {};
    options.check_page = [&] {
      Ok(sdk_.UnlinkBlob(shared, "jobs/1/b"));
      return sdk_.HardLinkBlob(sibling, "jobs/1/b");
    };
    assert(sdk_.UnlinkBlobsByPrefix(ns, prefix, options, result).code == KYTESTORE_CONFLICT);
    assert(!result.unlinked && !result.missing && result.failed == 1);
    Ok(sdk_.LookupBlobId("jobs/1/b", found, ns));
    assert(found.low == sibling.low);
    options.check_page = [&] { return sdk_.UnlinkBlob(sibling, "jobs/1/b"); };
    Ok(sdk_.UnlinkBlobsByPrefix(ns, prefix, options, result));
    assert(!result.unlinked && result.missing == 1 && !result.failed);
    Ok(sdk_.UnlinkBlobsByPrefix(ns, prefix, {}, result));
    assert(!result.unlinked && !result.missing && !result.failed && !result.has_more);
    // The callback owns the original string. A second page must still target the original prefix.
    Ok(sdk_.HardLinkBlob(shared, "jobs/1/d"));
    Ok(sdk_.HardLinkBlob(shared, "jobs/1/e"));
    std::string changing(prefix);
    options.page_size = 1;
    options.max_pages = 0;
    unsigned checks = 0;
    options.check_page = [&]() -> Status {
      changing[5] = '2';
      ++checks;
      return {};
    };
    Ok(sdk_.UnlinkBlobsByPrefix(ns, changing, options, result));
    assert(checks == 2 && result.unlinked == 2 && !result.has_more);
    Ok(sdk_.LookupBlobId("archive/a", found, ns));
    assert(found.low == shared.low);
    Ok(sdk_.LookupBlobId("jobs/10/a", found, ns));
    assert(found.low == sibling.low);
    Ok(sdk_.LookupBlobId("jobs/1/a", found, KYTESTORE_DEFAULT_NAMESPACE_ID));
    assert(found.low == other.low);
  }

  BlobId VerifyReplicaCounts() {
    BlobId mirror;
    BlobStat stat;
    for (uint16_t count : {0, 1, 2, 5}) {
      const auto name = "mirror-" + std::to_string(count);
      const unsigned expected = count ? count : KYTESTORE_BLOB_DEFAULT_REPLICA_COUNT;
      Ok(sdk_.CreateBlob({16384, ReplicaType::Replica, name, {}, count}, mirror));
      Ok(sdk_.StatBlob(mirror, stat));
      assert(stat.replica_type == ReplicaType::Replica && stat.replica_count == expected && !stat.ec.data_units);
      BlobHandle writer;
      OpenWriterWithRetry(mirror, writer);
      Write(writer, "mir", 0);
      Write(writer, "ror", 3);
      Read(writer, 1, "irro");
      Ok(writer.Close());
      FreshRead(mirror, "mirror");
      const auto plan = Groups(mirror).front().plan;
      assert(plan.replica_count == expected && plan.replicas.size() == expected);
      std::set<std::string> nodes;
      for (const auto& unit : plan.replicas)
        assert(unit.unique_id && unit.unit_chunk_id == plan.key.chunk_id && nodes.insert(unit.target.node_id).second);
    }
    return mirror;
  }

  static uint64_t Metric(Sdk& sdk, std::string_view name) {
    std::string text;
    Ok(sdk.GetMetricsText(text));
    const auto key = "\n" + std::string(name) + " ";
    auto at = text.find(key);
    assert(at != std::string::npos);
    return std::stoull(text.substr(at + key.size()));
  }
  // The two 64 KiB intervals share a physical column across stripes. Smaller intervals at the same starts
  // leave a physical hole. Check wire work as well as contents, with the ranges in reverse Blob order.
  static void VerifySparseRead(BlobHandle& handle, std::string_view bytes, Sdk& sdk) {
    constexpr size_t packet = 64U << 10, stripe = 8 * packet;
    constexpr std::string_view direct = "kytestore_sdk_blob_read_extents_total{route=\"direct\"}";
    std::string first(packet + 2, '?'), second(packet + 2, '?');
    for (size_t length : {packet, size_t{4096}}) {
      BlobReadRange ranges[] = {{stripe, second.data() + 1, length}, {0, first.data() + 1, length}};
      const auto before = Metric(sdk, direct);
      Completion cb;
      Ok(handle.MultiPReadAsync(ranges, 2, cb));
      Ok(cb.promise.get_future().get());
      assert(Metric(sdk, direct) - before == (length == packet ? 1 : 2));
      for (const auto& r : ranges)
        assert(!r.status.code && r.bytes_read == length &&
               std::string_view(static_cast<char*>(r.buffer), length) == bytes.substr(r.offset, length));
      assert(first.front() == '?' && first.back() == '?' && second.front() == '?' && second.back() == '?');
    }
    // Cross an ordinary PRead boundary, request overlapping input including a duplicate, and leave an empty slot.
    BlobReadRange overlap[] = {
        {packet - 3, first.data(), 7}, {packet - 3, second.data(), 7}, {7, nullptr, 0}, {packet, first.data() + 9, 3}};
    const auto before_overlap = Metric(sdk, direct);
    Ok(handle.MultiPRead(overlap, std::size(overlap)));
    assert(Metric(sdk, direct) - before_overlap == 2);
    for (const auto& r : overlap) {
      assert(!r.status.code && r.bytes_read == r.length);
      if (r.length)
        assert(std::string_view(static_cast<char*>(r.buffer), r.length) == bytes.substr(r.offset, r.length));
    }
    Completion rejected;
    auto never = rejected.promise.get_future();
    BlobReadRange bad[] = {{0, first.data(), 3, 99}, {4, first.data() + 2, 1, 98}};
    auto invalid = [&](kytestore_status_t expected) {
      assert(handle.MultiPReadAsync(bad, 2, rejected).code == expected && bad[0].bytes_read == 99);
    };
    invalid(KYTESTORE_INVALID_ARGUMENT);
    bad[1].buffer = bad;
    invalid(KYTESTORE_INVALID_ARGUMENT);
    bad[1].buffer = nullptr;
    invalid(KYTESTORE_INVALID_ARGUMENT);
    bad[1].buffer = second.data();
    bad[1].offset = UINT64_MAX;
    invalid(KYTESTORE_OFFSET_OVERFLOW);
    bad[1].offset = 0;
    bad[1].length = KYTESTORE_IO_HARD_LIMIT;
    invalid(KYTESTORE_REQUEST_TOO_LARGE);
    assert(handle.MultiPReadAsync(nullptr, 1, rejected).code == KYTESTORE_INVALID_ARGUMENT);
    assert(handle.MultiPReadAsync(bad, KYTESTORE_BLOB_MAX_READ_RANGES + 1, rejected).code ==
           KYTESTORE_REQUEST_TOO_LARGE);
    assert(never.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    Completion empty;
    Ok(handle.MultiPReadAsync(nullptr, 0, empty));
    Ok(empty.promise.get_future().get());
    Ok(handle.MultiPRead(overlap, 1));
    assert(overlap[0].bytes_read == 7);
  }

  void VerifyDelayedTruncate(Service& peer, const Call& call) {
    BlobId id;
    Ok(sdk_.CreateBlob({4096, ReplicaType::Replica, "delayed-tail-cut", {}, 3}, id));
    BlobHandle writer;
    OpenWriterWithRetry(id, writer);
    Write(writer, "old suffix", 0);
    Ok(writer.Close());

    // Hold the first request at the peer's transaction boundary. The SDK retries through a live MS,
    // publishes new bytes and closes before the original delivery can execute.
    TailCutGuard old;
    Ok(peer.GetTailCutGuard(call, id, old));
    Ok(sdk_.TruncateBlob(id, 3));
    BlobHandle successor;
    OpenWriterWithRetry(id, successor);
    Write(successor, "-new", 3);
    Ok(successor.Close());
    ResizeReply<AdoptedEnd> reply;
    assert(peer.Truncate({call, {id.low, 914}}, id, 3, old, reply).code == KYTESTORE_CONFLICT);
    assert(reply.seals.empty());
    FreshRead(id, "old-new");
    BlobHandle next;
    OpenWriterWithRetry(id, next);
    Completion done;
    BlobAppendResult receipt{};
    Ok(next.AppendAsync("!", receipt, done));
    Ok(done.promise.get_future().get());
    assert(receipt.offset == 7 && receipt.length == 1);
    Ok(next.Close());
    FreshRead(id, "old-new!");
    const BlobRange obsolete{3, 1};
    Decision<AdoptedEnd> ignored;
    assert(peer.DiscardBlob({call, {id.low, 918}}, id, old.map_version, {&obsolete, 1}, ignored).code ==
           KYTESTORE_CONFLICT);
    FreshRead(id, "old-new!");
    assert(sdk_.DiscardBlob(id, UINT64_MAX, 1).code == KYTESTORE_INVALID_ARGUMENT);
    assert(sdk_.DiscardBlob(id, 1, 0).code == KYTESTORE_INVALID_ARGUMENT);
    assert(sdk_.DiscardBlob(id, {{1, 1}, {7, 2}}).code == KYTESTORE_OUT_OF_RANGE);
    FreshRead(id, "old-new!");
    Ok(sdk_.DiscardBlob(id, {{5, 1}, {1, 1}, {4, 1}, {4, 2}}));
    Ok(sdk_.DiscardBlob(id, 4, 1));
    BlobHandle snapshot;
    Ok(sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, snapshot));
    char data[16]{};
    size_t got = 10;
    assert(snapshot.PRead(0, data, 2, got).code == KYTESTORE_RANGE_DISCARDED && !got);
    BlobReadRange requests[] = {{0, data, 1}, {1, data + 1, 1}, {2, data + 2, 2}, {3, data + 4, 3}, {6, data + 7, 2}};
    assert(snapshot.MultiPRead(requests, 5).code == KYTESTORE_RANGE_DISCARDED);
    assert(data[0] == 'o' && requests[0].bytes_read == 1 && requests[2].bytes_read == 2 &&
           std::string_view(data + 2, 2) == "d-" && std::string_view(data + 7, 2) == "w!");
    for (auto i : {1, 3}) assert(!requests[i].bytes_read && requests[i].status.code == KYTESTORE_RANGE_DISCARDED);
    Ok(snapshot.Close());
    Ok(sdk_.DiscardBlob(id, 0, 8));
    BlobHandle empty;
    Ok(sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, empty));
    assert(empty.PRead(7, data, 1, got).code == KYTESTORE_RANGE_DISCARDED && !got);
    Ok(empty.Close());
    Ok(sdk_.TruncateBlob(id, 2));
    BlobHandle appended;
    OpenWriterWithRetry(id, appended);
    Write(appended, "next", 2);
    Ok(appended.Close());
    BlobHandle reopened;
    Ok(sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, reopened));
    Read(reopened, 2, "next");
    assert(reopened.PRead(1, data, 2, got).code == KYTESTORE_RANGE_DISCARDED && !got);
    Ok(reopened.Close());
    Ok(sdk_.DeleteBlob(id));
  }

  void VerifyCatalogDecisions() {
    constexpr size_t page = kytestore::protocol::kPayloadBytes;
    BlobId id;
    Ok(sdk_.CreateBlob({1U << 20, ReplicaType::Replica, "worker-trim", {}, 2}, id));
    BlobHandle writer;
    OpenWriterWithRetry(id, writer);
    auto bytes = Payload(6 * page);
    Write(writer, bytes, 0);
    Ok(writer.Close());

    // Submit the authoritative decision through the catalog. Only the standalone MS drives its physical tickets.
    auto group = Groups(id).at(0);
    std::vector<ChunkServerEndpoint> seeds;
    Ok(kyte::coordinator::MembershipPolicy::ParseEndpoints(address_, seeds));
    kyte::coordinator::CoordinatorClient coordinators(seeds);
    const ServiceOptions options{.physical_max_inflight = 1};
    ChunkControl disks(coordinators, address_, options.PhysicalDepth());
    kyte::metastore::MetaStoreOptions config;
    Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(config));
    SqlMetadataStore store(config, id.high);
    Service catalog(id.high, store, coordinators, disks, options);
    const Call call{id.high, 2'000'000};
    VerifyDelayedTruncate(catalog, call);
    const auto key = group.plan.key.chunk_id;
    const std::array<DiscardedPages, 2> ranges{{{1, 1}, {3, 1}}};
    TrimDecision trim;
    // The Seal worker can win a Serializable conflict against this direct catalog caller. Reuse the
    // exact decision ID after a rejected transaction, so the test commits these ranges only once.
    const Mutation trim_request{call, {id.low, 913}};
    Ok(meta_fixture::RetryConcurrentUpdate(
        [&] { return catalog.RecordChunkTrim(trim_request, key, group.seal_revision, ranges, trim); }));
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    for (;;) {
      size_t complete = 0;
      // Observe one committed page without taking shared locks on tickets the physical worker is completing.
      Ok(store.ReadMapSnapshot(call, [&](Transaction& tx) -> kyte::meta::Status {
        for (const auto& [member, value] :
             tx.Range(MetadataGc::MemberKey(id.low, key, 1), MetadataGc::MemberKey(id.low, key, UINT64_MAX), 32)) {
          const auto& task = tx.Required<TaskRecord>({Table::Work, std::get<uint64_t>(value)});
          if (task.work.Operation() == ReplicaWork::Trim && task.Completed() && task.last_error == KYTESTORE_OK)
            ++complete;
        }
        return {};
      }));
      if (complete == group.plan.replicas.size()) break;
      assert(std::chrono::steady_clock::now() < until);
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    for (const auto& slot : group.plan.replicas) {
      ChunkSdkOptions options;
      options.host = slot.endpoint.ip;
      options.port = slot.endpoint.port;
      options.target = slot.target;
      ChunkSdk disk;
      Ok(disk.Open(options));
      // A discarded CS page can return zeros or a CRC failure. Every retained page still has its original bytes.
      for (size_t i = 0; i < bytes.size() / page; ++i) {
        std::string found;
        const auto status = disk.ReadChunk(slot.unit_chunk_id, i * page, page, found);
        if (i == 1 || i == 3) {
          assert((status.ok() && found == std::string(page, '\0')) ||
                 (status.code == KYTESTORE_CRC_FAILED && found.empty()));
        } else {
          Ok(status);
          assert(found == bytes.substr(i * page, page));
        }
      }
      ChunkInfo info;
      Ok(disk.GetChunkInfo(slot.unit_chunk_id, info));
      assert(info.health == KYTESTORE_HEALTH_HEALTHY && info.observed_size == bytes.size());
      // Replay the same Seal at the same disk and UID. Only the Blob's physical cluster may confirm it.
      const kytestore_disk_seal_t seal{
          1, slot.unit_chunk_id, info.unique_id, group.seal_revision, group.seal_time, info.observed_size};
      uint64_t confirmed = UINT64_MAX;
      const uint64_t foreign = id.high == 1 ? 2 : 1;
      assert(disk.SealBatch(foreign, {&seal, 1}, confirmed).code == KYTESTORE_CLUSTER_MISMATCH && !confirmed);
      Ok(disk.SealBatch(id.high, {&seal, 1}, confirmed));
      assert(confirmed == 1);
    }
  }

  void VerifyPublishedEof() {
    BlobId id;
    Ok(sdk_.CreateBlob({128, ReplicaType::Replica, "published-eof", {}, 3}, id));
    BlobHandle writer, reader;
    OpenWriterWithRetry(id, writer);
    Write(writer, "ab", 0);
    uint64_t end = 0;
    Ok(writer.SyncBlobMeta(end));
    assert(end == 2);

    Sdk observer;
    Ok(observer.Initialize({address_}));
    Ok(observer.OpenBlob(id, BlobOpenMode::ReadOnly, reader));
    constexpr std::string_view refreshes = "kytestore_sdk_blob_read_map_refreshes_total{reason=\"eof\"}";
    size_t got = 1;
    Read(reader, 0, "ab");
    Ok(reader.PRead(2, nullptr, 0, got));
    assert(!got && Metric(observer, refreshes) == 0);

    // First confirm an unchanged one-Group map. Sync can grow its active tail without a routing revision.
    BlobHandle tail;
    Ok(observer.OpenBlob(id, BlobOpenMode::ReadOnly, tail));
    char bytes[3]{};
    Ok(tail.PRead(2, bytes, 1, got));
    assert(!got && Metric(observer, refreshes) == 1);
    Write(writer, "cd", 2);
    Ok(writer.SyncBlobMeta(end));
    assert(end == 4);
    Read(tail, 2, "cd");
    assert(Metric(observer, refreshes) == 2);
    Ok(tail.Close());

    // A different handle crosses the same cached boundary and needs a complete map.
    Completion done;
    Ok(reader.PReadAsync(1, bytes, sizeof(bytes), got, done));
    Ok(done.promise.get_future().get());
    assert(got == 3 && std::string_view(bytes, got) == "bcd" && Metric(observer, refreshes) == 3);

    Write(writer, "ef", 4);
    Ok(writer.Close());
    Read(reader, 3, "def");
    assert(Metric(observer, refreshes) == 4);
    char outputs[10]{};
    BlobReadRange mixed[] = {
        {8, nullptr, 0}, {5, outputs, 4}, {6, outputs + 4, 1}, {7, outputs + 5, 1}, {2, outputs + 6, 2}};
    auto status = reader.MultiPRead(mixed, std::size(mixed));
    assert(status.code == KYTESTORE_OUT_OF_RANGE && mixed[0].status.code == status.code && !mixed[0].bytes_read);
    assert(!mixed[1].status.code && mixed[1].bytes_read == 1 && outputs[0] == 'f');
    assert(!mixed[2].status.code && !mixed[2].bytes_read);
    assert(mixed[3].status.code == KYTESTORE_OUT_OF_RANGE && !mixed[3].bytes_read);
    assert(!mixed[4].status.code && mixed[4].bytes_read == 2 && std::string_view(outputs + 6, 2) == "cd");
    assert(Metric(observer, refreshes) == 5);
    Ok(reader.Close());
  }
  class Gate final : public BlobCompletion {
   public:
    void Done(Status s) noexcept override {
      Ok(s);
      entered.set_value();
      release.get_future().wait();
    }
    std::promise<void> entered, release;
  };
  void VerifySdkSharingAndBatching() {
    BlobId id;
    Ok(sdk_.CreateBlob({128, ReplicaType::Replica, "queued-requests", {}, 3}, id));
    BlobHandle writer;
    OpenWriterWithRetry(id, writer);
    constexpr size_t count = 8;
    const std::string data = "01234567";
    {
      Gate gate;
      BlobAppendResult marker{}, expired{}, dependent{};
      Completion timeout, cancelled;
      Ok(writer.AppendAsync({}, marker, gate));
      gate.entered.get_future().wait();
      Ok(writer.AppendAsync("x", expired, timeout, 2));
      Ok(writer.AppendAsync("y", dependent, cancelled, 3000));
      std::this_thread::sleep_for(std::chrono::milliseconds(12));
      gate.release.set_value();
      assert(timeout.promise.get_future().get().code == KYTESTORE_DEADLINE_EXCEEDED);
      const auto status = cancelled.promise.get_future().get();
      assert(status.code == KYTESTORE_CANCELLED && status.cause_code == KYTESTORE_DEADLINE_EXCEEDED);
      assert(expired.offset == UINT64_MAX && dependent.offset == UINT64_MAX);
    }
    Gate gate;
    BlobAppendResult empty{};
    Ok(writer.AppendAsync({}, empty, gate));
    gate.entered.get_future().wait();
    std::array<BlobAppendResult, count> ranges{};
    std::array<Completion, count> writes;
    for (size_t i = 0; i < count; ++i)
      Ok(writer.AppendAsync(std::string_view(data).substr(i, 1), ranges[i], writes[i]));
    gate.release.set_value();
    for (size_t i = 0; i < count; ++i) {
      Ok(writes[i].promise.get_future().get());
      assert(ranges[i].offset == i && ranges[i].length == 1);
    }
    Ok(writer.Close());
    assert(Metric(sdk_, "kytestore_sdk_blob_batched_requests_total{operation=\"append\"}") >= count);

    Sdk reader;
    Ok(reader.Initialize(OutageOptions({address_, 3000})));
    BlobHandle a, b;
    // The MultiPRead gate below requires submission-order callbacks on a.
    // The independent second handle still exercises ready-order delivery.
    Ok(reader.OpenBlob(id, BlobOpenMode::ReadOnlyOrdered, a));
    Ok(reader.OpenBlob(id, BlobOpenMode::ReadOnly, b));
    auto concurrent = std::async(std::launch::async, [&] { Read(a, 0, data); });
    Read(b, 0, data);
    concurrent.get();
    assert(Metric(reader, "kytestore_sdk_blob_disk_connections_total") == 1);
    // Measure two synchronous readers on a warm connection. Async completions can wake the caller
    // before the worker releases its temporary stack reservation.
    constexpr std::string_view reserved_bytes = "kytestore_sdk_blob_memory_reserved_bytes";
    const auto warm_reader_bytes = Metric(reader, reserved_bytes);
    constexpr std::string_view stack_bytes = "kytestore_sdk_blob_disk_stream_stack_reserved_bytes";
    assert(Metric(reader, stack_bytes) >= (1U << 20));
    const auto idle_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(8);
    while (Metric(reader, stack_bytes) && std::chrono::steady_clock::now() < idle_deadline)
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    assert(Metric(reader, stack_bytes) == 0);
    // Idle streams released their stacks. The same handles, routing entries and managed reservations are still live.
    assert(Metric(reader, reserved_bytes) == warm_reader_bytes);
    Gate read_gate;
    size_t zero = 1;
    Ok(a.PReadAsync(0, nullptr, 0, zero, read_gate));
    read_gate.entered.get_future().wait();
    std::array<Completion, count> reads;
    std::array<char, count> output{};
    std::array<size_t, count> got{};
    for (size_t i = 0; i < count; ++i) Ok(a.PReadAsync(i, &output[i], 1, got[i], reads[i]));
    Completion bad;
    size_t missed = 7;
    char outside{};
    Ok(a.PReadAsync(42, &outside, 1, missed, bad));
    read_gate.release.set_value();
    for (size_t i = 0; i < count; ++i) {
      Ok(reads[i].promise.get_future().get());
      assert(got[i] == 1 && output[i] == data[i]);
    }
    assert(bad.promise.get_future().get().code == KYTESTORE_OUT_OF_RANGE && !missed);
    assert(Metric(reader, "kytestore_sdk_blob_batched_requests_total{operation=\"pread\"}") == count);
    assert(Metric(reader, "kytestore_sdk_blob_disk_connections_total") == 1);
    {
      Gate queued;
      Ok(a.PReadAsync(0, nullptr, 0, zero, queued));
      queued.entered.get_future().wait();
      constexpr std::array<size_t, 4> offsets{6, 1, 6, 0};
      std::array<Completion, offsets.size()> sparse;
      for (size_t i = 0; i < offsets.size(); ++i) Ok(a.PReadAsync(offsets[i], &output[i], 1, got[i], sparse[i]));
      queued.release.set_value();
      for (size_t i = 0; i < offsets.size(); ++i) {
        Ok(sparse[i].promise.get_future().get());
        assert(got[i] == 1 && output[i] == data[offsets[i]]);
      }
      assert(Metric(reader, "kytestore_sdk_blob_batched_requests_total{operation=\"pread\"}") ==
             count + offsets.size());
    }
    {
      // Separate requests may overlap in application memory. The first callback must still see its own bytes.
      Gate queued, first;
      Completion second;
      char shared[3]{};
      size_t first_read = 0, second_read = 0;
      Ok(a.PReadAsync(0, nullptr, 0, zero, queued));
      queued.entered.get_future().wait();
      Ok(a.PReadAsync(0, shared, 3, first_read, first));
      Ok(a.PReadAsync(3, shared + 1, 2, second_read, second));
      queued.release.set_value();
      first.entered.get_future().wait();
      assert(first_read == 3 && std::string_view(shared, 3) == "012");
      first.release.set_value();
      Ok(second.promise.get_future().get());
      assert(second_read == 2 && std::string_view(shared, 3) == "034");
    }
    {
      Gate gate;
      Completion timeout, scatter;
      Ok(a.PReadAsync(0, nullptr, 0, zero, gate));
      gate.entered.get_future().wait();
      BlobReadRange request[] = {{0, &output[0], 1}, {4, &output[1], 1}};
      Ok(a.MultiPReadAsync(request, 2, scatter, 2));
      Ok(a.PReadAsync(0, &outside, 1, missed, timeout, 2));
      std::this_thread::sleep_for(std::chrono::milliseconds(12));
      gate.release.set_value();
      assert(scatter.promise.get_future().get().code == KYTESTORE_DEADLINE_EXCEEDED);
      assert(timeout.promise.get_future().get().code == KYTESTORE_DEADLINE_EXCEEDED && !missed);
      for (auto& r : request) assert(r.status.code == KYTESTORE_DEADLINE_EXCEEDED && !r.bytes_read);
    }
    Gate head, multi;
    Completion following, empty_batch;
    Ok(a.PReadAsync(0, nullptr, 0, zero, head));
    head.entered.get_future().wait();
    BlobReadRange batch[] = {{4, &output[0], 1}, {0, &output[1], 1}};
    Ok(a.MultiPReadAsync(batch, std::size(batch), multi));
    Ok(a.PReadAsync(2, &output[2], 1, got[2], following));
    Ok(a.MultiPReadAsync(nullptr, 0, empty_batch));
    auto after = following.promise.get_future();
    head.release.set_value();
    multi.entered.get_future().wait();
    assert(output[0] == '4' && output[1] == '0' && batch[0].bytes_read == 1 && batch[1].bytes_read == 1);
    assert(after.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    multi.release.set_value();
    Ok(after.get());
    Ok(empty_batch.promise.get_future().get());
    assert(output[2] == '2' && got[2] == 1);
    Ok(a.Close());
    Ok(b.Close());

    Sdk limited;
    SdkOptions options{address_};
    options.max_memory_bytes = warm_reader_bytes + (64U << 10);
    Ok(limited.Initialize(options));
    BlobHandle anchor;
    Ok(limited.OpenBlob(id, BlobOpenMode::ReadOnly, anchor));
    Read(anchor, 0, data);
    std::vector<BlobHandle> opened;
    auto reserved = Metric(limited, reserved_bytes);
    for (;;) {
      BlobHandle next;
      auto s = limited.OpenBlob(id, BlobOpenMode::ReadOnly, next);
      if (!s.ok()) {
        assert(s.code == KYTESTORE_OUT_OF_MEMORY);
        break;
      }
      opened.push_back(std::move(next));
      const auto current = Metric(limited, reserved_bytes);
      assert(current > reserved && current <= options.max_memory_bytes);
      reserved = current;
    }
    assert(opened.size() >= 2);
    assert(Metric(limited, reserved_bytes) == reserved);
    Read(anchor, 0, data);
    reserved = Metric(limited, reserved_bytes);
    assert(reserved <= options.max_memory_bytes && Metric(limited, "kytestore_sdk_blob_memory_rejections_total") > 0);
    Ok(opened.back().Close());
    assert(Metric(limited, reserved_bytes) < reserved);
    BlobHandle replacement;
    Ok(limited.OpenBlob(id, BlobOpenMode::ReadOnly, replacement));
    Ok(replacement.Close());
    for (auto& h : opened) Ok(h.Close());
    Ok(anchor.Close());

    Sdk limited_writer;
    SdkOptions write_options{address_};
    write_options.max_memory_bytes = SystemUtil::NativeThreadStackBytes() + (128U << 10);
    Ok(limited_writer.Initialize(write_options));
    BlobId denied_id;
    Ok(sdk_.CreateBlob({128, ReplicaType::Replica, "writer-memory-cap", {}, 1}, denied_id));
    BlobHandle denied;
    assert(limited_writer.OpenBlob(denied_id, BlobOpenMode::Append, denied).code == KYTESTORE_OUT_OF_MEMORY);

    BlobHandle uncertain;
    OpenWriterWithRetry(id, uncertain);
    const auto plan = Groups(id).back().plan;
    Pause("STOP_UNIT " + plan.replicas.back().target.disk_id);
    Gate stopped;
    Ok(uncertain.AppendAsync({}, empty, stopped));
    stopped.entered.get_future().wait();
    Completion x, y;
    BlobAppendResult first{}, second{};
    Ok(uncertain.AppendAsync("x", first, x));
    Ok(uncertain.AppendAsync("y", second, y));
    stopped.release.set_value();
    assert(x.promise.get_future().get().code == KYTESTORE_OUTCOME_UNKNOWN);
    assert(y.promise.get_future().get().code == KYTESTORE_OUTCOME_UNKNOWN);
    assert(first.offset == UINT64_MAX && second.offset == UINT64_MAX && !first.length && !second.length);
    Pause("RESUME_UNIT");
  }
  static void WaitForPhysicalSeals(SqlMetadataStore& db, const Call& call, const StoreKey& group,
                                   std::chrono::steady_clock::time_point limit) {
    for (;;) {
      bool sealed = false;
      Ok(db.ReadMapSnapshot(call, [&](Transaction& tx) -> Status {
        const auto& row = tx.Required<GroupRecord>(group);
        sealed = !row.durable.empty() &&
                 std::all_of(row.durable.begin(), row.durable.end(), [](bool value) { return value; });
        return {};
      }));
      if (sealed) break;
      assert(std::chrono::steady_clock::now() < limit);
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
  }
  void VerifyUawSpare() {
    constexpr size_t packet = 4096;
    auto original = Payload(packet + 128);
    auto other = original;
    other[packet + 1] ^= 1;
    auto create = [&](std::string_view name, std::string_view data) {
      BlobId id;
      Ok(sdk_.CreateBlob({2 * packet, ReplicaType::EcUaw, name, {2, 2, 2 * packet}}, id));
      BlobHandle writer;
      OpenWriterWithRetry(id, writer);
      Write(writer, data, 0);
      Ok(writer.Close());
      return id;
    };
    const auto id = create("uaw-spare", original);
    const auto donor_group = Groups(create("uaw-other", other)).front();
    const auto donor = donor_group.plan.replicas.at(1);
    const auto group = Groups(id).front();
    const StoreKey key{Table::Group, group.plan.key.chunk_id};
    kyte::metastore::MetaStoreOptions config;
    Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(config));
    SqlMetadataStore db(config, id.high);
    // Close publishes the logical view first. Wait for the worker to finish changing both groups before
    // injecting a different, locally valid source. A concurrent Seal receipt can abort the fixture transaction.
    const Call call{id.high, 1000000};
    const auto seal_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(25);
    WaitForPhysicalSeals(db, call, key, seal_deadline);
    WaitForPhysicalSeals(db, call, {Table::Group, donor_group.plan.key.chunk_id}, seal_deadline);
    auto publish = [&](uint64_t eligible, const ReplicaSlot& source) {
      Ok(db.Run(call, true, [&](Transaction& tx) -> Status {
        auto record = tx.Required<GroupRecord>(key);
        // Isolate the final digest check: the substituted data unit passes its
        // local UID and CRC checks. The sealed logical digest is authoritative.
        record.chunk.plan.replicas[1] = source;
        record.chunk.eligible_slots = eligible;
        // Publish the injected route exactly as an MS would. A second OpenRead must see the
        // changed source set even if the prior sealed map is still cached.
        auto owner = tx.Required<BlobRecord>({Table::Blob, id.low});
        ++owner.state.map_version;
        record.source_revision = record.NextDecision();
        tx.Put({Table::Blob, id.low}, std::move(owner));
        tx.Put(key, std::move(record));
        return {};
      }));
    };
    constexpr uint64_t data_one = 1ULL << 1, redo_zero = 1ULL << 4, redo_one = 1ULL << 5;
    publish(data_one | redo_zero | redo_one, donor);
    Sdk reader;
    Ok(reader.Initialize(OutageOptions({address_, 8000, 3000})));
    BlobHandle handle;
    Ok(reader.OpenBlob(id, BlobOpenMode::ReadOnly, handle));
    const unsigned spare = group.plan.replicas.at(5).target == donor.target ? 4 : 5;
    Pause("STOP_UNIT " + group.plan.replicas.at(spare).target.disk_id);
    auto reading = std::async(std::launch::async, [&] {
      char a[57], b[31];
      BlobReadRange reads[] = {{0, a, sizeof(a)}, {97, b, sizeof(b)}};
      Ok(handle.MultiPRead(reads, std::size(reads)));
      for (const auto& r : reads)
        assert(!r.status.code && r.bytes_read == r.length &&
               std::string_view(static_cast<char*>(r.buffer), r.length) ==
                   std::string_view(original).substr(r.offset, r.length));
    });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!Metric(reader, "kytestore_sdk_blob_uaw_digest_mismatches_total")) {
      assert(std::chrono::steady_clock::now() < deadline);
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    Pause("RESUME_UNIT");
    reading.get();
    Ok(handle.Close());

    publish(data_one | redo_zero, donor);
    BlobHandle exhausted;
    Ok(reader.OpenBlob(id, BlobOpenMode::ReadOnly, exhausted));
    char byte = 0;
    size_t got = 1;
    assert(exhausted.PRead(0, &byte, 1, got).code == KYTESTORE_CRC_FAILED && !got);
    Ok(exhausted.Close());
    publish(group.eligible_slots, group.plan.replicas[1]);
  }

  void VerifyPlannedRead(BlobId stalled, std::string_view expected) {
    // Four columns span sixteen stripes. Even with one network slot, each column is a single
    // UID-bound read and a lost column can collect enough decoding inputs across successive completions.
    Sdk narrow;
    SdkOptions narrow_options{address_, 3000, 125};
    narrow_options.read_timeout_ms = 3000;
    narrow_options.max_inflight_rpcs = 1;
    narrow_options.connections_per_disk = 0;
    Ok(narrow.Initialize(narrow_options));
    BlobHandle planned;
    Ok(narrow.OpenBlob(stalled, BlobOpenMode::ReadOnly, planned));
    const std::string direct = "kytestore_sdk_blob_read_extents_total{route=\"direct\"}";
    const auto before = Metric(narrow, direct);
    Read(planned, 17, expected);
    assert(Metric(narrow, direct) - before == 4);
    // More logical fragments than fit in one planning window, with a full public descriptor array.
    std::array<BlobReadRange, KYTESTORE_BLOB_MAX_READ_RANGES> many;
    constexpr size_t length = 3 * 4096 + 1;
    std::string storage(many.size() * length, '?');
    for (size_t i = 0; i < many.size(); ++i)
      many[i] = {17 + i * 7919 % (expected.size() - length), storage.data() + i * length, length, 0, {}};
    Ok(planned.MultiPRead(many.data(), many.size()));
    for (const auto& r : many)
      assert(!r.status.code && r.bytes_read == length &&
             std::string_view(static_cast<char*>(r.buffer), length) == expected.substr(r.offset - 17, length));
    Pause("STOP_UNIT " + Groups(stalled).front().plan.replicas.front().target.disk_id);
    std::string scattered(expected.size() + 2, '?');
    Completion callback;
    size_t got = 0;
    Ok(planned.PReadAsync(17, scattered.data() + 1, expected.size(), got, callback));
    Ok(callback.promise.get_future().get());
    assert(got == expected.size() && std::string_view(scattered).substr(1, got) == expected);
    assert(scattered.front() == '?' && scattered.back() == '?');
    assert(Metric(narrow, "kytestore_sdk_blob_inflight_rpcs_peak") == 1);
    char a[23], b[47], c[19];
    BlobReadRange ranges[] = {{16384 + 31, a, sizeof(a)}, {4096 + 31, b, sizeof(b)}, {31, c, sizeof(c)}};
    Ok(planned.MultiPRead(ranges, std::size(ranges)));
    for (const auto& r : ranges) {
      assert(!r.status.code && r.bytes_read == r.length);
      assert(std::string_view(static_cast<char*>(r.buffer), r.length) == expected.substr(r.offset - 17, r.length));
    }
    assert(Metric(narrow, "kytestore_sdk_blob_inflight_rpcs_peak") == 1);
    Pause("RESUME_UNIT");
    Ok(planned.Close());
  }
  void VerifySharedCooldown(BlobId id, std::string_view expected) {
    Sdk sdk;
    Ok(sdk.Initialize(OutageOptions({address_, 3000, 125, 5000})));
    BlobHandle first, second;
    Ok(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, first));
    Ok(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, second));
    Read(first, 0, expected);
    const auto slot = Groups(id).front().plan.replicas.front();
    Pause("STOP_UNIT " + slot.target.disk_id);
    Read(first, 0, expected);
    Read(second, 0, expected);
    Pause("RESUME_UNIT");
    std::string metrics;
    Ok(sdk.GetMetricsText(metrics));
    assert(metrics.find("route=\"ec_full\"} 2\n") != std::string::npos);
    const std::string key = "event=\"cooldown_skip\"} ";
    const auto at = metrics.find(key);
    assert(at != std::string::npos && std::stoull(metrics.substr(at + key.size())) > 0);
    assert(metrics.find("reason=\"stale_source\"} 0\n") != std::string::npos);
    Ok(first.Close());
    Ok(second.Close());
  }

  void VerifyBoundPrimary() {
    BlobId id;
    Ok(sdk_.CreateBlob({1U << 20, ReplicaType::Replica, "reused-primary", {}, 1}, id));
    BlobHandle writer, reader;
    OpenWriterWithRetry(id, writer);
    Write(writer, "original", 0);
    Ok(writer.Close());
    Ok(sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, reader));
    Read(reader, 0, "original");
    const auto slot = Groups(id).front().plan.replicas.front();
    ChunkSdk disk;
    ChunkSdkOptions opts;
    opts.target = slot.target;
    opts.host = slot.endpoint.ip;
    opts.port = slot.endpoint.port;
    Ok(disk.Open(opts));
    Ok(disk.DeleteChunk(slot.unit_chunk_id, slot.unique_id));
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    for (;;) {
      auto s = disk.CreateChunk(slot.unit_chunk_id, {131072, false});
      if (s.ok()) break;
      assert((s.code == KYTESTORE_ALREADY_EXISTS || s.code == KYTESTORE_BUSY) &&
             std::chrono::steady_clock::now() < until);
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ChunkInfo info{};
    Ok(disk.GetChunkInfo(slot.unit_chunk_id, info));
    assert(info.unique_id != slot.unique_id);
    Ok(disk.AppendChunk(slot.unit_chunk_id, info.unique_id, 0, "intruder"));
    std::string raw;
    Ok(disk.ReadChunk(slot.unit_chunk_id, 0, 8, raw));
    assert(raw == "intruder");
    char buffer[8];
    size_t got = sizeof(buffer);
    const auto result = reader.PRead(0, buffer, sizeof(buffer), got);
    assert(!result.ok() && !got && (result.code == KYTESTORE_CONFLICT || result.cause_code == KYTESTORE_CONFLICT));
    Ok(reader.Close());
  }

  void VerifyPartialFailure(const BlobCreateOptions& options, size_t prefix, size_t stopped_slot, size_t length,
                            std::string_view payload) {
    BlobId fault;
    Ok(sdk_.CreateBlob(options, fault));
    BlobHandle f;
    OpenWriterWithRetry(fault, f);
    Write(f, payload.substr(0, prefix), 0);
    auto groups = Groups(fault);
    assert(groups.size() == 1);
    Pause("STOP_UNIT " + groups.front().plan.replicas[stopped_slot].target.disk_id);
    BlobAppendResult result{};
    auto failure = f.Append(payload.substr(prefix, length), result);
    assert(failure.code == KYTESTORE_OUTCOME_UNKNOWN && failure.cause_code && result.offset == UINT64_MAX &&
           !result.length);
    assert(f.Append("late", result).code == KYTESTORE_OUTCOME_UNKNOWN);
    Read(f, 0, payload.substr(0, prefix));
    Pause("RESUME_UNIT");
    assert(f.Close().code == KYTESTORE_OUTCOME_UNKNOWN);
    // An in-flight unit can still have reached storage. Both outcomes must retain the previous ACK.
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (true) {
      const auto recovered = Groups(fault);
      if (!recovered.empty() && recovered.front().seal_revision) {
        const auto end = recovered.front().mapped_length;
        assert(end == prefix || end == prefix + length);
        // The catalog fence decision can precede the returning disk's availability. Require a byte-exact read
        // within the original recovery deadline and never accept a partial result from a failed attempt.
        FreshRead(fault, payload.substr(0, end), until);
        break;
      }
      assert(std::chrono::steady_clock::now() < until);
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }

  using Group = kyte::meta::SealedChunk;
  std::vector<Group> Groups(BlobId id) {
    kyte::metastore::MetaStoreOptions config;
    Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(config));
    SqlMetadataStore store(config, id.high);
    std::vector<Group> groups;
    Ok(store.ReadMapSnapshot({id.high, 5000000}, [&](Transaction& tx) -> Status {
      auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
      for (auto& row : tx.Range({Table::Mapping, id.low}, {Table::Mapping, id.low, UINT64_MAX}, 64))
        groups.push_back(tx.Required<GroupRecord>({Table::Group, std::get<uint64_t>(row.second)}).chunk);
      if (b.active) groups.push_back(tx.Required<GroupRecord>({Table::Group, b.active}).chunk);
      return {};
    }));
    return groups;
  }
  // Independent scalar polynomial multiplication, without the writer's Cauchy tables.
  static uint8_t Product(unsigned a, unsigned b) {
    unsigned product = 0;
    for (unsigned i = 0; i < 8; ++i)
      if (b & (1U << i)) product ^= a << i;
    for (int i = 14; i >= 8; --i)
      if (product & (1U << i)) product ^= 0x11dU << (i - 8);
    return product;
  }
  void VerifyStaleEndpoint(BlobId id) {
    const auto groups = Groups(id);
    const auto& slots = groups.front().plan.replicas;
    assert(slots[0].endpoint != slots[1].endpoint);
    const auto& unit = slots.front();
    kytestore_resolver_config_t resolver{address_.c_str(), id.high};
    ChunkSdkOptions opts;
    opts.host = slots[1].endpoint.ip;
    opts.port = slots[1].endpoint.port;
    opts.target = unit.target;
    opts.resolve_target = kytestore_client_resolve_disk;
    opts.resolve_context = &resolver;
    ChunkSdk cs;
    Ok(cs.Open(opts));
    ChunkInfo info{};
    // Even an already connected disk must honor an expired outer Blob budget.
    auto prior = kytestore_client_exchange_deadline(1);
    assert(cs.GetChunkInfo(unit.unit_chunk_id, info).code == KYTESTORE_DEADLINE_EXCEEDED);
    kytestore_client_exchange_deadline(prior);
    Ok(cs.GetChunkInfo(unit.unit_chunk_id, info));
    assert(info.unique_id == unit.unique_id && info.id == unit.unit_chunk_id);
  }
  // Exercise the actual CS-to-MS authority, donor reads, journal publication and MS UID adoption.
  void VerifyConcurrentRepair() {
    BlobId id;
    Ok(sdk_.CreateBlob({1U << 20, ReplicaType::Replica, "repair-with-live-writer", {}, 2}, id));
    BlobHandle first, writer, reader;
    OpenWriterWithRetry(id, first);
    Write(first, "previous", 0);
    Ok(first.Close());
    Ok(sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, reader));
    OpenWriterWithRetry(id, writer);
    VerifyReplacement(id, "previous", 1);
    Write(writer, "new", 8);
    const auto limit = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    BlobStat stat;
    do {
      Ok(sdk_.StatBlob(id, stat));
      assert(std::chrono::steady_clock::now() < limit);
      if (stat.used_size_bytes != 11) std::this_thread::sleep_for(std::chrono::milliseconds(30));
    } while (stat.used_size_bytes != 11);
    FreshRead(id, "previousnew");
    Ok(writer.Close());
    Pause("STOP_UNIT " + Groups(id).front().plan.replicas.front().target.disk_id);
    Read(reader, 0, "previous");
    Pause("RESUME_UNIT");
    Ok(reader.Close());
  }
  void VerifyRelocation(ReplicaType type, std::string_view name, size_t size) {
    BlobId id;
    const auto payload = Payload(size);
    BlobCreateOptions options{16384, type, name};
    if (type == ReplicaType::Replica)
      options.replica_count = 3;
    else
      options.ec = {2, 1, 8192};
    Ok(sdk_.CreateBlob(options, id));
    assert(id.low >= kScaleChunkCount);
    BlobHandle writer;
    OpenWriterWithRetry(id, writer);
    Write(writer, payload, 0);
    const auto original = Groups(id).front().plan;
    const auto& old = original.replicas.front();
    Sdk readers;
    Ok(readers.Initialize(OutageOptions({address_, 8000, 150})));
    BlobHandle cached, concurrent;
    BlobStat published;
    const auto publish_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do {
      Ok(sdk_.StatBlob(id, published));
      if (published.used_size_bytes == size) break;
      assert(std::chrono::steady_clock::now() < publish_deadline);
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    } while (true);
    Ok(readers.OpenBlob(id, BlobOpenMode::ReadOnly, cached));
    const bool join = type == ReplicaType::Replica;
    if (join) Ok(readers.OpenBlob(id, BlobOpenMode::ReadOnly, concurrent));
    const size_t at = type == ReplicaType::EcUaw ? 8192 : 0;
    const auto sample = std::string_view(payload).substr(at, 128);
    Read(cached, at, sample);
    Pause("STOP_UNIT " + old.target.disk_id);
    Ok(writer.Close());  // MS issues Seal while one bound disk is unreachable.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(50);
    ReplicaSlot replacement;
    while (!(replacement = Groups(id).front().plan.replicas.front()).unique_id || replacement.target == old.target) {
      assert(std::chrono::steady_clock::now() < deadline);
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    for (const auto& peer : original.replicas) assert(peer.target.node_id != replacement.target.node_id);
    assert(replacement.unique_id != old.unique_id && replacement.unit_chunk_id != old.unit_chunk_id);
    auto connect = [&](const ReplicaSlot& slot, ChunkSdk& disk) {
      ChunkSdkOptions config;
      config.host = slot.endpoint.ip;
      config.port = slot.endpoint.port;
      config.target = slot.target;
      Ok(disk.Open(config));
    };
    ChunkSdk spare;
    connect(replacement, spare);
    std::string copy;
    const auto unit_bytes = type == ReplicaType::Replica ? payload : payload.substr(0, 4096) + payload.substr(8192);
    Ok(spare.ReadChunk(replacement.unit_chunk_id, 0, unit_bytes.size(), copy));
    assert(copy == unit_bytes);
    FreshRead(id, payload);
    // Only the newly installed unit can answer this range. The warm handles
    // have its predecessor and receive only transport failures from their maps.
    std::string stop = "STOP_UNITS";
    for (const auto& unit : original.replicas) stop += " " + unit.target.disk_id;
    Pause(stop);
    const std::string exhausted = "kytestore_sdk_blob_read_map_refreshes_total{reason=\"sources_exhausted\"}";
    assert(!Metric(readers, exhausted));
    if (join) {
      Pause("PAUSE_CONTROL");
      auto first = std::async(std::launch::async, [&] { Read(cached, at, sample); });
      auto second = std::async(std::launch::async, [&] { Read(concurrent, at, sample); });
      const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (!Metric(readers, "kytestore_sdk_blob_read_map_refresh_joins_total")) {
        assert(std::chrono::steady_clock::now() < until);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
      }
      Pause("RESUME_CONTROL");
      first.get();
      second.get();
      Ok(concurrent.Close());
    } else {
      Read(cached, at, sample);
    }
    Read(cached, at, sample);
    assert(Metric(readers, exhausted) == 1);
    Ok(cached.Close());
    Pause("RESUME_UNIT");
    ChunkSdk retired;
    connect(old, retired);
    ChunkInfo info{};
    const auto cleanup_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(40);
    for (;;) {
      const auto status = retired.GetChunkInfo(old.unit_chunk_id, info);
      if (status.code == KYTESTORE_NOT_FOUND || status.code == KYTESTORE_CHUNK_DELETED ||
          (status.ok() && info.phase == KYTESTORE_PHASE_LOGICAL_DELETED))
        break;
      assert(std::chrono::steady_clock::now() < cleanup_deadline);
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    assert(Groups(id).front().plan.replicas.front().target == replacement.target);
    FreshRead(id, payload);
  }
  void VerifyReplacement(BlobId id, std::string_view expected, size_t index = 0) {
    auto group = Groups(id).front();
    const auto& slot = group.plan.replicas.at(index);
    auto limit = std::chrono::steady_clock::now() + std::chrono::seconds(25);
    kyte::metastore::MetaStoreOptions options;
    Ok(kyte::metastore::MetaStoreOptions::FromEnvironment(options));
    SqlMetadataStore db(options, id.high);
    WaitForPhysicalSeals(db, {id.high, 1000000}, {Table::Group, group.plan.key.chunk_id}, limit);
    uint64_t installed = 0;
    std::thread worker([&] {
      assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
      {
        kyte::v2::local::InternalChunkClient disk;
        Ok(disk.Connect(slot.endpoint.ip, slot.endpoint.port, 5000000, slot.target));
        kytestore::client::ChunkInfo info;
        Ok(disk.GetInfo(slot.unit_chunk_id, info));
        assert(info.unique_id == slot.unique_id);
        Ok(disk.Quarantine(slot.unit_chunk_id, group.seal_revision, info.chunk_journal_sn));
        kytestore::client::ChunkRepairResult receipt;
        auto repair = disk.Repair({slot.unit_chunk_id, kytestore::client::RepairKind::WholeChunk}, receipt);
        if (!repair.ok() && repair.code != kytestore::client::Code::kBusy &&
            repair.code != kytestore::client::Code::kConflict)
          Ok(repair);
        do {
          Ok(disk.GetInfo(slot.unit_chunk_id, info));
          if (info.disposition == ChunkStatus::Sealed && info.unique_id != slot.unique_id) break;
          assert(std::chrono::steady_clock::now() < limit);
          photon::thread_usleep(20000);
        } while (true);
        assert(info.recovery_flags & KYTESTORE_REPAIR_INSTALLED);
        installed = info.unique_id;
      }
      photon::fini();
    });
    worker.join();
    while (Groups(id).front().plan.replicas.at(index).unique_id != installed) {
      assert(std::chrono::steady_clock::now() < limit);
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    FreshRead(id, expected);
  }
  void VerifyParity(BlobId id, std::string_view content) {
    auto groups = Groups(id);
    auto& p = groups.front().plan;
    const auto k = p.ec.data_units, m = p.ec.parity_units;
    assert(p.replicas.size() == size_t(k + (p.replica_type == ReplicaType::EcUaw ? 2 : 1) * m));
    std::vector<ChunkServerEndpoint> seeds;
    Ok(kyte::coordinator::MembershipPolicy::ParseEndpoints(address_, seeds));
    kyte::coordinator::CoordinatorClient coordinators(seeds);
    for (size_t row = 0; row < m; ++row) {
      auto& slot = p.replicas[k + row];
      ChunkServerEndpoint ep;
      Ok(coordinators.Resolve(slot.target.node_id, slot.target.disk_id, ep));
      ChunkSdk cs;
      ChunkSdkOptions options;
      options.host = ep.ip;
      options.port = ep.port;
      options.target = slot.target;
      Ok(cs.Open(options));
      std::string parity, expected(content.size() / k, '\0');
      Ok(cs.ReadChunk(slot.unit_chunk_id, 0, expected.size(), parity));
      for (size_t column = 0; column < k; ++column) {
        unsigned inverse = 1;
        while (Product(inverse, (k + row) ^ column) != 1) ++inverse;
        uint8_t table[256];
        for (unsigned i = 0; i < 256; ++i) table[i] = Product(inverse, i);
        for (size_t j = 0; j < expected.size(); ++j) {
          size_t index = (j / p.packet_bytes) * p.ec.stripe_size_bytes + column * p.packet_bytes + j % p.packet_bytes;
          expected[j] ^= table[uint8_t(content[index])];
        }
      }
      assert(parity == expected);
    }
  }
  void VerifyRedo(BlobId id, std::string_view input) {
    auto groups = Groups(id);
    assert(groups.size() == 2);
    std::vector<ChunkServerEndpoint> seeds;
    Ok(kyte::coordinator::MembershipPolicy::ParseEndpoints(address_, seeds));
    kyte::coordinator::CoordinatorClient coordinators(seeds);
    using Redo = kyte::protocol::UawRedo;
    for (auto& g : groups)
      for (auto& slot : g.plan.replicas) {
        if (slot.role != UnitRole::Redo) continue;
        ChunkServerEndpoint ep;
        Ok(coordinators.Resolve(slot.target.node_id, slot.target.disk_id, ep));
        ChunkSdk cs;
        ChunkSdkOptions options;
        options.host = ep.ip;
        options.port = ep.port;
        options.target = slot.target;
        Ok(cs.Open(options));
        auto& proof = *g.uaw;
        const uint64_t end = proof.units[slot.slot].valid_end;
        std::string raw;
        Ok(cs.ReadChunk(slot.unit_chunk_id, 0, end, raw));
        const size_t first = g.plan.blob_start ? 8193 : 4096;
        const size_t second = g.plan.blob_start ? 3 : g.plan.packet_bytes;
        assert(end == first + second + 2 * Redo::kBytes && raw.size() == end);
        auto records = std::string_view(raw);
        Redo a, b;
        assert(Redo::Decode(records.substr(0, first + Redo::kBytes), a));
        assert(Redo::Decode(records.substr(first + Redo::kBytes), b));
        assert(a.kind == Redo::Kind::Delta && a.ordinal == slot.ordinal && !a.previous_end &&
               a.group == g.plan.key.chunk_id && raw.compare(0, first, input.substr(g.plan.blob_start, first)) == 0);
        assert(b.previous_end == first + Redo::kBytes && b.version > a.version);
        if (g.plan.blob_start) {
          assert(b.kind == Redo::Kind::Delta && !proof.redo_window_start && b.digest == proof.tail_digest);
          assert(raw.compare(b.previous_end, 3, input.substr(g.plan.blob_start + first, 3)) == 0);
        } else {
          assert(b.kind == Redo::Kind::Snapshot && b.window_start == b.previous_end && proof.redo_window_start == end);
          std::string expected(second, 0);
          for (unsigned column = 0; column < 7; ++column) {
            unsigned factor = 1;
            while (Product(factor, (8 + slot.ordinal) ^ column) != 1) ++factor;
            uint8_t table[256];
            for (unsigned n = 0; n < 256; ++n) table[n] = Product(factor, n);
            for (size_t j = 0; j < second; ++j) expected[j] ^= table[uint8_t(input[column * second + j])];
          }
          assert(raw.compare(b.previous_end, second, expected) == 0);
        }
        Redo last;
        const auto decode = [&] {
          return Redo::DecodeWindow(records, end, g.plan.key, g.plan.writer_epoch, g.plan.ec, slot.ordinal, last);
        };
        assert(decode() && last.version == b.version);
        assert(!Redo::DecodeWindow(records, end, g.plan.key, g.plan.writer_epoch + 1, g.plan.ec, slot.ordinal, last));
        raw.front() ^= 1;
        assert(!Redo::Decode(records.substr(0, first + Redo::kBytes), a));
        assert(decode() == (b.kind == Redo::Kind::Snapshot));
      }
  }
  // A successor MS and a returning disk can become available at different times. Open, bytes and EOF share a deadline.
  void FreshRead(BlobId id, std::string_view expected,
                 std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::now() +
                                                                  std::chrono::seconds(15),
                 unsigned line = __builtin_LINE()) {
    Sdk sdk;
    Ok(sdk.Initialize({address_}));
    BlobHandle h;
    Ok(AwaitControlReady([&] { return sdk.OpenBlob(id, BlobOpenMode::ReadOnly, h); },
                         [&](const Status&) {
                           const auto now = std::chrono::steady_clock::now();
                           if (now >= deadline) return false;
                           std::this_thread::sleep_until(std::min(deadline, now + std::chrono::milliseconds(100)));
                           return std::chrono::steady_clock::now() < deadline;
                         }),
       line);
    Read(h, 0, expected, line, deadline);
    char out[16];
    if (!expected.empty()) ReadInto(h, expected.size() - 1, out, expected.substr(expected.size() - 1), line, deadline);
    ReadInto(h, expected.size(), out, {}, line, deadline);
    Ok(h.Close());
  }
  Sdk sdk_;
  std::string address_;
};
int Entry(int argc, char** argv) {
  assert(argc == 2 || argc == 3);
  log_output = log_output_stderr;  // The fixture uses stdout exclusively for process control.
  Cluster cluster(argv[1]);
  if (argc == 3 && std::string_view(argv[2]) == "creating-writer")
    cluster.CreatingWriter();
  else if (argc == 3 && std::string_view(argv[2]) == "disk-policy")
    cluster.VerifyDiskPolicy();
  else if (argc == 3 && std::string_view(argv[2]) == "private-groups")
    cluster.PrivateGroups();
  else if (argc == 3 && std::string_view(argv[2]) == "private-writer")
    cluster.LostPrivate(false, false);
  else if (argc == 3 && std::string_view(argv[2]) == "private-takeover")
    cluster.LostPrivate(true, false);
  else if (argc == 3 && std::string_view(argv[2]) == "private-writer-empty")
    cluster.LostPrivate(false, true);
  else if (argc == 3 && std::string_view(argv[2]) == "private-takeover-empty")
    cluster.LostPrivate(true, true);
  else if (argc == 3) {
    assert(std::string_view(argv[2]) == "lost-writer");
    cluster.LostWriter();
  } else
    cluster.Run();
  return 0;
}
}  // namespace kytestore::tests::blob_cluster_driver
