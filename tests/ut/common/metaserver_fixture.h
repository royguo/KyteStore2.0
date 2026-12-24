#pragma once

#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <set>
#include <thread>

#include "common/fault_injection.h"
#include "metaserver/service.h"

namespace kytestore::tests::meta_fixture {
using namespace kyte::meta;
void RequireCatalogSuccess(const Status& status);

// A cold ID-range refill can win a row after a SERIALIZABLE transaction took its snapshot.
// Retry only a definitively aborted serialization conflict. Callers capture a single operation ID across attempts.
template <class Fn>
Status RetryConcurrentUpdate(const Fn& fn) {
  for (unsigned attempt = 0;; ++attempt) {
    auto s = fn();
    if (attempt == 3 || s.code != KYTESTORE_BUSY || s.cause_code != KYTESTORE_CONFLICT) return s;
  }
}

class Faults {
 public:
  void Once(std::string site, kytestore_status_t code);
  Status Check(const char* site);

 private:
  std::mutex mutex_;
  std::map<std::string, kytestore_status_t> once_;
};
class MemoryStore final : public MetadataStore {
 public:
  explicit MemoryStore(Faults& faults) : faults_(faults) {}
  Status ReserveIds(const Call&, IdKind, uint64_t, IdRange&) override;
  Status Run(const Call&, bool, const std::function<Status(Transaction&)>&) override;
  Status Background(const Call&, bool, const std::function<Status(Transaction&)>&) override;
  std::atomic<uint64_t> now{100};
  std::atomic<uint64_t> receipt_fetches{0};      // Reads of the stored operation value, excluding conditional inserts.
  std::atomic<unsigned> namespace_key_pages{0};  // Registry pages requested, including failed reads.
  std::function<void(uint64_t)> before_namespace_page;  // Optional fault hook taking the inclusive starting ID.
  std::atomic<uint64_t> mapping_scans{0};  // Ordered Mapping range requests, including predecessor lookups.
  std::function<void(BlobId, uint64_t, bool)> on_writer_hint;  // Observes Blob, Session and write mode after snapshot.
  std::atomic<uint64_t> group_read_batches{0};                 // Calls to the ordered Group batch reader.
  std::atomic<uint64_t> group_save_batches{0};                 // Calls to the existing Group batch writer.

 private:
  std::map<std::pair<uint64_t, IdKind>, uint64_t> id_high_;
  class Batch;
  Status Execute(const Call&, bool write, bool gc, const std::function<Status(Transaction&)>&);
  Faults& faults_;
  std::mutex mutex_;
  std::map<StoreKey, StoreRow> rows_;
};
class CoordinatorClient final : public kyte::coordinator::CoordinatorService {
 public:
  explicit CoordinatorClient(Faults&);
  uint64_t cluster_id = 7;
  std::vector<kyte::coordinator::ChunkServerEndpoint> metaservers;  // Discovered metadata peers in this mock cluster.
  kyte::coordinator::Result Discover(kyte::coordinator::ServiceDirectory& out, uint64_t) const override {
    out = {cluster_id, metaservers};
    return {};
  }
  kyte::coordinator::Result PublishMeta(const kyte::coordinator::ControlServiceReport&) override { return {}; }
  kyte::coordinator::CoordinatorHeartbeatReply Report(const kyte::coordinator::ChunkServerReport&, uint64_t) override;
  kyte::coordinator::Result Resolve(std::string_view, std::string_view, ChunkServerEndpoint&, uint64_t,
                                    uint64_t* session = nullptr) const override;
  kyte::coordinator::Result ListDisks(const kyte::coordinator::DiskPage&, std::vector<kyte::coordinator::LiveDisk>&,
                                      uint64_t) const override;
  DiskSession SessionFor(const ChunkServerTarget&) const;
  mutable std::atomic<unsigned> list_calls{0};
  std::vector<kyte::coordinator::LiveDisk> disks;

 private:
  Faults& faults_;
};
class ChunkClient final : public ChunkControlClient {
 public:
  explicit ChunkClient(Faults& faults) : faults_(faults) {}
  decltype(CommitChunkGroupRequest::staged) CreateUnits(const PreparedChunkGroup&);
  TailProgress Write(const ChunkPlan&, std::string_view, uint64_t version = 1, bool durable = false);
  Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) override;
  Status ApplyWork(const Call&, const ReplicaWork&, WorkEvidence&) override;
  Status RemoveInventoryUnit(const Call&, const DiskSession&, const InventoryUnit&) override;
  Status ListReplicaInventory(const Call&, const DiskSession&, const kytestore::ChunkServerEndpoint&,
                              const InventoryCursor&, uint32_t, ChunkInventoryPage&) override;
  Status InspectTail(const Call&, const ChunkPlan&, uint64_t& upper_bound) override;
  std::function<void()> before_inventory_reply;  // One-shot test hook after the MS page claim commits.
  ReplicaObservation Observe(const ReplicaSlot&) const;
  struct Unit {
    ChunkKey group;                               // Owning logical group.
    ReplicaSlot slot;                             // Simulated physical binding.
    uint64_t length = 0;                          // Observed unit EOF in bytes.
    uint64_t epoch = 0;                           // Writing epoch observed by the mock.
    uint64_t seal_revision = 0;                   // Authoritative seal revision.
    bool fenced = false;                          // Unit has accepted the writer fence.
    Digest digest{};                              // Expected digest of its frozen bytes.
    std::string data;                             // Bytes stored by the simulated ChunkServer.
    std::map<uint64_t, FrozenRedo> redo_records;  // Frozen UAW records keyed by physical end.
    ChunkFreezeToken freeze;                      // Last accepted freeze token.
    uint64_t creation_tag = 0;                    // Tag adopted when creating the private unit.
    uint64_t seal_time = 0;                       // Timestamp of the applied seal.
  };
  std::map<std::pair<uint64_t, uint16_t>, Unit> units;
  std::set<std::string> offline_disks;  // Simulated transport outages preserve each disk's physical contents.
  std::map<uint64_t, TailProgress> proofs;
  std::set<std::pair<uint64_t, uint16_t>> fenced_creates;

 private:
  Faults& faults_;
};
struct Fixture {
  static ServiceOptions Options();
  Fixture();
  Fixture(MetadataStore& primary, MetadataStore& peer, uint64_t cluster_id);
  void ExpireClaims();
  Mutation Mut();
  // Keep the operation ID when seeding races a background allocator. Retry only confirmed serialization conflicts.
  void SeedMutation(const auto& action) {
    const auto request = Mut();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(call.timeout_us);
    for (;;) {
      const auto s = action(request);
      if (s.code != KYTESTORE_BUSY || s.cause_code != KYTESTORE_CONFLICT ||
          std::chrono::steady_clock::now() >= deadline)
        return RequireCatalogSuccess(s);
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }
  // A direct caller retains one operation ID when the provider explicitly rolls its transaction back.
  Status RetryMutation(const auto& operation) {
    const auto mutation = Mut();
    return RetryConcurrentUpdate([&] { return operation(mutation); });
  }
  TailCutGuard Guard(BlobId id);
  BlobId SeedSealedGroup(const std::string& name, size_t length = 4096);
  Status Pump();
  Faults faults;                  // Injected errors shared by the service dependencies.
  MemoryStore store;              // In-memory transactional metadata backend.
  CoordinatorClient coordinator;  // Coordinator placement mock.
  ChunkClient chunks;             // Physical Chunk control mock.
  ServiceOptions options;         // Settings for both MS instances.
  std::unique_ptr<Service> a;     // First independently constructed service instance.
  std::unique_ptr<Service> b;     // Second service sharing the authoritative backend.
  Call call{7, 1000000};          // Default cluster and call budget for tests.
  uint64_t sequence = 0;          // Sequence for unique test mutations.
  void Restart();

 private:
  MetadataStore* primary_ = nullptr;  // Optional primary metadata backend supplied by integration tests.
  MetadataStore* peer_ = nullptr;     // Optional peer backend on the same persistent storage.
};
}  // namespace kytestore::tests::meta_fixture

namespace kytestore::tests::metaserver_service {
void IdAllocatorContract();
void NamespaceContract(meta_fixture::Fixture&);
void NamedLeaseContract();
void ConcurrentNamedLeaseContract(meta_fixture::Fixture&);
void NamespaceFaultContract();
void SealWorkerContract();
void DeleteReceiptContract(meta_fixture::Fixture&, kyte::meta::MetadataStore&,
                           const std::function<void()>& lose_commit);
void LocalGroupClaimContract();
void GroupBucketClaimContract(meta_fixture::Fixture&, kyte::meta::MetadataStore&);
void ConcurrentWorkerSealContract(meta_fixture::Fixture&, kyte::meta::MetadataStore&);
void GroupDecisionContract(meta_fixture::Fixture&, kyte::meta::MetadataStore&);
void PrivateGroupContract();
void GroupBatchContract(meta_fixture::Fixture&, kyte::meta::MetadataStore&);
void MetadataGcContract(meta_fixture::Fixture&, kyte::meta::MetadataStore&);
void CatalogReplayContract(meta_fixture::Fixture&, meta_fixture::MemoryStore* counters = nullptr);
void SdkCreateReceiptContract(meta_fixture::Fixture&);
void CreationProbeHandoff(meta_fixture::Fixture&, kyte::meta::MetadataStore&);
void PostgresCatalogTaskContract(meta_fixture::Fixture&, kyte::meta::MetadataStore&);
void MetadataGcRecoveryAndFaults();
void BlobInspectionContract();
void ReplicaContract(meta_fixture::Fixture&);
void UawContract(meta_fixture::Fixture&, const std::function<void()>& lose_reply);
void ContentionContract(meta_fixture::Fixture&);
}  // namespace kytestore::tests::metaserver_service
