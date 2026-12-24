#pragma once

#include <algorithm>
#include <atomic>
#include <bitset>
#include <shared_mutex>

#include "coordinator/membership.h"
#include "metaserver/arguments.h"
#include "metaserver/cache/active_group_cache.h"
#include "metaserver/cache/read_map_cache.h"
#include "metaserver/client.h"
#include "metaserver/creation_authority.h"
#include "metaserver/group_grant_policy.h"
#include "metaserver/id_allocator.h"
#include "metaserver/metadata_gc.h"
#include "metaserver/physical_work.h"
#include "metaserver/placement_directory.h"
#include "metaserver/service_options.h"
#include "metaserver/store.h"
namespace kyte::protocol {
struct BlobInspection;
}  // namespace kyte::protocol

namespace kyte::meta {
// One catalog worker owns this volatile cursor. Restarting at zero rediscovers all durable work.
struct ReclaimSweep {
  uint64_t after = 0;  // Last visited Blob ID in this queue. Zero starts a sweep.
  uint64_t end = 0;    // Highest eligible Blob ID when this pass began. Zero opens a new pass.
};

// Each catalog worker uses the durable cursor in the shared store. This hint suppresses idle SQL polls.
struct OfflineScanPoll {
  Digest generation{};         // Last published Coordinator restriction set seen by this worker.
  uint64_t next_check_us = 0;  // Local monotonic time when this worker should check the shared cursor again.
};
struct ReclaimTurn {
  ReclaimSweep prefix;           // Position in the queue of released Blob prefixes.
  ReclaimSweep detached;         // Independent position in the queue of detached Groups.
  bool progressed = false;       // The last committed turn consumed a marker or retired a Group.
  uint32_t prefix_groups = 0;    // Released mappings retired in this transaction.
  uint32_t detached_groups = 0;  // Detached suffix Groups retired in this transaction.
  uint64_t prefix_bytes = 0;     // Released logical bytes before protection, excluding in-Group cuts.
  uint64_t detached_bytes = 0;   // Formerly mapped suffix bytes before protection.
};

// The three injected dependencies outlive the service. All authoritative state belongs to the store.
class Service final : public BlobMetadataClient, public MaintenanceClient, public PhysicalWorkQueue {
 public:
  Service(uint64_t cluster_id, MetadataStore&, coordinator::Membership&, ChunkControlClient&, ServiceOptions);
  std::string WorkMetricsText() const;
  Status InspectBlob(const protocol::BlobInspection&, std::string& body);
  PhysicalWorkSnapshot PhysicalSnapshot() const noexcept;
  void WorkMetrics(protocol::OpenMetricsCounters&) const;
  Status ResolveCreate(const Mutation&, const kytestore::BlobCreateOptions&, BlobId&) override;
  Status AcquireOperationIssuer(const Call&, uint64_t& issuer) override;
  Status CreateBlob(const Mutation&, const kytestore::BlobCreateOptions&, BlobId& id) override;
  Status LookupBlobId(const Call&, std::string_view name, BlobId& id,
                      uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID) override;
  Status CreateNamespace(const Mutation&, uint16_t id, std::string_view name, std::string_view description) override;
  Status RenameNamespace(const Mutation&, uint16_t id, std::string_view name) override;
  Status SoftDeleteNamespace(const Mutation&, uint16_t id) override;
  Status ChangeLease(const Mutation&, uint16_t ns, std::string_view name, uint32_t action, uint64_t owner,
                     uint64_t fence, uint32_t ttl_ms, BlobId head, kytestore_lease_state_t&);
  Status BatchRenewLeases(const Mutation&, uint16_t ns, std::span<const kytestore_lease_renewal_t>, uint32_t ttl_ms,
                          std::vector<kytestore_lease_renewal_result_t>&);
  Status ChangeLeaseHeads(const Mutation&, uint16_t ns, std::string_view parent, uint64_t owner, uint64_t fence,
                          std::string_view directory, std::span<const uint64_t> ids, BlobId next, std::vector<BlobId>&);
  Status InspectLeaseHeads(const Call&, uint16_t ns, std::string_view directory, std::span<const uint64_t> ids,
                           std::vector<BlobId>&);
  Status InspectLease(const Call&, uint16_t ns, std::string_view name, kytestore_lease_state_t&);
  Status ListNamespaces(const Call&, uint16_t after_id, uint32_t limit, kytestore::NamespacePage&) override;
  Status ReadNamespaceUsage(const Call&, uint16_t ns, uint64_t after, NamespaceUsagePage&) override;
  Status HardLinkBlob(const Mutation&, BlobId, std::string_view new_name) override;
  Status RenameBlob(const Mutation&, BlobId, std::string_view old_name, std::string_view new_name, RenameMode,
                    Decision<std::monostate>&) override;
  Status UnlinkBlob(const Mutation&, BlobId, std::string_view name, Decision<std::monostate>&) override;
  Status ListBlobs(const Call&, std::string_view prefix, std::string_view after_name, uint32_t limit,
                   kytestore::BlobListPage&, uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID) override;
  Status ListBlobNames(const Call&, BlobId, std::string_view after_name, uint32_t limit,
                       kytestore::BlobNamePage&) override;
  Status DeleteBlob(const Mutation&, BlobId, Decision<std::monostate>&) override;
  Status CreateSession(const Mutation&, std::string_view client_instance, SessionLease&) override;
  Status RenewSession(const Call&, BlobId, uint64_t session_id, uint64_t renew_sn, SessionLease&) override;
  Status CloseSession(const Mutation&, uint64_t session_id) override;
  Status OpenRead(const Call&, BlobId, BlobReadMap&) override;
  Status ReadMapIfChanged(const Call&, const ReadMapStamp&, BlobReadMap&, bool& unchanged, bool bypass_cache = false);
  Status StatBlob(const Call&, BlobId, BlobState&) override;
  Status GetChunks(const Call&, BlobId, const ChunkRange&, ReadView& view) override;
  Status OpenWrite(const Mutation&, BlobId, uint64_t session_id, Decision<WriteView>&) override;
  Status RefillGroups(const Mutation&, const WriterProgress&, const std::optional<ChunkKey>& last, GroupGrant&);
  Status CheckinChunk(const Call&, const WriterPosition&, const TailProgress&, uint64_t& checkin_end) override;
  Status PrepareChunkGroup(const Mutation&, const PrepareChunkGroupRequest&, PreparedChunkGroup&) override;
  Status CommitChunkGroup(const Mutation&, const CommitChunkGroupRequest&, CommittedChunkGroup&) override;
  Status SyncWriter(const Mutation&, const WriterProgress&, uint64_t end, Decision<PublishedEnd>&) override;
  Status CloseHandle(const Mutation&, const WriterProgress&, WriterCloseReply&);
  Status CloseWriter(const Mutation&, const WriterProgress&, Decision<AdoptedEnd>&) override;
  Status ConfirmSync(const Call&, const WriterPosition&, const std::optional<ChunkKey>&, uint64_t,
                     PublishedEnd&) override;
  Status GetTailCutGuard(const Call&, BlobId, TailCutGuard&) override;
  Status TruncateBlob(const Mutation&, BlobId, uint64_t new_length, TailCutGuard, Decision<AdoptedEnd>&) override;
  Status Truncate(const Mutation&, BlobId, uint64_t, const TailCutAuthority&, ResizeReply<AdoptedEnd>&);
  Status FTruncate(const Mutation&, BlobId, uint64_t, ResizeReply<RetainedStart>&);
  Status FTruncateBlob(const Mutation&, BlobId, uint64_t before_offset, Decision<RetainedStart>&) override;
  Status QueryOperation(const Call&, const OperationQuery&, OperationState&) override;
  Status Heartbeat(const Call&, const DiskSession&) override;
  Status ReportReplicaState(const Call&, const DiskSession&, uint64_t report_sn, std::span<const ReplicaObservation>,
                            uint64_t& accepted_sn) override;
  Status RequestChunkCheck(const Call&, const ChunkCheckHint&) override;
  Status AuthorizeInstall(const Call&, uint64_t unit, const kytestore::ChunkServerTarget&, uint64_t new_uid,
                          const ReplicaRevisions&);
  Status WatchInstallation(const Call&, uint64_t unit_id, const kytestore::ChunkServerTarget&, uint64_t old_uid,
                           const ReplicaRevisions&) override;
  Status GetDiskRepairTopology(const Call&, uint64_t chunk_id, const kytestore::ChunkServerTarget&,
                               RepairView&) override;
  Status GetRepairTopology(const Call&, uint64_t chunk_id, uint16_t target_slot,
                           const std::optional<ReplicaRevisions>& known, RepairView&) override;
  Status RecordChunkTrim(const Mutation&, uint64_t chunk_id, uint64_t seal_revision, std::span<const DiscardedPages>,
                         TrimDecision&) override;
  Status ClaimWork(const Call&, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>&) override;
  Status ReportWork(const Call&, const WorkTicket&, const ReplicaWorkTarget&, const Status& execution,
                    const WorkEvidence&) override;

  // Expire writer sessions and expand released mappings into bounded physical work in one catalog transaction.
  Status Maintain(const Call&, uint32_t limit);
  Status Maintain(const Call&, uint32_t limit, ReclaimTurn&, bool expire_sessions);
  Status LoadCreationAuthority(const Call& c) {
    if (auto s = ValidateCall(c); !s.ok()) return s;
    return creation_.Load(store_, c);
  }
  void StopIdAllocator() { ids_.Stop(); }
  MetadataGc& Collector() noexcept { return gc_; }
  Status RefreshPlacement(const Call& call) { return placement_.Refresh(call); }
  // Embedded driver for individual physical calls. The standalone coordinator can batch operations by disk.
  Status ProcessReplicaWork(const Call&, std::string_view worker, uint32_t limit, uint32_t& processed);
  Status InspectInventory(const Call&, const DiskSession&, const InventoryCursor&, uint32_t limit, ChunkInventoryPage&);
  // Claim one page, release SQL before contacting the disk, then checkpoint only a matching claim.
  Status ReconcileOffline(const Call&, OfflineScanPoll&, bool& more);
  Status ReconcileDisk(const Call&, const DiskSession&, bool& more, uint64_t* retry_after_us = nullptr);

  bool YieldToForeground() override;
  PhysicalExecutor& Executor() noexcept { return executor_; }
  Status ClaimReady(const Call&, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>&, bool& advanced,
                    WorkClaimWindow* window = nullptr) override;
  Status ReportResults(const Call&, std::span<WorkResult>) override;

 private:
  struct ReceiptCounts {
    size_t seals = 0;    // Newly completed ordinary Seal tickets in the committed batch.
    size_t deletes = 0;  // Newly completed UID-bound Delete tickets in the committed batch.
  };
  Status RecordUnitReceipts(const Call&, std::span<WorkResult>, std::vector<size_t>& individual,
                            ReceiptCounts& finished);
  static Status ApplyUnitReceipts(Transaction&, std::span<WorkResult>, std::vector<size_t>& individual,
                                  ReceiptCounts& finished);
  static bool SameClaim(const TaskRecord&, const WorkTicket&, const ReplicaWorkTarget&);
  static bool ValidReceipt(const UnitWorkReceipt*, const WorkTicket&, const ReplicaWorkTarget&, const ReplicaSlot&,
                           bool deletion);
  static void ConfirmSeal(GroupRecord&, size_t slot, bool admitting);
  enum WorkOutcome { Complete, Retry, Unconfirmed, Obsolete, AwaitingReconciliation, OutcomeCount };
  void CountWork(const Call&, const WorkResult&, const Status& reported, WorkOutcome outcome = Complete);
  struct Change {
    OperationValue value;     // Result to persist for replay.
    bool pending = false;     // Deferred decision awaiting completion.
    uint64_t fence_blob = 0;  // Local ID of a displaced writer to fence. Zero uses the operation's own Blob.
    RangeRelease release;     // Optional UID-bound deletion hints, discarded on rollback and replay.
    std::vector<GroupSealNotice> notices;  // First delivery from the committed transaction attempt only.
  };
  using Action = std::function<Status(Transaction&, Change&)>;
  using Before = std::function<Status()>;                  // External work after returning the preflight connection.
  using ReadInputs = std::function<Status(Transaction&)>;  // Inputs read alongside an undecided receipt.
  // A guard locks the existing rows that protect its decision. Declining rolls back the operation reservation.
  using WriterGuard = bool (*)(Transaction&, const BlobRecord&);
  using Access = MetadataStore::Access;
  using Targets = std::vector<coordinator::LiveDisk>;
  Status ValidateCall(const Call&) const;
  static Status StoreResult(const Call&, Status);
  Status Transact(const Call&, Access, const std::function<Status(Transaction&)>&);
  Status ChangeState(const Mutation&, MutationMethod, uint64_t scope, const Arguments&, Change&, const Action&,
                     const Before& = {}, const ReadInputs& = {}, WriterGuard = nullptr);
  static bool CanPublishPrivateGroups(Transaction&, const BlobRecord&);
  static bool CanGrantFirstWriter(Transaction&, const BlobRecord&);
  static bool CanBatchSeals(const GroupRecord&);
  template <class T>
  static void Output(const Change& c, T& out) {
    out = std::get<T>(c.value);
  }
  template <class T>
  static void Output(const Change& c, Decision<T>& out) {
    if (c.pending)
      out = Pending{1000};
    else
      out = std::get<T>(c.value);
  }
  template <class T>
  Status Decide(const Mutation& m, MutationMethod method, uint64_t scope, const Arguments& a, T& out, const Action& fn,
                const Before& before = {}, const ReadInputs& inputs = {}, WriterGuard guard = nullptr) {
    out = {};
    Change change;
    auto s = ChangeState(m, method, scope, a, change, fn, before, inputs, guard);
    if (s.ok()) Output(change, out);
    return s;
  }
  // Revisions order authoritative decisions and advance atomically with the catalog mutation.
  Status CheckBlobId(BlobId) const;
  Status Load(Transaction&, BlobId, BlobRecord&) const;
  std::optional<Status> TryReadBlob(const Call&, BlobId, BlobRecord&) const;
  static void Save(Transaction&, const BlobRecord&);
  static void Save(Transaction&, const GroupRecord&);
  static GroupRecord Group(Transaction&, uint64_t);
  static bool Live(Transaction&, uint64_t session);
  Status WriterCheck(Transaction&, const WriterPosition&, BlobRecord&) const;
  Status ReadMap(Transaction&, const BlobRecord&, const ChunkRange&, ReadView&) const;
  Status ValidateDiskSession(const Call&, const DiskSession&, coordinator::ChunkServerEndpoint* route = nullptr);
  Status ReadInventoryPage(const Call&, const DiskSession&, const coordinator::ChunkServerEndpoint&,
                           const InventoryCursor&, uint32_t limit, ChunkInventoryPage&);
  struct PlacementWindow {
    GroupGrantPolicy::Size size{1, 1};  // The per-Group protocol needs exactly one placement and its identifiers.
    IdRange ids;  // Numeric range copied from the current owner. Placement consumes its leading IDs.
    std::vector<GroupPlacement> plans;  // Materialized placements for this decision, in dispatch order.
  };
  struct PlacementInputs {
    unsigned slots = 0;                                // Number of physical targets needed. Zero skips placement.
    unsigned id_count = 0;                             // Consecutive Chunk IDs required for this layout.
    std::vector<kytestore::ChunkServerTarget> avoid;   // Isolated targets from the predecessor.
    std::vector<kytestore::ChunkServerTarget> failed;  // Failed creates or previously observed disk failures.
    Status Select(const PlacementPolicy& policy, BlobId blob, OperationId operation, Targets& disks) const {
      return policy.Select(slots, PlacementPolicy::Seed(blob, operation), disks, avoid, failed);
    }
  };
  static Status ReadPlacement(Transaction&, const BlobRecord&, PlacementInputs&,
                              const std::optional<ChunkKey>& replacement = {}, uint64_t failed_create_slots = 0);
  Status Place(const Mutation&, BlobId, const PlacementInputs&, const v2::local::IoDeadline&, GroupPlacement&);
  PreparedChunkGroup Allocate(Transaction&, BlobRecord&, const GroupPlacement&, std::optional<ChunkKey> predecessor,
                              StorePage* grant_rows = nullptr, std::optional<uint64_t> replacement_index = {});
  Status PlaceWindow(const Mutation&, BlobId, const PlacementInputs&, const v2::local::IoDeadline&, PlacementWindow&);
  GroupGrant Grant(Transaction&, BlobRecord&, const PlacementWindow&, std::optional<ChunkKey>);
  static void AppendBindings(StorePage&, const GroupRecord&);
  Status CloseWriter(const Mutation&, const WriterProgress&, Decision<AdoptedEnd>&,
                     std::vector<GroupSealNotice>* notices);
  static void EndSession(Transaction&, uint64_t id, const SessionRecord&);
  void AppendHealthySeals(Transaction&, const GroupRecord&, uint64_t first_task, StorePage&,
                          std::vector<GroupSealNotice>*);
  static void MaterializeBindings(Transaction&, const GroupRecord&);
  static constexpr size_t kGrantSqlBatch = 16;  // Groups per catalog statement inside the atomic writer decision.
  enum class PrivateGroupUpdate { Stage, Publish, Sync };
  Status ApplyPrivateGroups(Transaction&, BlobRecord&, PrivateGroupUpdate, const WriterProgress* writer,
                            std::vector<GroupSealNotice>* notices = nullptr);
  void SealPrivateBatch(Transaction&, BlobRecord&, std::span<GroupRecord>, std::vector<GroupSealNotice>*);
  void RetireGrants(Transaction&, BlobRecord&, size_t started);
  Status PublishPrivate(Transaction&, BlobRecord&, const WriterProgress&, bool closing, uint64_t end,
                        std::vector<GroupSealNotice>* notices = nullptr);
  Status ReplaceGrant(const Mutation&, const PrepareChunkGroupRequest&, PreparedChunkGroup&);
  void FenceNextGrant(Transaction&, BlobRecord&);
  bool AdvancePrivateFence(Transaction&, BlobRecord&, uint64_t end);
  static std::optional<ChunkKey> Predecessor(Transaction&, const BlobRecord&);
  static bool SameUnit(const ReplicaSlot&, const ReplicaSlot&, bool allow_unbound = false);
  static Status Progress(GroupRecord&, const TailProgress&);
  static Status ValidateUaw(const ChunkPlan&, const UawProgress&, bool durable);
  static Status SetProgress(Transaction&, BlobRecord&, const WriterProgress&);
  uint64_t Enqueue(Transaction&, const GroupRecord&, const ReplicaSlot&, decltype(ReplicaWork::action),
                   uint64_t revision, uint64_t not_before = 0, StorePage* batch = nullptr);
  static void StoreWork(Transaction&, ReplicaWork, uint64_t ready_at, StorePage* batch = nullptr);
  void Retire(Transaction&, GroupRecord&, bool batch_deletes = false);
  void RetireUnconfirmedBindings(Transaction&, const BlobRecord&);
  void EnqueueBindingCleanup(Transaction&, const GroupRecord&, size_t slot, uint64_t revision);
  void ExpireSessions(Transaction&, uint32_t limit);
  static uint64_t RetryAt(uint64_t now, uint64_t task_id, uint32_t failures, uint64_t initial_us,
                          uint64_t cap_us = ServiceOptions::kWorkRetryMaxUs);
  static void RecheckFence(Transaction&, const GroupRecord&, size_t slot, uint64_t redo_end, bool backoff);
  bool RecoverUaw(Transaction&, GroupRecord&);
  void ReclaimDetached(Transaction&, size_t group_limit, ReclaimTurn&);
  void ReclaimPrefix(Transaction&, size_t group_limit, ReclaimTurn&);
  static StorePage NextReclaimJobs(Transaction&, Table, ReclaimSweep&, size_t limit);
  static std::vector<GroupRecord> ReadReferencedGroups(Transaction&, const StorePage&);
  void Seal(Transaction&, BlobRecord&, uint64_t mapped_length, std::vector<GroupSealNotice>* notices = nullptr);
  void FinalizeActiveGroup(Transaction&, BlobRecord&, GroupRecord&, uint64_t mapped, std::vector<GroupSealNotice>*);
  void DropCandidate(Transaction&, BlobRecord&);
  static void ReleaseWriter(Transaction&, BlobRecord&);
  void BeginFence(Transaction&, BlobRecord&);
  bool Fenced(Transaction&, BlobRecord&, uint64_t& end);
  bool RemovalFenced(Transaction&, BlobRecord&, const GroupRecord&);
  void FinishRecovery(Transaction&, BlobRecord&);
  struct TailBound {
    ChunkKey key{};    // Bound group identity.
    uint64_t end = 0;  // Exclusive extent boundary in bytes.
  };
  void Cut(Transaction&, BlobRecord&, uint64_t end, RangeRelease* release = nullptr);
  void FinishPending(Transaction&, BlobRecord&);
  void RemoveBinding(Transaction&, BlobRecord&, const StoreKey& name, const StoreKey& operation, Change&);
  Status Remove(const Mutation&, BlobId, std::optional<std::string_view>, Decision<std::monostate>&);
  static Status BindObservation(GroupRecord&, const kytestore::ChunkServerTarget&, const ReplicaObservation&);
  static void PublishReplicaRoutes(Transaction&, BlobRecord&, GroupRecord&);
  void ScheduleRepair(Transaction&, GroupRecord&, size_t);
  Status AdoptRepair(Transaction&, BlobRecord&, GroupRecord&, const ReplicaWorkTarget&, const RepairWork&,
                     const ReplicaObservation*);
  static Status ApplyWriterProof(const BlobRecord&, GroupRecord&, const ReplicaWork&, const WorkEvidence&);
  Status ApplyUnitReceipt(Transaction&, BlobRecord&, GroupRecord&, const ReplicaWork&, const UnitWorkReceipt*);
  static bool ValidFence(const FenceReceipt&, const ReplicaWorkTarget&, const FenceWork&);
  Status RepairDecision(const Call&, uint64_t, uint16_t, const kytestore::ChunkServerTarget*,
                        const std::optional<ReplicaRevisions>&, RepairView&);
  void ScheduleCheck(Transaction&, GroupRecord&, uint16_t, uint64_t first_failed_us = 0);
  void CancelSpare(Transaction&, GroupRecord&, SlotIncident&, bool recheck = true);
  void CancelInstalls(Transaction&, GroupRecord&);
  static bool VerifyReturned(const GroupRecord&, const ReplicaWorkTarget&, const ReplicaObservation&);
  bool ApplyProbe(Transaction&, BlobRecord&, GroupRecord&, TaskRecord&, const ChunkProbe&, const PlacementPolicy*);
  Status PublishInstall(Transaction&, BlobRecord&, GroupRecord&, const ReplicaWork&, const ReplicaObservation*);
  Status RecordWork(const Call&, const WorkTicket&, const ReplicaWorkTarget&, const Status&, const WorkEvidence&,
                    WorkOutcome* outcome);
  static bool TaskCurrent(const GroupRecord&, const ReplicaWork&);
  enum RouteChange { Isolate, Restore, Relocate, RouteChangeCount };
  static constexpr std::array<std::string_view, RouteChangeCount> kRouteChanges{"isolate", "restore", "relocate"};
  std::array<std::atomic<uint64_t>, RouteChangeCount> route_changes_{};
  std::array<std::array<std::atomic<uint64_t>, OutcomeCount>, ReplicaWork::Count> work_attempts_{};
  enum WorkStage { Claim, Execute, Report, StageCount };
  std::array<std::atomic<uint64_t>, StageCount> work_stage_us_{}, work_stage_calls_{};
  std::atomic<uint64_t> busy_tasks_{}, busy_groups_{}, pressure_yields_{};
  std::atomic<uint64_t> claimed_tickets_{};
  std::atomic<uint64_t> reclaim_turns_{};                      // Committed nonempty maintenance transactions.
  std::atomic<uint64_t> prefix_groups_{}, detached_groups_{};  // Retired Groups by source.
  std::atomic<uint64_t> prefix_bytes_{}, detached_bytes_{};    // Retired logical bytes by source.
  std::atomic<uint64_t> delete_batches_{}, delete_receipts_{};
  std::atomic<uint64_t> healthy_batches_{}, healthy_receipts_{}, last_due_age_us_{};
  MetadataStore& store_;
  MetadataGc gc_;
  CreationAuthority creation_;
  std::atomic<uint64_t> offline_pages_{}, offline_checks_{};
  std::atomic<uint64_t> inventory_pages_{}, inventory_units_{}, inventory_orphans_{}, inventory_failures_{};
  coordinator::Membership& coordinators_;
  ChunkControlClient& chunks_;
  PhysicalExecutor executor_;
  // On a cache miss, deduct the wait and registry I/O from the remaining catalog call budget.
  Status RequireNamespace(Call&, uint16_t id);
  std::timed_mutex namespace_refresh_;   // Serializes directory misses without blocking warm readers.
  std::shared_mutex namespaces_mutex_;   // Protects the monotonic set of committed IDs, including tombstones.
  std::bitset<65536> known_namespaces_;  // Indexed by stable business namespace ID.
  const uint64_t cluster_id_;
  const ServiceOptions options_;
  PlacementDirectory placement_;
  IdAllocator ids_;
  ReadMapCache read_maps_;
  ActiveGroupCache active_groups_;  // Read hints shared by Stat and map requests on this MS.
};
}  // namespace kyte::meta
