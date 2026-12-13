#pragma once

#include <span>
#include <string_view>

#include "client/types.h"
#include "metaserver/types.h"
#include "protocol/chunk_inventory.h"

namespace kyte::meta {
struct DiskSession {
  kytestore::ChunkServerTarget target;  // Stable node and disk identity.
  uint64_t session_id = 0;              // Current Coordinator registration of this disk.
};

struct ReplicaObservation {
  uint64_t creation_epoch = 0;        // Writer generation that created the group.
  uint64_t placement_revision = 0;    // Placement generation inspected.
  uint16_t slot = 0;                  // Physical slot within the group.
  kytestore::client::ChunkInfo info;  // Includes Chunk ID, UID, health and damaged page ranges.
};

struct RepairSource {
  uint64_t chunk_id = 0;  // Logical identifier used to locate the source.
  ReplicaSlot replica;    // Physical binding to inspect or read.
};

struct ReplicaRevisions {
  uint64_t cluster_id = 0;  // MS cluster containing this repair decision.
  uint64_t group_id = 0;    // Stable logical Group ID within the cluster, shared by all its physical units.
  uint64_t seal = 0;        // Seal decision within this group, zero before Seal.
  uint64_t placement = 0;   // Revision of physical bindings.
  uint64_t trim = 0;        // Revision of the authoritative discard list.
  uint64_t sources = 0;     // Revision of eligible repair donors.
  // A refreshed donor set can still describe the same target for in-place installation.
  bool SameTarget(const ReplicaRevisions& other) const {
    return cluster_id == other.cluster_id && group_id == other.group_id && seal == other.seal &&
           placement == other.placement && trim == other.trim;
  }
  bool operator==(const ReplicaRevisions&) const = default;
};
struct RepairView {
  SealedChunk chunk;                  // Seal length/revision and the entire authoritative trim decision.
  std::vector<RepairSource> sources;  // Currently eligible donors.
  ReplicaRevisions revisions;         // Revisions to revalidate before installation.
  bool install_missing = false;       // Target may install a previously missing unit.
  bool unchanged = false;             // The complete view is safe to use even on a cache hit.
};

struct ReplicaWorkTarget {
  ChunkKey chunk;       // Group identity and placement revision.
  ReplicaSlot replica;  // Conditional physical binding for this operation.
};
struct FenceWork {
  uint64_t writer_epoch = 0;            // Writer epoch to fence.
  uint64_t freeze_operation_id = 0;     // Stable token shared by retries of this freeze.
  kytestore::EcLayout layout{};         // EC geometry used to interpret frozen units.
  uint64_t redo_end = 0;                // Verify the record ending at this common frozen offset.
  std::optional<uint64_t> digest_from;  // Replicated writers already checked in the prefix before this byte.
  uint64_t creation_tag = 0;            // An unbound private unit must prove this creation tag before Freeze.
};
struct FenceRequest {
  ReplicaWorkTarget target;  // Bound unit to freeze.
  FenceWork writer;          // Writer generation and evidence to collect.
};
struct FrozenRedo {
  uint64_t stripe_begin = 0;  // Group-relative start of the partial stripe in bytes.
  uint64_t version = 0;       // UAW tail revision.
  uint64_t window_start = 0;  // First byte of the retained redo window.
  uint64_t previous_end = 0;  // Previous record end in the redo stream.
  uint32_t visible = 0;       // Visible logical bytes in this stripe.
  Digest digest{};            // Expected digest of the logical tail.
  bool operator==(const FrozenRedo&) const = default;
  bool Valid(const FenceWork& work) const {
    const auto stripe = work.layout.stripe_size_bytes;
    return version && visible && visible < stripe && stripe_begin % stripe == 0 && digest != Digest{} &&
           window_start <= previous_end && previous_end < work.redo_end;
  }
};
struct FenceReceipt {
  FenceRequest fence;                           // Freeze request attested by the unit.
  uint64_t fence_revision = 0;                  // Local revision confirming the frozen state.
  kytestore::client::ReplicaDescriptor stable;  // Stable physical extent and disposition.
  Digest content_digest{};                      // Multiple copies compare the frozen suffix beyond the last Checkin.
  std::optional<FrozenRedo> redo;               // Optional UAW record at the requested cut.
  bool absent = false;  // CS proved the plan was never materialized and durably fenced late Create.
};

struct FrozenRange {
  uint64_t begin = 0;  // First byte covered by the frozen range proof.
  Digest digest{};     // Expected hash of the covered suffix.
  bool operator==(const FrozenRange&) const = default;
};
struct VerifyTailWork {
  ChunkPlan plan;        // Physical layout used for reconstruction.
  ReadTail cut;          // Frozen tail identity and boundaries to verify.
  uint64_t sources = 0;  // Mask of candidate equation slots.
};
struct VerifiedTail {
  uint64_t matching = 0;  // Mask of slots matching the verified tail.
  // Expected hashes by equation row. A returning disk must prove its bytes before it becomes routable.
  std::vector<Digest> hashes;  // Expected digest for each equation row.
};
struct SealWork {
  uint64_t seal_length = 0;              // Decided unit length in bytes.
  uint64_t seal_time = 0;                // Timestamp of the authoritative seal.
  kytestore::ChunkFreezeToken freeze{};  // Freeze token consumed when sealing a frozen unit.
  bool admit = false;                    // This slot was outside the adopted read route.
  std::optional<FrozenRange> proof;      // Hash and start of the suffix to verify.
  std::optional<ReadTail> redo;          // Expected tail identity for UAW verification.
  kytestore::EcLayout layout{};          // EC geometry for interpreting the proof.
  uint64_t creation_tag = 0;             // Require this tag before binding an unobserved private unit for Seal.
};
struct RepairWork {
  kytestore::client::ChunkRepairRequest request;  // Physical repair operation and requested range.
  uint64_t writer_epoch = 0;                      // Writer generation against which repair was scheduled.
  bool observe_installation = false;  // The CS has verified a staged replacement before its local journal commit.
};
struct DeleteWork {
  uint64_t creation_tag = 0;  // An unbound target requires tagged discovery before UID-conditional deletion.
};
struct CheckChunkWork {
  // A single direct inspection of the currently published binding.
  uint64_t writer_epoch = 0;    // Expected writer generation of the target.
  bool consider_spare = false;  // Allow this inspection to start spare selection.
};
struct InstallWork {
  ReplicaRevisions authority;  // Seal, binding, trim and donor revisions authorizing the replacement.
  uint64_t writer_epoch = 0;   // Writer generation checked before installation.
};
struct CleanupWork {
  // A detached Frozen unit must first consume the controller's original final seal.
  std::optional<SealWork> final_seal;  // Final decision a detached frozen unit must consume before removal.
  uint64_t seal_revision = 0;          // Authoritative seal generation for the detached binding.
  uint64_t creation_tag = 0;           // Require this private tag when the detached incarnation UID is unknown.
};
struct ResolutionFailed {};          // The control plane could not resolve the target.
struct InstallTargetUnavailable {};  // Direct target failure, distinct from a source or a Coordinator outage.
struct ChunkProbe {
  // An empty observation means the named binding could not be reached or was absent.
  std::optional<ReplicaObservation>
      observation;              // Direct result from inspecting the bound Chunk, empty if unreachable or absent.
  bool consider_spare = false;  // Permit spare selection for a confirmed failure.
};
struct WorkTicket {
  uint64_t task_id = 0;            // Stable ID of the persistent background job.
  uint64_t claim_generation = 0;   // Claim generation used to reject late worker replies.
  uint64_t decision_revision = 0;  // Decision within the target logical group. All slots of one Seal share it.
};
struct ReplicaWork {
  enum Kind : unsigned {
    Seal,
    Repair,
    Trim,
    Delete,
    Fence,
    InspectCreation,
    CheckChunk,
    Install,
    Cleanup,
    VerifyTail,
    Count
  };
  static constexpr std::array<std::string_view, Count> kNames{"seal",    "repair",           "trim",        "delete",
                                                              "fence",   "inspect_creation", "check_chunk", "install",
                                                              "cleanup", "verify_tail"};
  bool OrdinarySeal() const {
    const auto* seal = std::get_if<SealWork>(&action);
    return seal && !seal->admit && seal->freeze.Empty() && target.replica.unique_id;
  }
  // A successful ordinary Seal or UID-bound Delete finalizes one slot without follow-up work.
  bool FinalizesUnit() const {
    const auto* deletion = std::get_if<DeleteWork>(&action);
    return OrdinarySeal() || (deletion && !deletion->creation_tag && target.replica.unique_id);
  }
  Kind Operation() const {
    if (const auto* del = std::get_if<DeleteWork>(&action)) return del->creation_tag ? InspectCreation : Delete;
    if (std::holds_alternative<RepairWork>(action)) return Repair;
    if (std::holds_alternative<SealWork>(action)) return Seal;
    if (std::holds_alternative<FenceWork>(action)) return Fence;
    if (std::holds_alternative<CheckChunkWork>(action)) return CheckChunk;
    if (std::holds_alternative<InstallWork>(action)) return Install;
    if (std::holds_alternative<CleanupWork>(action)) return Cleanup;
    if (std::holds_alternative<VerifyTailWork>(action)) return VerifyTail;
    return Trim;
  }
  WorkTicket ticket;         // Persisted claim and decision identity.
  BlobId blob{};             // Blob that owns this work.
  ReplicaWorkTarget target;  // Physical group slot on which to act.
  std::variant<SealWork, RepairWork, TrimDecision, DeleteWork, FenceWork, CheckChunkWork, InstallWork, CleanupWork,
               VerifyTailWork>
      action;  // Operation-specific arguments dispatched to the worker.
};
struct UnitWorkReceipt {
  ReplicaWorkTarget target;        // Unit whose physical operation finished.
  uint64_t decision_revision = 0;  // Authority revision acknowledged by CS.
  uint64_t physical_end = 0;       // Observed physical unit length in bytes.
  bool durable = false;            // CS confirmed the persistence barrier.
  bool absent = false;             // Delete verified this planned instance is absent.
  uint64_t creation_tag = 0;       // Echoed only by successful conditional discovery.
};
using WorkEvidence = std::variant<std::monostate, ReplicaObservation, FenceReceipt, UnitWorkReceipt, ChunkProbe,
                                  InstallTargetUnavailable, ResolutionFailed, VerifiedTail>;

// Inbound MS calls from CS and maintenance workers. Liveness remains on the existing heartbeat.
class MaintenanceClient {
 public:
  virtual ~MaintenanceClient() = default;
  virtual Status Heartbeat(const Call&, const DiskSession&) = 0;
  virtual Status ReportReplicaState(const Call&, const DiskSession&, uint64_t report_sn,
                                    std::span<const ReplicaObservation>, uint64_t& accepted_sn) = 0;
  virtual Status GetDiskRepairTopology(const Call&, uint64_t unit_id, const kytestore::ChunkServerTarget&,
                                       RepairView&) = 0;
  // Replays coalesce while the disk is staging against the same sealed instance.
  virtual Status WatchInstallation(const Call&, uint64_t unit_id, const kytestore::ChunkServerTarget&, uint64_t old_uid,
                                   const ReplicaRevisions&) = 0;
  virtual Status GetRepairTopology(const Call&, uint64_t chunk_id, uint16_t target_slot,
                                   const std::optional<ReplicaRevisions>& known, RepairView&) = 0;
  virtual Status RecordChunkTrim(const Mutation&, uint64_t chunk_id, uint64_t seal_revision,
                                 std::span<const DiscardedPages>, TrimDecision&) = 0;
  virtual Status ClaimWork(const Call&, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>&) = 0;
  // A report is adopted only if the claim, decision and observed instance still match.
  virtual Status ReportWork(const Call&, const WorkTicket&, const ReplicaWorkTarget&, const Status& execution,
                            const WorkEvidence&) = 0;
};

using kytestore::protocol::ChunkInventoryPage;
using kytestore::protocol::InventoryCursor;
using kytestore::protocol::InventoryUnit;

// Outbound MS-to-CS operations. Existing CS methods serve Seal, Trim and Delete.
class ReplicaInspectionClient {
 public:
  virtual ~ReplicaInspectionClient() = default;
  virtual Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) = 0;
  virtual Status ListReplicaInventory(const Call&, const DiskSession&, const kytestore::ChunkServerEndpoint&,
                                      const InventoryCursor&, uint32_t limit, ChunkInventoryPage&) = 0;
  // Verify the observed tag and UID again on the bound disk before applying a conditional Delete.
  virtual Status RemoveInventoryUnit(const Call&, const DiskSession&, const InventoryUnit&) {
    return {KYTESTORE_UNSUPPORTED, "inventory cleanup is unavailable"};
  }
};
}  // namespace kyte::meta
