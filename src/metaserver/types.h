#pragma once
#include <array>
#include <cstdint>
#include <optional>
#include <variant>
#include <vector>

#include "client/control_hint.h"
#include "kytestore/c/lease.h"
#include "kytestore/chunk_options.h"
#include "kytestore/cpp/blob_types.h"
#include "kytestore/cpp/status.h"
#include "protocol/chunk_pages.h"

namespace kyte::meta {
using kytestore::BlobId;
using kytestore::RenameMode;
using kytestore::ReplicaType;
using kytestore::Status;
using kytestore::protocol::DiscardedPages;

struct Call {
  uint64_t cluster_id = 0;                   // Obtained from Coordinator discovery and required on every MS call.
  uint64_t timeout_us = 0;                   // Remaining budget for this attempt. Zero is expired.
  uint64_t trace_id = 0;                     // Optional correlation ID carried across the call.
  control::ReplyHint* reply_hint = nullptr;  // Optional evidence for the current control RPC only.
};

// One bounded, read-only range of Blob IDs. Progress counts retired rows too.
struct NamespaceUsagePage {
  static constexpr size_t kRows = 256;
  kytestore::NamespaceUsage usage;  // Live, distinct Blob totals for this page.
  uint64_t next = 0;                // Exclusive sequence cursor within the namespace, zero on the final page.
};

struct OperationId {
  // The all-zero value is invalid. The SDK generates one ID per control mutation.
  uint64_t high = 0;  // Cluster-local issuer reserved by this SDK instance at startup.
  uint64_t low = 0;   // Per-issuer sequence. Retries reuse both words and the original arguments.
  bool operator==(const OperationId&) const = default;
};

// Retries retain the operation ID and arguments, even when the destination MS changes.
struct Mutation {
  Call call;                 // Cluster, deadline and optional tracing for this attempt.
  OperationId operation_id;  // Stable ID retained across retries of the same mutation.
};

struct SessionLease {
  uint64_t cluster_id = 0;          // Cluster in which this lease is valid.
  uint64_t session_id = 0;          // MS-issued identity of the writer session.
  uint64_t accepted_renew_sn = 0;   // Last renewal sequence accepted by MS.
  uint64_t remaining_lease_us = 0;  // Lease lifetime remaining when issued in microseconds.
};

struct Writer {
  BlobId blob{};            // Blob under exclusive write ownership.
  uint64_t session_id = 0;  // Owning session identity.
  uint64_t epoch = 0;       // Writer generation used to fence stale requests.
};

struct ChunkKey {
  uint64_t chunk_id = 0;            // MS identifier of the logical group.
  uint64_t index = 0;               // Group ordinal within the Blob.
  uint64_t placement_revision = 0;  // Revision of the placement plan.
  bool operator==(const ChunkKey&) const = default;
};

enum class UnitRole : uint8_t { Replica, Data, Parity, Redo };
using Digest = std::array<uint8_t, 32>;
struct ReplicaSlot {
  uint16_t slot = 0;                        // Index in the group's slot mask.
  kytestore::ChunkServerTarget target;      // Stable node and disk identity.
  uint64_t unique_id = 0;                   // Unbound until this disk confirms its local instance.
  UnitRole role = UnitRole::Replica;        // Replica, formal data, parity or redo role.
  uint16_t ordinal = 0;                     // Index within that role.
  uint64_t unit_chunk_id = 0;               // Physical Chunk ID on the target disk.
  kytestore::ChunkServerEndpoint endpoint;  // Placement-time routing hint, guarded by the disk handshake.
  bool operator==(const ReplicaSlot&) const = default;
};

// These fields are available in both a compact reader map and a writer plan.
struct ChunkCheckHint {
  BlobId blob{};                        // Blob associated with the report.
  uint64_t group_id = 0;                // Logical group containing the suspect unit.
  uint16_t slot = 0;                    // Physical slot to inspect.
  kytestore::ChunkServerTarget target;  // Expected node and disk identity.
  uint64_t unit_id = 0;                 // Expected physical Chunk ID.
  uint64_t unique_id = 0;               // Expected disk-local incarnation.
  uint64_t read_end = 0;                // Exclusive physical end of a short read. Zero means a reachability hint.
};

struct ChunkPlan {
  ChunkKey key;                                     // Logical group identity and placement revision.
  uint64_t writer_epoch = 0;                        // Epoch authorized to write this group.
  uint64_t blob_start = 0;                          // Absolute Blob start offset in bytes.
  uint64_t capacity_bytes = 0;                      // Logical payload capacity of the group in bytes.
  ReplicaType replica_type = ReplicaType::Replica;  // Configured replication or EC scheme.
  std::vector<ReplicaSlot> replicas;                // Physical units in slot order.
  uint32_t packet_bytes = 0;                        // Bytes in an EC packet on one data unit.
  uint32_t layout_version = 0;                      // Version of the group layout encoding.
  uint64_t unit_capacity_bytes = 0;                 // Capacity of a formal unit in bytes.
  uint64_t redo_capacity_bytes = 0;                 // Capacity of a UAW redo unit in bytes.
  kytestore::EcLayout ec{};                         // Configured stripe geometry.
  uint16_t replica_count = 0;                       // Number of copies for replication, zero for EC.
};

// Physical ends are unit-relative. protected_length and parity_prefix are
// group-relative user bytes. A redo offset is never a Blob EOF.
struct UnitReceipt {
  ChunkKey group;             // Group and placement covered by this receipt.
  ReplicaSlot unit;           // Exact physical slot and binding.
  uint64_t writer_epoch = 0;  // Writing epoch attested by the receipt.
  uint64_t version = 0;       // UAW write version.
  uint64_t valid_end = 0;     // Unit-relative physical end in bytes.
  Digest tail_digest{};       // Digest binding the unit to the logical tail.
  bool durable = false;       // Receipt also confirms a persistence barrier.
};
struct UawProgress {
  uint64_t version = 0;            // Version shared by the tail's receipts.
  uint64_t protected_length = 0;   // Protected group-relative logical end in bytes.
  uint64_t parity_prefix = 0;      // Group-relative end covered by formal parity.
  Digest tail_digest{};            // Digest of the protected partial stripe.
  std::vector<UnitReceipt> units;  // Physical ends and identities in slot order.
  uint64_t redo_window_start = 0;  // First byte of the current redo stream window.
};

struct TrimDecision {
  uint64_t revision = 0;               // Monotonic revision of the discard decision.
  std::vector<DiscardedPages> ranges;  // Complete, ordered, disjoint logical page ranges.
};

struct SealedChunk {
  ChunkPlan plan;                  // Physical layout and Blob start.
  uint64_t mapped_length = 0;      // Visible bytes from blob_start after any tail truncation.
  uint64_t seal_length = 0;        // Length certified by the seal in bytes.
  uint64_t seal_revision = 0;      // Seal decision revision scoped to this logical group.
  uint64_t seal_time = 0;          // Timestamp fixed by that decision.
  TrimDecision trim;               // MS-authoritative discarded ranges.
  std::optional<UawProgress> uaw;  // Proof for a sealed partial UAW stripe.
  // The stored mask records EOF coverage. Published views also apply health and MS isolation.
  uint64_t eligible_slots = UINT64_MAX;  // Slots covering the published extent, one bit per physical slot.
};

struct OpenTail {
  ChunkPlan plan;                        // Committed layout of the active group.
  uint64_t checkin_length = 0;           // Chunk-relative lower bound for this writer generation.
  std::optional<UawProgress> uaw;        // Published UAW tail proof, if present.
  uint64_t eligible_slots = UINT64_MAX;  // Physical slots eligible for reading this tail.
};

struct BlobState {
  static constexpr uint64_t kInitialMapVersion = 1;  // First catalog revision, before any group is published.
  BlobId blob{};                                     // Stable logical Blob identity.
  uint64_t capacity_bytes = 0;                       // Maximum retained bytes.
  uint64_t first_valid_offset = 0;                   // Absolute start of the retained byte range.
  uint64_t sealed_prefix_end = 0;                    // Absolute end of the sealed prefix in bytes.
  uint64_t map_version = 0;                          // Revision of the published routing map.
  ReplicaType replica_type = ReplicaType::Replica;   // Configured replication or EC scheme.
  uint32_t link_count = 0;                           // Number of live names for this Blob.
  std::optional<OpenTail> open_tail;                 // Published active-group prefix, when present.
  // Capacity limits retained bytes. Absolute positions survive front truncation.
  constexpr uint64_t CapacityEnd() const noexcept {
    return first_valid_offset > UINT64_MAX - capacity_bytes ? UINT64_MAX : first_valid_offset + capacity_bytes;
  }
  uint64_t published_end = 0;  // Absolute EOF of the last Sync or writer release, clipped by truncation.
  kytestore::EcLayout ec{};    // Configured stripe geometry.
  uint16_t replica_count = 0;  // Configured copies, zero for EC.
};

struct MapCursor {
  BlobId blob{};             // Blob whose map is being paged.
  uint64_t map_version = 0;  // Map revision pinned by the cursor.
  uint64_t next_offset = 0;  // Next absolute byte offset to request.
};

struct ChunkRange {
  uint64_t offset = 0;              // Absolute first requested byte.
  uint64_t length = 0;              // Size of requested range in bytes.
  uint64_t min_map_version = 0;     // Oldest acceptable map revision.
  std::optional<MapCursor> cursor;  // Optional continuation from an earlier page.
};

struct ReadView {
  BlobState state;                  // Metadata and active-tail view for this read.
  std::vector<SealedChunk> chunks;  // Sealed mappings included in this page.
  std::optional<MapCursor> next;    // Continuation for the next map page.
};

struct ReadMapStamp {
  BlobId blob{};             // Logical Blob whose map the reader already holds.
  uint64_t first = 0;        // First retained absolute byte in that cached view.
  uint64_t eof = 0;          // Published absolute end observed by that reader.
  uint64_t map_version = 0;  // Routing revision. Zero requests an unconditional snapshot.
};
// A read handle keeps the visible ranges and physical routes. Writer proofs and
// maintenance records stay on MS. Every group in a Blob has the same slot ordering.
struct ReadMapInfo {
  static constexpr unsigned kMaxSlots = KYTESTORE_BLOB_MAX_GROUP_UNITS;
  static_assert(kMaxSlots <= 64, "eligible_slots has one bit per physical unit");
  BlobId blob{};               // Stable Blob identity.
  uint64_t capacity = 0;       // Logical capacity in retained bytes.
  uint64_t first = 0;          // First retained absolute byte offset.
  uint64_t eof = 0;            // Published absolute end of data.
  uint64_t map_version = 0;    // Revision shared by all blocks in this map.
  ReplicaType replica_type{};  // Replica or EC scheme used to interpret slots.
  kytestore::EcLayout ec{};    // EC counts and stripe size.
  uint16_t replica_count = 0;  // Number of copies for a replicated Blob.
  unsigned Slots() const noexcept;
  constexpr bool ValidRange() const noexcept {
    return capacity && capacity <= KYTESTORE_BLOB_MAX_CAPACITY_BYTES && first <= eof && eof - first <= capacity;
  }
};
struct ReadTarget {
  kytestore::ChunkServerTarget target;      // Stable disk binding for a read source.
  kytestore::ChunkServerEndpoint endpoint;  // Address at which to open the disk-verified connection.
};
// Only groups with an unfinished stripe carry a tail proof in the compact read map.
struct ReadTail {
  uint16_t group_index = 0;    // Group index within the compact map block.
  uint64_t placement = 0;      // Placement revision recorded in redo.
  uint64_t epoch = 0;          // Writer generation recorded in redo.
  uint64_t version = 0;        // UAW version of this partial stripe.
  uint64_t parity_prefix = 0;  // Group-relative end covered by formal parity.
  uint64_t protected_end = 0;  // Protected group-relative end in bytes.
  uint64_t redo_start = 0;     // First byte of the relevant redo window.
  uint64_t redo_end = 0;       // Exclusive physical end of that window.
  Digest digest{};             // Expected digest of the reconstructed tail.
  bool operator==(const ReadTail&) const = default;
  static ReadTail From(uint16_t index, const ChunkPlan& plan, const UawProgress& proof) {
    return {index,
            plan.key.placement_revision,
            plan.writer_epoch,
            proof.version,
            proof.parity_prefix,
            proof.protected_length,
            proof.redo_window_start,
            proof.units.back().valid_end,
            proof.tail_digest};
  }
};
struct ReadGroup {
  uint64_t start = 0;                    // Absolute Blob start in bytes.
  uint64_t group_id = 0;                 // Logical group ID.
  uint64_t eligible_slots = UINT64_MAX;  // Bitmask of readable physical slots.
};
struct ReadMapBlock {
  // A block can name at most 128 * 64 distinct disks, even on a large cluster.
  static constexpr size_t kMaxGroups = 128;
  std::vector<ReadGroup> groups;    // Groups in Blob offset order.
  std::vector<ReadTarget> targets;  // Deduplicated target addresses for this block.
  // Parallel arrays avoid alignment padding. The slot is implicit in the array position.
  std::vector<uint64_t> chunk_ids;       // Physical Chunk IDs indexed by group and slot.
  std::vector<uint64_t> unique_ids;      // Disk-local incarnations in the same slot order.
  std::vector<ReadTail> tails;           // Partial-stripe proofs indexed by group_index.
  std::vector<uint16_t> target_indices;  // Indices into targets, parallel to chunk_ids.
};
struct ReadSlice {
  const kytestore::ChunkServerTarget* target = nullptr;      // Borrowed disk identity for the direct read.
  const kytestore::ChunkServerEndpoint* endpoint = nullptr;  // Borrowed address of that disk.
  uint64_t chunk_id = 0;                                     // Physical Chunk to read.
  uint64_t offset = 0;                                       // Unit-relative byte offset of the direct read.
  uint64_t length = 0;                                       // Number of contiguous bytes in this slice.
  uint64_t group_start = 0;                                  // Absolute start of its group.
  uint64_t group_end = 0;                                    // Absolute exclusive end of its group.
  uint64_t group_id = 0;                                     // MS group identifier.
  uint64_t eligible_slots = UINT64_MAX;                      // Mask of sources eligible for fallback.
  size_t slot = 0;                                           // Preferred direct slot.
  size_t base = 0;                                           // First slot index in the block's parallel arrays.
  const ReadMapBlock* block = nullptr;                       // Borrowed compact map block for a reader.
  const ChunkPlan* plan = nullptr;                           // Borrowed full plan when using the writer's view.
  std::optional<ReadTail> tail;                              // Optional UAW proof needed for the slice.
  struct Unit {
    const kytestore::ChunkServerTarget& target;      // Borrowed target disk identity.
    const kytestore::ChunkServerEndpoint& endpoint;  // Borrowed network endpoint.
    uint64_t id;                                     // Physical Chunk ID.
    uint64_t uid;                                    // Disk-local incarnation.
    uint64_t group_id = 0;  // MS group to inspect after repeated transport faults, zero if unknown.
    uint16_t slot = 0;      // Physical slot in that group.
    static Unit From(const ReplicaSlot& unit, uint64_t group) {
      return {unit.target, unit.endpoint, unit.unit_chunk_id, unit.unique_id, group, unit.slot};
    }
  };
  Unit Source(size_t index) const {
    if (plan) {
      const auto& unit = plan->replicas[index];
      return Unit::From(unit, group_id);
    }
    const auto& route = block->targets[block->target_indices[base + index]];
    return {route.target,
            route.endpoint,
            block->chunk_ids[base + index],
            block->unique_ids[base + index],
            group_id,
            static_cast<uint16_t>(index)};
  }
  size_t Position(kytestore::EcLayout, uint64_t group_offset, uint64_t available) noexcept;
};
struct BlobReadMap {
  ReadMapInfo info;                  // Common geometry and Blob boundaries.
  std::vector<ReadMapBlock> blocks;  // Compact group mappings ordered by absolute offset.
  bool Valid(BlobId expected) const noexcept;
  ReadSlice Locate(uint64_t offset, uint64_t length) const;
};

struct PreparedChunkGroup {
  ChunkPlan plan;                       // Only grants creation and staging. Commit assigns the visible start.
  std::optional<ChunkKey> predecessor;  // Preceding group expected at commit.
  uint64_t creation_tag = 0;            // Persisted before dispatch. Only private units use it.
};
struct GroupGrant {
  static constexpr uint32_t kMaxWindow = 64;    // Maximum number of placements or progress entries in one grant.
  static constexpr uint32_t kMaxTargets = 256;  // Total physical slots across this grant.
  static constexpr size_t kMaxEncodedBytes = 256U << 10;  // Maximum encoded placement bytes in one grant.
  std::vector<PreparedChunkGroup>
      groups;  // Ordered placements granted to this writer. No physical storage is reserved.
  bool WithinLimits() const {
    size_t targets = 0;
    for (const auto& group : groups) {
      const auto n = group.plan.replicas.size();
      if (!n || n > ReadMapInfo::kMaxSlots || n > kMaxTargets - targets) return false;
      targets += n;
    }
    return groups.size() <= kMaxWindow;
  }
};
struct WriteView {
  Writer owner;                // Exclusive writer identity.
  uint64_t append_offset = 0;  // Absolute next append position in bytes.
  ReadView view;               // Published extents visible to an independent reader when the writer opened.
  std::optional<PreparedChunkGroup> candidate;  // Private successor available for preparation.
  std::optional<GroupGrant> grant;  // Present for a writer allowed to create and use these plans before publication.
};

struct SlotReceipt {
  kytestore_append_info_t append{};  // CS identity, local UID, expected/assigned offsets and length.
  uint64_t writer_epoch = 0;         // Writing generation confirmed by this receipt.
  uint64_t placement_revision = 0;   // Placement generation confirmed by this receipt.
  uint64_t request_sn = 0;           // Writer operation sequence.
  uint16_t slot = 0;                 // Reporting physical slot.
};

struct TailProgress {
  ChunkKey key;                       // Group and placement that accepted the data.
  uint64_t confirmed_length = 0;      // Group-relative acknowledged end in bytes.
  std::vector<SlotReceipt> receipts;  // One matching terminal receipt per required slot.
  std::optional<UawProgress> uaw;     // Tail protection evidence for EC_UAW.
};

struct WriterPosition {
  Writer owner;                    // Exclusive session and writer epoch.
  uint64_t map_version = 0;        // Last map revision observed by the writer.
  uint64_t sealed_prefix_end = 0;  // Absolute sealed prefix end used as a precondition.
};

struct PrivateProgress {
  uint32_t started = 0;  // Number of plans in this unpublished suffix for which Create may have been dispatched.
  std::vector<TailProgress> completed;  // Confirmed predecessor groups in order, excluding WriterProgress::tail.
};
struct WriterProgress {
  WriterPosition position;                     // Writer identity and published boundary.
  std::optional<TailProgress> tail;            // Present while a group is active on this writer.
  bool outcome_unknown = false;                // Some issued bytes have no definitive completion.
  std::optional<PrivateProgress> unpublished;  // Present only for the writer-owned grant protocol.
  // An empty or uncertain tail stays outside the publishable prefix until the writer or MS resolves it.
  size_t PublishablePrivateGroups() const {
    return unpublished ? unpublished->completed.size() + (!outcome_unknown && tail && tail->confirmed_length != 0) : 0;
  }
  // Every dispatched Create in this window has matching terminal writer evidence.
  bool HasConfirmedPrivatePrefix() const {
    return unpublished && !outcome_unknown && unpublished->started &&
           unpublished->started == PublishablePrivateGroups();
  }
};

// A detached tail cut may act only on the Blob incarnation observed before its first transmission.
struct TailCutGuard {
  uint64_t map_version = 0;   // Published map revision. Zero never authorizes a detached cut.
  uint64_t writer_epoch = 0;  // Most recent writer grant for this Blob, including unpublished grants. Zero before open.
  uint64_t published_end = 0;  // Absolute EOF from the same snapshot. Sync can advance it within one map revision.
};
using TailCutAuthority = std::variant<TailCutGuard, WriterProgress>;

struct AdoptedEnd {
  uint64_t adopted_end = 0;  // Absolute EOF adopted by MS.
  uint64_t map_version = 0;  // Published map revision at that EOF.
};
struct PrepareChunkGroupRequest {
  WriterPosition position;                    // Writer preconditions for preparing a successor.
  std::optional<ChunkKey> predecessor;        // Group expected immediately before the candidate.
  std::optional<ChunkKey> replace_candidate;  // Request a fresh placement instead of reusing the private candidate.
  uint64_t failed_create_slots = 0;           // Placement preference confined to this private candidate.
  bool private_grant = false;  // Replace a failed, undispatched-for-data ordinal inside a writer-owned window.
};
struct CommitChunkGroupRequest {
  WriterProgress writer;                // Progress the writer wants MS to publish.
  ChunkKey candidate;                   // Private group being made visible.
  std::optional<ChunkKey> predecessor;  // Expected currently active predecessor.
  // Empty group bindings are ordered exactly like the candidate slots. UAW also supports staging a protected suffix.
  std::variant<std::vector<uint64_t>, UawProgress> staged;  // Empty-unit identities or proof of a staged UAW suffix.
  bool keep_sealed_tail = false;  // Retain the protected suffix in its original sealed mapping.
};
struct CommittedChunkGroup {
  ChunkPlan active;              // Newly committed active group.
  uint64_t old_adopted_end = 0;  // Absolute end adopted for the predecessor.
  uint64_t append_offset = 0;    // Absolute starting position for further appends.
  uint64_t map_version = 0;      // Published revision after activation.
};
struct PublishedEnd {
  uint64_t published_end = 0;  // Absolute readable EOF committed by MS, in Blob bytes.
  uint64_t map_version = 0;    // Published map revision certifying that end.
};
struct RetainedStart {
  uint64_t first_valid_offset = 0;  // Actual first retained absolute byte.
  uint64_t map_version = 0;         // Map revision after head truncation.
};

// An OK internal RPC can report that the durable operation is still running.
// Only a completed decision can satisfy the corresponding public SDK call.
struct Pending {
  uint64_t retry_after_us = 0;  // Suggested wait before querying the same decision in microseconds.
};
template <class T>
using Decision = std::variant<Pending, T>;

// A healthy Close returns one decision per finalized Group. Slot ordinals identify its contiguous task IDs.
struct GroupSealNotice {
  uint64_t group_id = 0;    // Logical Group whose local write receipts the SDK still owns.
  uint64_t first_task = 0;  // MS task ID for slot zero. Add the slot ordinal for other units.
  uint64_t revision = 0;    // Authoritative Seal revision shared by the physical units.
  uint64_t time = 0;        // MS Seal time in microseconds, identical on notification and retry.
};
struct WriterCloseReply {
  Decision<AdoptedEnd> decision;       // Persistent Close outcome, including on replay.
  std::vector<GroupSealNotice> seals;  // Optional first delivery. The MS worker owns eventual completion.
};
// Only complete, irreversibly released Groups may supply a notification. A cut through a Group keeps its physical data.
struct DetachedUnit {
  kytestore::ChunkServerTarget target;      // Node and disk that own the retired instance.
  kytestore::ChunkServerEndpoint endpoint;  // Last known address, checked against the target on connect.
  uint64_t chunk = 0;                       // Physical Chunk ID on this disk.
  uint64_t uid = 0;                         // Original incarnation required by conditional Delete.
};
struct RangeRelease {
  static constexpr size_t kGroups = 4;  // Maximum Groups inspected for optional first delivery.
  static constexpr size_t kUnits = 64;  // Maximum disk notifications carried in a reply.
  std::vector<DetachedUnit> units;      // Bounded hints from this committed attempt. MS owns all reclamation.
  void Include(const ChunkPlan& plan) {
    for (const auto& slot : plan.replicas) {
      if (units.size() >= kUnits) break;
      if (slot.unique_id) units.push_back({slot.target, slot.endpoint, slot.unit_chunk_id, slot.unique_id});
    }
  }
};
template <class T>
struct ResizeReply {
  Decision<T> decision;                // Replayable authoritative boundary or a pending writer fence.
  RangeRelease release;                // Optional first delivery, independent of physical completion.
  std::vector<GroupSealNotice> seals;  // Newly finalized Groups for a cooperating writer's one-way Seal delivery.
};
enum class MutationMethod {
  Unknown,
  CreateSession,
  CloseSession,
  CreateBlob,
  HardLinkBlob,
  RenameBlob,
  UnlinkBlob,
  DeleteBlob,
  OpenWrite,
  SyncWriter,
  CloseWriter,
  TruncateBlob,
  FTruncateBlob,
  RecordChunkTrim,
  PrepareChunkGroup,
  CommitChunkGroup,
  RefillGroups,
  CreateNamespace,
  RenameNamespace,
  SoftDeleteNamespace,
  ChangeLease,
  ChangeLeaseHeads
};

struct OperationQuery {
  OperationId operation_id;                         // Stable identifier of the original mutation.
  MutationMethod method = MutationMethod::Unknown;  // Expected operation type.
  std::optional<BlobId> blob;                       // Absent for cluster-scoped decisions, including CreateBlob.
  std::array<uint8_t, 32> arguments_digest{};       // Same canonical business arguments as the original mutation.
};

struct CompletedOperation {
  Status status;  // The original business status, even when QueryOperation itself succeeds.
  std::variant<std::monostate, BlobId, SessionLease, WriteView, AdoptedEnd, PublishedEnd, RetainedStart, TrimDecision,
               PreparedChunkGroup, CommittedChunkGroup, GroupGrant, kytestore_lease_state_t, std::vector<BlobId>>
      value;  // Typed result of the completed mutation.
};
using OperationValue = decltype(CompletedOperation::value);
struct OperationNotRecorded {};
using OperationState = std::variant<OperationNotRecorded, Pending, CompletedOperation>;
}  // namespace kyte::meta
