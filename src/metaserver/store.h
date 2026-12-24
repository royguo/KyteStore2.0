#pragma once

#include <algorithm>
#include <array>
#include <compare>
#include <functional>
#include <span>
#include <string>

#include "metaserver/maintenance.h"
#include "metastore/pool_stats.h"
#include "protocol/disk_seal.h"

namespace kyte::protocol {
class OpenMetricsCounters;
}

namespace kyte::meta {
// The numeric tag is the first byte of a version 1 MS storage key.
enum class Table : uint8_t {
  Sequence = 0,
  Session = 1,
  Blob = 2,
  Name = 3,
  Alias = 4,
  OwnerBlob = 5,
  Group = 6,
  Mapping = 7,
  Physical = 8,
  Operation = 9,
  Work = 10,
  Ready = 11,
  Disk = 12,
  Reclaim = 13,
  SessionExpiry = 14,
  RemovalLease = 15,   // Blob ID -> last possible writer lease expiry in store microseconds during final removal.
  GcDue = 16,          // Due time, object ID and family. Value is the Group work cursor or closed Session renewal hint.
  GcMember = 17,       // Blob, group and ordered task ID. Task zero anchors a retired group.
  GcState = 18,        // Cluster-local collector owner, lease generation and expiry.
  Detached = 19,       // (Blob ID, old Group ID) -> Group ID awaiting conditional deletion tickets.
  Inventory = 20,      // Stable disk ID -> fenced inventory progress, independent of its heartbeat.
  CreationKey = 21,    // Singleton cluster authority for original private Create tags.
  OfflineScan = 22,    // Cluster-wide bounded Group walk for administratively offline disks.
  Namespace = 23,      // Permanent business namespace record keyed by numeric ID.
  NamespaceName = 24,  // Unique human-readable name to namespace ID.
  NamedLease = 25,     // Named resource lease and fenced pointer, scoped by business namespace.
  LeaseHead = 26,      // (namespace, slot ID, directory) -> parent grant and persistent pointer.
  LeaseRenewal = 27,   // (namespace, resource) -> last accepted heartbeat for one named lease.
  PendingTrim = 28,    // Group ID -> seal revision with newly disposable whole Clusters.
  TrimProgress = 29,   // (Group, replica slot) -> last immutable ticket and projection.
  Last = TrimProgress  // Highest durable catalog table tag.
};
struct StoreKey {
  Table table;         // Logical MS table determining key interpretation.
  uint64_t owner = 0;  // Primary owner or scope within the table.
  uint64_t index = 0;  // Secondary numeric key within the owner.
  std::string name;    // Optional byte-exact name suffix.
  static StoreKey Operation(uint64_t blob_scope, OperationId id);
  auto operator<=>(const StoreKey&) const = default;
};

// Point and range reads cannot express I/O failure through a missing key or an empty page.
// Abort the whole transaction and preserve its storage status at the service boundary.
struct StoreFailure {
  Status status;       // Underlying metadata access failure.
  int table = -1;      // Table tag involved when available.
  uint64_t owner = 0;  // Primary key scope involved.
  uint64_t index = 0;  // Secondary key involved.
};

struct SessionRecord {
  uint64_t expires = 0;   // Expiry on the metastore clock in microseconds.
  uint64_t renew_sn = 0;  // Last accepted renewal sequence.
  bool closed = false;    // Session no longer grants writer authority.
};
struct OperationRecord {
  MutationMethod method{};  // Original mutation method.
  Digest arguments{};       // Digest of the canonical arguments checked on replay.
  OperationState state;     // Pending or completed operation decision.
  Status CheckReplay(MutationMethod requested, const Digest& digest) const {
    if (method != requested || arguments != digest)
      return {KYTESTORE_CONFLICT, "operation ID already has different arguments"};
    return {};
  }
};
struct IdRange {
  uint64_t last = 0;       // Inclusive upper bound of this permanently reserved cluster-local range.
  uint64_t remaining = 0;  // Number of unused IDs ending at last. Zero denotes an empty range.
  static constexpr IdRange After(uint64_t high, uint64_t requested, uint64_t maximum = UINT64_MAX) {
    const auto count = high < maximum ? std::min(requested, maximum - high) : 0;
    return {high + count, count};
  }
  // Return the first of count consecutive IDs, or zero without consuming a partial span.
  constexpr uint64_t Take(uint64_t count = 1) {
    if (!count || remaining < count) return 0;
    const auto first = last - remaining + 1;
    remaining -= count;
    return first;
  }
};

struct BlobRecord {
  BlobState state;                        // Published Blob metadata.
  uint64_t expected_blob_size_bytes = 0;  // Retained-byte planning hint clamped to capacity. Zero selects the default.
  uint64_t staged_end = 0;       // Absolute EOF of the validated private prefix. Zero when no receipts are staged.
  IdRange reserved_chunk_ids;    // Unissued numeric IDs for this writer epoch. They have no target or physical binding.
  uint64_t owner = 0;            // Session ID currently holding write ownership.
  uint64_t epoch = 0;            // Monotonic writer generation.
  uint64_t next_index = 0;       // Next group index to allocate.
  uint64_t active = 0;           // Committed active group ID, zero when absent.
  uint32_t staged = 0;           // Leading grants with validated, privately checkpointed write receipts.
  bool private_writer = false;   // The owner may acknowledge data in its ordered grants before publication.
  std::vector<uint64_t> grants;  // Ordered private grants. The first may be the active tail already published by Sync.
  uint64_t prepared = 0;         // Private candidate group ID, zero when absent.
  bool deleted = false;          // Last name has been retired.
  bool recovering = false;       // Writer fencing and EOF recovery are in progress.
  // A pending destructive decision excludes new writers while CS evidence is collected.
  std::optional<StoreKey> pending;  // Receipt fulfilled by this fence. A replacing rename owns it under the source ID.
  uint64_t requested_end = 0;       // Requested boundary of the pending operation.
  uint64_t last_frozen_group = 0;   // Placement hint until the successor binds a fresh group.
  uint64_t ConfirmedEnd() const { return staged ? staged_end : state.sealed_prefix_end; }
};
enum class GroupState { Prepared, Active, Sealed, Retired, Detached };
struct SlotIncident {
  uint16_t slot = 0;             // Affected group slot.
  uint64_t task_id = 0;          // Persistent inspection or repair job.
  uint64_t first_failed_us = 0;  // First confirmed failure on the metastore clock in microseconds.
  // A fresh unit ID keeps retries and deferred cleanup distinct from every published incarnation.
  std::optional<ReplicaSlot> spare;  // Candidate replacement binding.
  ReplicaRevisions authority{};      // Revisions authorizing repair of this slot.
  std::string failed_spare_node;     // Previous failed spare to avoid on reselection.
  uint64_t avoid_until_us = 0;       // Metastore deadline for avoiding that spare in microseconds.
};
struct GroupRecord {
  uint64_t creation_tag = 0;                  // Token for discovering staged units created from this plan.
  BlobId blob{};                              // Owning logical Blob.
  GroupState state = GroupState::Prepared;    // Current placement lifecycle phase.
  SealedChunk chunk;                          // Layout, mapped length and authoritative seal data.
  uint64_t confirmed = 0;                     // Group-relative checked-in byte boundary.
  uint64_t last_request_sn = 0;               // Most recent accepted writer request sequence.
  uint64_t last_decision_revision = 0;        // Highest lifecycle revision issued by this logical group, zero if none.
  uint64_t source_revision = 0;               // Group-local decision that last changed the repair donor set.
  uint64_t isolated_slots = 0;                // Bitmask excluding physical slots from published routes.
  uint64_t binding_revision = 1;              // Revision of the current physical bindings.
  std::vector<SlotIncident> incidents;        // Sparse, at most one per slot.
  std::vector<bool> durable;                  // Durable seal evidence indexed by slot.
  uint64_t freeze_operation_id = 0;           // Token identifying the current freeze decision.
  std::optional<uint64_t> previous_redo_end;  // Previous common redo cut considered by recovery.
  uint64_t verify_task = 0;                   // Worker task validating the candidate UAW tail.
  std::optional<FrozenRange> seal_digest;     // Verified suffix used for conditional readmission.
  std::optional<VerifiedTail> verified_tail;  // Verified UAW equations for the adopted cut.
  // Keep one reusable physical work ticket per slot throughout a recovery.
  std::vector<uint64_t> fence_tasks;                            // Persistent fence-work IDs indexed by slot.
  std::vector<std::optional<FenceReceipt>> fences;              // Accepted freeze receipts indexed by slot.
  std::vector<std::optional<ReplicaObservation>> observations;  // Last direct CS observations indexed by slot.
  uint64_t installation_watches = 0;       // One durable post-install observation per physical slot.
  std::vector<uint64_t> repair_revisions;  // Most recent repair decision per slot.
  std::vector<uint64_t> delete_revisions;  // Conditional deletion decision per slot.
  // A private refill may finish an already published tail. Keep its newer receipt separate until publication.
  std::optional<TailProgress> staged_progress;
  void MarkSealed(uint64_t mapped, uint64_t now) {
    state = GroupState::Sealed;
    chunk.mapped_length = mapped;
    chunk.seal_length = confirmed;
    chunk.seal_revision = NextDecision();
    chunk.seal_time = now;
  }
  // Advance on the locked group and persist it with its work. Existing tickets remain valid against their own
  // action and slot revisions. Replacing a physical binding preserves this counter.
  uint64_t NextDecision() {
    if (last_decision_revision == UINT64_MAX)
      throw StoreFailure{{KYTESTORE_METADATA_LIMIT_EXCEEDED, "group decision revision exhausted"},
                         static_cast<int>(Table::Group),
                         chunk.plan.key.chunk_id};
    return ++last_decision_revision;
  }
  bool ValidDecisionRevisions() const {
    const auto issued = [this](uint64_t revision) { return revision <= last_decision_revision; };
    return issued(chunk.seal_revision) && issued(chunk.trim.revision) && issued(freeze_operation_id) &&
           issued(source_revision) && std::ranges::all_of(repair_revisions, issued) &&
           std::ranges::all_of(delete_revisions, issued);
  }
  ReplicaRevisions Revisions() const {
    return {blob.high,        chunk.plan.key.chunk_id, chunk.seal_revision,
            binding_revision, chunk.trim.revision,     source_revision};
  }
  // A nonzero delete revision on a sealed group retires this particular binding
  // at writer succession. The slot remains available for a verified replacement.
  bool RetiringBinding(size_t slot) const {
    return state == GroupState::Sealed && slot < delete_revisions.size() && delete_revisions[slot] != 0;
  }
};
enum class TaskState : uint8_t { Scheduled, Completed, AwaitingReconciliation };
struct TaskRecord {
  ReplicaWork work;      // Target, claim and typed work arguments.
  uint64_t expires = 0;  // Next eligible time or active claim expiry on the metastore clock.
  uint64_t target_failed_since_us =
      0;  // First direct failure, or handoff time for a parked Create probe, in store microseconds.
  TaskState state = TaskState::Scheduled;        // Only scheduled tasks enter the physical worker's due index.
  uint32_t failures = 0;                         // Number of failed attempts used for backoff.
  kytestore_status_t last_error = KYTESTORE_OK;  // Latest failure status available to the scheduler.
  std::string claim_owner{};  // MS worker incarnation granted this generation. Empty when queued, retained on success.
  bool Scheduled() const noexcept { return state == TaskState::Scheduled; }
  bool Completed() const noexcept { return state == TaskState::Completed; }
  bool ValidState() const noexcept {
    return Scheduled() || Completed() ||
           (state == TaskState::AwaitingReconciliation && work.Operation() == ReplicaWork::InspectCreation &&
            !work.target.replica.unique_id && !expires && claim_owner.empty() && failures && target_failed_since_us &&
            last_error != KYTESTORE_OK);
  }
};
struct DiskRecord {
  uint64_t session = 0;    // Current registration session of the disk.
  uint64_t report_sn = 0;  // Last accepted inventory report sequence.
  Digest report_digest{};  // Digest used to recognize replays of that report.
};
struct GcStateRecord {
  std::string worker;       // Process incarnation currently entitled to collect in this cluster.
  uint64_t generation = 0;  // Increments when another process acquires the lease.
  uint64_t expires_us = 0;  // Metastore time at which another worker may take over.
};
struct DiskInventoryRecord {
  uint64_t session = 0;      // Coordinator registration whose disk directory is being inspected.
  uint64_t generation = 0;   // Fences a late page reply after another MS acquired the disk.
  uint64_t lease_until = 0;  // Page claim expiry in metastore microseconds, zero between pages.
  uint64_t next_due = 0;     // Earliest next pass or failed-page retry in metastore microseconds.
  uint64_t started = 0;      // Metastore time when this bounded inventory walk began.
  uint64_t completed = 0;    // Start time of the last fully acknowledged walk on this disk.
  InventoryCursor cursor;    // Next stable slot and directory incarnation for the current pass.
};
struct OfflineScanRecord {
  Digest generation{};        // Digest of the ordered offline disk IDs and their policy revisions.
  uint64_t after = 0;         // Exclusive Group ID, or Session ID for a writer cursor.
  uint64_t blob = 0;          // Blob ID within the last visited writer Session.
  uint64_t disk_batch = 0;    // First sorted offline disk ordinal in the current indexed lookup.
  bool writers = false;       // Inspect live writer ownership after enumerating physical ticket targets.
  uint64_t ceiling = 0;       // Highest Group or Session ID when this phase began.
  uint64_t ceiling_blob = 0;  // Last Blob ID within the highest Session in the writer phase.
  uint64_t due_us = 0;        // Earliest repeat sweep on the metastore clock. New restrictions start a new pass.
  bool operator==(const OfflineScanRecord&) const = default;
};
struct CreationKeyRecord {
  std::array<uint8_t, 32> bytes{};  // Immutable cluster key for private Create tags, included in catalog backups.
};
struct RemovalIdentity {
  uint64_t blob = 0;                    // Cluster-local Blob ID if known.
  uint64_t group = 0;                   // Logical group ID if known.
  uint64_t task = 0;                    // Physical work ticket ID if applicable.
  uint64_t uid = 0;                     // Local Chunk incarnation at the time of deletion if known.
  uint64_t revision = 0;                // Physical decision revision if applicable.
  kytestore::ChunkServerTarget target;  // Node and disk for physical work when known.
};
// A transaction owns these diagnostics until its commit is confirmed. They never enter a catalog row.
class MetadataRemovalLog {
 public:
  void Add(const StoreKey&, const RemovalIdentity&, bool tombstone = false) noexcept;
  void Write(const Call&, bool collection) const noexcept;

 private:
  struct Entry {
    StoreKey key;             // Byte-exact key of the erased row or the logically deleted Blob.
    RemovalIdentity subject;  // Business identities known at the point of removal.
    bool tombstone;           // True for a final unlink, false for an actual row erasure.
  };
  std::vector<Entry> entries_;
  size_t dropped_ = 0;
};
// One overwriteable receipt per named lease. Its owner and expiry are in the lease row;
// only publishing can change the head between a renewal and its replay.
struct LeaseRenewalRecord {
  uint64_t fence = 0;     // Parent generation. A successor can start a fresh issuer and sequence.
  OperationId heartbeat;  // SDK issuer and increasing sequence, scoped to this grant.
  uint32_t ttl_ms = 0;    // Reusing a sequence must also repeat the original duration.
  BlobId head{};          // Pointer returned at the time this heartbeat was accepted.
};
struct LeaseHeadRecord {
  std::string parent;  // Namespace-local named lease protecting this slot.
  uint64_t fence = 0;  // Exact parent generation. A new grant must explicitly bind the slot.
  BlobId head{};       // Independent durable pointer, zero until the first successful publication.
};
// A slot advances independently. The ticket owns retries until completion. New byte
// decisions accumulate in the Group and need only a single pending marker.
struct TrimProgress {
  uint64_t task = 0;                   // Stable ID of the last attempt (including completed tickets).
  std::vector<DiscardedPages> issued;  // Cumulative full clusters submitted to that incarnation.
};
using StoreRow =
    std::variant<uint64_t, SessionRecord, BlobRecord, GroupRecord, OperationRecord, TaskRecord, DiskRecord,
                 GcStateRecord, DiskInventoryRecord, CreationKeyRecord, OfflineScanRecord, kytestore::BlobNamespace,
                 kytestore_lease_state_t, LeaseHeadRecord, LeaseRenewalRecord, TrimProgress>;
using StorePage = std::vector<std::pair<StoreKey, StoreRow>>;

struct BlobCreateRows {
  StorePage::value_type operation;  // Global operation identity, canonical argument digest and tentative decision.
  StorePage::value_type name;       // Exclusive Blob name mapped to the candidate Blob sequence.
  StorePage::value_type blob;       // Initial state of the empty Blob, keyed by its reserved sequence.
  StorePage::value_type alias;      // Reverse name binding used for listing and final removal.
};

// Stable allocator table key. Each kind has an independent 64-bit space within its cluster.
enum class IdKind : uint8_t {
  Blob = 0,             // Cluster-wide sequence in the lower 48 bits of a BlobId.
  Chunk = 1,            // Chunk Group IDs and all physical unit IDs, including replacement units.
  Task = 2,             // Durable maintenance ticket identity. Due time determines scheduling.
  Session = 3,          // Opaque client session identity. Writer epochs fence ownership.
  OperationIssuer = 4,  // Never-reissued prefix for one SDK instance in this physical cluster.
  Count                 // Exclusive bound for the stored kinds.
};
inline constexpr auto kIdNames =
    std::to_array<std::string_view>({"blob", "chunk", "task", "session", "operation_issuer"});
static_assert(kIdNames.size() == size_t(IdKind::Count));

// The store entry point selects isolation for point and range reads. Use the store clock for leases.
// Views returned by Find remain valid until that key is written or the transaction ends.
class Transaction {
 public:
  virtual ~Transaction() = default;
  // Reserve against this transaction's allocator row. The caller may publish the IDs only with its commit.
  virtual Status ReserveIds(IdKind, uint64_t count, IdRange&) = 0;
  virtual uint64_t NowMicros() const = 0;
  // True when the task row itself provides the due-time and Group membership indexes.
  virtual bool DerivedTaskIndexes() const { return false; }
  // Backends with a physical ticket target index return distinct candidate Group IDs in ascending order.
  // A missing index selects the portable MVCC Group scan. Each candidate is checked against the current binding.
  virtual std::optional<std::vector<uint64_t>> DiskGroups(std::span<const std::string_view>, uint64_t, uint64_t,
                                                          size_t) const {
    return std::nullopt;
  }
  virtual const StoreRow* Find(const StoreKey&) const = 0;
  // Both keys are inclusive. Reverse selects the last matching keys first.
  virtual StorePage Range(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse = false) const = 0;
  // Return a bounded due page. Stores with a Group bucket index push down the filter. On other stores
  // the claimant skips foreign Groups and advances its cursor over the entire returned page.
  virtual StorePage ReadyPage(const StoreKey& first, const StoreKey& last, size_t limit,
                              std::optional<unsigned> /*bucket*/) const {
    return Range(first, last, limit);
  }
  // A claimant without a cursor can choose any bounded subset of due work. A backend may use
  // advisory discovery, but must fence each selected key with the validated ticket through commit.
  // A cursor-based sweep continues to use the ordered ReadyPage contract above.
  virtual StorePage ReadyCandidates(const StoreKey& through, size_t limit) const {
    return ReadyPage({Table::Ready}, through, limit, std::nullopt);
  }
  // Query catalog keys on one snapshot. Missing Groups are expected during physical inventory.
  virtual std::vector<bool> ExistingKeys(std::span<const StoreKey> keys) const {
    std::vector<bool> found;
    found.reserve(keys.size());
    for (const auto& key : keys) found.push_back(Find(key) != nullptr);
    return found;
  }
  // Read one bounded batch in caller order. The SQL backend fetches all bodies in one query.
  virtual std::vector<GroupRecord> ReadGroups(std::span<const uint64_t> ids) const {
    std::vector<GroupRecord> groups;
    groups.reserve(ids.size());
    for (auto id : ids) groups.push_back(Required<GroupRecord>({Table::Group, id}));
    return groups;
  }
  // Prefetch either ordered head slots or a named grant followed by its heartbeat receipt.
  // Fresh bindings must win an exclusive insert. A locked grant also serializes updates to its
  // receipt, so both can be upserted together even on the first heartbeat.
  virtual void PrefetchLeaseRows(std::span<const StoreKey>) const {}
  virtual void SaveLeaseRows(StorePage fresh, StorePage existing) {
    for (const auto& [key, row] : fresh)
      if (!InsertIfAbsent(key, row)) throw StoreFailure{{KYTESTORE_BUSY, "concurrent lease head claim"}};
    for (auto& [key, row] : existing) Put(std::move(key), std::move(row));
  }
  virtual void Put(StoreKey, StoreRow) = 0;
  // The caller holds the Session row. Close it and move its expiry ticket to GC only if no Blob still
  // owns the lease. A shared Session remains live. The last grant expiry is the earliest removal time.
  virtual bool CloseIdleSession(uint64_t id, const SessionRecord&);
  // A store may retire closed Sessions from this locked GC lease's due page in bulk. Remove only
  // proven completions from the page. All remaining candidates take the individual validation path.
  virtual size_t CollectIdleSessions(StorePage&) { return 0; }
  // Move a locked session-expiry or GC job and its progress together. Its old due time is the
  // concurrency witness. Stores with a natural object key update the existing scheduling row.
  virtual void RescheduleCatalog(const StoreKey& old_key, const StoreKey& new_key, uint64_t progress) {
    if (!Find(old_key)) throw StoreFailure{{KYTESTORE_CONFLICT, "catalog task schedule changed"}};
    if (old_key != new_key) Erase(old_key);
    Put(new_key, progress);
  }
  // Persist a bounded batch of groups whose identity and current state the caller locked and validated.
  virtual void SaveGroups(std::vector<GroupRecord> groups) {
    for (auto& g : groups) {
      const StoreKey key{Table::Group, g.chunk.plan.key.chunk_id};
      Put(key, std::move(g));
    }
  }
  // Publish the task and its schedule atomically. With a batch, removals are flushed before upserts.
  // A null predecessor creates the Group membership. A terminal predecessor may be reopened in place.
  void SaveTask(const TaskRecord* previous, TaskRecord next, StorePage* upserts = nullptr,
                std::vector<StoreKey>* removals = nullptr);
  bool CanCollectTask(const TaskRecord&) const;
  void EraseTask(const StoreKey& member, const RemovalIdentity&);
  // Batch maintenance ticket I/O. Each removed Ready key is logged after commit.
  // With skip_busy, return the subset held by competing writers, in key order. A missing
  // claim dependency indicates catalog corruption. Receipt callers perform their own stale-ticket checks.
  virtual std::vector<StoreKey> PrefetchWorkRows(Table, std::span<const StoreKey>, bool skip_busy = false) const {
    return {};
  }
  virtual void PutWorkRows(StorePage rows) {
    for (auto& [key, row] : rows) Put(std::move(key), std::move(row));
  }
  virtual void EraseReady(std::span<const StoreKey> keys) {
    for (const auto& key : keys) Erase(key);
  }
  // A fresh decision may overlap its exact-key uniqueness check with the business reads. The final
  // decision and every business mutation are published by the same transaction, or all are discarded.
  virtual void PrepareDecision(const StoreKey&) {}
  // Start an optional Group read in this snapshot. A stale hint must never be decoded or
  // treated as a dependency unless the authoritative lookup actually asks for that Group.
  virtual void HintReadGroup(uint64_t /*group*/) const {}
  // Overlap Blob, Session and clock reads at this transaction's version. Group preparation also knows
  // the predecessor and candidate. Only consumed rows contribute read conflicts or decoding errors.
  virtual void HintWriterInputs(BlobId, uint64_t /*session*/, const std::optional<ChunkKey>& /*previous*/ = {},
                                const std::optional<ChunkKey>& /*candidate*/ = {}) const {}
  virtual bool InsertDecision(const StoreKey& key, const OperationRecord& result) {
    return InsertIfAbsent(key, result);
  }
  // Claim a unique key without changing its current owner. A false result retains the existing row.
  virtual bool InsertIfAbsent(const StoreKey& key, const StoreRow& row) {
    if (Find(key)) return false;
    Put(key, row);
    return true;
  }
  // Every key must be new. An allocator collision aborts the whole catalog transaction.
  virtual void InsertNew(StorePage rows) {
    for (const auto& [key, row] : rows)
      if (!InsertIfAbsent(key, row))
        throw StoreFailure{
            {KYTESTORE_CORRUPTION, "new catalog key already exists"}, int(key.table), key.owner, key.index};
  }
  // Discovery is advisory. Callers must revalidate each key in a writing transaction.
  // Encoded bodies decoded by this transaction. Used to yield after a large historical record.
  virtual size_t ReadBytes() const { return 0; }
  virtual std::vector<StoreKey> Keys(const StoreKey& first, const StoreKey& last, size_t limit,
                                     bool reverse = false) const;
  void Erase(const StoreKey&, const RemovalIdentity& = {});
  // Remove exact Group or Mapping keys belonging to an already validated Blob mutation. Missing keys are
  // idempotent. Each existing row retains its own post-commit audit entry, including the owning Blob ID.
  virtual void EraseGroupKeys(std::span<const StoreKey> keys, uint64_t blob) {
    for (const auto& key : keys) Erase(key, {blob});
  }
  void LogicalRemoval(uint64_t blob);
  void DiscardWrites();
  MetadataRemovalLog TakeRemovalLog() noexcept { return std::move(removals_); }

  template <class T>
  const T* Get(const StoreKey& key) const {
    const auto* row = Find(key);
    if (!row) return nullptr;
    if (const auto* value = std::get_if<T>(row)) return value;
    throw StoreFailure{{KYTESTORE_CORRUPTION, "unexpected MS record type"}, int(key.table), key.owner, key.index};
  }
  template <class T>
  const T& Required(const StoreKey& key) const {
    if (const auto* value = Get<T>(key)) return *value;
    throw StoreFailure{{KYTESTORE_CORRUPTION, "referenced MS record is missing"}, int(key.table), key.owner, key.index};
  }

 protected:
  void RecordErase(const StoreKey& key, const RemovalIdentity& subject) { removals_.Add(key, subject); }
  virtual bool RemoveRow(const StoreKey&) = 0;
  virtual void RollbackWrites() = 0;

 private:
  MetadataRemovalLog removals_;
};
class MetadataStore {
 public:
  // ClaimWork only selects due tickets and changes their claims. It may skip busy tickets and observe
  // concurrent enqueues on the next poll. WriterPublication serializes private grants and confirmed writer
  // barriers on their owning rows.
  enum class Access {
    Read,
    Write,
    ReadMap,
    ClaimWork,
    WorkResult,
    UnitReceipts,
    CatalogMaintenance,
    GcRead,
    GcWrite,
    GcPage,
    WriterPublication
  };
  static constexpr bool Writable(Access access) {
    return access == Access::Write || access == Access::WorkResult || access == Access::ClaimWork ||
           access == Access::UnitReceipts || access == Access::CatalogMaintenance || access == Access::GcWrite ||
           access == Access::WriterPublication || access == Access::GcPage;
  }
  static constexpr bool Collection(Access access) {
    return access == Access::GcRead || access == Access::GcWrite || access == Access::GcPage;
  }
  virtual ~MetadataStore() = default;
  // Persistent providers override these role-specific schema operations.
  virtual Status ApplySchema() { return {KYTESTORE_UNSUPPORTED, "store does not manage a schema"}; }
  virtual Status CheckSchema() { return {KYTESTORE_UNSUPPORTED, "store does not manage a schema"}; }
  // Foreground, physical-work and catalog-maintenance pool snapshots, in that order.
  virtual std::array<metastore::PoolStats, 3> PoolStats() const { return {}; }
  // Commit the cluster high-water mark before exposing the range. On any failure the output is empty.
  virtual Status ReserveIds(const Call&, IdKind, uint64_t count, IdRange&) = 0;
  // Atomically publish the four fresh CreateBlob records. An empty result guarantees no effect and asks the
  // service to resolve claims in its ordinary transaction (also the default for stores without this primitive).
  virtual std::optional<Status> TryCreateBlob(const Call&, const BlobCreateRows&) { return std::nullopt; }
  // One store belongs to one cluster. Invoke the callback at most once per call.
  // Failed callbacks and pre-commit failures roll back. A lost commit reply is OutcomeUnknown.
  virtual Status Run(const Call&, bool writable, const std::function<Status(Transaction&)>&) = 0;
  // True when ReadOne checks the primary and schema more cheaply than opening a full read transaction.
  virtual bool PreferPointReads() const { return false; }
  // Read one catalog key from a single authoritative snapshot. Absence is valid only after the read succeeds.
  virtual Status ReadOne(const Call& c, const StoreKey& key, std::optional<StoreRow>& out) {
    out.reset();
    std::optional<StoreRow> found;
    auto s = Run(c, false, [&](Transaction& tx) -> Status {
      if (const auto* row = tx.Find(key)) found = *row;
      return {};
    });
    if (s.ok()) out = std::move(found);
    return s;
  }
  // GC discovery uses dedicated, bounded capacity. Its destructive decisions remain serializable.
  virtual Status Background(const Call& c, bool writable, const std::function<Status(Transaction&)>& fn) {
    return Run(c, writable, fn);
  }
  // Hold the cluster collector lease while discovering due jobs and deleting immutable closed Sessions.
  // Structural Blob and Group decisions use their own serializable Background transactions.
  virtual Status RunGcPage(const Call& c, const std::function<Status(Transaction&)>& fn) {
    return Background(c, true, fn);
  }
  // Only existing tickets and their exact Group keys are touched. Hold exclusive locks through acknowledgement.
  virtual Status RunUnitReceipts(const Call& c, const std::function<Status(Transaction&)>& fn) {
    return Run(c, true, fn);
  }
  // Advisory load sample. A physical coordinator can slow new claims while foreground connections are occupied.
  virtual bool ForegroundBusy() const { return false; }
  virtual void Metrics(protocol::OpenMetricsCounters&) const {}
  virtual Status RunCatalogMaintenance(const Call& call, const std::function<Status(Transaction&)>& action) {
    return Run(call, true, action);
  }
  virtual Status RunWorkResult(const Call& call, const std::function<Status(Transaction&)>& action) {
    return Run(call, true, action);
  }
  virtual Status RunWorkClaim(const Call& c, const std::function<Status(Transaction&)>& fn) { return Run(c, true, fn); }
  // Resolve the Blob, mapping and groups from one committed catalog view for the entire read.
  virtual Status ReadMapSnapshot(const Call& c, const std::function<Status(Transaction&)>& fn) {
    return Run(c, false, fn);
  }
  // A fresh writer publication holds the operation key, Blob, session and existing Groups through commit.
  // The callback must roll back in full when any publication precondition fails.
  virtual Status RunWriterPublication(const Call& c, const std::function<Status(Transaction&)>& fn) {
    return Run(c, true, fn);
  }
};

class ChunkControlClient : public ReplicaInspectionClient {
 public:
  virtual void ConnectionMetrics(protocol::OpenMetricsCounters&) const {}
  virtual Status InspectTail(const Call&, const ChunkPlan&, uint64_t& upper_bound) = 0;
  // Validate the plan/instance at the CS. For an unbound instance, verify its persisted
  // creation plan before acting. Physical effects must be idempotent across claim generations.
  virtual Status ApplyWork(const Call&, const ReplicaWork&, WorkEvidence&) = 0;
  // Each set bit proves the exact decision at that index was durably sealed on the bound disk.
  // Adapters without batch transport can execute the same claimed decisions through ApplyWork.
  virtual Status SealBatch(const Call&, const ReplicaSlot&, std::span<const kytestore::protocol::DiskSeal>, uint64_t&) {
    return {KYTESTORE_UNSUPPORTED};
  }
};
}  // namespace kyte::meta
