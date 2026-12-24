#pragma once
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <list>
#include <map>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "chunkserver/chunk_result.h"
#include "chunkserver/chunk_types.h"
#include "chunkserver/disk_space.h"
#include "chunkserver/io_metrics.h"
#include "chunkserver/metadata_budget.h"
#include "chunkserver/reclaim_queue.h"
#include "chunkserver/repair_bandwidth.h"
#include "common/crc32c.h"
#include "common/memory.h"
#include "common/system_util.h"
#include "protocol/chunk_inventory.h"
#include "service/chunkserver_options.h"

namespace kyte::v2::local {
// Only lifecycle changes persist. Data append updates the directory in memory.
class ChunkLifecycle {
 public:
  virtual ~ChunkLifecycle() = default;
  virtual uint64_t LastChunkJournalSn() const { return 0; }
  virtual Result AdmitChange() const { return {}; }
  virtual Result Persist(std::uint64_t id, ChunkState& state) = 0;
  virtual Result Install(uint64_t, ChunkState&) {
    return {Code::kUnsupported, "replica installation journal unavailable"};
  }
  virtual Result Replace(uint64_t, uint64_t, ChunkState&) {
    return {Code::kUnsupported, "chunk replacement journal unavailable"};
  }
  virtual Result PhysicalDelete(uint64_t, uint64_t) { return {Code::kUnsupported, {}}; }
};
class LocalKV {
 public:
  virtual ~LocalKV() = default;
  virtual Result Get(std::uint64_t id, ChunkState& state) = 0;
  // Atomic replacement: on failure the old value must remain unchanged.
  virtual Result Put(std::uint64_t id, const ChunkState& state) = 0;
  virtual Result PrepareCreate(std::uint64_t id) = 0;
  virtual void CancelCreate(std::uint64_t id) noexcept = 0;
  virtual Result EraseDeleted(uint64_t, uint64_t) { return {Code::kUnsupported, {}}; }
  virtual Result Inventory(const kytestore::protocol::InventoryCursor&, uint32_t,
                           kytestore::protocol::ChunkInventoryPage&) {
    return {Code::kUnsupported, "directory inventory unavailable"};
  }
  virtual MetadataStats Metadata() const { return {}; }
  virtual void InvalidateSnapshot() noexcept {}
};
// Owner-confined hash directory. Methods never yield, do IO, or lock an OS
// mutex. Concurrent Photon fibers are safe only on the creating OS thread.
// Values are copied: callers cannot retain hash iterators across a fiber yield.
// Stable deque slots provide bounded snapshot cursors. Only unpublished slots
// and durably released tombstone slots may be reused.
class MemoryLocalKV final : public LocalKV {
 public:
  explicit MemoryLocalKV(std::size_t reserve_records = 4096, MetadataBudget* budget = nullptr);
  ~MemoryLocalKV() override { budget_->ReturnRecords(index_.size()); }
  MemoryLocalKV(const MemoryLocalKV&) = delete;
  MemoryLocalKV& operator=(const MemoryLocalKV&) = delete;
  Result Get(std::uint64_t id, ChunkState& state) override;
  Result Put(std::uint64_t id, const ChunkState& state) override;
  Result PrepareCreate(std::uint64_t id) override;
  void CancelCreate(std::uint64_t id) noexcept override;
  Result Inventory(const kytestore::protocol::InventoryCursor& cursor, uint32_t limit,
                   kytestore::protocol::ChunkInventoryPage& out) override;
  MetadataStats Metadata() const override;
  Result EraseDeleted(uint64_t id, uint64_t delete_chunk_journal_sn) override;
  bool HasBrokenChunks() const {
    return states_[size_t(ChunkStatus::BrokenReadOnly)] || states_[size_t(ChunkStatus::BrokenNotAvailable)];
  }
  std::optional<KVRecord> NextScrubCandidate(size_t& cursor, size_t limit, bool broken) const;
  void RecordPhysicalUsage(std::optional<uint64_t> bytes) { physical_used_bytes_ = bytes; }
  MetadataBudget& Budget() const { return *budget_; }
  // Startup-only: adopt an entirely validated directory without copying records.
  void Adopt(MemoryLocalKV& candidate);
  void InvalidateSnapshot() noexcept override { snapshot_valid_ = false; }
  bool SnapshotValid() const noexcept { return snapshot_valid_; }
  void ObserveWritableLengths(std::span<KVRecord> records) const noexcept;
  std::size_t SnapshotLimit() const;
  bool HasPendingRecovery() const { return recovery_pending_ || reclaim_pending_; }
  std::optional<uint64_t> NextRecoveryCandidate(size_t& cursor, size_t limit) const;
  Result CopyBatch(std::size_t& cursor, std::size_t limit, std::size_t batch, std::vector<KVRecord>& output) const;

 private:
  bool IsOwner() const noexcept;
  void FreeSlot(size_t slot) noexcept;
  const std::thread::id owner_;
  MetadataBudget local_budget_;
  MetadataBudget* budget_;
  std::unordered_map<std::uint64_t, std::size_t, std::hash<uint64_t>, std::equal_to<uint64_t>,
                     MetadataAllocator<std::pair<const uint64_t, size_t>>>
      index_;
  // A cancelled slot has version=0 and stores the free-list link in its unused
  // ID field. No additional per-record storage is needed for Create rollback.
  std::deque<KVRecord, MetadataAllocator<KVRecord>> records_;
  LogicalSpaceTotals logical_space_;
  unsigned __int128 reclaim_bytes_ = 0;  // Sum of pending tombstone lengths, including saturated gauge excess.
  std::optional<uint64_t> physical_used_bytes_;
  size_t free_head_ = SIZE_MAX, preparing_ = 0, committed_ = 0, recovery_pending_ = 0, reclaim_pending_ = 0;
  std::array<uint64_t, KYTESTORE_CHUNK_STATE_COUNT> states_{};
  bool snapshot_valid_ = true;
  uint64_t inventory_incarnation_ = 0;  // Created lazily on the owner thread, invalidated on directory replacement.
};
class ChunkFS {
 public:
  virtual ~ChunkFS() = default;
  virtual Result Close() { return {}; }
  // Startup candidates are discovered from the validated directory. The owner
  // also registers unpublished stages and retired objects before journal commit.
  std::set<ChunkObjectKey> repair_garbage;
  // A canonical object absent from the directory needs positive proof of an empty Create.
  virtual Result VerifyGarbage(ChunkObjectKey, bool empty_create) {
    return empty_create ? Result{Code::kConflict, "unidentified create object"} : Result{};
  }
  Result DiscoverRepairObject(LocalKV& directory, ChunkObjectKey key);
  bool HasRepairGarbage(uint64_t id) const {
    const auto it = repair_garbage.lower_bound(ChunkObjectKey{id});
    return it != repair_garbage.end() && it->id == id;
  }
  // Owner-thread only. All pages submitted by one Append use the returned SN.
  Result NextWriteSeqSn(uint64_t& sn) {
    if (last_write_seq_sn_ >= write_seq_limit_) {
      auto result = ExtendWriteSequence();
      if (!result.ok()) return result;
    }
    sn = ++last_write_seq_sn_;
    return {};
  }
  // Exclusive creation. Never overwrite an existing physical chunk.
  virtual Result Create(ChunkObjectKey id, ChunkCreateProfile options = {}, uint64_t unique_id = 0) = 0;
  // Physical object and mapping must be durable before the Create journal record.
  virtual Result CreateDurable(ChunkObjectKey id, ChunkCreateProfile options, uint64_t unique_id) {
    auto result = Create(id, options, unique_id);
    return result.ok() ? SyncCreated(id) : result;
  }
  virtual ChunkCreateProfile DefaultCreateOptions(uint64_t capacity) const { return {capacity, false}; }
  virtual Result EnsureLength(ChunkObjectKey, uint64_t) { return {}; }
  virtual Result AuditMappings(MemoryLocalKV&, const std::atomic<bool>&, BlobAuditStats&) {
    return {Code::kUnsupported, {}};
  }
  virtual Result Recover(MemoryLocalKV&, RecoveryStats&) { return {Code::kInvalidArgument, "recovery unsupported"}; }
  // Inspect one known object. Local read or recovered-footer sync errors can be
  // retried. Deleted objects only need a presence check during startup.
  // Only use this classification for a storage completion. The same status can
  // describe a transport failure at an RPC boundary.
  static constexpr bool IsDeviceIoError(Code code) noexcept {
    return code == Code::kIoError || code == Code::kIoTimeout;
  }
  virtual bool DeviceFailure(Code) const { return false; }
  virtual Result InspectChunk(uint64_t, ChunkState&, RecoveryStats&, bool& retryable_io,
                              ChunkInspection = ChunkInspection::Recover) {
    retryable_io = false;
    return {Code::kUnsupported, "chunk inspection unsupported"};
  }
  virtual Result InspectForRecovery(uint64_t id, ChunkState& state, RecoveryStats& stats, bool& retryable,
                                    ChunkInspection mode) {
    return InspectChunk(id, state, stats, retryable, mode);
  }
  void SetRecoveryIoTimeout(uint64_t timeout_us) { recovery_io_timeout_us_ = timeout_us; }
  IoDeadline RecoveryIoDeadline(IoDeadline job) const { return job.Capped(recovery_io_timeout_us_); }
  // Persist the object and its mapping before publishing Create or a repaired object.
  virtual Result SyncData(ChunkObjectKey) { return {Code::kUnsupported, "data flush unsupported"}; }
  virtual Result SyncCreated(ChunkObjectKey) { return {Code::kInvalidArgument, "lifecycle durability unsupported"}; }
  virtual Result Seal(ChunkObjectKey, std::uint64_t, std::uint64_t, std::uint64_t) {
    return {Code::kInvalidArgument, "seal unsupported"};
  }
  virtual Result Delete(ChunkObjectKey) { return {Code::kInvalidArgument, "delete unsupported"}; }
  virtual Result Trim(ChunkObjectKey, std::uint64_t, std::uint64_t) {
    return {Code::kInvalidArgument, "discard unsupported"};
  }
  // The caller holds the Chunk guard until the entire batch is durable. A replay of
  // already released clusters must still complete the backend durability barrier.
  virtual Result TrimClusters(ChunkObjectKey, std::span<const DiscardedPages>) {
    return {Code::kUnsupported, "cluster release unsupported"};
  }
  // Both bounds exclude the header. Check the sealed payload before taking the
  // guard and the backing object's geometry before the first destructive IO.
  static Result ValidateTrimPages(std::span<const DiscardedPages> pages, uint64_t full_pages, uint64_t interior_pages,
                                  bool clusters);
  // Transfer exactly one full physical page or return an error.
  virtual Result ReadPage(ChunkObjectKey id, std::uint64_t index, Page& page, IoTrace* trace = nullptr) = 0;
  virtual Result WritePage(ChunkObjectKey id, std::uint64_t index, const Page& page, IoTrace* trace = nullptr) = 0;
  virtual std::size_t BatchPages() const { return 1; }
  std::size_t BoundedBatchPages() const {
    return std::clamp(BatchPages(), std::size_t{1}, ChunkStoreOptions::kMaxIoBatchPages);
  }
  virtual void SetIdlePollUs(uint32_t) {}
  virtual IoResourceMetrics GetIoResources() const { return {}; }
  // In-memory test backends have no physical capacity. Disk backends report errors explicitly.
  virtual Result GetDiskAllocation(DiskAllocationSpace& space) const {
    space = {};
    return {};
  }
  virtual std::optional<uint64_t> PhysicalUsedBytes() const { return {}; }
  virtual Result AcquirePages(std::size_t count, PageBuffer& output, IoTrace* trace = nullptr);
  // All-or-nothing request allocation. Never waits while holding partial loans.
  // The default allocator serves a request in one contiguous block. Pool backends can impose a smaller maximum.
  virtual size_t RequestBlockPages() const { return SIZE_MAX; }
  virtual Result AcquireBuffer(uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace = nullptr);
  virtual Result ReadPages(ChunkObjectKey id, std::uint64_t index, std::span<Page> pages, IoTrace* trace = nullptr,
                           IoDeadline deadline = {});
  // A batch can lend a subspan of a live request block. Preserve its base for DMA ownership checks.
  virtual Result ReadPageSlice(ChunkObjectKey id, uint64_t index, std::span<Page> block, size_t skip, IoTrace* trace,
                               IoDeadline deadline) {
    if (skip >= block.size()) return {Code::kInvalidArgument, "empty page slice"};
    return ReadPages(id, index, block.subspan(skip), trace, deadline);
  }
  virtual Result WritePages(ChunkObjectKey id, std::uint64_t index, std::span<const Page> pages,
                            IoTrace* trace = nullptr, IoDeadline deadline = {});

 protected:
  uint64_t recovery_io_timeout_us_ = RuntimeDefaults::kRecoveryIoTimeoutUs;
  explicit ChunkFS(uint64_t startup_ns = kytestore::SystemUtil::ProcessStartUnixNanos()) noexcept
      : last_write_seq_sn_(startup_ns ? startup_ns - 1 : 0) {}
  void RestoreWriteSeqLimit(uint64_t durable_limit) noexcept {
    last_write_seq_sn_ = std::max(last_write_seq_sn_, durable_limit);
    write_seq_limit_ = durable_limit;
  }
  Result StartWriteSequence(uint64_t durable_limit) {
    RestoreWriteSeqLimit(durable_limit);
    return ExtendWriteSequence();
  }
  virtual Result PersistWriteSeqLimit(uint64_t) { return {Code::kUnsupported, "volatile write sequence exhausted"}; }

 private:
  Result ExtendWriteSequence();
  uint64_t last_write_seq_sn_;             // The startup floor until the first Append issues an SN.
  uint64_t write_seq_limit_ = UINT64_MAX;  // Volatile stores need no durable reservation.
  bool reserving_write_seq_ = false;
};

// Owner-thread API. Caller serializes Create/Append/Seal/Delete per Chunk. Readers may
// overlap each other and append, on this same owner only. No OS mutex is used.
// Every nonempty append writes its padded tail to ChunkFS. Cache is disposable.
// An uncertain tail prevents further writes until recovery. Published data stays readable.
// Default state is volatile: ACK means IO completion, NOT durable persistence.
// Recovery reopens only authoritative, validated Writable/Sealed files.
// Recovered lengths are observed bytes, not exact data-ACK boundaries.
// Injected LocalKV must be owner-thread, nonblocking and process-local for now.
class LocalChunkStore {
 public:
  LocalChunkStore(LocalKV& kv, ChunkFS& fs, std::uint64_t max_chunk_bytes = ChunkStoreOptions{}.max_chunk_bytes,
                  std::size_t tail_cache_bytes = ChunkStoreOptions{}.tail_cache_bytes);
  explicit LocalChunkStore(ChunkFS& fs, std::size_t tail_cache_bytes = ChunkStoreOptions{}.tail_cache_bytes,
                           std::uint64_t max_chunk_bytes = ChunkStoreOptions{}.max_chunk_bytes);
  LocalChunkStore(const LocalChunkStore&) = delete;
  LocalChunkStore& operator=(const LocalChunkStore&) = delete;
  LocalChunkStore(LocalChunkStore&&) = delete;
  LocalChunkStore& operator=(LocalChunkStore&&) = delete;
  // Tail and reader drains, journal waits, checksum work and repair throttling share these callbacks.
  // Suspend the calling coroutine without migrating it or blocking the owner OS thread.
  void SetCooperativeYield(void (*yield)(), void (*sleep)(uint64_t) = nullptr) noexcept {
    cooperative_yield_ = yield;
    bandwidth_.SetWait(sleep, yield);
  }
  std::size_t CachedTailBytes() const noexcept { return *resident_tail_pages_ * kPageBytes; }
  Result Inventory(const kytestore::protocol::InventoryCursor& cursor, uint32_t limit,
                   kytestore::protocol::ChunkInventoryPage& out) {
    if (IsFenced()) return {Code::kJournalUnavailable, "directory lifecycle is fenced"};
    return kv_->Inventory(cursor, limit, out);
  }
  unsigned FreeSpacePercent() const;
  bool AcceptsNewGroups() const;
  Result AttachDisk(DiskSpace&, uint64_t);
  void RefreshDisk(uint64_t release = 0);
  bool IsFenced() const noexcept { return lifecycle_failed_; }
  void ConfigureRepair(const ChunkRepairOptions& options) {
    bandwidth_.Configure(options.io_mib_per_second);
    repair_options_ = options;
  }
  RepairBandwidth& RepairBudget() { return bandwidth_; }
  void SetLifecycle(ChunkLifecycle* lifecycle) noexcept { lifecycle_ = lifecycle; }
  void SetStopWritingCapacityRate(unsigned percent) { stop_writing_capacity_rate_ = percent; }
  IoResourceMetrics GetIoResources(bool include_disk_allocation = true) const;
  TrimReadMetrics GetTrimReadMetrics() const noexcept;
  Code CheckAppendTarget(uint64_t id, uint64_t unique_id, uint64_t expect_offset, AppendObservation& observation);
  Result Create(std::uint64_t id, ChunkCreateProfile options = {}, uint64_t* created_uid = nullptr);
  Result Seal(std::uint64_t id, std::uint64_t uid, std::uint64_t seal_time);
  Result SyncChunk(uint64_t id, uint64_t uid, uint64_t end);
  Result FreezeChunk(uint64_t id, uint64_t unique_id, ChunkFreezeToken token, ChunkInfo& observation);
  Result FinalizeSeal(uint64_t id, uint64_t unique_id, SealTarget target, uint64_t& observed,
                      ChunkFreezeToken token = {});
  Result SealAt(uint64_t id, uint64_t uid, uint64_t expected_eof, uint64_t seal_time, uint64_t& actual_eof);
  Result Delete(std::uint64_t id, std::uint64_t unique_id);
  // Discard full payload pages, preserving length and the final data page.
  Result TrimClusters(uint64_t id, uint64_t unique_id, std::span<const DiscardedPages> pages);
  Result Trim(std::uint64_t id, std::uint64_t unique_id, std::uint64_t offset, std::uint64_t length);
  Result Append(std::uint64_t id, uint64_t unique_id, std::uint64_t expect_offset, std::string_view data,
                IoTrace* trace = nullptr);
  Result PrepareBuffer(uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace = nullptr);
  size_t RequestBlockPages() const { return fs_.RequestBlockPages(); }
  // Caller serializes writers and verifies the whole request CRC before Append.
  Result Append(uint64_t id, uint64_t unique_id, ChunkBuffer& input, IoTrace* trace = nullptr, IoDeadline deadline = {},
                bool grouped = false, uint64_t* assigned_offset = nullptr, AppendObservation* observation = nullptr);
  // Exact read: past-EOF is an error; output is cleared on every error.
  Result Read(std::uint64_t id, std::uint64_t offset, std::size_t length, std::string& output, IoTrace* trace = nullptr,
              IoDeadline deadline = {});
  struct ReadPagesLoan {
    std::span<Page> block;  // Live batch allocation starting at its base. Must outlive output and network send.
    size_t skip;            // First page assigned to this range. Other concurrent reads own disjoint slices.
  };
  Result Read(uint64_t id, uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace = nullptr,
              IoDeadline deadline = {}, uint64_t uid = 0, ReadPagesLoan loan = {});
  Result Stat(std::uint64_t id, ChunkState& state);
  Result MarkReadOnly(uint64_t id, uint64_t unique_id, uint64_t observed_eof);
  Result GetInfo(std::uint64_t id, ChunkInfo& info, uint64_t creation_tag = 0);
  Result RetryRecovery(uint64_t id);
  Result ReclaimRepairObjects();
  void OnRepairGarbage(std::function<void()> notify) { notify_repair_garbage_ = std::move(notify); }
  Result ReplicaInfo(uint64_t id, ChunkState& state);
  Result OpenReplicaView(uint64_t id, ChunkState& state);
  void CloseReplicaView(uint64_t id) noexcept;
  Result ReadReplicaRange(uint64_t id, uint64_t uid, uint64_t offset, size_t length, ChunkBuffer& data,
                          uint64_t& previous_sn, IoTrace* trace, IoDeadline deadline);
  bool RepairMutationBlocked(uint64_t id) const {
    return repair_target_ == id || source_views_.contains(id) || sealing_.contains(id);
  }
  Result ReclaimDeleted(uint64_t id);

 private:
  Result TrimPages(uint64_t id, uint64_t unique_id, std::span<const DiscardedPages> pages, bool clusters);
  friend class ChunkRecovery;
  ReclaimQueue recent_deletes_;  // Optional first attempts, validated again on the partition owner.
  friend class ChunkRepairer;
  friend class ChunkScrubber;
  ChunkRepairOptions repair_options_;
  RepairBandwidth bandwidth_;
  // Intrusive owner-local list. Lifecycle and repair operations check for active mutations across yields.
  struct Mutation {
    LocalChunkStore& store;        // Catalog receiving this mutation.
    uint64_t id;                   // Logical Chunk whose record is changing.
    Mutation* next;                // Next older active mutation on this owner.
    Mutation* previous = nullptr;  // Next newer active mutation, or null at the head.
    Mutation(LocalChunkStore& store, uint64_t id) : store(store), id(id), next(store.mutations_) {
      if (next) next->previous = this;
      store.mutations_ = this;
    }
    ~Mutation() {
      if (previous)
        previous->next = next;
      else
        store.mutations_ = next;
      if (next) next->previous = previous;
    }
  };
  Mutation* mutations_ = nullptr;
  bool HasMutation(uint64_t id) const noexcept {
    for (auto* m = mutations_; m; m = m->next)
      if (m->id == id) return true;
    return false;
  }
  std::set<uint64_t> sealing_;
  struct SealGuard {
    std::set<uint64_t>& active;  // Set tracking in-progress seal operations.
    uint64_t id;                 // Chunk whose seal reservation is held.
    SealGuard(LocalChunkStore& store, uint64_t chunk) : active(store.sealing_), id(chunk) { active.insert(id); }
    ~SealGuard() { active.erase(id); }
  };
  std::optional<uint64_t> repair_target_;
  std::map<uint64_t, size_t> source_views_;
  bool publishing_repair_ = false, reclaiming_repair_ = false;
  std::optional<ChunkObjectKey> reclaim_cursor_, reclaiming_object_;
  std::function<void()> notify_repair_garbage_;
  struct TailSnapshot;
  struct PendingTail;
  struct WriteReservation;
  struct CachedPage;
  struct CachedTail {
    std::uint64_t length;                    // Logical Chunk length covered by the cached tail.
    std::shared_ptr<CachedPage> page;        // Retained tail data page.
    std::list<std::uint64_t>::iterator lru;  // Position in the cache eviction list.
  };
  Result ReadData(uint64_t id, uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace, IoDeadline deadline,
                  bool repair_source, uint64_t uid = 0, ReadPagesLoan loan = {});
  // Zero for non-read operations. A failed merged lookup rejects every range in its request.
  Result Load(std::uint64_t id, ChunkState& state, size_t read_ranges = 0);
  bool ReadUnavailable(uint64_t id) const;
  Result ClassifyFailure(uint64_t id, const ChunkState& state, Result error, uint64_t page = UINT64_MAX);
  struct ExceptionFence;
  Result GetState(std::uint64_t id, ChunkState& state);
  Result PutState(std::uint64_t id, const ChunkState& state);
  Result SealChecked(uint64_t id, uint64_t uid, std::optional<uint64_t> expected, uint64_t time, uint64_t& actual);
  enum class LifecycleChange { Update, Freeze, PhysicalDelete, Install, Replace };
  Result PersistState(uint64_t id, ChunkState& state, LifecycleChange change = LifecycleChange::Update,
                      uint64_t retired_uid = 0);
  Result Fence(std::uint64_t id, ChunkState state, Result reason, ChunkStatus target = ChunkStatus::BrokenNotAvailable,
               uint64_t read_end = UINT64_MAX, uint64_t page = UINT64_MAX, uint32_t evidence = 0);
  Result ReadTail(std::uint64_t id, const ChunkState& state, TailSnapshot& tail, IoTrace* trace, IoDeadline deadline);
  Result VerifyPendingAppend(uint64_t id, ChunkState& state);
  Result DeferWrites(uint64_t id, ChunkState state, const TailSnapshot* old_tail, Result error,
                     IoTrace* trace = nullptr);
  static bool ProvenDamage(const Result& error) {
    return error.code == Code::kNotFound || error.code == Code::kCorruption || error.code == Code::kInvalidPage ||
           error.code == Code::kCrcFailed;
  }
  void DropTail(std::uint64_t id);
  CachedTail* IndexTail(uint64_t id, uint64_t length, std::shared_ptr<CachedPage> page);
  CachedTail* CacheTail(std::uint64_t id, std::uint64_t length, const Page& page, IoTrace* trace,
                        uint64_t append_start = 0);
  MemoryLocalKV memory_state_{0};
  LocalKV* kv_ = &memory_state_;
  std::size_t cache_capacity_;
  // A reply may retain its immutable cache page after eviction or store destruction.
  std::shared_ptr<size_t> resident_tail_pages_ = std::make_shared<size_t>(0);
  std::list<std::uint64_t> lru_;
  std::map<std::uint64_t, CachedTail> cache_;
  struct ActiveFence {
    ChunkStatus status;                        // Disposition used to fence new mutations.
    uint64_t read_end;                         // Logical prefix still readable in bytes.
    std::shared_ptr<const DamageInfo> damage;  // Damage evidence for this fence.
  };
  std::map<std::uint64_t, ActiveFence> fenced_;
  std::set<std::uint64_t> deleting_;
  std::optional<uint64_t> recovering_id_;
  struct ActiveTrim {
    uint64_t started_us;     // Monotonic time at guard acquisition, in microseconds.
    bool contended = false;  // At least one read has returned BUSY because of this guard.
  };
  std::map<uint64_t, ActiveTrim> trimming_;  // One guard per logical Chunk on this owner.
  TrimReadMetrics trim_reads_;               // Partition-local counters since store startup.
  // Borrowed from an active writer until the owner receives its completion.
  std::set<uint64_t> marking_;
  std::unordered_map<std::uint64_t, const TailSnapshot*> pending_tails_;
  std::unordered_map<std::uint64_t, std::size_t> tail_reads_;
  kytestore::metrics::QueueTracker tail_waiters_;
  void (*cooperative_yield_)() = nullptr;

  ChunkLifecycle* lifecycle_ = nullptr;
  bool lifecycle_failed_ = false;
  bool lifecycle_busy_ = false;
  struct Readers {
    size_t count = 0;          // Reads currently sharing this object.
    bool overwriting = false;  // An in-place update is active.
    bool overlapped = false;   // Reads have overlapped an in-place update.
  };
  struct ReadPin {
    LocalChunkStore& store;  // Store that owns the reader pin.
    ChunkObjectKey key;      // Physical object generation protected by the pin.
    Readers& readers;        // Shared accounting released when the read ends.
    ReadPin(LocalChunkStore& owner, ChunkObjectKey object);
    ~ReadPin();
    ReadPin(const ReadPin&) = delete;
    ReadPin& operator=(const ReadPin&) = delete;
  };
  friend class BatchReader;
  static Result CheckReadEnd(const ChunkState& state, uint64_t offset, size_t length);
  Result CheckReadIO(const ReadPin& pin, const ChunkState& state, Result result);
  Result ValidateHistoryPage(const ReadPin& pin, const ChunkState& state, uint64_t slot, const Page& page,
                             size_t required);
  Result SequenceFailure(const ReadPin& pin, const ChunkState& state, uint64_t slot);
  Result FinishRead(const ReadPin& pin, const ChunkState& state, uint64_t offset, size_t length, IoDeadline deadline);
  struct ObjectHash {
    size_t operator()(ChunkObjectKey key) const noexcept { return std::hash<uint64_t>{}(key.id ^ key.generation); }
  };
  std::unordered_map<ChunkObjectKey, Readers, ObjectHash> active_reads_;
  ChunkFS& fs_;
  std::uint64_t default_capacity_;
  unsigned stop_writing_capacity_rate_ = ChunkStoreOptions{}.stop_writing_capacity_rate;
  DiskSpace* shared_disk_ = nullptr;
  uint64_t charged_units_ = 0;
  uint64_t reserved_write_units_ = 0, watermark_rejections_ = 0;
};
}  // namespace kyte::v2::local
