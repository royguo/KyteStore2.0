#pragma once
#include <algorithm>
#include <array>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunkserver/chunk_result.h"
#include "client/chunk_profile.h"
#include "common/memory/dma_mapping.h"
#include "common/system_util.h"
#include "protocol/chunk_pages.h"
#include "protocol/chunk_state.h"

// Shared Chunk data model. Storage, journal, recovery and transport use these
// declarations; implementation-private handles remain members of their owner.
namespace kyte::v2::local {
using kytestore::client::ChunkCreateProfile;
using kytestore::protocol::DiscardedPages;
using kytestore::protocol::kHeaderBytes;
using kytestore::protocol::kPageBytes;
using kytestore::protocol::kPageWriteSeqOffset;
using kytestore::protocol::kPayloadBytes;
using Page = std::array<std::byte, kPageBytes>;
// Move-only buffer loan. A backend may supply registered DMA memory. The loan
// must end before closing that backend and must stay on its owner thread.
struct PageBuffer {
  Page* data = nullptr;                                  // First physical page of the allocation.
  std::size_t count = 0;                                 // Number of contiguous pages.
  void* owner = nullptr;                                 // Allocator context passed back on release.
  void (*release)(void*, Page*) noexcept = nullptr;      // Returns data to its owner when the buffer is destroyed.
  kytestore::memory::DmaMappingSlot* mapping = nullptr;  // Optional allocation-owned network mapping cache.
  size_t allocation_bytes = 0;  // Stable backing range available for mapping while this loan is held.
  PageBuffer() = default;
  PageBuffer(Page* p, std::size_t n, void* o, void (*f)(void*, Page*) noexcept)
      : data(p), count(n), owner(o), release(f) {}
  ~PageBuffer() { Reset(); }
  PageBuffer(const PageBuffer&) = delete;
  PageBuffer& operator=(const PageBuffer&) = delete;
  PageBuffer(PageBuffer&& other) noexcept { *this = std::move(other); }
  PageBuffer& operator=(PageBuffer&& other) noexcept {
    if (this != &other) {
      Reset();
      data = std::exchange(other.data, nullptr);
      count = std::exchange(other.count, 0);
      mapping = std::exchange(other.mapping, nullptr);
      allocation_bytes = std::exchange(other.allocation_bytes, 0);
      owner = other.owner;
      release = other.release;
    }
    return *this;
  }
  void Reset() noexcept {
    if (data) release(owner, std::exchange(data, nullptr));
    count = 0;
    mapping = nullptr;
    allocation_bytes = 0;
  }
  std::span<Page> pages() { return {data, count}; }
};

// One request owns all physical pages until storage/network completion. Payload
// views omit headers and unrequested bytes. Loans stay on their ChunkFS owner.
struct ChunkBuffer {
  std::vector<PageBuffer> blocks;         // Owned runs of data pages.
  std::shared_ptr<const Page> read_tail;  // Optional pinned last page from the tail cache.
  uint64_t offset = 0;                    // First logical payload byte of this I/O.
  size_t length = 0;                      // Requested payload length in bytes.
  size_t page_count = 0;                  // Total number of physical pages spanned.
  size_t block_pages = 0;                 // Pages per full allocation block.
  ChunkBuffer() = default;
  ChunkBuffer(const ChunkBuffer&) = delete;
  ChunkBuffer& operator=(const ChunkBuffer&) = delete;
  ChunkBuffer(ChunkBuffer&& other) noexcept { *this = std::move(other); }
  ChunkBuffer& operator=(ChunkBuffer&& other) noexcept {
    if (this != &other) {
      blocks = std::move(other.blocks);
      read_tail = std::move(other.read_tail);
      offset = std::exchange(other.offset, 0);
      length = std::exchange(other.length, 0);
      page_count = std::exchange(other.page_count, 0);
      block_pages = std::exchange(other.block_pages, 0);
    }
    return *this;
  }
  static constexpr size_t Pages(uint64_t offset, size_t length) noexcept {
    return length ? (offset % kPayloadBytes + length + kPayloadBytes - 1) / kPayloadBytes : 0;
  }
  static constexpr size_t Blocks(size_t pages, size_t pages_per_block) noexcept {
    return pages / pages_per_block + (pages % pages_per_block != 0);
  }
  void Reset() noexcept {
    read_tail.reset();
    blocks.clear();
    offset = 0;
    length = page_count = block_pages = 0;
  }
  Page& MutableAt(size_t index) noexcept { return blocks[index / block_pages].data[index % block_pages]; }
  const Page& At(size_t index) const noexcept {
    if (read_tail && index + 1 == page_count) return *read_tail;
    return blocks[index / block_pages].data[index % block_pages];
  }
  std::string_view Payload(size_t index) const noexcept { return PayloadSlice(At(index), offset, length, index); }
  static std::string_view PayloadSlice(const Page& page, uint64_t offset, size_t length, size_t index) noexcept {
    const size_t prefix = offset % kPayloadBytes;
    const size_t start = index == 0 ? prefix : 0;
    const size_t consumed = index == 0 ? 0 : index * kPayloadBytes - prefix;
    const size_t bytes = std::min(kPayloadBytes - start, length - consumed);
    return {reinterpret_cast<const char*>(page.data()) + kHeaderBytes + start, bytes};
  }
};

using kytestore::ChunkDisposition;
using kytestore::ChunkPhase;
using kytestore::ChunkStatus;
using kytestore::ReplicaHealth;
inline constexpr std::array<const char*, KYTESTORE_CHUNK_STATE_COUNT> kChunkStatusNames{
    "writable", "sealed", "broken_readonly", "logical_deleted", "broken_not_available", "frozen"};
using kytestore::ChunkFreezeToken;
constexpr bool IsBroken(ChunkStatus status) {
  return status == ChunkStatus::BrokenReadOnly || status == ChunkStatus::BrokenNotAvailable;
}
// The original object uses generation zero. Replacements have a separate physical
// namespace, so every uint64_t remains available to the logical Chunk ID allocator.
struct ChunkObjectKey {
  uint64_t id;          // Logical Chunk ID shared across replacements.
  uint64_t generation;  // Physical generation, zero denotes the original object.
  constexpr ChunkObjectKey(uint64_t id = 0, uint64_t generation = 0) : id(id), generation(generation) {}
  constexpr auto operator<=>(const ChunkObjectKey&) const = default;
};
struct SealTarget {
  uint64_t revision = 0;  // Authority revision of this seal decision.
  uint64_t size = 0;      // Requested final logical EOF in bytes.
  uint64_t time = 0;      // Seal timestamp supplied by the authority.
  bool operator==(const SealTarget&) const = default;
};
enum DamageReason : uint32_t {
  PageChecksum = KYTESTORE_DAMAGE_PAGE_CRC,
  SequenceRegression = KYTESTORE_DAMAGE_SEQUENCE,
  InvalidFooter = KYTESTORE_DAMAGE_FOOTER,
  MissingSuffix = KYTESTORE_DAMAGE_MISSING_SUFFIX,
  StorageFailure = KYTESTORE_DAMAGE_STORAGE,
  ReplicaExcluded = KYTESTORE_DAMAGE_EXCLUDED,
  UnknownRange = KYTESTORE_DAMAGE_UNKNOWN_RANGE
};
struct DamageInfo {
  struct Range {
    uint64_t first = 0;  // First affected zero-based data page.
    uint64_t count = 0;  // Number of consecutive affected pages.
    bool operator==(const Range&) const = default;
  };
  static constexpr size_t kMaxRanges = KYTESTORE_MAX_DAMAGE_RANGES;
  static constexpr uint32_t kReasons = KYTESTORE_DAMAGE_ALL;
  uint32_t reasons = 0;                   // Bitmask of observed damage reasons.
  uint32_t count = 0;                     // Number of populated page ranges.
  std::array<Range, kMaxRanges> pages{};  // Bounded list of damaged physical data-page ranges.
  bool operator==(const DamageInfo&) const = default;
  // Apply to a private copy before IO. Persist the remainder only after verified repair.
  Result RemovePages(Range repaired) {
    for (size_t i = 0; i < count; ++i) {
      const Range old = pages[i];
      if (repaired.first < old.first) break;
      const auto left = repaired.first - old.first;
      if (left >= old.count) continue;
      if (!repaired.count || repaired.count > old.count - left) break;
      const auto right = old.count - left - repaired.count;
      if (left && right && count == kMaxRanges)
        return {Code::kMetadataLimitExceeded, "repair would split a full damage list; repair the range from an edge"};
      if (left && right) {
        std::move_backward(pages.begin() + i + 1, pages.begin() + count, pages.begin() + count + 1);
        ++count;
        pages[i + 1] = {repaired.first + repaired.count, right};
      }
      if (left)
        pages[i].count = left;
      else if (right)
        pages[i] = {repaired.first + repaired.count, right};
      else {
        std::move(pages.begin() + i + 1, pages.begin() + count, pages.begin() + i);
        pages[--count] = {};
      }
      return {};
    }
    return {Code::kConflict, "requested pages are outside recorded checksum damage"};
  }
  void AddPage(uint64_t page) {
    if (reasons & UnknownRange) return;
    size_t i = 0;
    while (i < count && pages[i].first + pages[i].count < page) ++i;
    if (i < count && pages[i].first <= page + 1) {
      const auto end = std::max(page + 1, pages[i].first + pages[i].count);
      pages[i].first = std::min(page, pages[i].first);
      pages[i].count = end - pages[i].first;
      if (i + 1 < count && end == pages[i + 1].first) {
        pages[i].count += pages[i + 1].count;
        std::move(pages.begin() + i + 2, pages.begin() + count, pages.begin() + i + 1);
        pages[--count] = {};
      }
    } else if (count < kMaxRanges) {
      std::move_backward(pages.begin() + i, pages.begin() + count, pages.begin() + count + 1);
      pages[i] = {page, 1};
      ++count;
    } else {
      reasons |= UnknownRange;
      pages = {};
      count = 0;
    }
  }
};
// Copied with directory snapshots. Only damaged replicas allocate the range list.
struct ReplicaControl {
  SealTarget target{};                       // Authoritative seal decision for this instance.
  ChunkFreezeToken freeze{};                 // Identity of the writer fence applied to this instance.
  std::shared_ptr<const DamageInfo> damage;  // Shared evidence used to plan sealed replica repair.
  uint64_t old_tail_write_seq_sn = 0;        // Write sequence of the tail before the uncertain write.
  uint32_t old_tail_crc = 0;                 // Checksum of that earlier tail page.
  uint64_t pending_end = 0;                  // Proposed logical EOF of the uncertain write in bytes.
  uint32_t pending_crc = 0;                  // Checksum used to recognize the proposed write.
  void ClearPendingWrite() noexcept {
    pending_write = verify_old_tail = false;
    old_tail_write_seq_sn = pending_end = 0;
    old_tail_crc = pending_crc = 0;
  }
  bool pending_write = false;    // A submitted write still needs reconciliation.
  bool verify_old_tail = false;  // Recovery must verify the previous tail before treating it as valid.
  bool RecordDamage(uint32_t reason, uint64_t page = UINT64_MAX) {
    DamageInfo next = damage ? *damage : DamageInfo{};
    next.reasons |= reason;
    if (page != UINT64_MAX) next.AddPage(page);
    if (damage && next == *damage) return false;
    damage = std::make_shared<const DamageInfo>(next);
    return true;
  }
  bool operator==(const ReplicaControl& r) const {
    return freeze == r.freeze && target == r.target && pending_end == r.pending_end && pending_crc == r.pending_crc &&
           pending_write == r.pending_write && verify_old_tail == r.verify_old_tail && old_tail_crc == r.old_tail_crc &&
           old_tail_write_seq_sn == r.old_tail_write_seq_sn &&
           (damage == r.damage || (damage && r.damage && *damage == *r.damage));
  }
};
struct ChunkState : ReplicaControl {
  ChunkState(uint64_t bytes = 0, ChunkDisposition disposition = ChunkStatus::Writable, uint64_t sealed_at = 0,
             uint64_t sequence = 0, uint32_t flags = 0)
      : length(bytes), status(disposition), seal_time(sealed_at), chunk_journal_sn(sequence), recovery_flags(flags) {}
  std::uint64_t length = 0;          // Observed logical EOF in bytes.
  ChunkDisposition status{};         // Current lifecycle phase and health.
  bool replacement = false;          // The logical mapping selects a replacement object.
  uint64_t read_limit = UINT64_MAX;  // First untrusted byte of a sequence-inverted suffix.
  uint64_t ReadableEnd() const noexcept { return status.ReadableEnd(length, read_limit); }
  kytestore::client::ReplicaDescriptor Descriptor() const noexcept {
    return {unique_id, length, seal_time, status, options, ReadableEnd(), target.revision};
  }
  void LimitReads(uint64_t bound) noexcept {
    if (status.health == ReplicaHealth::BrokenReadOnly && bound != UINT64_MAX)
      read_limit = std::min({read_limit, length, bound});
  }
  ChunkObjectKey Object(uint64_t id) const noexcept { return {id, replacement ? unique_id : 0}; }
  bool verify_read_identity = false;   // Last recovery inspection ended in a device error.
  std::uint64_t seal_time = 0;         // Timestamp of the local seal.
  std::uint64_t chunk_journal_sn = 0;  // Last applied lifecycle journal sequence.
  std::uint64_t unique_id = 0;         // Immutable identity of this physical creation.
  std::uint32_t recovery_flags = 0;    // Current-startup observations, not an ACK history.
  // Durable retry intent. The phase determines the target when IO is retried.
  bool recheck_pending = false;  // A deferred recovery check still needs to run.
  // Preserve the journaled isolation policy while a startup transition awaits persistence.
  struct RecoverySource {
    ChunkDisposition status;  // Disposition before the deferred recovery decision.
    bool recheck_pending;     // Whether the original state already required a recheck.
    uint64_t read_limit;      // Original readable byte boundary.
    ReplicaControl control;   // Original freeze, seal and damage state.
  };
  std::optional<RecoverySource> recovered_from{};  // Original metadata retained for a later recovery attempt.
  ChunkCreateProfile options{};                    // Immutable creation profile used to interpret storage.
  bool NeedsSeal() const {
    return target.revision && (status == ChunkStatus::Writable || status == ChunkStatus::Frozen);
  }
  bool NeedsLocalRecheck() const { return recheck_pending || NeedsSeal(); }
  bool NeedsReclaim() const { return status == ChunkStatus::LogicalDeleted; }
  bool NeedsWriteRecovery() const {
    return pending_write || (recovery_flags & kytestore::client::kWriteRecoveryRequired);
  }
  static constexpr bool ValidRecheck(ChunkDisposition disposition, bool pending) {
    return !pending || disposition.health == ReplicaHealth::BrokenReadOnly;
  }

  bool WasSealed() const noexcept { return status.phase == ChunkPhase::Sealed; }
  // A damaged frozen incarnation with a durable final decision may be deleted even when its footer needs repair.
  bool FreezeBlocksDelete() const noexcept {
    return status.phase == ChunkPhase::Frozen && !(target.revision && IsBroken(status));
  }
  bool ReadyForRepair() const noexcept { return IsBroken(status) && (WasSealed() || target.revision != 0); }
  bool CanReplaceWith(const SealTarget& version) const noexcept {
    return ReadyForRepair() && version.revision && (!target.revision || target == version);
  }
  bool CanRestoreAs(ChunkStatus next) const noexcept {
    return next == status.HealthyStatus() || (next == ChunkStatus::Sealed && status.phase == ChunkPhase::Unsealed);
  }
  void SetStatus(ChunkStatus next) noexcept {
    status.Set(next);
    if (status.health != ReplicaHealth::BrokenReadOnly) read_limit = UINT64_MAX;
  }
  void ObserveTransition(ChunkStatus next) {
    if (!recovered_from) recovered_from = RecoverySource{status, recheck_pending, read_limit, *this};
    SetStatus(next);
  }
  ChunkState JournaledState() const {
    ChunkState saved = *this;
    if (recovered_from) {
      static_cast<ReplicaControl&>(saved) = recovered_from->control;
      saved.status = recovered_from->status;
      saved.recheck_pending = recovered_from->recheck_pending;
      saved.read_limit = recovered_from->read_limit;
      if (saved.status == ChunkStatus::Writable) saved.seal_time = 0;
    }
    return saved;
  }
};
// Live allocation geometry. Unallocated thin extents consume no units.
struct DiskAllocationSpace {
  uint64_t total_units = 0;  // Allocation units addressable by the backend.
  uint64_t free_units = 0;   // Currently unallocated units.
  uint64_t unit_bytes = 0;   // Bytes per allocation unit.
  bool AllowsGrowth(unsigned rate, uint64_t growth, uint64_t reserved = 0) const {
    if (!unit_bytes) return true;
    if (free_units > total_units) return false;
    using Wide = unsigned __int128;
    const Wide used = total_units - free_units, limit = Wide(total_units) * rate;
    return used * 100 < limit && (used + growth + reserved) * 100 <= limit;
  }
  uint64_t UnitsFor(uint64_t bytes) const { return bytes / unit_bytes + (bytes % unit_bytes != 0); }
};
struct DiskSpaceUsage {
  uint64_t logical_used_bytes = 0;              // Sum of live logical data lengths in bytes.
  uint64_t logical_capacity_bytes = 0;          // Sum of declared logical Chunk capacities in bytes.
  std::optional<uint64_t> physical_used_bytes;  // Bytes allocated by the backend when measurable.
};

// Keep enough precision to subtract an individual chunk even after a gauge saturates.
class LogicalSpaceTotals {
 public:
  void Add(const ChunkState& state) {
    if (!state.NeedsReclaim()) {
      used_ += state.length;
      capacity_ += state.options.capacity;
    }
  }
  void Remove(const ChunkState& state) {
    if (!state.NeedsReclaim()) {
      used_ -= state.length;
      capacity_ -= state.options.capacity;
    }
  }
  DiskSpaceUsage Usage(std::optional<uint64_t> physical = {}) const {
    return {static_cast<uint64_t>(std::min<unsigned __int128>(used_, UINT64_MAX)),
            static_cast<uint64_t>(std::min<unsigned __int128>(capacity_, UINT64_MAX)), physical};
  }

 private:
  unsigned __int128 used_ = 0, capacity_ = 0;
};
struct KVRecord {
  std::uint64_t id = 0;       // Logical Chunk key in the local catalog.
  ChunkState state;           // Metadata captured for that key.
  std::uint64_t version = 0;  // Mutation version used to validate the snapshot.
};
enum class RepairTraffic : size_t { Scrub, Receive, Serve, Send, Write, Verify, Count };
struct RepairTrafficStats {
  static constexpr std::array<const char*, size_t(RepairTraffic::Count)> kNames = {"scrub", "receive", "serve",
                                                                                   "send",  "write",   "verify"};
  std::array<uint64_t, kNames.size()> bytes{};  // Transferred bytes indexed by repair traffic class.
  uint64_t wait_us = 0;                         // Accumulated bandwidth-throttle wait in microseconds.
};
struct ScrubStats {
  uint64_t passes = 0;            // Completed scrub passes.
  uint64_t inspected = 0;         // Chunks inspected.
  uint64_t pages = 0;             // Data pages examined.
  uint64_t discarded = 0;         // Discarded pages observed.
  uint64_t defects = 0;           // Damage findings during inspection.
  uint64_t deferred = 0;          // Checks deferred for a later pass.
  uint64_t repair_attempts = 0;   // Repairs attempted by the patrol.
  uint64_t repair_completed = 0;  // Successful patrol repairs.
  uint64_t repair_failures = 0;   // Failed patrol repairs.
};
struct RecoveryWorkStats {
  ScrubStats scrub;            // Sealed Chunk inspection counters.
  RepairTrafficStats traffic;  // Repair bandwidth and wait counters.
  struct Work {
    uint64_t attempts = 0;   // Total attempts started.
    uint64_t successes = 0;  // Attempts completed successfully.
    uint64_t failures = 0;   // Attempts that returned an error.
  };
  Work repair;  // Background repair attempt totals.
  struct Reclaim : Work {
    uint64_t bytes = 0;   // Logical lengths of tombstones successfully retired.
    uint64_t recent = 0;  // Attempts from validated hints, including failed IO.
    void Add(const Reclaim& other) {
      attempts += other.attempts;
      successes += other.successes;
      failures += other.failures;
      bytes += other.bytes;
      recent += other.recent;
    }
  };
  Reclaim reclaim;  // Physical reclaim attempt totals.
  struct ReplicaWork {
    uint64_t attempts = 0;             // Repair calls started.
    uint64_t completed = 0;            // Repairs completed successfully.
    uint64_t verified_bytes = 0;       // Payload bytes verified during repair.
    uint64_t duration_us = 0;          // Cumulative repair duration in microseconds.
    uint64_t retries = 0;              // Additional attempts after a failure.
    uint64_t source_reselections = 0;  // Times repair chose new sources.
  };
  std::array<ReplicaWork, kytestore::client::kRepairNames.size()>
      replicas{};                  // Repair workload indexed by repair kind.
  uint64_t retry_scan_max_us = 0;  // Longest retry-index scan in microseconds.
};
struct BlobAuditStats {
  uint64_t passes = 0;        // Audit passes completed.
  uint64_t locators = 0;      // Physical spdk blob locators examined.
  uint64_t records = 0;       // Local catalog records examined.
  uint64_t orphans = 0;       // Locators with no matching record.
  uint64_t missing = 0;       // Records missing their physical object.
  uint64_t duplicates = 0;    // Duplicate physical identities found.
  uint64_t invalid = 0;       // Locators with invalid geometry or identity.
  uint64_t skipped = 0;       // Objects skipped during reconciliation.
  uint64_t max_batch_us = 0;  // Longest audit batch in microseconds.
};
struct JournalMaintenanceStats {
  uint64_t generation = 0;                     // Current checkpoint generation.
  uint64_t base_chunk_journal_sn = 0;          // Journal sequence preceding the current segment.
  uint64_t chunk_meta_checkpoint_bytes = 0;    // Bytes in the Chunk metadata checkpoint.
  uint64_t chunk_meta_checkpoint_records = 0;  // Chunk records in the checkpoint.
  uint64_t periodic = 0;                       // Periodically triggered checkpoints.
  uint64_t forced = 0;                         // Forced checkpoints.
  uint64_t noops = 0;                          // Attempts requiring no new snapshot.
  uint64_t barrier_wait_us = 0;                // Time waiting for the journal barrier in microseconds.
  uint64_t barrier_hold_us = 0;                // Time holding that barrier in microseconds.
  uint64_t snapshot_us = 0;                    // Snapshot work in microseconds.
  uint64_t rotate_us = 0;                      // Segment rotation work in microseconds.
  uint64_t overlapping_appends = 0;            // Appends completed during snapshot work.
  uint64_t rotations = 0;                      // Journal segment rotations.
  uint64_t retention_pending = 0;              // Files still awaiting retention cleanup.
  uint64_t retention_failures = 0;             // Failed retention cleanups.
  uint64_t removed_files = 0;                  // Obsolete files removed.
  uint64_t removed_bytes = 0;                  // Bytes reclaimed by retention.
};
enum class ChunkInspection { Recover, Scrub };
// Owner-fiber progress for one physical inspection, never persisted.
struct RecoveryProgress {
  uint64_t last_io_us = 0;       // Latest observed I/O progress time in monotonic microseconds.
  uint64_t verified_end = 0;     // Verified logical prefix end in bytes.
  const char* stage = "open";    // Recovery step that last reported progress.
  bool header_verified = false;  // Chunk header identity has been verified.
  bool detached = false;         // The coordinator stopped waiting for this in-flight scan.
};
struct RecoveryStats {
  RecoveryProgress* progress = nullptr;  // Optional per-attempt progress sink.
  bool BeginIo(const char* stage) {
    if (!progress) return true;
    if (progress->detached) return false;
    progress->stage = stage;
    progress->last_io_us = kytestore::SystemUtil::MonotonicMicros();
    return true;
  }
  void AddInspection(const RecoveryStats& s) {
    pages += s.pages;
    observed_bytes += s.observed_bytes;
    damaged_files += s.damaged_files;
    missing_files += s.missing_files;
    empty_fast_paths += s.empty_fast_paths;
    rolled_back_chunks += s.rolled_back_chunks;
    recovered_seals += s.recovered_seals;
  }
  uint64_t empty_fast_paths = 0;    // Empty Chunks recovered without a full scan.
  uint64_t peak_concurrency = 0;    // Maximum simultaneous scans.
  uint64_t scan_us = 0;             // Time spent scanning in microseconds.
  uint64_t files = 0;               // Chunk objects visited.
  uint64_t pages = 0;               // Physical pages scanned.
  uint64_t observed_bytes = 0;      // Data bytes observed.
  uint64_t damaged_files = 0;       // Chunks diagnosed as damaged.
  uint64_t missing_files = 0;       // Expected objects missing on disk.
  uint64_t rolled_back_chunks = 0;  // Chunks with a recovered length below the prior boundary.
  uint64_t recovered_seals = 0;     // Sealed states restored during recovery.
  uint64_t io_retries = 0;          // Additional attempts following I/O errors.
  uint64_t deferred_chunks = 0;     // Chunks left for background recheck.
};
struct RpcAdmissionStats {
  uint64_t sdk_requests = 0;           // Requests from user-facing clients.
  uint64_t large_io_requests = 0;      // Requests exceeding the soft I/O threshold.
  uint64_t rpc_crc_failures = 0;       // Frames rejected for a checksum mismatch.
  uint64_t internal_requests = 0;      // Requests identified as internal traffic.
  uint64_t successful = 0;             // Successful RPC completions.
  uint64_t business_errors = 0;        // Requests rejected by a business rule.
  uint64_t service_errors = 0;         // Server or storage failures.
  uint64_t transport_errors = 0;       // Failed RPC transports.
  uint64_t connection_rejections = 0;  // Connections rejected at admission.
};
// In-memory physical locator; only MappingFormat records are serialized.
class SpdkBlobOperation;
struct SpdkBlobLocator {
  uint64_t blob_id = UINT64_MAX;           // Backend spdk blob identifier.
  uint64_t clusters = 0;                   // Latest observed in-memory SPDK allocation cluster count.
  SpdkBlobOperation* operation = nullptr;  // Borrowed from the active owner's coroutine stack.
  uint64_t unique_id = 0;                  // Local physical Chunk identity recorded in the blob.
  bool duplicate = false;                  // Multiple blobs claimed the same mapping.
  bool invalid_geometry = false;           // Geometry failed local validation.
  bool Usable() const { return blob_id != UINT64_MAX && !duplicate && !invalid_geometry; }
  bool delete_needs_flush = false;  // Deletion needs a metadata flush before reclamation completes.
  bool thin = false;                // The spdk blob uses thin provisioning.
  bool resize_needs_sync = false;   // A changed cluster count still needs its metadata durability barrier.
};
struct SpdkIoStats {
  uint64_t submissions = 0;       // Requests submitted to storage.
  uint64_t pages = 0;             // Physical pages submitted.
  uint64_t polls = 0;             // Backend poll iterations.
  uint64_t idle_sleeps = 0;       // Idle sleeps entered by the poller.
  uint64_t wakeups = 0;           // Wakeups from idle polling.
  uint64_t dma_allocations = 0;   // DMA backing allocations.
  uint64_t dma_acquisitions = 0;  // Successful DMA buffer acquisitions.
  uint64_t dma_waits = 0;         // DMA acquisitions that waited.
  uint64_t dma_peak = 0;          // Peak concurrent DMA occupancy.
};
struct JournalSegment {
  uint64_t base_chunk_journal_sn = 0;  // Sequence boundary preceding this segment.
  uint64_t last_chunk_journal_sn = 0;  // Last journal sequence in this segment.
};
struct ChunkMetaCheckpointRef {
  uint64_t cutoff = 0;      // Last journal sequence incorporated in the snapshot.
  uint64_t generation = 0;  // Generation naming the checkpoint files.
};
struct ChunkMetaCheckpointHead {
  ChunkMetaCheckpointRef current;   // Most recently published checkpoint.
  ChunkMetaCheckpointRef previous;  // Previous retained recovery candidate.
};
struct JournalAnchor {
  std::uint64_t base_chunk_journal_sn = 0;             // Sequence preceding the active journal.
  std::uint64_t chunk_meta_checkpoint_generation = 0;  // Checkpoint generation associated with this anchor.
  std::uint64_t last_chunk_journal_sn = 0;             // Last sequence recorded by the anchor.
};
struct ChunkMetaCheckpointInfo {
  uint64_t generation = 0;                  // Snapshot generation.
  uint64_t lifecycle_chunk_journal_sn = 0;  // Last lifecycle journal sequence included.
  uint64_t records = 0;                     // Number of serialized Chunk records.
  DiskSpaceUsage space{};                   // Disk space accounting captured at the cut.
};
struct JournalRecord {
  std::uint64_t chunk_journal_sn = 0;  // Monotonically increasing lifecycle sequence for replay.
  std::uint64_t id = 0;                // Logical Chunk affected by this operation.
  std::uint64_t length = 0;            // Logical EOF captured by the operation in bytes.
  std::uint64_t seal_time = 0;         // Seal timestamp carried by this transition.
  ChunkDisposition status{};           // Lifecycle and health after applying the record.
  ChunkCreateProfile options{};        // Creation profile of the affected Chunk.
  bool recheck_pending = false;        // Replay must schedule another local inspection.
  uint64_t logical_delete_sn = 0;      // A physical_deleted record references its logical_deleted journal SN.
  uint64_t unique_id = 0;              // Physical instance to which the record applies.
  uint64_t replaces_unique_id = 0;     // Set only at the atomic replacement commit.
  uint64_t read_limit = UINT64_MAX;    // Readable prefix limit in bytes.
  bool install = false;                // Record publishes a staged replacement.
  ReplicaControl control{};            // Freeze, seal and damage evidence recorded with the transition.
  bool ValidReplacement() const noexcept {
    if (!status.ValidBound(length, read_limit) ||
        !status.ValidFreezeOperationIdentity(control.freeze, control.target.revision))
      return false;
    if (!install && !replaces_unique_id) return true;
    return status == ChunkStatus::Sealed && control.target.revision && control.target.size == length &&
           control.target.time == seal_time && unique_id && unique_id != replaces_unique_id && control.freeze.Empty() &&
           !(install && replaces_unique_id) && !logical_delete_sn && !recheck_pending;
  }
};
}  // namespace kyte::v2::local
