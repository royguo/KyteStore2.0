#pragma once
#include <atomic>

#include "blob_executor.h"
#include "blob_read_planner.h"
#include "blob_recovery_read_planner.h"
#include "blob_replica_read.h"
#include "blob_runtime.h"
#include "protocol/read_sources.h"
#include "stripe_encoder.h"

namespace kytestore::blob {
class BlobIo {
 public:
  BlobIo(std::shared_ptr<BlobRuntime> runtime, BlobId id, bool writer)
      : runtime_(std::move(runtime)),
        dir_(runtime_->directory),
        disks_(runtime_->disks),
        sessions_(runtime_->sessions),
        view_charge_(runtime_->memory),
        writer_charge_(runtime_->memory),
        history_charge_(runtime_->memory),
        grant_charge_(runtime_->memory),
        id_(id),
        writer_(writer),
        progress_(lease_->progress) {}
  Status Open(std::weak_ptr<BlobHandleState>);
  Status Truncate(uint64_t end);
  Status PublishForFrontCut(uint64_t before);
  void RefreshAfterWriteFailure() noexcept;
  bool CoversRead(uint64_t offset, size_t bytes) const;
  bool CanBatchAppends(size_t prefix, size_t total) const;
  Status Append(std::string_view, kytestore_blob_append_result_t&);
  Status Read(uint64_t, char*, size_t, size_t&, bool speculative = false);
  Status MultiRead(std::span<kytestore_blob_read_range_t>, bool speculative = false);
  static void FailReadRanges(std::span<kytestore_blob_read_range_t> ranges, kytestore_status_t error) noexcept {
    for (auto& r : ranges) {
      r.bytes_read = 0;
      r.status = {error, 0};
    }
  }
  Status Close();
  Status SyncBlobMeta(uint64_t&);

 private:
  using Op = BlobDirectory::Wire::Op;
  class MultiReadPass;
  // Cache only data admitted by a published read map. A private writer or mutable UAW tail uses its normal proofs.
  uint64_t CacheRevision(const BlobReadMaps::View& view, const kyte::meta::ReadSlice& slice, uint64_t unit_offset,
                         size_t length) const {
    if (writer_ || !view) return 0;
    if (slice.tail) {
      const auto k = view->map.info.ec.data_units;
      const auto stable = k ? slice.tail->parity_prefix / k : 0;
      if (unit_offset >= stable || length > stable - unit_offset) return 0;
    }
    return view->map.info.map_version;
  }

  // Every borrowed slice and cache revision belongs to this attempt's immutable map.
  // Other workers may publish a replacement while the old map is still in use.
  BlobReadMaps::View Snapshot() const { return std::atomic_load(&read_map_); }
  Status RefreshMap(BlobReadMaps::View&, BlobMetrics::Refresh, bool empty_suffix = false);
  struct ReadAttempt {
    struct Fault {
      ChunkServerTarget disk;   // Disk identity affected by the error.
      uint64_t chunk;           // Physical Chunk ID affected.
      uint64_t uid;             // Chunk incarnation observed.
      uint64_t offset;          // First byte of the failed range.
      uint64_t length;          // Length of the failed range in bytes.
      kytestore_status_t code;  // Source status determines both the exclusion scope and the retry result.
    };
    ReadAttempt() = default;
    ReadAttempt(memory::InstanceBudget& memory, BlobReadMaps::View snapshot)
        : view(std::move(snapshot)), charge(memory) {}
    BlobReadMaps::View view;               // Pins every borrowed slice until the last worker joins.
    memory::InstanceBudget::Lease charge;  // Reservation for this read attempt.
    std::vector<Fault> faults;             // Source failures retained for retry decisions.
    std::shared_ptr<BlobRpcSlots> slots;   // Optional per-PRead admission shared with groups and late donors.
    bool TryLimitRpcs(size_t limit) {
      if (slots) return true;
      auto reservation = charge.Sibling();
      if (!reservation.TryGrow(sizeof(BlobRpcSlots) + 64)) return false;
      slots = std::make_shared<BlobRpcSlots>(limit, std::move(reservation));
      return true;
    }
    size_t inherited = 0;  // Number of failure entries inherited from the parent read.
    bool ReserveFaults();
    void Fork(const ReadAttempt&);
    void Merge(ReadAttempt&);
    // Set by a failed source search. An admission or mapping error clears the reason.
    std::optional<BlobMetrics::Refresh> refresh_reason;  // Reason for refreshing the published map.
    bool refreshed = false;                              // The attempt already consumed its map refresh.
    bool skipped = false;                                // At least one source was skipped due to cooldown.
    bool probe = false;                                  // Permit a last-resort attempt against a cooling source.
    Status InvalidMapping(const char* message) {
      refresh_reason.reset();
      return {KYTESTORE_CORRUPTION, message};
    }
    uint64_t Eligible(const kyte::meta::ReadSlice&, unsigned count, EcLayout, ReplicaReadErrors* = nullptr) const;
    void Observe(const kyte::meta::ReadSlice::Unit&, uint64_t offset, uint64_t length, const Status&, bool cooling);
  };
  struct VerifiedRead {
    const char* data;  // Caller buffer containing completed, CRC-verified direct reads.
    uint64_t start;    // First group-relative byte in this buffer.
    size_t length;     // Logical window length in bytes.
    uint64_t columns;  // Bit i is set once every requested byte of data column i is verified.
    std::span<const BlobReadPlanner::Fragment> fragments{};  // Ordered sparse window for MultiPRead.
    std::span<const kytestore_blob_read_range_t> ranges{};   // Descriptors owning the sparse destinations.
    size_t group = 0;  // Only rows from this adopted group can contribute to decoding.
    const char* Row(EcLayout, size_t row, uint64_t unit_offset, size_t bytes) const;
  };
  Status Install(kyte::meta::PreparedChunkGroup, bool reserve_retry = false);
  Status InstallOrReplace(kyte::meta::PreparedChunkGroup, bool opening_writer);
  struct Activation {
    kyte::meta::ChunkPlan placement;               // Placement to install when the commit is confirmed.
    kyte::meta::CommitChunkGroupRequest request;   // Metadata mutation arguments retained across retries.
    kyte::meta::TailProgress tail;                 // Staged progress and receipts held until activation is confirmed.
    std::vector<std::shared_ptr<ChunkSdk>> disks;  // Bound clients for the candidate slots.
    kyte::meta::OperationId id{};                  // Stable operation ID for committing the candidate.
  };
  Status Activate();
  Status Rotate();
  Status RotatePrivate();
  Status ArchivePrivate();
  Status RefillPrivate();
  Status ReplacePrivate();
  Status Publish(uint64_t&);
  Status ApplyCut();
  void AcceptPrivateSync();
  void DispatchSeals(std::vector<kyte::meta::GroupSealNotice>, BlobDirectory::Lease,
                     uint64_t retained_end = UINT64_MAX) noexcept;
  Status WriterSlice(uint64_t offset, uint64_t length, kyte::meta::ReadSlice&, bool fetch);
  std::pair<uint64_t, uint64_t> ReadableRange(const BlobReadMaps::View&) const noexcept;
  ChunkAppendResult AppendColumn(size_t slot, uint64_t offset, std::string_view first,
                                 std::span<const StripeStep> following);
  // May shorten bytes to the largest attempted batch admitted by the workspace budget.
  Status WritePart(std::string_view& bytes, unsigned stripes, bool& redo_full);
  Status ReadMapped(ReadAttempt&, uint64_t, char*, size_t, size_t&);
  Status LocateSlice(const BlobReadMaps::View&, uint64_t, size_t, kyte::meta::ReadSlice&, bool fetch);
  Status ReadRange(ReadAttempt&, uint64_t, char*, size_t, kyte::meta::ReadSlice, BlobReadPlanner::Policy);
  Status ReadColumns(ReadAttempt&, const kyte::meta::ReadSlice&, const BlobReadPlanner::Window&, ReplicaType, EcLayout,
                     size_t slots, char*);
  Status ReadExtent(ReadAttempt&, const kyte::meta::ReadSlice&, ReplicaType, EcLayout, size_t slots, uint64_t local,
                    char*, const VerifiedRead* verified = nullptr);
  Status ReadSliceData(ReadAttempt&, const kyte::meta::ReadSlice&, ReplicaType, EcLayout, size_t slots, uint64_t local,
                       char*, const VerifiedRead*);
  Status RunRecoveryRead(ReadAttempt&, const kyte::meta::ReadSlice&, ReplicaType, EcLayout, uint64_t local,
                         uint64_t alternatives, char*, const VerifiedRead*, ReplicaReadErrors&);
  Status ReadEcSources(ReadAttempt&, const kyte::meta::ReadSlice&, const BlobRecoveryReadPlanner::Plan&, uint64_t local,
                       char*, std::span<const char* const> borrowed);

  Status CheckLease() const;
  void LogControlFailure(const char* operation, const Status&, uint64_t group = 0) const;
  void RememberGroup();
  Status Fail(Status);
  std::shared_ptr<BlobRuntime> runtime_;
  BlobDirectory& dir_;
  BlobConnections& disks_;
  BlobSessions& sessions_;
  BlobDirectory::Lease view_charge_, writer_charge_, history_charge_;
  struct PrivateExtent {
    kyte::meta::SealedChunk group;  // Immutable local read map and Seal notification targets for this completed Group.
    BlobDirectory::Lease charge;    // SDK memory reservation released with the extent.
  };
  BlobDirectory::Lease grant_charge_;
  kyte::meta::GroupGrant grant_;
  size_t next_grant_ = 0;
  std::optional<kyte::meta::ChunkKey> last_grant_;  // Cursor for an idempotent refill, including after early Sync.
  std::vector<PrivateExtent> private_history_;      // Confirmed writer-readable extents until Sync or Close.
  BlobId id_;
  bool writer_, closed_ = false;
  static constexpr uint64_t kFailureRefreshIntervalUs = 1'000'000;
  uint64_t next_failure_refresh_us_ = 0;     // Earliest repeat Stat on the same writer. A verified fence is terminal.
  bool refreshed_terminal_ = false;          // Terminal state gets its own refresh after a prior definite failure.
  bool write_route_stale_ = false;           // MS retired or isolated this private writer placement.
  uint64_t writer_read_slots_ = UINT64_MAX;  // Latest MS eligibility for the bound active group.
  Status failure_;
  BlobReadMaps::View read_map_;  // Atomic publication between Open and the final drained Close.
  kyte::meta::ReadView view_;    // Writer progress and the first page supplied by OpenWrite.
  std::shared_ptr<BlobWriterLease> lease_ = std::make_shared<BlobWriterLease>();
  uint64_t end_ = 0;           // Next byte after completed write steps, including steps of an unfinished Append.
  uint64_t acknowledged_ = 0;  // Writer-visible EOF. Advances only after the entire public Append succeeds.
  uint64_t window_ = 0;        // Start of the current unaligned EC redo window.
  uint64_t request_sn_ = 0;    // Sequence reserved for physical write requests, advanced by stripe count.
  kyte::meta::WriterProgress& progress_;
  kyte::meta::ChunkPlan plan_;
  std::vector<std::shared_ptr<ChunkSdk>> active_;
  std::string tail_;
  StripeEncoder encoder_;
  kyte::meta::OperationId close_id_{}, prepare_id_{}, sync_id_{}, replacement_id_{};
  struct TailCut {
    uint64_t end;    // Absolute EOF requested by this handle.
    bool surrender;  // Include the unchanged writer receipts on every retry of a clean surrender.
    BlobDirectory::TruncateAttempt attempt{};  // Decision and detached guard survive an ambiguous reply.
  };
  std::optional<TailCut> pending_cut_;  // Survives ambiguous responses until MS confirms the same decision.
  bool published_here_ = false;         // This handle received a successful Sync at its current EOF.
  std::optional<kyte::meta::ChunkKey> replace_candidate_;
  uint64_t failed_create_slots_ = 0;
  std::optional<Activation> activation_;
};
}  // namespace kytestore::blob
