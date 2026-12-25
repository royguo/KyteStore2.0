#pragma once

#include <compare>
#include <memory>
#include <set>
#include <span>

#include "gc/activity.h"
#include "kytestore/cpp/blob_types.h"
#include "model.h"

namespace neofs {
inline Status Corrupt() { return {KYTESTORE_CORRUPTION, kytestore_status_label(KYTESTORE_CORRUPTION)}; }
inline constexpr size_t kSegmentIoBytes = 1u << 20;  // Bound one metadata transfer or group of Data Blob ranges.

inline constexpr uint32_t kMaxSegments = 64;
inline constexpr uint32_t kMaxInlinedFileSize = 1024;                    // On-disk inode format limit in bytes.
inline constexpr uint32_t kDefaultCommitItems = 2 * kMaxIngestRpcFiles;  // Two full queued create requests.
inline constexpr uint32_t kMaxCommitItems = 4 * kMaxIngestRpcFiles;      // Also bounded by commit_bytes.
inline constexpr uint32_t kDefaultReadGroupItems = kMaxReadRpcItems;     // Up to 1 MiB of whole-file results.
inline constexpr uint32_t kMaxReadGroupItems = 2 * kMaxReadRpcItems;     // Two full replies, never one larger frame.
struct Config {
  Options options{.coordinator_endpoints = {}, .shard_count = 1};  // Filesystem identity and membership scope.
  uint16_t shard = 0;                                              // Logical partition of this service instance.
  uint64_t capacity = uint64_t{4} << 30;  // Limit in bytes per Meta or Data Blob, including record headers.
  uint32_t rpc_merge_filesize_upper_limit =
      kDefaultRpcMergeFileSizeUpperLimit;       // Per-file RPC merge limit in bytes, persisted at mkfs.
  uint32_t cache_pages = 1024;                  // Cache budget in 8 KiB page units. Zero disables all read caching.
  uint32_t commit_bytes = kMaxIngestRpcBytes;   // Maximum payload for coalescing multiple queued writes.
  uint32_t commit_items = kDefaultCommitItems;  // Queued batch creates and aligned write ranges.
  uint32_t lease_ms = 15000;                    // MS ownership lifetime in milliseconds.
  uint32_t read_window = kMaxBatch;             // Page slots or coalesced content ranges per gather, 1..64.
  uint32_t read_group_items = kDefaultReadGroupItems;  // Whole files across queued name reads, 1..512.
  uint32_t read_parallelism = 1;  // Independent segments gathered concurrently. Set at owner startup.
  // Largest file in bytes to inline on write. Zero disables nonempty inline data.
  uint32_t inlined_filesize_upper_limit = kMaxInlinedFileSize;
  uint32_t gc_ms = 1000;         // Delay between background maintenance ticks. Zero disables periodic cleaning.
  bool verify_on_open = false;   // Audit all forward data references before the first publication.
  bool deltas = true;            // Allow persisted KyteTree delta pages between consolidations.
  bool symbolic_links = true;    // Inode format capability selected at mkfs, never a mount option.
  bool inode_attributes = true;  // Optional inode metadata and advisory lock rows enabled by mkfs.
  bool pack_on_open = false;     // Repack the shard into an ordered checkpoint generation at mount.
  uint64_t capacity_bytes = 0;   // Advisory filesystem limit. Never participates in admission.
  uint32_t segments = 8;         // Repack threshold in generations and maximum idle Data Blob readers.
};
struct SegmentId {
  uint64_t high = 0;  // Cluster ID in production.
  uint64_t low = 0;   // Namespace and sequence. Zero denotes an uncommitted page.
  auto operator<=>(const SegmentId&) const = default;
};
struct Extent {
  uint64_t offset;   // Absolute byte offset of an immutable page in this segment.
  size_t length;     // Expected byte count. A short read fails the whole batch.
  std::string* out;  // Unique destination borrowed until the synchronous call returns.
};
class Segment {
 public:
  virtual ~Segment() = default;
  virtual SegmentId Id() const = 0;
  virtual uint64_t Size() const = 0;
  Status Read(uint64_t offset, size_t length, std::string& bytes);
  Status Gather(std::span<Extent> extents);
  virtual Status GatherOnce(std::span<Extent> extents);
  virtual Status ReadOnce(uint64_t offset, size_t length, std::string& bytes) = 0;
  virtual Status Append(std::string_view bytes) = 0;
  virtual Status Sync() = 0;
  // One outstanding write per segment. A successful start borrows the bytes until FinishWrite, including
  // on failure. A terminal write can publish by closing the writer. Synchronous backends finish inline.
  virtual Status StartWrite(std::string_view bytes, bool /*terminal*/) {
    if (bytes.empty()) return {};
    auto s = Append(bytes);
    return s.ok() ? Sync() : s;
  }
  virtual Status FinishWrite() noexcept { return {}; }
  virtual void Freeze() {}  // Release the append handle once all further uses are read-only.
};
// Publish replaces the complete set of reachable segments under a current MS fence.
// An ambiguous result leaves both sets intact until a new owner recovers the published head.
class Backend {
 public:
  virtual ~Backend() = default;
  // Attach once before mount. Tests and offline tools need no collector.
  void ObserveGC(gc::Activity& activity) { activity_ = &activity; }
  gc::Activity* GC() const { return activity_; }
  virtual bool OwnsShard() const { return true; }
  // A pure layout calculation. In-memory test segments occupy their exact length.
  virtual uint64_t PhysicalBytes(uint64_t length) const { return length; }
  struct SweepStats {
    uint64_t unlinks = 0;  // Confirmed segment name removals by this backend.
    uint64_t errors = 0;   // Failed list or unlink operations by this backend.
  };
  virtual SweepStats Sweeps() const { return {}; }
  virtual Status Previous(std::unique_ptr<Segment>& out) = 0;
  virtual Status Open(SegmentId id, std::unique_ptr<Segment>& out) = 0;
  // Return an immutable tail after fencing the previous append session.
  // In-memory backends have no live writers outside the shard sequencer.
  virtual Status RecoverData(SegmentId id, std::unique_ptr<Segment>& out) { return Open(id, out); }
  virtual Status Create(std::unique_ptr<Segment>& out) = 0;
  virtual Status CreateData(std::unique_ptr<Segment>& out) { return Create(out); }
  // Only the owner may punch immutable, checkpointed Data Blob ranges.
  // Replaying the same ranges must be safe after a lost response.
  virtual bool SupportsDiscard() const { return false; }
  virtual Status DiscardData(SegmentId, const std::vector<kytestore::BlobRange>&) {
    return {KYTESTORE_UNSUPPORTED, {}};
  }
  virtual Status Publish(Segment& segment, const std::set<SegmentId>& retained) = 0;

 private:
  gc::Activity* activity_ = nullptr;  // Borrowed for the backend lifetime from the NM.
};

// Only a live owner with a confirmed publication may reopen under the same grant.
// An ambiguous publication requires a fresh lease and an authoritative head from MS.
class LeasedBackend : public Backend {
 public:
  virtual Status Acquire(uint64_t owner) = 0;
  virtual bool Live() const = 0;
  bool OwnsShard() const override { return Live(); }
  bool HeadConfirmed() const { return confirmed_; }
  Status Publish(Segment& segment, const std::set<SegmentId>& retained) final {
    confirmed_ = false;
    auto s = PublishHead(segment, retained);
    confirmed_ = s.ok();
    return s;
  }

 protected:
  virtual Status PublishHead(Segment& segment, const std::set<SegmentId>& retained) = 0;

 private:
  bool confirmed_ = false;  // Sequencer-only. Set after the initial or replacement checkpoint is acknowledged.
};
}  // namespace neofs
