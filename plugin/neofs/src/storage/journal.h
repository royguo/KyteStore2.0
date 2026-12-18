#pragma once

#include <chrono>
#include <functional>

#include "components/block_map.h"
#include "components/fanout.h"
#include "index/parents.h"
#include "storage/content_cache.h"
#include "storage/page_cache.h"
#include "storage/stripe.h"
#include "storage/write_group.h"

namespace neofs {
using Index = components::BlockMap<PageKey, Location, 64>;

// A snapshot of retained cache charges. It excludes the routing index, scratch
// allocations for the active request and the allocator's own bookkeeping.
struct CacheUsage {
  uint64_t pins;      // Non-evictable delta images, including their minimum charge.
  uint64_t pages;     // Clean images, sparse search data and recency nodes.
  uint64_t contents;  // Immutable file buffers with both index and recency nodes.
  uint64_t Total() const { return pins + pages + contents; }
};

struct ContentRead {
  Payload ref;          // Stable even after eviction of the source directory page.
  std::string* out;     // Borrowed from a reply slot or a moving page for the duration of the request.
  uint32_t begin = 0;   // First byte wanted within this record.
  uint32_t target = 0;  // First byte of the pre-sized reply to fill.
  uint32_t count = 0;   // Slice length. Zero replaces the entire output string.
  bool admit = true;    // Sequential ranges use resident bytes without displacing the random-read cache.
  void Deliver(std::string_view bytes) const {
    if (!count)
      out->assign(bytes);
    else
      std::copy_n(bytes.data() + begin, count, out->data() + target);
  }
};

// A live owner remembers the minimum prefix its clients have already seen.
// Cold startup has no such witness and relies on the fenced MS head.
struct PublishedPrefix {
  SegmentId head;       // Immutable identity before attempting the next group.
  uint64_t length = 0;  // Synced EOF, excluding all tentative bytes.
};

class Journal {
 public:
  Journal(const Config& config, Backend& backend)
      : config_(config), backend_(backend), cache_(config.cache_pages * uint64_t{kPageBytes}) {}
  Status Recover(Parents& parents, PublishedPrefix expected, std::function<Status()> verify = {});
  PublishedPrefix Prefix() const { return {segment_->Id(), segment_->Size()}; }
  // The returned page is borrowed until the next journal operation. A miss without caching uses scratch.
  Status View(const PageKey& key, Page& scratch, PageView& page, const Changes* prefetched = nullptr);
  using Visitor = std::function<void(const PageKey&, PageView)>;
  // Scatter to caller-owned slots in arbitrary order. Reorders and compacts the supplied scratch space.
  // The visitor receives the original boundary by reference. No index edits are allowed during visitation.
  Status VisitBatch(std::span<Index::const_iterator> keys, const Visitor& consume);
  // Group misses by segment, then visit in the original order. Callbacks must not re-enter the journal.
  Status Visit(std::span<const Index::const_iterator> keys, const Visitor& consume,
               PageAccess access = PageAccess::Demand);
  bool ForgetContent(const Payload& old) { return contents_.Forget(old); }
  void CacheContent(const Payload& ref, std::string_view data) { contents_.Put(ref, data, SpareBytes()); }
  std::span<ContentRead> CacheMisses(std::span<ContentRead>);
  Status ReadContents(std::span<ContentRead> requests, bool demand = true,
                      const std::map<SegmentId, Segment*>* data = nullptr);
  Status Checkpoint();
  uint64_t PhysicalBytes(uint64_t length) const { return backend_.PhysicalBytes(length); }
  Stats& Metrics() { return stats_; }
  Index::const_iterator Range(Inode table, const Position& key) const {
    auto it = index_.upper_bound({table, key});
    if (it == index_.begin() || std::prev(it)->first.directory != table) return index_.end();
    return std::prev(it);
  }
  bool MayContain(Index::const_iterator page, const Position& pos) const;
  size_t Entries(Index::const_iterator it) const;
  const Index& Pages() const { return index_; }
  // Stage all pages of one mutation or none. Later requests in the group observe earlier successful changes.
  enum class Edit { Ordinary, Move };
  Status Stage(Changes changes, Edit edit = Edit::Ordinary, bool preview = false);
  Status Commit(uint32_t mutations, WriteGroup* data = nullptr);
  struct Grant {
    uint64_t peer;   // Issuing topology identifies the only client allowed to publish.
    uint64_t next;   // First unused reserved inode sequence.
    uint64_t last;   // Exclusive upper bound on reserved sequences.
    uint64_t end;    // Published length of this Data Blob.
    uint64_t until;  // Idle expiry in milliseconds on this NM.
  };
  std::map<SegmentId, Grant> outputs;  // Volatile. A journal reopen fences every previous stream.
  Backend& Storage() { return backend_; }
  uint64_t Next() const { return next_; }
  void AdvanceTo(uint64_t next) { next_ = next; }
  CacheUsage Usage() const { return {delta_charge_, cache_.Bytes(), contents_.Bytes()}; }
  const Stats& Counters() const { return stats_; }

 private:
  static uint64_t Micros() {
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }
  uint64_t CacheBytes() const { return config_.cache_pages * uint64_t{kPageBytes}; }
  uint64_t SpareBytes() const { return CacheBytes() - delta_charge_ - cache_.Bytes(); }
  struct Pinned {
    CompactPage image;  // Current logical image, including all durable deltas.
    size_t charge;      // Retained bytes including index and boundary, with a 512-byte floor.
    size_t bytes;       // Durable image length for checkpoint admission.
    size_t payload;     // External file bytes including item headers.
  };
  using Pins = std::pmr::map<PageKey, Pinned>;
  PageView GetPage(const PageKey& key, PageAccess access);
  void Remember(const PageKey& key, const Page& page);
  static size_t CheckpointBytes(const PageKey& key, const Page& page, const std::set<SegmentId>* keep = nullptr);
  static size_t CollectContents(const std::set<SegmentId>* keep, Page& page, std::vector<Record*>& pending);
  Status WriteContents(Stripe& stripe, std::vector<Record*>& pending);
  Status Replay(Parents& parents);
  Status RecoverPage(const StripeReader& reader, const PageKey& key, const Location& loc, Page& page);
  Status RecoverParents(const StripeReader& reader, Parents& parents);
  Status Replace(bool startup);
  Status DecodeFrame(StripeReader& reader, std::string_view body, uint64_t end, bool& complete);
  Status ReplayDelta(const StripeReader& reader, std::string_view bytes, uint64_t offset);
  size_t MaxDeltas() const;
  const CompactPage* Resident(const PageKey& key) const;
  void Materialize();
  bool ValidRecords(const PageKey& key, const Page& page) const;
  Status Pin(SegmentId id);
  uint64_t ReserveCost(const PageKey& key, size_t bytes, size_t payload, size_t entries) const;
  Segment& Source(SegmentId id) const;
  bool Fits(uint64_t bytes) const;
  bool CanKeepContents(const Changes& changes, uint64_t dirty) const;
  bool ShouldRotate() const;
  std::set<SegmentId> Retain(uint64_t& sparse) const;
  Status PackCheckpoint(Segment& fresh);
  Status BuildCheckpoint(Segment& fresh, const std::set<SegmentId>& keep);
  Status CheckPage(const PageKey& key, const Location& ref, std::string_view bytes, Page& page) const;
  Status ReadPage(const PageKey& key, const Location& ref, Page& out);
  const Config config_;                                   // Fixed for the lifetime of this shard.
  Backend& backend_;                                      // Owns the lease and the durable head.
  std::unique_ptr<Segment> segment_;                      // Read-only on recovery, appendable after replacement.
  uint64_t next_ = 1;                                     // Next local inode sequence, before adding shard bits.
  std::map<SegmentId, std::unique_ptr<Segment>> sealed_;  // Directly reachable images from previous heads.
  uint64_t reservation_ = 0;  // Scaled checkpoint reservation, including dependency rewrites.
  uint64_t dirty_bytes_ =
      0;  // Changed images and newly supplied contents. Existing extents are charged to their source.
  bool keep_contents_ = false;             // A move in this commit forbids evacuating any payload.
  Index index_;                            // One entry per live page including staged pages.
  components::AllocationMeter pin_meter_;  // Shared by tentative and confirmed pins.
  Pins deltas_{&pin_meter_};               // Synced pages with outstanding deltas, never evicted.
  Changes dirty_;                          // Latest image per changed range, empty pages are tombstones.
  uint64_t delta_charge_ = 0;              // Retained allocations pinned against the cache for outstanding redo.
  PageCache cache_;                        // Immutable page images with a sparse restart index.
  ContentCache contents_;                  // Holds immutable file bytes only when metadata leaves room.
  components::Fanout read_pool_;           // Lazy per-owner helpers. No borrowed storage survives a demand read.
  Stats stats_;                            // Local counters updated only by the shard sequencer.
};
}  // namespace neofs
