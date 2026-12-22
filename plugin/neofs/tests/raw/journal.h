#pragma once
#include "components/block_map.h"
#include "storage/journal.h"
#include "storage/page_cache.h"
#include "storage/stripe.h"

namespace neofs::test {
using Index = components::BlockMap<PageKey, Location, 64>;

// Isolated fixture for the original stripe codec and its fault-injection
// matrix. No filesystem, server or nm_bench target links this implementation.
class RawJournal final : public Journal {
 public:
  RawJournal(const Config& config, Backend& backend, components::Fanout helpers = {})
      : Journal(config, backend, std::move(helpers)), cache_(CacheBytes()) {}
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

  Status ReadContents(std::span<ContentRead> requests, bool demand = true) {
    if (demand) requests = CacheMisses(requests);
    std::map<SegmentId, Segment*> sources;
    for (auto& request : requests) sources.try_emplace(request.ref.segment, &Source(request.ref.segment));
    return ReadRecords(requests, demand, sources, kItemHeader, SpareBytes());
  }
  void CacheContent(const Payload& ref, std::string_view data) { contents_.Put(ref, data, SpareBytes()); }
  CacheUsage Usage() const { return {delta_charge_, cache_.Bytes(), contents_.Bytes()}; }
  Status Checkpoint();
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

 private:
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
  std::unique_ptr<Segment> segment_;                      // Read-only on recovery, appendable after replacement.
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
};
}  // namespace neofs::test
