#pragma once
#include <chrono>
#include <functional>

#include "components/fanout.h"
#include "format/records.h"
#include "index/inode_usage.h"
#include "index/parents.h"
#include "protocol.h"
#include "storage/content_cache.h"
#include "storage/data_blob_manager.h"
#include "storage/tree/index.h"
#include "storage/write_group.h"

namespace neofs {
// A snapshot of retained cache charges. It excludes the routing index, scratch
// allocations for the active request and the allocator's own bookkeeping.
struct CacheUsage {
  uint64_t pins;      // Dirty bases and deltas awaiting checkpoint.
  uint64_t pages;     // Clean KyteTree images.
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

// A shard has exactly one KyteTree. Content reads use separate Data
// Blobs and share only the shard budget and sequencer with the tree.
class Journal {
 public:
  Journal(const Config& config, Backend& backend, components::Fanout helpers = {})
      : config_(config), backend_(backend), helpers_(std::move(helpers)) {}
  Status Recover(Parents& parents, PublishedPrefix expected, std::function<Status()> verify = {});
  metadata::Index& Rows() const { return *rows_; }
  PublishedPrefix Prefix() const { return {Rows().Head(), stats_.tail_bytes}; }
  bool ForgetContent(const Payload& old) { return contents_.Forget(old); }
  void CacheContent(const Payload& ref, std::string_view data) {
    contents_.Put(ref, data, metadata::ContentBudget(config_));
  }
  std::span<ContentRead> CacheMisses(std::span<ContentRead>);
  Status ReadContents(std::span<ContentRead> requests, const std::map<SegmentId, Segment*>& data) {
    return ReadRecords(requests, true, data, kDataHeader, metadata::ContentBudget(config_));
  }
  Status Checkpoint() { return Rows().Checkpoint(); }
  Status Commit(uint32_t mutations, WriteGroup* data = nullptr);
  uint64_t PhysicalBytes(uint64_t length) const { return backend_.PhysicalBytes(length); }
  InodeUsage inodes;      // Shard totals in the same WAL frame as the admitted mutations.
  DataBlobManager blobs;  // Allocation and retention share the checkpoint boundary.
  Stats& Metrics() { return stats_; }
  Backend& Storage() { return backend_; }
  uint64_t Next() const { return next_; }
  void AdvanceTo(uint64_t next) { next_ = next; }
  CacheUsage Usage() const {
    auto budget = Rows().Usage();
    return {budget.dirty_bytes, budget.cache_bytes, contents_.Bytes()};
  }
  const Stats& Counters() const { return stats_; }

 protected:
  Status ReadRecords(std::span<ContentRead>, bool demand, const std::map<SegmentId, Segment*>&, size_t header,
                     uint64_t budget);
  static uint64_t Micros() {
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }
  const Config config_;         // Fixed for this shard.
  Backend& backend_;            // Owns the lease and the durable head.
  uint64_t next_ = 1;           // Next local inode sequence before adding shard bits.
  ContentCache contents_;       // Immutable Data Blob ranges.
  components::Fanout helpers_;  // Shared NM workers. Join before releasing segments.
  Stats stats_;                 // Updated only by the shard sequencer.
 private:
  std::unique_ptr<metadata::Index> rows_;  // Mounted once, after the fence has been checked.
};
}  // namespace neofs
