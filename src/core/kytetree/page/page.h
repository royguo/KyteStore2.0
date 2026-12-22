#pragma once

#include <algorithm>
#include <atomic>
#include <list>
#include <map>
#include <unordered_map>

#include "index/directory.h"
#include "kytestore/tree/tree.h"

namespace kytestore::tree::detail {
inline size_t Wire(const Record& row) { return 8 + row.key.size() + row.value.size(); }
inline Status Corrupt() { return {KYTESTORE_CORRUPTION, "invalid KyteTree image"}; }

// Borrowed values never outlive their immutable page or input batch.
struct Entry {
  std::string_view key, value;  // Byte ranges in the owning image.
  bool erased;                  // Tombstones hide the same key in older layers.
  Record Copy() const { return {std::string(key), std::string(value), erased}; }
};
using Rows = std::vector<Entry>;
inline size_t Wire(Entry row) { return 8 + row.key.size() + row.value.size(); }

// Keep rows in their durable encoding. The offset array is private to RAM.
// A batch can splice entire intervals from an older page without rebuilding
// each key/value or retaining a reference to the old snapshot.
class Image {
 public:
  Image() = default;
  void Append(Entry row);  // Private builders only. Published images are immutable.
  Image(std::string_view payload, std::span<const Entry> validated);
  explicit Image(std::span<const Entry> edits, const Image* older = nullptr);
  Image(const Image& older, const Image& newer);
  Image(const Image& from, size_t begin, size_t end);
  size_t Count() const { return offsets_.size(); }
  std::string_view Payload() const { return data_; }
  size_t Charge() const { return sizeof(Image) + data_.capacity() + 1 + offsets_.capacity() * sizeof(Position); }
  size_t Offset(size_t i) const { return i == Count() ? data_.size() : offsets_[i].offset; }
  std::string_view Key(size_t i) const;
  Entry At(size_t i) const;
  size_t LowerBound(std::string_view key, size_t first = 0) const;
  std::optional<Entry> Exact(std::string_view key) const;

 private:
  void Index(std::string_view key, size_t offset);
  void Append(const Image& from, size_t begin, size_t end);
  std::string data_;  // Concatenated length-prefixed keys and values.
  // With fixed-width keys, the first and last key prove whether all
  // interior keys share a prefix. Keep the ordering suffix next to the offset.
  struct Position {
    uint32_t offset;  // Start of a serialized row.
    uint32_t suffix;  // Last four bytes interpreted in lexicographic order.
  };
  uint32_t width_ = 0;             // Zero for variable width or short keys.
  std::vector<Position> offsets_;  // Start of each sorted record.
};
using Pin = std::shared_ptr<const Image>;
using Generation = std::shared_ptr<const uint64_t>;
struct Part {
  Pin dirty;            // Non-null until this exact immutable image has been flushed.
  Generation segment;   // A live reference prevents GC from deleting a file under a reader.
  uint64_t offset = 0;  // Frame start in the metadata segment.
  uint32_t length = 0;  // Frame length including integrity checks.
};
struct Leaf {
  uint64_t id = 0;          // Stable logical page ID, independent of physical relocation.
  std::string low;          // Inclusive separator, not necessarily a surviving key.
  std::vector<Part> parts;  // Base first, deltas oldest to newest. Last delta may be active.
  size_t Dirty() const;
};
using Slot = std::shared_ptr<const Leaf>;
struct Footprint {
  uint64_t bytes = 0;      // Encoded bytes in all referenced frames.
  uint64_t pages = 0;      // Leaves with at least one persisted delta.
  uint64_t fragments = 0;  // Persisted delta count.
  void Account(const Leaf& leaf, int sign);
};
struct Root {
  Footprint footprint;    // Incrementally updated, never scan the shard for a hot-path metric.
  uint64_t lsn = 0;       // Atomic batch sequence, distinct from the storage generation.
  uint64_t next = 2;      // Next unused logical page ID.
  uint64_t dirty = 0;     // Unflushed decoded page charge.
  Directory<Slot> pages;  // In-memory separator directory. A slot references an immutable page version.
  size_t Locate(std::string_view key) const;
};
using Snapshot = std::shared_ptr<const Root>;
Status Validate(const WriteBatch& batch, uint32_t page_bytes);
Rows Normalize(std::span<const Record> rows);
std::optional<Entry> Previous(std::span<const Pin> layers, std::string_view key);
std::optional<Entry> Previous(std::span<const Part> resident, std::string_view key);

struct Counters {
  std::atomic<uint64_t> splits{}, merges{}, consolidations{};               // Structural operations.
  std::atomic<uint64_t> bases{}, deltas{}, reads{}, shared{}, evictions{};  // Cache activity.
};
struct Need {
  const Leaf* leaf;  // Pinned by a read view or a writer's working directory.
  size_t index;      // Zero for base, otherwise delta ordinal.
  Pin* output;       // Owned by the caller until Load returns.
};
class Cache {
 public:
  Cache(Storage& store, Counters& counters) : store_(store), counters_(counters) {}
  Status Load(std::span<const Need> needs);
  void Keep(const Part& ref, bool delta, Pin pin);
  void Resize(uint64_t limit);
  void Clear();
  void Forget(uint64_t segment);
  uint64_t Size() const;

 private:
  using Key = std::pair<uint64_t, uint64_t>;  // Segment ID and immutable offset.
  struct Entry {
    Pin pin;                       // May outlive eviction while held by a reader.
    bool delta;                    // Selects the protected delta LRU.
    std::list<Key>::iterator pos;  // Owning chain's recency node.
  };
  struct Flight {
    BlobSdkEvent done;  // Broadcast on success and on failure.
    Status status;      // Written once before signaling.
    Pin pin;            // Shared result, even for a cache with no spare bytes.
  };
  void Trim();
  Storage& store_;                   // Owned by the enclosing context.
  Counters& counters_;               // Shared atomic observations.
  mutable std::mutex mutex_;         // Never held across storage or runtime waits.
  uint64_t budget_ = 0, bytes_ = 0;  // Clean cache target and current charge.
  std::list<Key> bases_, deltas_;    // Newest first.
  std::unordered_map<uint64_t, std::unordered_map<uint64_t, Entry>> entries_;  // Only resident immutable fragments.
  std::map<Key, std::shared_ptr<Flight>> flights_;                             // One producer per cold fragment.
};
struct Context {
  Context(Options options, std::shared_ptr<Storage> store)
      : options(options), store(std::move(store)), cache(*this->store, counters) {
    cache.Resize(options.memory_bytes);
  }
  uint64_t retained = UINT64_MAX;  // Upper bound for the combined cache apart from the minimum working set.
  void Resize(uint64_t dirty) {
    auto total = std::min(retained, options.memory_bytes);
    cache.Resize(total - std::min(dirty, total));
  }
  Options options;                 // Validated once before recovery.
  std::shared_ptr<Storage> store;  // Exclusive owner retained by all read views.
  Counters counters;               // Lifetime matches the cache.
  Cache cache;                     // Dirty images live in the root, never in this eviction domain.
};
Status Materialize(Context& c, const Leaf& leaf, Pin& image);
Status Consolidate(Context& c, const Leaf& leaf, uint64_t& next_id, Directory<Slot>& pages, uint64_t& dirty,
                   bool observe);
Status Apply(Context& c, const Snapshot& before, const Rows& changes, Snapshot& after, bool observe = true);
Status Lookup(Context& c, const Root& root, std::span<const std::string> keys, ReadView::Results& results, bool floor,
              std::string_view lower);
}  // namespace kytestore::tree::detail
