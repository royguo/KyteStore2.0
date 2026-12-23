#pragma once

#include <optional>

#include "kytestore/config/registry.h"
#include "kytestore/cpp/runtime.h"
#include "kytestore/tree/storage.h"

namespace kytestore::tree {
struct Options {
  uint32_t page_bytes = 8192;              // Target encoded base size, part of the durable format.
  uint32_t max_deltas = 4;                 // Maximum persisted deltas per leaf before consolidation.
  uint64_t memory_bytes = 128ull << 20;    // Decoded page budget, excluding routing, readers and workspace.
  uint64_t checkpoint_bytes = 8ull << 20;  // Start a checkpoint at this much uncheckpointed WAL.
  uint32_t flush_bytes = 1u << 20;         // Target bytes per sequential metadata write.
  uint32_t max_segments = 32;              // Repack the live set at this many generations.
  void Register(config::Registry& registry);
};

struct Record {
  std::string key;      // Binary key, bytewise lexicographic order.
  std::string value;    // Binary value, including an empty value.
  bool erased = false;  // Internal overlay tombstone. Never returned by a successful read.
  bool operator==(const Record&) const = default;
};

class WriteBatch {
 public:
  void Reserve(size_t changes) { changes_.reserve(changes); }
  void Put(std::string key, std::string value) { changes_.push_back({std::move(key), std::move(value)}); }
  void Delete(std::string key) { changes_.push_back({std::move(key), {}, true}); }
  // The batch is a private overlay until Commit. Duplicate keys use the last mutation.
  std::span<const Record> Changes() const { return changes_; }

 private:
  std::vector<Record> changes_;  // In submission order, including tombstones.
};

struct Statistics {
  uint64_t lsn = 0;               // Last visible batch.
  uint64_t checkpoint_lsn = 0;    // Last published manifest.
  uint64_t pages = 0;             // Logical leaf count.
  uint64_t dirty_bytes = 0;       // Decoded, unflushed images reachable from the current root.
  uint64_t cache_bytes = 0;       // Decoded clean images.
  uint64_t live_page_bytes = 0;   // Reachable encoded bases and overlays, excluding obsolete segments.
  uint64_t delta_pages = 0;       // Leaves with at least one persisted delta.
  uint64_t delta_writes = 0;      // Persisted delta frames since open.
  uint64_t delta_bytes = 0;       // Physical bytes in the above frames.
  uint64_t delta_fragments = 0;   // On-disk delta references in the current root.
  uint64_t wal_bytes = 0;         // Newly appended WAL bytes since open.
  uint64_t wal_suffix_bytes = 0;  // WAL bytes copied during manifest switches.
  uint64_t wal_commit_us = 0;     // Time inside durable WAL commits, including storage waits.
  uint64_t publish_us = 0;        // Manifest switch time under the writer permit, including suffix copies.
  uint64_t page_bytes = 0;        // Encoded segment bytes written since open.
  uint64_t manifest_bytes = 0;    // Checkpoint mapping bytes written since open.
  uint64_t replayed = 0;          // Batches applied during open.
  uint64_t checkpoints = 0;       // Successfully published generations since open.
  uint64_t splits = 0;            // Additional leaves created by splits.
  uint64_t merges = 0;            // Removed routing boundaries during repack.
  uint64_t consolidations = 0;    // Materialized chains.
  uint64_t base_reads = 0;        // Physical base fragments loaded.
  uint64_t delta_reads = 0;       // Physical delta fragments loaded.
  uint64_t read_batches = 0;      // Storage gather requests.
  uint64_t evictions = 0;         // Clean fragments removed from cache.
  uint64_t shared_reads = 0;      // Concurrent misses joining an existing read.
  uint64_t background_runs = 0;   // Maintenance tasks actually started by the supplied runtime.
  uint64_t throttles = 0;         // Admissions waiting for checkpoint pressure to clear.
};

namespace detail {
struct Context;
struct Root;
class Engine;
}  // namespace detail

// A short-lived, immutable snapshot. A view pins old segment references until released.
class ReadView {
 public:
  uint64_t Sequence() const;
  // Includes private overlay images, excludes the shared clean cache.
  uint64_t DirtyBytes() const;
  Status Get(std::string_view key, std::string& value) const;
  Status Floor(std::string_view key, Record& row, std::string_view lower = {}) const;
  // Results are in input order. An absent key or predecessor is nullopt.
  using Results = std::vector<std::optional<Record>>;
  Status MultiGet(std::span<const std::string> keys, Results& out) const;
  Status MultiFloor(std::span<const std::string> keys, Results& out, std::string_view lower = {}) const;
  // Return at most limit rows in [begin,end). Empty end means unbounded.
  Status Scan(std::string_view begin, std::string_view end, size_t limit, std::vector<Record>& out,
              bool exclusive = false) const;
  // Build a private read-your-writes snapshot without appending a WAL frame.
  Status Overlay(const WriteBatch& edits, ReadView& result) const;

 private:
  friend class Tree;
  friend class detail::Engine;
  std::shared_ptr<detail::Context> context_;  // Cache and storage shared with other readers.
  std::shared_ptr<const detail::Root> root_;  // One publication, stable across coroutine waits.
};

// A move-only mutation prepared on an externally sequenced tree. The
// owner may use View() privately while CommitPrepared waits for storage.
// Discarding the object performs no write. Never acknowledge a private view.
class PreparedCommit {
 public:
  PreparedCommit() = default;
  PreparedCommit(PreparedCommit&&) = default;
  PreparedCommit& operator=(PreparedCommit&&) = default;
  ReadView View() const { return working_; }
  size_t Bytes() const { return frame_.size(); }
  bool RequiresCheckpoint() const { return spill_; }

 private:
  friend class detail::Engine;
  friend class Tree;
  std::shared_ptr<const detail::Root> base_;  // Exact parent, also invalidated by a checkpoint.
  ReadView working_;                          // Candidate immutable root pinned through the storage barrier.
  std::string frame_;                         // Existing WAL encoding, including the next LSN and checksum.
  bool spill_ = false;  // Oversized batches must complete alone, including the pressure checkpoint.
};

// One ordered writer, concurrent readers. No worker or coroutine is created at open.
// Close drains maintenance. Keep the runtime and storage dispatcher live until then.
class Tree {
 public:
  static Status Open(BlobSdkRuntime runtime, std::shared_ptr<Storage> storage, Options options,
                     std::unique_ptr<Tree>& out);
  // The caller serializes reads, commits and maintenance on its own coroutine.
  // Checkpoint pressure is handled before the next commit, never by a second worker.
  static Status OpenSequenced(std::shared_ptr<Storage> storage, Options options, std::unique_ptr<Tree>& out);
  ~Tree();
  Tree(const Tree&) = delete;
  Tree& operator=(const Tree&) = delete;
  ReadView Read() const;
  Status Commit(const WriteBatch& batch, std::optional<uint64_t> expected_lsn = {});
  // OpenSequenced only. Prepare may first checkpoint already committed rows.
  // Submit a nonempty batch, then consume its token once on the same tree.
  Status Prepare(const WriteBatch& batch, PreparedCommit& out);
  Status CommitPrepared(PreparedCommit pending);
  Status Flush();                           // Join the writer. Every successful commit has already synced its WAL.
  Status Checkpoint(bool compact = false);  // Incremental by default. Compact repacks all live rows.
  void Evict();                             // Drop only clean fragments, keeping all dirty overlays.
  Statistics Stats() const;
  Status Close();

 private:
  static Status OpenImpl(BlobSdkRuntime runtime, std::shared_ptr<Storage> storage, Options options,
                         std::unique_ptr<Tree>& out, bool sequenced);
  explicit Tree(std::shared_ptr<detail::Engine> engine) : engine_(std::move(engine)) {}
  std::shared_ptr<detail::Engine> engine_;  // Also held by every accepted background job.
};
}  // namespace kytestore::tree
