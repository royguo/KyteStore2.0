#pragma once
#include <memory>
#include <optional>
#include <vector>

#include "kytestore/cpp/peer.h"
namespace kytestore::kitecache {
inline constexpr uint32_t kMaxLevels = 16;
enum class Compression { kNone, kSnappy };

enum class RecoveryPolicy {
  kBestEffort,  // Reuse readable remote files. Unflushed updates and deletes may be lost after a crash.
  kCleanStart,  // Start empty once, at writer initialization. Requires exclusive ownership of the bucket.
};

// Local settings for the single eviction worker of an active writer. They can change on reopen.
struct EvictionOptions {
  uint32_t interval_ms = 1000;      // Delay between background rounds in milliseconds, at least one.
  uint32_t buckets_per_round = 64;  // Maximum holdings visited per round in rotating order, at least one.
  uint32_t keys_per_batch = 256;    // Max removals per periodic bucket visit, 1..65536. Pressure writes are atomic.
  uint32_t high_watermark_percent = 95;  // Start trimming at this percentage of each bucket's capacity, at most 100.
  uint32_t low_watermark_percent = 90;   // Stop trimming at or below this percentage, 1..high_watermark_percent-1.
  // Minimum interval between requests to flush cold deletions in one bucket. Zero allows every visit.
  uint32_t delete_flush_interval_ms = 30000;
};

struct EvictionStats {
  uint64_t rounds = 0;           // Background rounds started since this KiteCache opened, across all grants.
  uint64_t buckets_visited = 0;  // Visits to open local databases, including visits finding no work.
  uint64_t expired_keys = 0;     // Expired entries removed from the policy index.
  uint64_t evicted_keys = 0;     // Live keys evicted in LRU order across local buckets.
  uint64_t pressure_puts = 0;    // Puts sent to the worker for capacity checks and possible reclamation.
  uint64_t compactions = 0;      // Successful RocksDB compaction jobs across both column families and all grants.
  uint64_t bucket_rebuilds = 0;  // Empty heads published after confirmed data loss, excluding requested clean starts.
  uint64_t failures = 0;         // Failed maintenance visits and storage errors on pressure writes.
};

// Local writer settings. The shard controller runs the House Cleaner independently of KV eviction.
struct HouseCleanerOptions {
  uint32_t interval_ms = 300000;      // Target delay between periodic file scans of a bucket, in ms. At least one.
  uint32_t startup_delay_ms = 10000;  // First follow-up after activation, in ms. At least one.
  uint32_t buckets_per_round = 4;     // Maximum background bucket pages per controller round. At least one.
  uint32_t page_size = 64;            // Name bindings per page, 1..256.
  uint32_t unlink_concurrency = KYTESTORE_BLOB_DEFAULT_UNLINK_CONCURRENCY;  // Unopened bucket unlinks, 1..64.
};

struct HouseCleanerStats {
  uint64_t scans = 0;     // Bucket scans started, including startup scans and retries from the beginning.
  uint64_t pages = 0;     // Successfully processed pages, including empty checks.
  uint64_t unlinked = 0;  // Confirmed name removals, even on partially failed pages. Physical GC is asynchronous.
  uint64_t failures = 0;  // Interrupted bucket scans. A retry never reuses the failed page's snapshot.
};

// Opting in makes this SDK a read-only Coordinator member. It can never take a writer grant.
// Refresh age is measured from the last confirmed head lookup, not from the user's last Put.
struct FollowerOptions {
  uint32_t refresh_interval_ms = 1000;  // Period between background head checks and secondary catch-ups.
  uint32_t max_staleness_ms = 5000;     // Fail closed after this long without confirmation, at least one interval.
  // Positive per-reader startup limit for all buckets assigned to shard_ids, including empty ones.
  // Each published bucket keeps a RocksDB secondary with its own internal reclamation thread.
  uint32_t max_open_buckets = 64;
  bool fallback_to_writer = false;  // On view failure only, allow a peer read that may see unpublished data.
};

struct FollowerStats {
  uint64_t views = 0;                // Confirmed buckets, including empty ones. Zero before the first refresh.
  uint64_t oldest_check_age_ms = 0;  // Oldest last-confirmed head lookup, zero when there are no views.
  uint64_t changed = 0;              // Confirmed head changes, including the first observation of each slot.
  uint64_t unchanged = 0;            // Head checks that reused the same local snapshot.
  uint64_t errors = 0;               // Failed head checks, opens or catch-ups, counted per bucket.
  uint64_t fallbacks = 0;            // Requests sent to writer routing after a local failure.
};

// Local to one KiteCache handle, including its Blob SDK. These limits never enter the namespace descriptor.
struct ResourceLimits {
  uint32_t cpu_cores = 4;              // CPU sizing budget, subject to host affinity and quota.
  uint64_t memory_bytes = 1ULL << 30;  // Managed memory for Blob, Peer exchanges and RocksDB, at least 64 MiB.
  uint32_t max_inflight_rpcs = 0;      // Physical CS RPC ceiling. Zero uses the SDK plan.
};

struct ResourcePlan {
  ResourceLimits limits{};          // Effective limits after host and runtime checks.
  BlobSdkRuntime::Plan blob{};      // Single Blob runtime used by every bucket and peer on this handle.
  uint64_t work_bytes = 0;          // Temporary request and reply allowance, in bytes.
  uint64_t rocksdb_bytes = 0;       // Shared block cache including charged MemTables, in bytes.
  uint64_t memtable_bytes = 0;      // Per-CF target in bytes, zero on a follower.
  uint32_t compaction_threads = 0;  // Concurrent compactions across all local buckets, zero on a follower.
  uint32_t max_calls = 0;           // Concurrent application KV calls, independent of incoming peer handlers.
  PeerOptions peer{};               // Effective Peer limits. Zero port still requests ephemeral bind.
};

struct KiteCacheOptions {
  uint64_t capacity_bytes = 0;  // Maximum live key + value bytes. Split evenly, remainder to lowest bucket IDs.
  uint16_t shard_count = 0;     // Required immutable shard count, 1 through 65,535.
  uint32_t bucket_count = 0;    // Required immutable number of independently managed buckets.
  uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID;  // One cache per namespace. Zero selects ID 1.
  // Leave peer.read_only at zero. Only run_as_read_follower selects the role.
  // peer.lease_ms sets the MS lease duration too (default 9 s, writer admission closes after 8 s).
  PeerOptions peer{};
  uint32_t wait_ms = 30000;  // Budget for waiting for a concurrent initializer, in milliseconds.
  RecoveryPolicy recovery_policy = RecoveryPolicy::kBestEffort;  // Per opener, independent of the shared geometry.
  // Only Data CF SSTs and BlobDB files use this layout. Policy SSTs, directories and descriptors use three copies.
  ReplicaType replica_type = ReplicaType::Replica;  // Replica, EcAw (aligned) or EcUaw (unaligned).
  uint16_t replica_count = 0;  // Data copies 1..64. Zero selects one for Replica and is required for EC.
  EcLayout ec{};               // EC stripe geometry, zero selects the Blob SDK defaults. Leave empty for Replica.
  // Local writer settings can change on reopen. They do not change the namespace's capacity.
  uint64_t memtable_bytes = 0;  // Zero sizes from the RocksDB share up to 128 MiB. Explicit range 64 KiB..64 GiB.
  uint64_t max_memory_bytes =
      0;  // Optional RocksDB sublimit (bytes). Zero uses the remainder of resources.memory_bytes.
  uint64_t sst_bytes = 128ULL << 20;  // SST and separated value file target in bytes, 64 KiB through 64 GiB.
  uint32_t num_levels = 4;            // Total LSM levels including L0, 2..16. A reopen must cover all populated levels.
  Compression compression = Compression::kSnappy;  // Codec for new SST blocks and separated values.
  // Separate values at or above this size in bytes on flush. Zero keeps new values inline.
  uint64_t blob_threshold_bytes = 16ULL << 10;
  // Only the active writer runs compaction. It uses the writer's CPU and streams directly
  // between Blobs without a local database directory. Deletion-heavy SSTs can trigger earlier.
  uint32_t l0_file_trigger = 8;         // RocksDB L0 compaction threshold per column family, 1..65535 files.
  uint32_t compaction_threads = 0;      // Zero sizes from CPU. Explicit writer limit 1..128 across all buckets.
  EvictionOptions eviction{};           // Local writer maintenance, independent of the namespace descriptor.
  HouseCleanerOptions house_cleaner{};  // Reclaim unreachable remote files, independent of TTL and capacity.
  // Periodically publish small writes for followers even if the MemTable never fills. Zero disables this timer.
  // Flush and native publication still work. This is a target interval, not a durability deadline.
  uint32_t publish_interval_ms = 0;
  bool run_as_read_follower = false;  // True joins as read-only and consumes published views on this SDK.
  FollowerOptions follower{};         // Used only when run_as_read_follower is true.
  // Required for writers and readers. Nonempty, distinct IDs in [0, shard_count).
  // Bucket i always belongs to shard i % shard_count. Membership never changes this mapping.
  std::vector<uint16_t> shard_ids;
  ResourceLimits resources{};  // Per-handle totals, including a caller-supplied SDK at its full configured limits.
};
// Estimated current occupancy of a single bucket. All sizes are in bytes.
struct BucketUsage {
  uint64_t user_written_bytes = 0;  // Live user key and value bytes, excluding engine overhead and old versions.
  uint64_t logical_bytes = 0;       // Data retained by the bucket's Blobs, counted once before replication.
  uint64_t physical_bytes = 0;      // Occupied storage for those Blobs, including redundancy and allocation overhead.
};

struct ShardGrant {
  uint16_t shard_id = 0;  // An exclusive writer shard in this namespace.
  uint64_t fence = 0;     // Current MS fencing token for this role only.
};
struct ShardSnapshot {
  uint64_t sdk_id = 0;              // This SDK's Coordinator identity.
  uint16_t shard_id = 0;            // First registered role, matching Info(). See shard_ids for the full set.
  uint64_t fence = 0;               // First active fence, or zero without a grant. Use grants for individual roles.
  std::vector<uint32_t> buckets;    // Sorted local buckets with an active grant.
  std::vector<uint16_t> shard_ids;  // Complete registered set, sorted for either role.
  std::vector<ShardGrant> grants;   // Active writer roles and tokens, sorted by shard ID. Empty on readers.
};

class KiteCache {
 public:
  KiteCache();
  ~KiteCache();
  KiteCache(const KiteCache&) = delete;
  KiteCache& operator=(const KiteCache&) = delete;
  // Plan the managed instance offline. No descriptor, services, workers or sockets are touched.
  static Status PlanResources(const KiteCacheOptions&, ResourcePlan&);
  Status GetResourcePlan(ResourcePlan&) const;
  // Own a single SDK sized from the total budget. Coordinator seeds are borrowed only during Initialize.
  Status Initialize(std::string_view coordinator_endpoints, const KiteCacheOptions&);
  // The caller owns sdk through Close. Serialize Initialize/Close with all uses of this instance.
  // A writer must register and acquire every requested shard. A conflict leaves no partial serving set.
  // Readers may overlap each other and a writer. Only run_as_read_follower selects the reader role.
  // A reader exceeding follower.max_open_buckets gets INVALID_ARGUMENT before registration.
  // Status::message includes both counts. Successful initialization starts background loading.
  Status Initialize(const Sdk& sdk, const KiteCacheOptions&);
  void Close();
  PeerInfo Info() const;
  BlobId DescriptorId() const;
  // Cached peer membership, refreshed asynchronously. Reports registered writers independently of MS grants.
  // Use LocalShard for the effective set on this SDK. Normal reads use the background snapshot.
  Status Topology(TopologySnapshot&) const;
  // Local routing hint for the fixed shard. It grants no write access.
  // A missing route returns UNAVAILABLE. Errors preserve sdk_id. No synchronous Coordinator or MS lookup.
  Status BucketOwner(uint32_t bucket_id, uint64_t& sdk_id) const;
  // Stable FNV-1a over binary key bytes, modulo bucket_count. Zero count returns UINT32_MAX.
  static uint32_t BucketForKey(std::string_view key, uint32_t bucket_count);
  // All writer grants become inactive together. A stopped writer keeps its configured IDs
  // for diagnosis and reports empty grants and buckets until Close and a fresh Initialize.
  Status LocalShard(ShardSnapshot&) const;
  // Process-local counters. Readers own no eviction worker.
  Status GetEvictionStats(EvictionStats& stats) const;
  Status GetHouseCleanerStats(HouseCleanerStats& stats) const;
  Status GetFollowerStats(FollowerStats& stats) const;  // Local reader counters. Zero on writers.
  // One process-local OpenMetrics document. No metadata or storage RPC is issued while collecting it.
  Status GetConfigJson(std::string& text) const;  // Local startup settings, no RPC.
  Status GetMetricsText(std::string& text) const;
  // Zero-based ID. Queries the active owner, forwarding once for a nonlocal bucket. Errors preserve usage.
  // User bytes include unflushed writes and exclude expired entries. Storage estimates cover the last
  // published directory and its live files, excluding temporary outputs and objects awaiting reclamation.
  Status GetBucketUsage(uint32_t bucket_id, BucketUsage& usage) const;
  // An active writer accepts any binary key. Local calls run directly. Other calls go one peer hop
  // to an eligible endpoint. Each remote request uses 30 bytes plus the key and Put value. The Get
  // reply is the raw value. Configure peer.max_message_bytes consistently across the instance.
  // TTL starts at the owner in milliseconds, zero means no expiration. Get returns NOT_FOUND on miss.
  // Output arguments change only on success.
  // A Put that may exceed capacity waits for the owner's worker to reclaim space before committing.
  // Owner calls check the local grant. Cold reads fetch remote blocks. A successful mutation can be lost before Flush.
  // Followers check TTL locally and leave writer LRU order unchanged. Until refresh, reads can return
  // an older published value.
  // Without fallback, expect UNAVAILABLE before the first confirmation and BUSY while the secondary
  // applies a new MANIFEST. Neither Get nor Exist initiates a refresh.
  // Nonlocal reads rotate among the registered writer and serving followers. Mutations go to the writer only.
  // Each request has a one-hop budget. Stale routes and expired grants can return BUSY, CONFLICT
  // or UNAVAILABLE. A lost mutation reply returns OUTCOME_UNKNOWN and is never replayed.
  Status Put(std::string_view key, std::string_view value, uint64_t ttl_ms = 0) const;
  Status Get(std::string_view key, std::string& value) const;
  Status Delete(std::string_view key) const;
  Status Exist(std::string_view key, bool& found) const;
  Status Touch(std::string_view key, uint64_t ttl_ms) const;
  // Each local head commits independently. Forwarded writes must be flushed on their owner.
  // Loss of any grant stops the entire writer, including forwarding, and Flush returns CONFLICT
  // unless a prior error interrupted publication. Close attempts a final flush only while live.
  Status Flush() const;

 private:
  Status Open(const Sdk* borrowed, std::string_view endpoints, const KiteCacheOptions&);
  struct Instance;
  std::unique_ptr<Instance> instance_;  // Set only after descriptor verification and peer registration.
};
}  // namespace kytestore::kitecache
