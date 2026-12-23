#pragma once
#include <algorithm>
#include <shared_mutex>

#include "bucket/bucket.h"
#include "eviction/worker.h"
#include "follower/follower.h"
#include "resources.h"
#include "shard/plan.h"

namespace kytestore::kitecache {
// The SDK uses one controller, one renewal thread and one eviction worker for all its active shard grants.
class Shard {
 public:
  Shard(const Sdk&, const PeerConnection&, KiteCacheOptions, std::string identity, uint32_t max_calls);
  ~Shard() { Stop(); }
  Status Start(PeerInfo);
  void Stop();
  Status Snapshot(ShardSnapshot&) const;
  Status BucketOwner(uint32_t bucket, uint64_t& sdk_id) const;
  Status Usage(uint32_t bucket, BucketUsage&) const;
  EvictionStats Stats() const {
    auto stats = eviction_.Stats();
    if (resources_) {
      stats.compactions = resources_->compactions->load();
      stats.bucket_rebuilds = resources_->rebuilds.load();
    }
    return stats;
  }
  HouseCleanerStats CleaningStats() const { return cleaner_.Stats(); }
  FollowerStats Following() const { return follower_ ? follower_->Stats() : FollowerStats{}; }
  Status Describe(const ResourcePlan&, const BlobSdkRuntime::Stats&, std::string&) const;
  Status Apply(const Request&, std::string& result);
  Status Handle(uint64_t source, std::string_view request, std::string& result);
  Status Flush();

 private:
  using Buckets = std::map<uint32_t, std::unique_ptr<Bucket>>;
  Status Route(const Request&, std::string&);
  Status Execute(Bucket&, const Request&, std::string& result);
  Status LocalUsage(uint32_t bucket, BucketUsage&) const;
  bool Subscribed(uint32_t bucket) const {
    return std::binary_search(roles_.begin(), roles_.end(), bucket % options_.shard_count);
  }
  Status RefreshRoutes();
  Status Activate(bool clean);
  void Retire();
  void Maintain();
  void Wake();
  Status Publish(Buckets&, bool manual, bool periodic = false);
  const Sdk& sdk_;                     // Borrowed through final release.
  const PeerConnection& peer_;         // Peer registration and route snapshots outlive Stop.
  const std::vector<uint16_t> roles_;  // Kept once per SDK, separate from copied bucket options.
  const KiteCacheOptions options_;     // Immutable geometry and local engine settings.
  const std::string identity_;         // Formatted descriptor ID, immutable for this instance.
  mutable CallWindow calls_;           // Local API admission. Peer handlers use their own reserved worker capacity.
  Metrics metrics_;                    // Outlives the renewal thread and the writer failure log.
  Ownership ownership_;                // Separate parent grants for the installed writer roles.
  std::unique_ptr<BucketResources> resources_;  // Shared across the SDK's local RocksDB instances.
  std::unique_ptr<Follower> follower_;          // Published views only. Destroy before the shared block cache.
  PeerInfo self_{};                             // Stable Coordinator member and role after registration.
  std::mutex control_;              // Serializes acquire, release, publication and GC. Never acquired by KV calls.
  mutable std::shared_mutex gate_;  // Pins the installed set until a foreground call completes. No RPC during swaps.
  std::vector<std::atomic<uint64_t>> turns_;  // Per-shard round robin survives periodic routing table replacements.
  Plan routes_;                               // Cached writer and reader endpoints by shard.
  Buckets buckets_;                           // Local stores visible together under gate_.
  HouseCleaner cleaner_;               // Runs on the controller, serialized with head publication and grant changes.
  EvictionWorker eviction_;            // Joins before any bucket from the current serving set is released.
  Ownership::Holdings installed_;      // Fixed writer scope, including shards with no buckets.
  bool active_ = false;                // Local stores installed. All configured grants must be live.
  std::atomic<bool> stopping_{false};  // Reject peers before the final barrier.
  std::mutex wake_mutex_;              // Protects wakeups independent of remote I/O.
  std::condition_variable wake_;       // Periodic maintenance, explicit invalidation and shutdown.
  bool signaled_ = false;              // A pending wake is retained across a concurrent wait.
  std::thread worker_;                 // Refreshes peer routes, handles native flush and retires old objects.
};
}  // namespace kytestore::kitecache
