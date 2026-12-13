#pragma once

#include <atomic>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>

#include "monitoring/metrics.h"

namespace kytestore::kitecache {
// A local cache of immutable published directories. No writer lease, assignment or mutation
// capability is required. The caller runs Refresh on the existing shard maintenance thread.
class Follower {
 public:
  class View {
   public:
    virtual ~View() = default;
    virtual Status Get(std::string_view key, std::string& value) const = 0;
    virtual Status Exist(std::string_view key, bool& found) const = 0;
  };
  using Inspect = std::function<Status(const std::vector<uint64_t>&, std::vector<BlobId>&)>;
  using Open = std::function<Status(uint32_t, BlobId, std::shared_ptr<const View>&)>;
  using Clock = std::function<uint64_t()>;  // Monotonic milliseconds including suspend. UINT64_MAX on clock failure.

  Follower(const FollowerOptions&, Metrics&, Inspect, Open, Clock);
  Status Read(uint32_t bucket, const Request&, std::string& result);
  using Subscription = std::function<bool(uint32_t)>;
  // Single maintenance thread only. Prime subscribed buckets before their first read, then rotate cold requests.
  void Refresh(const std::atomic<bool>& stopping, uint32_t bucket_count = 0, const Subscription& subscribed = {});
  FollowerStats Stats() const;

 private:
  struct Slot {
    BlobId head{};                     // Identity, never a comparable version number.
    std::shared_ptr<const View> view;  // Null with ready=true represents a confirmed unpublished bucket.
    uint64_t checked = 0;              // Time at the start of the last successful inspection, in boot milliseconds.
    uint64_t used = 0;                 // Recency within this SDK, independent of the writer's KV policy.
    uint64_t revision = 0;             // Invalidation during a batch discards the outstanding inspection.
    bool ready = false;                // Covers both a read-only view and a confirmed empty bucket.
  };
  using Entry = std::shared_ptr<Slot>;
  struct Pin {
    Entry slot;                        // Keeps a bucket resident through the read.
    std::shared_ptr<const View> view;  // Pins this DB even if a newer head is installed.
    uint64_t checked = 0;              // Bounds the age of this specific result.
  };
  Status Acquire(uint32_t, Pin&);
  void Schedule(const std::atomic<bool>&, uint32_t, const Subscription&);
  kytestore_status_t Lookup(const std::vector<uint64_t>&, std::vector<BlobId>&, uint64_t started) const;
  kytestore_status_t OpenCurrent(uint32_t bucket, BlobId& head, uint64_t& started, std::shared_ptr<const View>& next);
  void Install(uint32_t, const Entry&, BlobId, uint64_t started, kytestore_status_t);
  bool Fresh(uint64_t checked) const;
  const FollowerOptions options_;
  Metrics& metrics_;  // Owned by the shard, including during background shutdown.
  const Inspect inspect_;
  const Open open_;
  const Clock now_;
  mutable std::mutex mutex_;         // Guards only the catalog and slot state. No Blob or RocksDB I/O under this mutex.
  std::set<uint32_t> wanted_;        // Bounded, coalesced cold reads for the next background round.
  std::map<uint32_t, Entry> slots_;  // Only the worker admits and retires resident views.
  uint64_t use_ = 0;                 // Incremented on access, independent of background refreshes.
};
}  // namespace kytestore::kitecache
