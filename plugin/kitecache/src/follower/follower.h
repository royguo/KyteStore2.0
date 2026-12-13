#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <vector>

#include "monitoring/metrics.h"

namespace kytestore::kitecache {
// One fixed set of buckets per reader. The shard maintenance thread opens their published
// RocksDB secondaries and catches them up when heads change. Readers never acquire a writer grant.
class Follower {
 public:
  class View {
   public:
    virtual ~View() = default;
    // Only the refresh worker calls CatchUp. CONFLICT asks it to open an independent DB for this head.
    virtual Status CatchUp(BlobId head) = 0;
    virtual Status Get(std::string_view key, std::string& value) const = 0;
    virtual Status Exist(std::string_view key, bool& found) const = 0;
  };
  using Inspect = std::function<Status(const std::vector<uint64_t>&, std::vector<BlobId>&)>;
  using Open = std::function<Status(uint32_t, BlobId, std::shared_ptr<View>&)>;
  using Clock = std::function<uint64_t()>;  // Monotonic milliseconds including suspend. UINT64_MAX on clock failure.

  Follower(const FollowerOptions&, std::vector<uint32_t> buckets, Metrics&, Inspect, Open, Clock);
  Status Read(uint32_t bucket, const Request&, std::string& result);
  // Single maintenance thread only. Check every assigned bucket, even before its first read.
  void Refresh(const std::atomic<bool>& stopping);
  FollowerStats Stats() const;

 private:
  struct Slot {
    uint32_t bucket = 0;         // Fixed bucket ID in this namespace, sorted once at startup.
    BlobId head{};               // Identity, never a comparable version number.
    std::shared_ptr<View> view;  // Null with ready=true represents a confirmed unpublished bucket.
    uint64_t checked = 0;        // Time at the start of the last successful inspection, in boot milliseconds.
    uint64_t revision = 0;       // Invalidation during a batch discards the outstanding inspection.
    bool ready = false;          // Covers both a read-only view and a confirmed empty bucket.
  };
  struct Pin {
    Slot* slot = nullptr;              // Stable until the reader closes after all foreground calls return.
    std::shared_ptr<const View> view;  // Pins this DB even if a newer head is installed.
    BlobId head{};                     // A late failure on the previous head must not invalidate a successful catch-up.
    uint64_t checked = 0;              // Bounds the age of this specific result.
  };
  Status Acquire(uint32_t, Pin&);
  kytestore_status_t Lookup(const std::vector<uint64_t>&, std::vector<BlobId>&, uint64_t started) const;
  kytestore_status_t OpenCurrent(uint32_t bucket, BlobId& head, uint64_t& started, std::shared_ptr<View>& next);
  void Install(Slot&, BlobId, uint64_t started, kytestore_status_t);
  bool Fresh(uint64_t checked) const;
  const FollowerOptions options_;
  Metrics& metrics_;  // Owned by the shard, including during background shutdown.
  const Inspect inspect_;
  const Open open_;
  const Clock now_;
  mutable std::mutex mutex_;  // Protects mutable slot fields. No Blob or RocksDB I/O while held.
  std::vector<Slot> slots_;   // One per assigned bucket. Neither order nor size changes after construction.
};
}  // namespace kytestore::kitecache
