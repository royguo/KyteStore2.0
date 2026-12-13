#pragma once
#include <atomic>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <thread>

#include "monitoring/metrics.h"

namespace kytestore::kitecache {
class Bucket;

// One worker per nonempty writer grant. A borrowed bucket stays alive until Stop has joined the thread.
// No worker operation takes the shard gate, publishes remote files or waits on the control thread.
class EvictionWorker {
 public:
  EvictionWorker(EvictionOptions options, Metrics& metrics) : metrics_(metrics), options_(options) {}
  ~EvictionWorker() { Stop(); }
  void Start(std::vector<Bucket*> buckets);
  void Cancel();
  void Stop();
  Status Admit(Bucket&, std::string_view, std::string_view, uint64_t ttl_ms);
  EvictionStats Stats() const;

 private:
  struct Request {
    Bucket& bucket;                 // Pinned by the submitting caller's shared shard gate.
    std::string_view key;           // Borrowed until the worker signals completion.
    std::string_view value;         // Borrowed for the same lifetime, including a large separated value.
    uint64_t ttl_ms;                // Relative lifetime starting at commit, zero means permanent.
    Status result{};                // Worker outcome or BUSY on cancellation before execution.
    bool done = false;              // The caller may now destroy the request.
    std::condition_variable ready;  // One waiting submitter, guarded by the worker mutex.
    Request(Bucket& b, std::string_view k, std::string_view v, uint64_t ttl)
        : bucket(b), key(k), value(v), ttl_ms(ttl) {}
  };
  void Run(std::vector<Bucket*> buckets);
  void Execute(Request&);
  Metrics& metrics_;                  // Events are limited per instance, independent of the number of buckets.
  const EvictionOptions options_;     // Immutable local settings for this SDK.
  mutable std::mutex mutex_;          // Serializes request ownership, completion and statistics only.
  std::condition_variable wake_;      // Interrupts the interval for admission or retirement.
  std::deque<Request*> queue_;        // FIFO of blocked callers, never retained across a handoff.
  EvictionStats stats_;               // Accumulated over successive local writer grants.
  std::atomic<bool> canceled_{true};  // Stops new sweeps and queued admissions during retirement.
  std::thread thread_;                // Absent while the SDK is a reader, standby or empty owner.
};
}  // namespace kytestore::kitecache
