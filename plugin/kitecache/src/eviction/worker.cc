#include "eviction/worker.h"

#include <algorithm>
#include <chrono>

#include "bucket/bucket.h"

namespace kytestore::kitecache {
void EvictionWorker::Start(std::vector<Bucket*> buckets) {
  if (buckets.empty()) return;
  canceled_ = false;
  thread_ = std::thread(&EvictionWorker::Run, this, std::move(buckets));
}

void EvictionWorker::Cancel() {
  std::lock_guard lock(mutex_);
  canceled_ = true;
  // Never leave a waiting Put pinning the old shard. The worker still owns any dequeued request
  // and will signal it before exiting, even if that request outlives the grant.
  for (auto* request : queue_) {
    request->result = {KYTESTORE_BUSY};
    request->done = true;
    request->ready.notify_one();
  }
  queue_.clear();
  wake_.notify_one();
}

void EvictionWorker::Stop() {
  Cancel();
  if (thread_.joinable()) thread_.join();
}

EvictionStats EvictionWorker::Stats() const {
  std::lock_guard lock(mutex_);
  return stats_;
}

Status EvictionWorker::Admit(Bucket& bucket, std::string_view key, std::string_view value, uint64_t ttl) try {
  Request request(bucket, key, value, ttl);
  std::unique_lock lock(mutex_);
  if (canceled_) return {KYTESTORE_BUSY};
  queue_.push_back(&request);
  wake_.notify_one();
  request.ready.wait(lock, [&] { return request.done; });
  return std::move(request.result);
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

void EvictionWorker::Execute(Request& request) {
  // Re-read policy and capacity after queuing. Only this pass may select victims for a waiting Put.
  Reclaimed victims;
  std::string unused;
  auto s = request.bucket.Apply(Operation::Put, request.key, request.value, request.ttl_ms, unused, &victims);
  std::lock_guard lock(mutex_);
  ++stats_.pressure_puts;
  stats_.expired_keys += victims.expired;
  stats_.evicted_keys += victims.lru;
  if (s.code == KYTESTORE_IO_ERROR || s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_OUT_OF_MEMORY)
    ++stats_.failures;
  request.result = std::move(s);
  request.done = true;
  request.ready.notify_one();
}

void EvictionWorker::Run(std::vector<Bucket*> buckets) {
  using Clock = std::chrono::steady_clock;
  const auto interval = std::chrono::milliseconds(options_.interval_ms);
  auto due = Clock::now() + interval;
  size_t cursor = 0, remaining = 0;
  while (!canceled_) {
    Request* request = nullptr;
    {
      std::unique_lock lock(mutex_);
      if (!remaining) wake_.wait_until(lock, due, [&] { return canceled_ || !queue_.empty(); });
      if (canceled_) return;
      if (!queue_.empty()) {
        request = queue_.front();
        queue_.pop_front();
      }
      if (!remaining && Clock::now() >= due) {
        remaining = std::min<size_t>(options_.buckets_per_round, buckets.size());
        ++stats_.rounds;
      }
    }
    // Interleave pressured writes with bucket visits so neither queue starves under sustained load.
    if (request) Execute(*request);
    if (!remaining || canceled_) continue;
    EvictionVisit visit;
    auto s = buckets[cursor]->Maintain(canceled_, visit);
    cursor = (cursor + 1) % buckets.size();
    if (!--remaining) due = Clock::now() + interval;
    if (!s.ok()) metrics_.Log(Metrics::Event::kEvictionFailed, s.code);
    std::lock_guard lock(mutex_);
    stats_.buckets_visited += visit.visited;
    stats_.expired_keys += visit.removed.expired;
    stats_.evicted_keys += visit.removed.lru;
    stats_.failures += !s.ok();
  }
}
}  // namespace kytestore::kitecache
