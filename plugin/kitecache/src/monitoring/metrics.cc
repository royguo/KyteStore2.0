#include "monitoring/metrics.h"

#include <algorithm>
#include <cinttypes>

namespace kytestore::kitecache {
void Metrics::Identify(uint16_t ns, uint64_t sdk_id, uint16_t shard_id) noexcept {
  ns_ = ns;
  sdk_ = sdk_id;
  shard_ = shard_id;
}

void Metrics::Complete(Operation op, kytestore_status_t code, Clock::time_point started, bool miss,
                       Clock::time_point finished) noexcept {
  const auto index = static_cast<size_t>(op) - 1;
  if (index >= requests_.size()) return;
  auto& request = requests_[index];
  const auto elapsed = finished > started ? finished - started : Clock::duration::zero();
  const auto us = std::chrono::ceil<std::chrono::microseconds>(elapsed).count();
  const auto bin = std::lower_bound(kBoundsUs.begin(), kBoundsUs.end(), uint64_t(us)) - kBoundsUs.begin();
  // A failed Exist never counts as a miss, even if its output bool still holds false.
  const size_t result = code == KYTESTORE_OK ? size_t(miss) : (code == KYTESTORE_NOT_FOUND ? 1 : 2);
  request.bins[bin][result].fetch_add(1, std::memory_order_relaxed);
  request.nanos.fetch_add(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count(),
                          std::memory_order_release);
}

void Metrics::Refreshed(bool changed, kytestore_status_t code) noexcept {
  const size_t result = code == KYTESTORE_OK ? size_t(!changed) : 2;
  refreshes_[result].fetch_add(1, std::memory_order_relaxed);
  if (code != KYTESTORE_OK) Log(Event::kRefreshFailed, code);
}

void Metrics::FollowerCounters(uint64_t& changed, uint64_t& unchanged, uint64_t& errors,
                               uint64_t& fallbacks) const noexcept {
  changed = refreshes_[0].load(std::memory_order_relaxed);
  unchanged = refreshes_[1].load(std::memory_order_relaxed);
  errors = refreshes_[2].load(std::memory_order_relaxed);
  fallbacks = fallbacks_.load(std::memory_order_relaxed);
}

void Metrics::Acquired() noexcept {
  acquisitions_.fetch_add(1, std::memory_order_relaxed);
  Log(Event::kGrantAcquired);
}

void Metrics::WriterStopped(uint16_t shard, uint64_t fence, size_t grants, const char* reason, const Status& s,
                            uint32_t ttl_ms, uint64_t elapsed_ms, const char* step) noexcept {
  losses_.fetch_add(grants, std::memory_order_relaxed);
  if (!log_) return;
  std::fprintf(log_,
               "event=kitecache_writer_stopped namespace_id=%u sdk_id=%" PRIu64 " shard_id=%u fence=%" PRIu64
               " shard_count=%zu reason=%s code=%" PRId32 " status=%s cause=%" PRId32
               " cause_status=%s"
               " lease_ms=%u last_confirmed_send_age_ms=%" PRIu64
               " last_step=%s coordinator_heartbeat=stopped action=restart_writer\n",
               unsigned(ns_), sdk_, unsigned(shard), fence, grants, reason, s.code, kytestore_status_label(s.code),
               s.cause_code, kytestore_status_label(s.cause_code), ttl_ms, elapsed_ms, step);
  std::fflush(log_);
}

void Metrics::Log(Event event, kytestore_status_t code, Clock::time_point now, uint32_t bucket) noexcept {
  static constexpr std::array names{
      "started",         "stopped",        "grant_acquired", "grant_released", "refresh_failed",
      "forward_failed",  "cleanup_failed", "publish_failed", "grant_failed",   "maintenance_failed",
      "eviction_failed", "head_replaced",  "quarantined",    "rebuilt",        "renew_failed"};
  static_assert(names.size() == kEvents);
  const size_t i = static_cast<size_t>(event);
  if (!log_ || i >= names.size()) return;
  // One line per failure class per 30 seconds, across all buckets. Never throttle the counters.
  if (event >= Event::kRefreshFailed) {
    const uint64_t ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
    auto next = next_log_[i].load(std::memory_order_relaxed);
    if (ms < next || !next_log_[i].compare_exchange_strong(next, ms + 30000, std::memory_order_relaxed)) return;
  }
  if (bucket != UINT32_MAX) {
    std::fprintf(log_,
                 "event=kitecache_%s namespace_id=%u sdk_id=%" PRIu64 " shard_id=%u bucket_id=%" PRIu32 " code=%" PRId32
                 "\n",
                 names[i], unsigned(ns_), sdk_, unsigned(shard_), bucket, code);
    return;
  }
  std::fprintf(log_, "event=kitecache_%s namespace_id=%u sdk_id=%" PRIu64 " shard_id=%u code=%" PRId32 "\n", names[i],
               unsigned(ns_), sdk_, unsigned(shard_), code);
}

// All periods use a power of ten ticks per second. Keep decimal samples independent of the process locale.
static std::string Seconds(uint64_t ticks, uint64_t scale) {
  auto result = std::to_string(ticks / scale);
  const uint64_t fraction = ticks % scale;
  if (fraction) {
    auto digits = std::to_string(scale + fraction);
    digits[0] = '.';
    while (digits.back() == '0') digits.pop_back();
    result += digits;
  }
  return result;
}

// A single scrape owns the buffer and all label strings. Only numeric identity and fixed labels are accepted.
class KiteCacheDocument {
 public:
  KiteCacheDocument(std::string& out, uint16_t ns, uint64_t sdk, uint16_t shard)
      : out_(out),
        labels_("{namespace_id=\"" + std::to_string(ns) + "\",sdk_id=\"" + std::to_string(sdk) + "\",shard_id=\"" +
                std::to_string(shard) + "\"") {}
  void Type(std::string_view name, std::string_view type) {
    out_.append("# TYPE ").append(kPrefix).append(name).append(" ").append(type).push_back('\n');
  }
  void Sample(std::string_view name, std::string_view extra, std::string_view value) {
    out_.append(kPrefix).append(name).append(labels_).append(extra).append("} ").append(value).push_back('\n');
  }
  void Gauge(std::string_view name, uint64_t value) {
    Type(name, "gauge");
    Sample(name, {}, std::to_string(value));
  }
  void Counter(const std::string& name, uint64_t value) {
    Type(name, "counter");
    Sample(name + "_total", {}, std::to_string(value));
  }
  void Placement(const Metrics::Gauges& g) {
    Gauge("shard_count", g.shard_count);
    Gauge("bucket_count", g.bucket_count);
    Gauge("assigned_shards", g.shard_ids.size());
    Type("shard_assignment", "gauge");
    // One series per shard can exceed the collector's 20,000-sample limit. Encode inclusive ranges,
    // up to 128 per label. Even alternating IDs across all 65,535 shards need only 256 samples.
    const auto ids = g.shard_ids;
    for (size_t i = 0; i < ids.size();) {
      const size_t start = i;
      std::string label = ",shard_ids=\"";
      for (size_t ranges = 0; ranges < 128 && i < ids.size(); ++ranges) {
        if (i != start) label += ',';
        const auto first = ids[i++];
        label += std::to_string(first);
        while (i < ids.size() && ids[i] == ids[i - 1] + 1) ++i;
        if (ids[i - 1] != first) label += "-" + std::to_string(ids[i - 1]);
      }
      label += '"';
      Sample("shard_assignment", label, std::to_string(i - start));
    }
  }

 private:
  static constexpr std::string_view kPrefix = "kytestore_kitecache_";
  std::string& out_;          // Exclusive output for the current scrape.
  const std::string labels_;  // Opening brace and the three identity labels shared by all samples.
};

Status Metrics::Render(Gauges g, const EvictionStats& eviction, const HouseCleanerStats& cleaner,
                       std::string& out) const noexcept try {
  out.clear();
  out.reserve(24000);
  KiteCacheDocument doc(out, ns_, sdk_, shard_);
  doc.Placement(g);
  {
    const auto& p = g.plan;
    doc.Gauge("cpu_cores", p.limits.cpu_cores);
    doc.Gauge("memory_budget_bytes", p.limits.memory_bytes);
    doc.Gauge("blob_memory_budget_bytes", p.blob.max_memory_bytes);
    doc.Gauge("blob_max_inflight_rpcs", p.blob.max_inflight_rpcs);
    doc.Gauge("blob_io_threads", p.blob.io_threads);
    doc.Gauge("blob_memory_reserved_bytes", g.blob_reserved_bytes);
    doc.Gauge("blob_inflight_rpcs", g.blob_rpcs);
    doc.Gauge("blob_peak_inflight_rpcs", g.peak_blob_rpcs);
    doc.Gauge("work_budget_bytes", p.work_bytes);
    doc.Gauge("rocksdb_memory_budget_bytes", p.rocksdb_bytes);
    doc.Gauge("rocksdb_compaction_threads", p.compaction_threads);
    doc.Gauge("rocksdb_cache_usage_bytes", g.cache_bytes);
    doc.Gauge("rocksdb_memtable_usage_bytes", g.memtable_bytes);
    doc.Gauge("max_calls", p.max_calls);
    doc.Gauge("active_calls", g.calls);
    doc.Type("admission_rejections", "counter");
    doc.Sample("admission_rejections_total", {}, std::to_string(g.rejected));
  }
  doc.Gauge("active_writer", g.active_writer);
  doc.Gauge("owned_buckets", g.active_writer ? g.owned_buckets : 0);
  doc.Gauge("follower", g.follower);
  doc.Gauge("read_only", g.follower);
  doc.Gauge("follower_views", g.follower ? g.follower_views : 0);
  doc.Type("follower_oldest_check_age_seconds", "gauge");
  doc.Sample("follower_oldest_check_age_seconds", {},
             Seconds(g.follower && g.follower_views ? g.oldest_check_age_ms : 0, 1000));
  uint64_t changed, unchanged, errors, fallbacks;
  FollowerCounters(changed, unchanged, errors, fallbacks);
  doc.Type("follower_refreshes", "counter");
  doc.Sample("follower_refreshes_total", ",result=\"changed\"", std::to_string(changed));
  doc.Sample("follower_refreshes_total", ",result=\"unchanged\"", std::to_string(unchanged));
  doc.Sample("follower_refreshes_total", ",result=\"error\"", std::to_string(errors));
  doc.Counter("follower_fallbacks", fallbacks);
  doc.Counter("grant_acquisitions", acquisitions_.load(std::memory_order_relaxed));
  doc.Counter("grant_losses", losses_.load(std::memory_order_relaxed));
  doc.Counter("forwarded", forwarded_.load(std::memory_order_relaxed));
  doc.Counter("expired_keys", eviction.expired_keys);
  doc.Counter("evicted_keys", eviction.evicted_keys);
  doc.Counter("compactions", eviction.compactions);
  doc.Counter("bucket_rebuilds", eviction.bucket_rebuilds);
  doc.Counter("cleaner_scans", cleaner.scans);
  doc.Counter("cleaner_unlinked", cleaner.unlinked);
  doc.Counter("cleaner_failures", cleaner.failures);

  // Snapshot each disjoint bin just once. A concurrent completion may appear on this scrape or the
  // next, but the result counts always add up to both the +Inf bucket and the histogram count.
  static constexpr std::array names{"put", "get", "delete", "exist", "touch"};
  static constexpr std::array results{"ok", "miss", "error"};
  static_assert(names.size() == kOperations);
  std::array<std::array<uint64_t, kBoundsUs.size() + 1>, kOperations> bins{};
  std::array<uint64_t, kOperations> nanos{};
  doc.Type("requests", "counter");
  for (size_t i = 0; i < kOperations; ++i) {
    const auto& request = requests_[i];
    nanos[i] = request.nanos.load(std::memory_order_acquire);
    for (size_t r = 0; r < results.size(); ++r) {
      uint64_t count = 0;
      for (size_t b = 0; b < bins[i].size(); ++b) {
        const auto n = request.bins[b][r].load(std::memory_order_relaxed);
        count += n;
        bins[i][b] += n;
      }
      const auto labels = std::string(",op=\"") + names[i] + "\",result=\"" + results[r] + "\"";
      doc.Sample("requests_total", labels, std::to_string(count));
    }
  }
  doc.Type("request_duration_seconds", "histogram");
  for (size_t i = 0; i < kOperations; ++i) {
    const auto op = std::string(",op=\"") + names[i] + "\"";
    uint64_t count = 0;
    for (size_t b = 0; b < bins[i].size(); ++b) {
      count += bins[i][b];
      const auto bound = b == kBoundsUs.size() ? "+Inf" : Seconds(kBoundsUs[b], 1000000);
      doc.Sample("request_duration_seconds_bucket", op + ",le=\"" + bound + "\"", std::to_string(count));
    }
    doc.Sample("request_duration_seconds_count", op, std::to_string(count));
    doc.Sample("request_duration_seconds_sum", op, Seconds(nanos[i], 1000000000));
  }
  out += "# EOF\n";
  return {};
} catch (const std::bad_alloc&) {
  out.clear();
  return {KYTESTORE_OUT_OF_MEMORY, {}};
} catch (...) {
  out.clear();
  return {KYTESTORE_INTERNAL, {}};
}
}  // namespace kytestore::kitecache
