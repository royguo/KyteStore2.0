#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <span>
#include <string_view>

#include "chunkserver/handle_cache.h"
#include "chunkserver/metadata_budget.h"
#include "common/metrics/queue.h"
#include "common/request_context.h"

namespace kyte::v2::local {
// Fixed, owner-confined data model. No labels, allocation or TLS in the IO path.
using IoStage = kytestore::tracing::Stage;
enum class IoCounter : size_t {
  ReceiveBytes,
  SendBytes,
  PageCopyBytes,
  StagingCopyBytes,
  TailHits,
  TailMisses,
  DmaWaits,
  ReadBytes,
  WriteBytes,
  IoErrors,
  TailCacheFillBytes,
  Count
};
struct IoHistogram {
  static constexpr std::array<uint64_t, 7> kBoundsUs = {1, 10, 100, 1000, 10000, 100000, UINT64_MAX};
  std::array<uint64_t, kBoundsUs.size()> buckets{};  // Latency observations indexed by bucket.
  uint64_t count = 0;                                // Number of observations.
  uint64_t sum_us = 0;                               // Sum of observed microseconds.
  void Observe(uint64_t us) noexcept {
    size_t i = 0;
    while (us > kBoundsUs[i]) ++i;
    ++buckets[i];
    ++count;
    sum_us += us;
  }
};
// Count ranges at the CS, before any SDK retry. Times measure per-Chunk
// protection windows. A rejected read returns BUSY without waiting for Trim.
struct TrimReadMetrics {
  uint64_t blocked_ranges = 0;  // Logical read ranges rejected while a Trim guard was held.
  uint64_t guards = 0;          // Finished guards, including errors after acquiring protection.
  uint64_t guard_us = 0;        // Sum of all finished guard durations in microseconds.
  uint64_t drain_us = 0;        // Portion spent waiting for existing reads, in microseconds.
  IoHistogram contended;        // Full duration of each finished guard that rejected at least one read.
  uint64_t active = 0;          // Chunks currently protected by Trim.
  uint64_t oldest_us = 0;       // Age of the oldest active guard in microseconds, zero when idle.
};
// Successful RPC payloads and submitted page IO have different denominators.
// Count both even when timing is disabled. Keep the buckets local to the RTC.
enum class IoSize : size_t { Request, MultiReadRange, BackendRead, BackendWrite, Count };
struct IoSizeHistogram {
  // Include one and two extra 4 KiB pages at common request sizes. For
  // example a 64 KiB random read often spans 17 or 18 pages after alignment.
  static constexpr auto kBounds = std::to_array<uint64_t>(
      {512,       1024,      2048,     4096,     8 << 10,  12 << 10, 16 << 10,  20 << 10,  24 << 10,
       32 << 10,  36 << 10,  40 << 10, 64 << 10, 68 << 10, 72 << 10, 128 << 10, 132 << 10, 136 << 10,
       256 << 10, 512 << 10, 1 << 20,  2 << 20,  4 << 20,  8 << 20,  UINT64_MAX});
  std::array<uint64_t, kBounds.size()> buckets{};
  uint64_t count = 0, sum_bytes = 0;
  void Observe(uint64_t bytes) noexcept {
    if (!bytes) return;  // A sparse read can fail every range without failing the RPC.
    const auto i = std::lower_bound(kBounds.begin(), kBounds.end(), bytes) - kBounds.begin();
    ++buckets[i];
    ++count;
    sum_bytes += bytes;
  }
  void Merge(const IoSizeHistogram& other) noexcept {
    count += other.count;
    sum_bytes += other.sum_bytes;
    for (size_t i = 0; i < buckets.size(); ++i) buckets[i] += other.buckets[i];
  }
};
struct IoOperationMetrics {
  static constexpr std::array<std::string_view, size_t(IoSize::Count)> kSizeStages = {"request", "multi_read_range",
                                                                                      "backend_read", "backend_write"};
  std::array<IoSizeHistogram, kSizeStages.size()> sizes{};
  static constexpr std::array<std::string_view, 2> kOperations = {"append", "read"};
  // Only the original IO stages contribute to sampled metrics. Control-plane
  // stages live in explicitly requested per-RPC traces.
  static constexpr auto kStages = std::span(kytestore::tracing::kStageNames).first<size_t(IoStage::Send) + 1>();
  static constexpr std::array<std::string_view, size_t(IoCounter::Count)> kCounters = {
      "receive_bytes",        "send_bytes", "page_copy_bytes", "staging_copy_bytes", "tail_hits",
      "tail_misses",          "dma_waits",  "read_bytes",      "write_bytes",        "io_errors",
      "tail_cache_fill_bytes"};
  std::array<IoHistogram, kStages.size()> stages{};           // Stage latency histograms indexed by I/O stage.
  std::array<uint64_t, size_t(IoCounter::Count)> counters{};  // I/O counters indexed by event.
  uint64_t sampled_requests = 0;                              // Requests sampled for stage timing.
};
struct BlobCreateMetrics {
  uint64_t inflight = 0;  // Blob creations currently in flight.
  uint64_t peak = 0;      // Peak simultaneous creations.
  uint64_t limit = 0;     // Configured bound on simultaneous creations.
  uint64_t rejected = 0;  // Creations denied admission.
};
struct IoResourceMetrics {
  uint64_t unmapped_bytes = 0;  // Real thin mappings removed, including successful prefixes of failed requests.
  enum class QueueCoverage { None, DataOnly, Spdk };
  QueueCoverage queue_coverage = QueueCoverage::None;  // Backend queue measurements present in this sample.
  MetadataStats metadata;                              // Local metadata capacity snapshot.
  std::optional<DiskAllocationSpace> disk_allocation;  // Backend allocation-unit snapshot.
  std::optional<uint64_t>
      image_allocated_bytes;  // Filesystem blocks occupied by all sparse images, including metadata.
  std::optional<uint64_t>
      filesystem_available_bytes;                // Unprivileged free space on the underlying mount at last sample.
  std::optional<uint64_t> disk_admission_bytes;  // Effective disk budget before applying the write watermark.
  unsigned stop_writing_capacity_rate = 0;       // Used-space percentage that closes growth admission.
  uint64_t watermark_rejections = 0;             // Rejections at the disk watermark.
  HandleCacheMetrics handles;                    // Open handle-cache occupancy.
  BlobCreateMetrics blob_creates;                // Concurrent spdk blob creations.
  kytestore::metrics::QueueSnapshot dma_wait;    // Queue waiting for DMA buffers.
  kytestore::metrics::QueueSnapshot io_wait;     // Queue waiting for storage submission.
  kytestore::metrics::QueueSnapshot io_pending;  // Requests awaiting backend completion.
  kytestore::metrics::QueueSnapshot io_resume;   // Completed I/O awaiting coroutine resumption.
  kytestore::metrics::QueueSnapshot tail_wait;   // Queue waiting for tail access.
  uint64_t dma_live = 0;                         // DMA buffers currently live.
  uint64_t dma_capacity = 0;                     // DMA pool capacity.
  uint64_t dma_waits = 0;                        // DMA pool waits.
  uint64_t request_dma_bytes = 0;                // Bytes charged to live request DMA.
  uint64_t request_dma_peak_bytes = 0;           // Maximum live request DMA bytes.
  uint64_t request_dma_capacity_bytes = 0;       // Request DMA budget in bytes.
  uint64_t request_dma_resident_bytes = 0;       // Bytes resident in the request DMA pool.
  uint64_t request_dma_rejected = 0;             // Request DMA budget rejections.
  // Gaps between polls while sampled data IO is pending; excludes idle sleep.
  uint64_t poll_gap_count = 0;   // Measured intervals between polls.
  uint64_t poll_gap_sum_us = 0;  // Sum of those intervals in microseconds.
  uint64_t poll_gap_max_us = 0;  // Largest poll gap in microseconds.
};
class IoTrace {
 public:
  IoTrace(IoOperationMetrics* metrics, bool sampled) : metrics_(metrics), sampled_(metrics && sampled) {
    if (sampled_) times_.fill(0);
  }
  IoTrace(const IoTrace&) = delete;
  IoTrace& operator=(const IoTrace&) = delete;
  ~IoTrace() {
    if (!sampled_) return;
    ++metrics_->sampled_requests;
    for (size_t i = 0; i < times_.size(); ++i)
      if (touched_ & (1u << i)) metrics_->stages[i].Observe(times_[i]);
  }
  kytestore::tracing::Timings* detail() const noexcept { return detail_; }
  void Detail(kytestore::tracing::Timings* detail) noexcept { detail_ = detail; }
  bool metrics_sampled() const noexcept { return sampled_; }
  bool sampled() const noexcept { return sampled_ || detail_; }
  static uint64_t Now(const IoTrace* trace) noexcept {
    return trace && trace->sampled() ? kytestore::SystemUtil::MonotonicMicros() : 0;
  }
  static void Add(IoTrace* trace, IoCounter counter, uint64_t n = 1) noexcept {
    if (!trace) return;
    if (trace->metrics_) trace->metrics_->counters[size_t(counter)] += n;
    if (trace->detail_) {
      if (counter == IoCounter::PageCopyBytes) trace->detail_->page_copy_bytes += n;
      if (counter == IoCounter::StagingCopyBytes) trace->detail_->staging_copy_bytes += n;
    }
  }
  static void Size(IoTrace* trace, IoSize stage, uint64_t bytes) noexcept {
    if (trace && trace->metrics_) trace->metrics_->sizes[size_t(stage)].Observe(bytes);
  }
  static void Submit(IoTrace* trace, bool write, uint64_t bytes) noexcept {
    Add(trace, write ? IoCounter::WriteBytes : IoCounter::ReadBytes, bytes);
    Size(trace, write ? IoSize::BackendWrite : IoSize::BackendRead, bytes);
  }
  // Backend IO / resume are per submission histograms; other stages accumulate
  // once per sampled request, including failures. Nested stages are not additive.
  void Elapsed(IoStage stage, uint64_t started, uint64_t ended) noexcept {
    const auto i = size_t(stage), us = ended - started;
    if (detail_) detail_->Add(stage, us);
    if (!sampled_ || i >= times_.size()) return;
    if (stage == IoStage::BackendIo || stage == IoStage::IoResume)
      metrics_->stages[i].Observe(us);
    else {
      times_[i] += us;
      touched_ |= 1u << i;
    }
  }

 private:
  IoOperationMetrics* metrics_;
  bool sampled_;
  kytestore::tracing::Timings* detail_ = nullptr;
  uint32_t touched_ = 0;
  // Only a sampled request reads or accumulates these metric buckets.
  std::array<uint64_t, IoOperationMetrics::kStages.size()> times_;
};
class IoStageScope {
 public:
  IoStageScope(IoTrace* trace, IoStage stage)
      : trace_(trace && trace->sampled() ? trace : nullptr),
        stage_(stage),
        start_(trace_ ? kytestore::SystemUtil::MonotonicMicros() : 0) {}
  IoStageScope(const IoStageScope&) = delete;
  IoStageScope& operator=(const IoStageScope&) = delete;
  ~IoStageScope() { Stop(); }
  void Stop() noexcept {
    if (trace_) {
      trace_->Elapsed(stage_, start_, kytestore::SystemUtil::MonotonicMicros());
      trace_ = nullptr;
    }
  }
  uint64_t started_us() const noexcept { return start_; }

 private:
  IoTrace* trace_;
  IoStage stage_;
  uint64_t start_;
};
}  // namespace kyte::v2::local
