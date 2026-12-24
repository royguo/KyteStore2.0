#pragma once
#include "service/metrics_types.h"

namespace kyte::v2::local::partition {
// Called on the owner when it publishes a sample or reads a published copy.
// No cross-thread access to a live store, tracker, or histogram.
inline void AddQueue(kytestore::metrics::QueueSnapshot& x, const kytestore::metrics::QueueSnapshot& y) {
  x.depth += y.depth;
  x.bytes += y.bytes;
  x.entered += y.entered;
  x.oldest_us = std::max(x.oldest_us, y.oldest_us);
  x.peak += y.peak;
  x.peak_bytes += y.peak_bytes;
}
template <class Histogram>
inline void AddHistogram(Histogram& x, const Histogram& y) {
  x.count += y.count;
  x.sum_us += y.sum_us;
  for (size_t j = 0; j < x.buckets.size(); ++j) x.buckets[j] += y.buckets[j];
}
inline void AddTrimReads(TrimReadMetrics& x, const TrimReadMetrics& y) {
  x.blocked_ranges += y.blocked_ranges;
  x.guards += y.guards;
  x.guard_us += y.guard_us;
  x.drain_us += y.drain_us;
  AddHistogram(x.contended, y.contended);
  x.active += y.active;
  x.oldest_us = std::max(x.oldest_us, y.oldest_us);
}
inline void AddMetadata(MetadataStats& x, const MetadataStats& y) {
  x.logical_used_bytes += y.logical_used_bytes;
  x.logical_capacity_bytes += y.logical_capacity_bytes;
  x.bytes += y.bytes;
  x.peak_bytes += y.peak_bytes;
  x.rejected += y.rejected;
  x.locators += y.locators;
  x.records += y.records;
  x.preparing += y.preparing;
  x.recovery_pending += y.recovery_pending;
  x.reclaim_pending += y.reclaim_pending;
  x.reclaim_bytes += std::min(UINT64_MAX - x.reclaim_bytes, y.reclaim_bytes);
  for (size_t i = 0; i < x.states.size(); ++i) x.states[i] += y.states[i];
}
// Each partition has its own cache and directory. Queue, DMA and poller
// accounting live on the first store of an RTC and must only be counted once.
inline void AddStore(IoResourceMetrics& x, const IoResourceMetrics& y) {
  AddMetadata(x.metadata, y.metadata);
  x.unmapped_bytes += y.unmapped_bytes;
  AddQueue(x.tail_wait, y.tail_wait);
  x.watermark_rejections += y.watermark_rejections;
  auto& h = x.handles;
  const auto& k = y.handles;
  h.resident += k.resident;
  h.capacity += k.capacity;
  h.estimated_bytes += k.estimated_bytes;
  h.byte_limit += k.byte_limit;
  h.pinned += k.pinned;
  h.peak += k.peak;
  h.hits += k.hits;
  h.misses += k.misses;
  h.evictions += k.evictions;
  h.busy += k.busy;
  h.close_errors += k.close_errors;
  x.blob_creates.inflight += y.blob_creates.inflight;
  x.blob_creates.rejected += y.blob_creates.rejected;
  x.blob_creates.peak += y.blob_creates.peak;
}
// Counts and gauges add. Report the worst observed per-RTC tail instead
// of averaging percentiles, and combine sampled means by sample count.
inline void AddAdmission(kyte::AdmissionSnapshot& a, const kyte::AdmissionSnapshot& b) {
  if (b.samples) {
    const double n = double(a.samples + b.samples), delta = b.avg_us - a.avg_us;
    a.variance_us2 =
        (a.variance_us2 * a.samples + b.variance_us2 * b.samples + delta * delta * a.samples * b.samples / n) / n;
    a.avg_us += delta * b.samples / n;
    a.samples += b.samples;
  }
  a.p99_us = std::max(a.p99_us, b.p99_us);
  a.jitter_ratio = a.avg_us ? a.p99_us / a.avg_us : 0;
  a.oldest_age_us = std::max(a.oldest_age_us, b.oldest_age_us);
  for (size_t i = 0; i < a.throttled.size(); ++i) {
    a.throttled[i].qps += b.throttled[i].qps;
    a.throttled[i].bandwidth += b.throttled[i].bandwidth;
  }
  a.accepted += b.accepted;
  a.rejected += b.rejected;
  a.completed += b.completed;
  a.failed += b.failed;
  a.neutral += b.neutral;
  a.inflight += b.inflight;
  a.inflight_bytes += b.inflight_bytes;
  a.pressure.limit += b.pressure.limit;
  a.pressure.bytes += b.pressure.bytes;
  a.pressure.increases += b.pressure.increases;
  a.pressure.decreases += b.pressure.decreases;
  a.pressure.would_wait += b.pressure.would_wait;
  a.pressure.queued += b.pressure.queued;
  a.pressure.queued_bytes += b.pressure.queued_bytes;
  a.pressure.waits += b.pressure.waits;
  a.pressure.wait_us += b.pressure.wait_us;
  a.pressure.overflow += b.pressure.overflow;
  a.pressure.expired += b.pressure.expired;
}
inline void AddRpc(RpcAdmissionStats& a, const RpcAdmissionStats& b) {
  a.sdk_requests += b.sdk_requests;
  a.large_io_requests += b.large_io_requests;
  a.rpc_crc_failures += b.rpc_crc_failures;
  a.internal_requests += b.internal_requests;
  a.successful += b.successful;
  a.business_errors += b.business_errors;
  a.service_errors += b.service_errors;
  a.transport_errors += b.transport_errors;
  a.connection_rejections += b.connection_rejections;
}
inline void AddWorker(RpcMetricsSnapshot& x, const RpcMetricsSnapshot& y, unsigned w) {
  AddStore(x.resources, y.resources);
  AddTrimReads(x.trim_reads, y.trim_reads);
  x.mounted_reclaim.Add(y.mounted_reclaim);
  x.store_fenced |= y.store_fenced;

  x.rtc[w] = y.rtc[w];
  x.batch_read_requests += y.batch_read_requests;
  x.batch_read_items += y.batch_read_items;
  x.batch_read_failed_items += y.batch_read_failed_items;
  for (size_t i = 0; i < x.batch_read_size.size(); ++i) x.batch_read_size[i] += y.batch_read_size[i];
  x.multi_read_requests += y.multi_read_requests;
  x.multi_read_ranges += y.multi_read_ranges;
  x.multi_read_saved_ios += y.multi_read_saved_ios;
  x.multi_read_shared_pages += y.multi_read_shared_pages;
  x.multi_read_hole_pages += y.multi_read_hole_pages;
  x.multi_read_split_retries += y.multi_read_split_retries;
  x.multi_read_failed_ranges += y.multi_read_failed_ranges;
  x.writer_chunks += y.writer_chunks;
  x.repair_read_budget_rejections += y.repair_read_budget_rejections;

  for (size_t i = 0; i < x.operations.size(); ++i) {
    auto& a = x.operations[i];
    const auto& b = y.operations[i];
    a.requests += b.requests;
    a.failed += b.failed;
    a.bytes += b.bytes;
    a.completed += b.completed;
    AddHistogram(a.latency, b.latency);
  }
  for (size_t i = 0; i < x.io.size(); ++i) {
    auto& a = x.io[i];
    const auto& b = y.io[i];
    a.sampled_requests += b.sampled_requests;
    for (size_t j = 0; j < a.sizes.size(); ++j) a.sizes[j].Merge(b.sizes[j]);
    for (size_t j = 0; j < a.stages.size(); ++j) AddHistogram(a.stages[j], b.stages[j]);
    for (size_t j = 0; j < a.counters.size(); ++j) a.counters[j] += b.counters[j];
  }
  AddQueue(x.writer_wait, y.writer_wait);
  AddQueue(x.repair_rpc, y.repair_rpc);
  for (size_t i = 0; i < x.errors.size(); ++i) x.errors[i] += y.errors[i];
  for (size_t i = 0; i < x.admission_decisions.size(); ++i) x.admission_decisions[i] += y.admission_decisions[i];
  auto& a = x.connections;
  const auto& b = y.connections;
  a.active += b.active;
  a.limit += b.limit;
  a.stack_bytes += b.stack_bytes;
  a.cached_bytes += b.cached_bytes;
  a.socket_bytes += b.socket_bytes;
  a.created += b.created;
  a.reused += b.reused;
  a.count_rejections += b.count_rejections;
  a.fd_rejections += b.fd_rejections;
  a.memory_rejections += b.memory_rejections;
  auto& r = x.resources;
  const auto& s = y.resources;
  r.request_dma_bytes += s.request_dma_bytes;
  r.request_dma_peak_bytes += s.request_dma_peak_bytes;
  r.request_dma_capacity_bytes += s.request_dma_capacity_bytes;
  r.request_dma_resident_bytes += s.request_dma_resident_bytes;
  r.request_dma_rejected += s.request_dma_rejected;
  r.dma_capacity += s.dma_capacity;
  r.dma_live += s.dma_live;
  r.dma_waits += s.dma_waits;
  r.blob_creates.limit += s.blob_creates.limit;
  r.poll_gap_count += s.poll_gap_count;
  r.poll_gap_sum_us += s.poll_gap_sum_us;
  r.poll_gap_max_us = std::max(r.poll_gap_max_us, s.poll_gap_max_us);
  AddQueue(r.dma_wait, s.dma_wait);
  AddQueue(r.io_wait, s.io_wait);
  AddQueue(r.io_pending, s.io_pending);
  AddQueue(r.io_resume, s.io_resume);
}
}  // namespace kyte::v2::local::partition
