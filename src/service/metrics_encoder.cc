#include <snappy.h>

#include <algorithm>
#include <bit>
#include <iomanip>
#include <locale>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>

#include "common/log.h"
#include "remote_write.pb.h"
#include "service/metrics.h"

namespace kyte::v2::local {
void MetricsEncoder::Visit(const MetricsSnapshot& s, const Visitor& emit) {
  emit("kytestore_chunkserver_batch_read_requests_total", "counter", s.rpc.batch_read_requests, {});
  emit("kytestore_chunkserver_batch_read_items_total", "counter", s.rpc.batch_read_items, {});
  emit("kytestore_chunkserver_batch_read_failed_items_total", "counter", s.rpc.batch_read_failed_items, {});
  for (size_t i = 1; i < s.rpc.batch_read_size.size(); ++i)
    if (s.rpc.batch_read_size[i])
      emit("kytestore_chunkserver_batch_read_size_total", "counter", s.rpc.batch_read_size[i],
           {{"items", std::to_string(i + 1)}});
  emit("kytestore_chunkserver_multi_read_requests_total", "counter", s.rpc.multi_read_requests, {});
  emit("kytestore_chunkserver_multi_read_ranges_total", "counter", s.rpc.multi_read_ranges, {});
  emit("kytestore_chunkserver_multi_read_saved_ios_total", "counter", s.rpc.multi_read_saved_ios, {});
  emit("kytestore_chunkserver_multi_read_shared_pages_total", "counter", s.rpc.multi_read_shared_pages, {});
  emit("kytestore_chunkserver_multi_read_hole_pages_total", "counter", s.rpc.multi_read_hole_pages, {});
  emit("kytestore_chunkserver_multi_read_split_retries_total", "counter", s.rpc.multi_read_split_retries, {});
  emit("kytestore_chunkserver_multi_read_failed_ranges_total", "counter", s.rpc.multi_read_failed_ranges, {});
  for (size_t i = 0; i < s.rpc.operations.size(); ++i) {
    const auto& op = s.rpc.operations[i];
    const auto name = RpcMetricsSnapshot::kOperations[i];
    if (name.empty()) continue;
    if (!op.requests && (name == "open_replica" || name == "repair" || name == "replica_info" || name == "quarantine"))
      continue;
    emit("kytestore_chunkserver_requests_total", "counter", op.requests, {{"operation", name}});
    emit("kytestore_chunkserver_completed_total", "counter", op.completed, {{"operation", name}});
    emit("kytestore_chunkserver_failed_total", "counter", op.failed, {{"operation", name}});
    const bool data = name == "append" || name == "read";
    if (data) emit("kytestore_chunkserver_io_bytes_total", "counter", op.bytes, {{"operation", name}});
    if (!op.latency.count) continue;
    uint64_t cumulative = 0;
    for (size_t b = 0; b < op.latency.buckets.size(); ++b) {
      cumulative += op.latency.buckets[b];
      const auto boundary = MetricsHistogram::kBoundsUs[b];
      if (!data && boundary != 1000 && boundary != 100000 && boundary != UINT64_MAX) continue;
      const std::string le = boundary == UINT64_MAX ? "+Inf" : std::to_string(boundary / 1000000.0);
      emit("kytestore_chunkserver_request_duration_seconds_bucket", "histogram", cumulative,
           {{"operation", name}, {"le", le}});
    }
    emit("kytestore_chunkserver_request_duration_seconds_count", "histogram", op.latency.count, {{"operation", name}});
    emit("kytestore_chunkserver_request_duration_seconds_sum", "histogram", op.latency.sum_us / 1000000.0,
         {{"operation", name}});
  }
  for (size_t op = 0; op < s.rpc.io.size(); ++op) {
    const auto operation = IoOperationMetrics::kOperations[op];
    const auto& io = s.rpc.io[op];
    emit("kytestore_chunkserver_sampled_requests_total", "counter", io.sampled_requests, {{"operation", operation}});
    for (size_t i = 0; i < io.counters.size(); ++i) {
      if (operation == "read" && (i == size_t(IoCounter::ReceiveBytes) || i == size_t(IoCounter::WriteBytes))) continue;
      const auto name = "kytestore_chunkserver_" + std::string(IoOperationMetrics::kCounters[i]) + "_total";
      emit(name, "counter", io.counters[i], {{"operation", operation}});
    }
    // Emit zero buckets as well, so the first IO after an idle interval contributes to rate().
    for (size_t i = 0; i < io.sizes.size(); ++i) {
      if ((operation == "read" && i == size_t(IoSize::BackendWrite)) ||
          (operation == "append" && i == size_t(IoSize::MultiReadRange)))
        continue;
      const auto stage = IoOperationMetrics::kSizeStages[i];
      const auto& h = io.sizes[i];
      uint64_t cumulative = 0;
      for (size_t b = 0; b < h.buckets.size(); ++b) {
        cumulative += h.buckets[b];
        const auto bound = IoSizeHistogram::kBounds[b];
        const std::string le = bound == UINT64_MAX ? "+Inf" : std::to_string(bound);
        emit("kytestore_chunkserver_io_size_bytes_bucket", "histogram", cumulative,
             {{"operation", operation}, {"stage", stage}, {"le", le}});
      }
      emit("kytestore_chunkserver_io_size_bytes_count", "histogram", h.count,
           {{"operation", operation}, {"stage", stage}});
      emit("kytestore_chunkserver_io_size_bytes_sum", "histogram", h.sum_bytes,
           {{"operation", operation}, {"stage", stage}});
    }
    for (size_t i = 0; i < io.stages.size(); ++i) {
      const auto stage = IoOperationMetrics::kStages[i];
      const auto& h = io.stages[i];
      uint64_t cumulative = 0;
      if (!h.count) continue;
      if (operation == "read" &&
          (i == size_t(IoStage::WriterWait) || i == size_t(IoStage::TailWait) || i == size_t(IoStage::Receive)))
        continue;
      const bool detailed = i == size_t(IoStage::WriterWait) || i == size_t(IoStage::BackendIo);
      for (size_t b = 0; b < h.buckets.size(); ++b) {
        cumulative += h.buckets[b];
        const auto bound = IoHistogram::kBoundsUs[b];
        if (!detailed && bound != 10 && bound != 1000 && bound != UINT64_MAX) continue;
        const std::string le = bound == UINT64_MAX ? "+Inf" : std::to_string(bound / 1000000.0);
        emit("kytestore_chunkserver_stage_duration_seconds_bucket", "histogram", cumulative,
             {{"operation", operation}, {"stage", stage}, {"le", le}});
      }
      emit("kytestore_chunkserver_stage_duration_seconds_count", "histogram", h.count,
           {{"operation", operation}, {"stage", stage}});
      emit("kytestore_chunkserver_stage_duration_seconds_sum", "histogram", h.sum_us / 1000000.0,
           {{"operation", operation}, {"stage", stage}});
    }
  }
  constexpr auto& decisions = kyte::kAdmissionDecisionNames;
  for (size_t i = 0; i < decisions.size(); ++i)
    emit("kytestore_chunkserver_admission_decisions_total", "counter", s.rpc.admission_decisions[i],
         {{"reason", decisions[i]}});
  emit("kytestore_chunkserver_metrics_sample_every", "gauge", s.rpc.sample_every, {});
  const auto queue = [&](std::string_view name, const kytestore::metrics::QueueSnapshot& q) {
    emit("kytestore_chunkserver_queue_depth", "gauge", q.depth, {{"queue", name}});
    emit("kytestore_chunkserver_queue_peak", "gauge", q.peak, {{"queue", name}});
    emit("kytestore_chunkserver_queue_bytes", "gauge", q.bytes, {{"queue", name}});
    emit("kytestore_chunkserver_queue_peak_bytes", "gauge", q.peak_bytes, {{"queue", name}});
    emit("kytestore_chunkserver_queue_entries_total", "counter", q.entered, {{"queue", name}});
    emit("kytestore_chunkserver_queue_oldest_seconds", "gauge", q.oldest_us / 1000000.0, {{"queue", name}});
  };
  queue("writer_wait", s.rpc.writer_wait);
  queue("tail_wait", s.rpc.resources.tail_wait);
  queue("repair_rpc", s.rpc.repair_rpc);
  emit("kytestore_chunkserver_repair_read_budget_rejections_total", "counter", s.rpc.repair_read_budget_rejections, {});
  const auto coverage = s.rpc.resources.queue_coverage;
  if (coverage != IoResourceMetrics::QueueCoverage::None) queue("io_pending", s.rpc.resources.io_pending);
  if (coverage == IoResourceMetrics::QueueCoverage::Spdk) {
    queue("dma_wait", s.rpc.resources.dma_wait);
    queue("io_resume", s.rpc.resources.io_resume);
    queue("io_wait", s.rpc.resources.io_wait);
  }
  for (unsigned i = 0; i < s.rpc.rtc_count; ++i) {
    const auto worker = std::to_string(i);
    const auto& rtc = s.rpc.rtc[i];
    emit("kytestore_chunkserver_rtc_connections", "gauge", rtc.active, {{"worker", worker}});
    emit("kytestore_chunkserver_rtc_data_requests_total", "counter", rtc.requests, {{"worker", worker}});
    emit("kytestore_chunkserver_rtc_data_bytes_total", "counter", rtc.bytes, {{"worker", worker}});
  }
  const auto& connections = s.rpc.connections;
  emit("kytestore_chunkserver_connections", "gauge", connections.active, {});
  emit("kytestore_chunkserver_transport_connections", "gauge", connections.active - connections.rdma_active,
       {{"transport", "tcp"}});
  emit("kytestore_chunkserver_transport_connections", "gauge", connections.rdma_active, {{"transport", "rdma"}});
  emit("kytestore_chunkserver_transport_connections_accepted_total", "counter",
       connections.created + connections.reused - connections.rdma_accepted, {{"transport", "tcp"}});
  emit("kytestore_chunkserver_transport_connections_accepted_total", "counter", connections.rdma_accepted,
       {{"transport", "rdma"}});
  emit("kytestore_chunkserver_connection_limit", "gauge", connections.limit, {});
  emit("kytestore_chunkserver_connection_stack_reserved_bytes", "gauge", connections.stack_bytes, {});
  emit("kytestore_chunkserver_connection_socket_estimated_bytes", "gauge", connections.socket_bytes, {});
  emit("kytestore_chunkserver_connection_cached_stack_bytes", "gauge", connections.cached_bytes, {});
  emit("kytestore_chunkserver_connection_handlers_created_total", "counter", connections.created, {});
  emit("kytestore_chunkserver_connection_handlers_reused_total", "counter", connections.reused, {});
  emit("kytestore_chunkserver_connection_resource_rejections_total", "counter", connections.count_rejections,
       {{"reason", "limit"}});
  emit("kytestore_chunkserver_connection_resource_rejections_total", "counter", connections.memory_rejections,
       {{"reason", "memory"}});
  emit("kytestore_chunkserver_connection_resource_rejections_total", "counter", connections.fd_rejections,
       {{"reason", "fd"}});
  emit("kytestore_chunkserver_writer_chunks", "gauge", s.rpc.writer_chunks, {});
  emit("kytestore_chunkserver_store_fenced", "gauge", s.rpc.store_fenced ? 1 : 0, {});
  const auto& resources = s.rpc.resources;
  const auto& handles = resources.handles;
  emit("kytestore_chunkserver_handles_resident", "gauge", handles.resident, {});
  emit("kytestore_chunkserver_handles_capacity", "gauge", handles.capacity, {});
  emit("kytestore_chunkserver_handles_estimated_bytes", "gauge", handles.estimated_bytes, {});
  emit("kytestore_chunkserver_handles_byte_limit", "gauge", handles.byte_limit, {});
  emit("kytestore_chunkserver_handles_pinned", "gauge", handles.pinned, {});
  emit("kytestore_chunkserver_handles_peak", "gauge", handles.peak, {});
  emit("kytestore_chunkserver_handles_hits_total", "counter", handles.hits, {});
  emit("kytestore_chunkserver_handles_misses_total", "counter", handles.misses, {});
  emit("kytestore_chunkserver_handles_evictions_total", "counter", handles.evictions, {});
  emit("kytestore_chunkserver_handles_busy_total", "counter", handles.busy, {});
  emit("kytestore_chunkserver_handles_close_errors_total", "counter", handles.close_errors, {});
  const auto& creates = resources.blob_creates;
  if (creates.limit) {
    emit("kytestore_chunkserver_blob_creates_inflight", "gauge", creates.inflight, {});
    emit("kytestore_chunkserver_blob_creates_peak", "gauge", creates.peak, {});
    emit("kytestore_chunkserver_blob_creates_limit", "gauge", creates.limit, {});
    emit("kytestore_chunkserver_blob_creates_rejected_total", "counter", creates.rejected, {});
  }
  emit("kytestore_chunkserver_dma_live", "gauge", resources.dma_live, {});
  emit("kytestore_chunkserver_dma_capacity", "gauge", resources.dma_capacity, {});
  emit("kytestore_chunkserver_dma_pool_waits_total", "counter", resources.dma_waits, {});
  emit("kytestore_chunkserver_request_dma_bytes", "gauge", resources.request_dma_bytes, {});
  emit("kytestore_chunkserver_request_dma_peak_bytes", "gauge", resources.request_dma_peak_bytes, {});
  emit("kytestore_chunkserver_request_dma_capacity_bytes", "gauge", resources.request_dma_capacity_bytes, {});
  emit("kytestore_chunkserver_request_dma_resident_bytes", "gauge", resources.request_dma_resident_bytes, {});
  emit("kytestore_chunkserver_request_dma_rejected_total", "counter", resources.request_dma_rejected, {});
  emit("kytestore_chunkserver_sampled_poll_gaps_total", "counter", resources.poll_gap_count, {});
  emit("kytestore_chunkserver_sampled_poll_gap_seconds_total", "counter", resources.poll_gap_sum_us / 1000000.0, {});
  emit("kytestore_chunkserver_sampled_poll_gap_max_seconds", "gauge", resources.poll_gap_max_us / 1000000.0, {});
  for (size_t i = 1; i < s.rpc.errors.size(); ++i)
    emit("kytestore_chunkserver_errors_total", "counter", s.rpc.errors[i],
         {{"code", kytestore::client::CodeName(static_cast<Code>(i))}});
  const auto counter = [&](std::string_view name, double value) { emit(name, "counter", value, {}); };
  const auto gauge = [&](std::string_view name, double value) { emit(name, "gauge", value, {}); };
  counter("kytestore_chunkserver_admission_accepted_total", s.admission.accepted);
  counter("kytestore_chunkserver_admission_rejected_total", s.admission.rejected);
  const auto& p = s.admission.pressure;
  gauge("kytestore_chunkserver_backpressure_enabled",
        s.admission_config.backpressure == kytestore::admission::Mode::Auto);
  gauge("kytestore_chunkserver_backpressure_limit", p.limit);
  gauge("kytestore_chunkserver_backpressure_limit_bytes", p.bytes);
  gauge("kytestore_chunkserver_backpressure_queued", p.queued);
  gauge("kytestore_chunkserver_backpressure_queued_bytes", p.queued_bytes);
  counter("kytestore_chunkserver_backpressure_would_wait_total", p.would_wait);
  counter("kytestore_chunkserver_backpressure_waits_total", p.waits);
  counter("kytestore_chunkserver_backpressure_wait_seconds_total", p.wait_us / 1000000.0);
  counter("kytestore_chunkserver_backpressure_increases_total", p.increases);
  counter("kytestore_chunkserver_backpressure_decreases_total", p.decreases);
  counter("kytestore_chunkserver_backpressure_overflow_total", p.overflow);
  counter("kytestore_chunkserver_backpressure_expired_total", p.expired);
  gauge("kytestore_chunkserver_inflight_requests", s.admission.inflight);
  gauge("kytestore_chunkserver_inflight_bytes", s.admission.inflight_bytes);
  for (size_t i = 0; i < kyte::kAdmissionTrafficNames.size(); ++i) {
    const auto traffic = static_cast<kyte::AdmissionTraffic>(i);
    const auto name = kyte::kAdmissionTrafficNames[i];
    const auto& rate = s.admission_config.Rate(traffic);
    emit("kytestore_chunkserver_max_qps", "gauge", rate.max_qps, {{"operation", name}});
    emit("kytestore_chunkserver_foreground_throttled_total", "counter", s.admission.throttled[i].qps,
         {{"operation", name}, {"limit", "qps"}});
    if (traffic != kyte::AdmissionTraffic::Control) {
      emit("kytestore_chunkserver_foreground_limit_bytes_per_second", "gauge", rate.mib_per_second << 20,
           {{"operation", name}});
      emit("kytestore_chunkserver_foreground_throttled_total", "counter", s.admission.throttled[i].bandwidth,
           {{"operation", name}, {"limit", "bandwidth"}});
    }
  }
  gauge("kytestore_chunkserver_max_inflight_requests", s.admission_config.max_inflight);
  gauge("kytestore_chunkserver_oldest_inflight_seconds", s.admission.oldest_age_us / 1000000.0);
  counter("kytestore_chunkserver_transport_errors_total", s.transport.transport_errors);
  counter("kytestore_chunkserver_connection_rejections_total", s.transport.connection_rejections);
  counter("kytestore_chunkserver_rpc_crc_failures_total", s.transport.rpc_crc_failures);
  counter("kytestore_chunkserver_large_io_requests_total", s.transport.large_io_requests);
  gauge("kytestore_memory_budget_bytes", s.memory.limit);
  gauge("kytestore_memory_used_bytes", s.memory.used);
  gauge("kytestore_memory_peak_bytes", s.memory.peak);
  emit("kytestore_memory_component_bytes", "gauge", s.memory.heap, {{"component", "heap"}});
  emit("kytestore_memory_component_bytes", "gauge", s.memory.stacks, {{"component", "stacks"}});
  emit("kytestore_memory_component_bytes", "gauge", s.memory.external, {{"component", "external"}});
  counter("kytestore_memory_rejected_total", s.memory.rejected);
  gauge("kytestore_chunkserver_metadata_records", s.metadata_records);
  const auto& metadata = s.rpc.resources.metadata;
  gauge("kytestore_chunkserver_metadata_bytes", metadata.bytes);
  gauge("kytestore_chunkserver_metadata_peak_bytes", metadata.peak_bytes);
  gauge("kytestore_chunkserver_metadata_byte_limit", metadata.byte_limit);
  gauge("kytestore_chunkserver_metadata_record_limit", metadata.record_limit);
  gauge("kytestore_chunkserver_metadata_preparing", metadata.preparing);
  gauge("kytestore_chunkserver_metadata_locators", metadata.locators);
  gauge("kytestore_chunkserver_recovery_pending_chunks", metadata.recovery_pending);
  gauge("kytestore_chunkserver_reclaim_pending_chunks", metadata.reclaim_pending);
  gauge("kytestore_chunkserver_reclaim_pending_logical_bytes", metadata.reclaim_bytes);
  counter("kytestore_chunkserver_reclaim_unmapped_bytes_total", s.rpc.resources.unmapped_bytes);
  const auto& trim = s.rpc.trim_reads;
  counter("kytestore_chunkserver_trim_blocked_read_ranges_total", trim.blocked_ranges);
  counter("kytestore_chunkserver_trim_guards_total", trim.guards);
  counter("kytestore_chunkserver_trim_guard_seconds_total", trim.guard_us / 1000000.0);
  counter("kytestore_chunkserver_trim_reader_drain_seconds_total", trim.drain_us / 1000000.0);
  gauge("kytestore_chunkserver_trim_active_guards", trim.active);
  gauge("kytestore_chunkserver_trim_oldest_guard_seconds", trim.oldest_us / 1000000.0);
  // Keep zero buckets visible even if the first contention event is hours after startup.
  uint64_t blocked = 0;
  for (size_t i = 0; i < trim.contended.buckets.size(); ++i) {
    blocked += trim.contended.buckets[i];
    const auto bound = IoHistogram::kBoundsUs[i];
    const auto le = bound == UINT64_MAX ? "+Inf" : std::to_string(bound / 1000000.0);
    emit("kytestore_chunkserver_trim_contended_guard_seconds_bucket", "histogram", blocked, {{"le", le}});
  }
  emit("kytestore_chunkserver_trim_contended_guard_seconds_count", "histogram", trim.contended.count, {});
  emit("kytestore_chunkserver_trim_contended_guard_seconds_sum", "histogram", trim.contended.sum_us / 1000000.0, {});
  counter("kytestore_chunkserver_metadata_rejected_total", metadata.rejected);
  for (size_t i = 0; i < kChunkStatusNames.size(); ++i)
    emit("kytestore_chunkserver_metadata_state_records", "gauge", metadata.states[i],
         {{"state", kChunkStatusNames[i]}});
  gauge("kytestore_chunkserver_tail_cache_bytes", s.cached_tail_bytes);
  for (size_t i = 0; i < s.maintenance.tasks.size(); ++i) {
    const auto& task = s.maintenance.tasks[i];
    const auto name = MaintenanceStats::kNames[i];
    emit("kytestore_chunkserver_maintenance_interval_seconds", "gauge", task.interval_us / 1000000.0, {{"task", name}});
    if (!task.interval_us) continue;
    emit("kytestore_chunkserver_maintenance_failures_total", "counter", task.failures, {{"task", name}});
    emit("kytestore_chunkserver_maintenance_last_status", "gauge", unsigned(task.last_code), {{"task", name}});
    const auto age =
        task.started_at_us && s.monotonic_us >= task.started_at_us ? s.monotonic_us - task.started_at_us : 0;
    emit("kytestore_chunkserver_maintenance_running_seconds", "gauge", age / 1000000.0, {{"task", name}});
    emit("kytestore_chunkserver_maintenance_start_delay_seconds", "gauge", task.last_delay_us / 1000000.0,
         {{"task", name}});
    uint64_t cumulative = 0;
    constexpr std::array<std::string_view, MaintenanceStats::kBoundsUs.size()> bounds = {"0.001", "0.1", "+Inf"};
    for (size_t b = 0; b < bounds.size(); ++b) {
      cumulative += task.durations[b];
      emit("kytestore_chunkserver_maintenance_duration_seconds_bucket", "histogram", cumulative,
           {{"task", name}, {"le", bounds[b]}});
    }
    emit("kytestore_chunkserver_maintenance_duration_seconds_sum", "histogram", task.total_duration_us / 1000000.0,
         {{"task", name}});
    emit("kytestore_chunkserver_maintenance_duration_seconds_count", "histogram", task.completed, {{"task", name}});
    emit("kytestore_chunkserver_maintenance_started_total", "counter", task.started, {{"task", name}});
    emit("kytestore_chunkserver_maintenance_completed_total", "counter", task.completed, {{"task", name}});
    emit("kytestore_chunkserver_maintenance_last_duration_seconds", "gauge", task.last_duration_us / 1000000.0,
         {{"task", name}});
  }
  const auto& journal = s.journal;
  gauge("kytestore_chunkserver_chunk_meta_checkpoint_generation", journal.generation);
  gauge("kytestore_chunkserver_chunk_meta_checkpoint_base_chunk_journal_sn", journal.base_chunk_journal_sn);
  gauge("kytestore_chunkserver_chunk_meta_checkpoint_records", journal.chunk_meta_checkpoint_records);
  gauge("kytestore_chunkserver_chunk_meta_checkpoint_bytes", journal.chunk_meta_checkpoint_bytes);
  gauge("kytestore_chunkserver_chunk_meta_checkpoint_barrier_wait_seconds", journal.barrier_wait_us / 1000000.0);
  gauge("kytestore_chunkserver_chunk_meta_checkpoint_barrier_hold_seconds", journal.barrier_hold_us / 1000000.0);
  counter("kytestore_chunkserver_chunk_meta_checkpoint_overlapping_appends_total", journal.overlapping_appends);
  counter("kytestore_chunkserver_journal_segment_rotations_total", journal.rotations);
  gauge("kytestore_chunkserver_chunk_meta_checkpoint_snapshot_seconds", journal.snapshot_us / 1000000.0);
  gauge("kytestore_chunkserver_journal_segment_rotation_seconds", journal.rotate_us / 1000000.0);
  counter("kytestore_chunkserver_chunk_meta_checkpoint_periodic_total", journal.periodic);
  counter("kytestore_chunkserver_chunk_meta_checkpoint_forced_total", journal.forced);
  counter("kytestore_chunkserver_chunk_meta_checkpoint_noops_total", journal.noops);
  gauge("kytestore_chunkserver_retention_pending", journal.retention_pending);
  counter("kytestore_chunkserver_retention_failures_total", journal.retention_failures);
  counter("kytestore_chunkserver_retention_removed_files_total", journal.removed_files);
  counter("kytestore_chunkserver_retention_removed_bytes_total", journal.removed_bytes);
  const auto progress = [&](std::string_view action, const RecoveryWorkStats::Work& work) {
    emit("kytestore_chunkserver_recovery_attempts_total", "counter", work.attempts, {{"action", action}});
    emit("kytestore_chunkserver_recovery_successes_total", "counter", work.successes, {{"action", action}});
    emit("kytestore_chunkserver_recovery_failures_total", "counter", work.failures, {{"action", action}});
  };
  for (size_t i = 0; i < s.recovery.replicas.size(); ++i) {
    const auto& r = s.recovery.replicas[i];
    if (!r.attempts) continue;
    const std::string_view kind = kytestore::client::kRepairNames[i];
    emit("kytestore_chunkserver_replica_repair_attempts_total", "counter", r.attempts, {{"kind", kind}});
    emit("kytestore_chunkserver_replica_repair_completed_total", "counter", r.completed, {{"kind", kind}});
    emit("kytestore_chunkserver_replica_repair_retries_total", "counter", r.retries, {{"kind", kind}});
    emit("kytestore_chunkserver_replica_repair_source_reselections_total", "counter", r.source_reselections,
         {{"kind", kind}});
    emit("kytestore_chunkserver_replica_repair_verified_bytes_total", "counter", r.verified_bytes, {{"kind", kind}});
    emit("kytestore_chunkserver_replica_repair_duration_seconds_total", "counter", r.duration_us / 1000000.0,
         {{"kind", kind}});
  }
  const auto& scrub = s.recovery.scrub;
  counter("kytestore_chunkserver_scrub_passes_total", scrub.passes);
  counter("kytestore_chunkserver_scrub_chunks_total", scrub.inspected);
  counter("kytestore_chunkserver_scrub_pages_total", scrub.pages);
  counter("kytestore_chunkserver_scrub_zero_interior_pages_total", scrub.discarded);
  counter("kytestore_chunkserver_scrub_defects_total", scrub.defects);
  counter("kytestore_chunkserver_scrub_deferred_total", scrub.deferred);
  counter("kytestore_chunkserver_scrub_repair_attempts_total", scrub.repair_attempts);
  counter("kytestore_chunkserver_scrub_repair_completed_total", scrub.repair_completed);
  counter("kytestore_chunkserver_scrub_repair_failures_total", scrub.repair_failures);
  const auto& traffic = s.recovery.traffic;
  for (size_t i = 0; i < traffic.bytes.size(); ++i)
    emit("kytestore_chunkserver_repair_charged_bytes_total", "counter", traffic.bytes[i],
         {{"operation", traffic.kNames[i]}});
  counter("kytestore_chunkserver_repair_wait_seconds_total", traffic.wait_us / 1000000.0);
  gauge("kytestore_chunkserver_recovery_scan_max_seconds", s.recovery.retry_scan_max_us / 1000000.0);
  if (s.node_id[0]) emit("kytestore_chunkserver_identity_info", "gauge", 1, {{"node_id", s.node_id.data()}});
  emit("kytestore_chunkserver_disk_logical_used_bytes", "gauge", metadata.logical_used_bytes, {});
  emit("kytestore_chunkserver_disk_logical_capacity_bytes", "gauge", metadata.logical_capacity_bytes, {});
  if (metadata.physical_used_bytes)
    emit("kytestore_chunkserver_disk_physical_used_bytes", "gauge", *metadata.physical_used_bytes, {});
  const auto& disk = s.rpc.resources.disk_allocation;
  if (disk) {
    emit("kytestore_chunkserver_disk_usable_bytes", "gauge", disk->total_units * disk->unit_bytes, {});
    emit("kytestore_chunkserver_disk_free_bytes", "gauge", disk->free_units * disk->unit_bytes, {});
  }
  emit("kytestore_chunkserver_disk_stop_writing_percent", "gauge", s.rpc.resources.stop_writing_capacity_rate, {});
  if (resources.image_allocated_bytes)
    gauge("kytestore_chunkserver_disk_image_allocated_bytes", *resources.image_allocated_bytes);
  if (resources.filesystem_available_bytes)
    gauge("kytestore_chunkserver_disk_filesystem_available_bytes", *resources.filesystem_available_bytes);
  if (resources.disk_admission_bytes)
    gauge("kytestore_chunkserver_disk_admission_bytes", *resources.disk_admission_bytes);
  emit("kytestore_chunkserver_disk_write_watermark_rejections_total", "counter", s.rpc.resources.watermark_rejections,
       {});
  progress("repair", s.recovery.repair);
  progress("reclaim", s.recovery.reclaim);
  counter("kytestore_chunkserver_reclaim_logical_bytes_total", s.recovery.reclaim.bytes);
  counter("kytestore_chunkserver_reclaim_recent_attempts_total", s.recovery.reclaim.recent);
  if (s.maintenance.tasks[size_t(MaintenanceTask::BlobAudit)].interval_us) {
    const auto& audit = s.blob_audit;
    counter("kytestore_chunkserver_blob_audit_passes_total", audit.passes);
    gauge("kytestore_chunkserver_blob_audit_max_batch_seconds", audit.max_batch_us / 1000000.0);
    gauge("kytestore_chunkserver_blob_audit_locators", audit.locators);
    gauge("kytestore_chunkserver_blob_audit_records", audit.records);
    gauge("kytestore_chunkserver_blob_audit_orphans", audit.orphans);
    gauge("kytestore_chunkserver_blob_audit_missing", audit.missing);
    gauge("kytestore_chunkserver_blob_audit_duplicates", audit.duplicates);
    gauge("kytestore_chunkserver_blob_audit_invalid", audit.invalid);
    gauge("kytestore_chunkserver_blob_audit_skipped", audit.skipped);
  }
  gauge("kytestore_chunkserver_chunk_journal_sn", s.chunk_journal_sn);
  gauge("kytestore_chunkserver_chunk_meta_checkpoint_last_status", static_cast<unsigned>(s.chunk_meta_checkpoint_code));
  gauge("kytestore_chunkserver_metrics_start_time_seconds", s.start_time_ms / 1000.0);
  gauge("kytestore_metrics_snapshot_timestamp_seconds", s.timestamp_ms / 1000.0);
  gauge("kytestore_metrics_interval_seconds", s.interval_seconds);
  counter("kytestore_metrics_cached_snapshots_total", s.reporter.cached_snapshots);
  counter("kytestore_metrics_snapshots_total", s.reporter.published);
  counter("kytestore_metrics_snapshot_skips_total", s.reporter.snapshot_skips);
  counter("kytestore_metrics_queue_skips_total", s.reporter.queue_skips);
  counter("kytestore_metrics_encode_failures_total", s.reporter.encode_failures);
  counter("kytestore_metrics_send_attempts_total", s.reporter.attempts);
  counter("kytestore_metrics_send_successes_total", s.reporter.successes);
  counter("kytestore_metrics_retries_total", s.reporter.retries);
  counter("kytestore_metrics_permanent_failures_total", s.reporter.permanent_failures);
  counter("kytestore_metrics_shutdown_drops_total", s.reporter.shutdown_drops);
  gauge("kytestore_metrics_queue_snapshots", s.reporter.queued);
  gauge("kytestore_metrics_queue_capacity", MetricsOptions::kQueueSlots);
  gauge("kytestore_metrics_queue_peak", s.reporter.queued_peak);
  gauge("kytestore_metrics_queue_oldest_seconds", s.reporter.oldest_queued_us / 1000000.0);
  gauge("kytestore_metrics_snapshot_queue_depth", s.reporter.snapshot_pending);
  gauge("kytestore_metrics_snapshot_queue_capacity", MetricsOptions::kQueueSlots);
  gauge("kytestore_metrics_last_success_timestamp_seconds", s.reporter.last_success_ms / 1000.0);
  gauge("kytestore_metrics_last_http_status", s.reporter.last_http_status);
}

std::string MetricsEncoder::OpenMetrics(const MetricsSnapshot& s, const MetricsOptions& o) {
  std::ostringstream out;
  out.imbue(std::locale::classic());
  out << std::setprecision(17);
  std::map<std::string, std::pair<std::string, std::string>> families;
  const auto escaped = [](std::string_view value) {
    std::string result;
    for (char c : value) {
      if (c == '\\' || c == '"') result += '\\';
      if (c == '\n')
        result += "\\n";
      else
        result += c;
    }
    return result;
  };
  Visit(s, [&](std::string_view name, std::string_view type, double value, Labels labels) {
    std::string family(name);
    if (type == "counter") family.resize(family.size() - 6);  // _total is the sample suffix.
    if (type == "histogram") family.resize(family.rfind('_'));
    std::ostringstream sample;
    sample.imbue(std::locale::classic());
    sample << std::setprecision(17);
    sample << name << "{cluster=\"" << escaped(o.cluster) << "\",instance=\"" << escaped(o.node)
           << "\",job=\"kytestore_chunkserver\"";
    if (s.disk_id[0]) sample << ",disk_id=\"" << escaped(s.disk_id.data()) << '"';
    for (const auto& [key, label] : labels) sample << ',' << key << "=\"" << escaped(label) << '"';
    sample << "} " << value << '\n';
    auto& group = families[family];
    group.first = type;
    group.second += sample.str();
  });
  for (const auto& [name, group] : families) out << "# TYPE " << name << ' ' << group.first << '\n' << group.second;
  out << "# EOF\n";
  auto result = out.str();
  if (result.size() > MetricsOptions::kMaxEncodedBytes)
    throw std::length_error("OpenMetrics size exceeds budget: " + std::to_string(result.size()));
  return result;
}
std::string MetricsEncoder::RemoteWrite(const MetricsSnapshot& s, const MetricsOptions& o, bool stale) {
  prometheus::WriteRequest request;
  Visit(s, [&](std::string_view name, std::string_view, double value, Labels labels) {
    auto* series = request.add_timeseries();
    std::vector<std::pair<std::string_view, std::string_view>> ordered = {
        {"__name__", name}, {"cluster", o.cluster}, {"instance", o.node}, {"job", "kytestore_chunkserver"}};
    if (s.disk_id[0]) ordered.emplace_back("disk_id", s.disk_id.data());
    ordered.insert(ordered.end(), labels.begin(), labels.end());
    std::sort(ordered.begin(), ordered.end());
    for (const auto& [key, label] : ordered) {
      auto* field = series->add_labels();
      field->set_name(key.data(), key.size());
      field->set_value(label.data(), label.size());
    }
    auto* sample = series->add_samples();
    sample->set_timestamp(s.timestamp_ms);
    sample->set_value(stale ? std::bit_cast<double>(uint64_t{0x7ff0000000000002}) : value);
  });
  if (request.ByteSizeLong() > MetricsOptions::kMaxEncodedBytes)
    throw std::length_error("Remote Write size exceeds budget: " + std::to_string(request.ByteSizeLong()) + " bytes, " +
                            std::to_string(request.timeseries_size()) + " series");
  std::string protobuf, compressed;
  if (!request.SerializeToString(&protobuf)) throw std::runtime_error("serialize Remote Write");
  snappy::Compress(protobuf.data(), protobuf.size(), &compressed);
  if (compressed.size() > MetricsOptions::kMaxEncodedBytes) throw std::length_error("Snappy size exceeds budget");
  return compressed;
}
void MetricsEncoder::LogSummary(const MetricsSnapshot& s, const MetricsSnapshot& previous,
                                const MetricsOptions& options) noexcept {
  if (!kytestore::logging::Enabled(kytestore::logging::Level::INFO)) return;
  const auto u = [](uint64_t n) { return static_cast<unsigned long long>(n); };
  const double elapsed =
      s.monotonic_us > previous.monotonic_us ? (s.monotonic_us - previous.monotonic_us) / 1000000.0 : 0;
  LOG(INFO,
      "metrics_summary seq=%llu node=\"%s\" cluster=\"%s\" timestamp_ms=%llu window_seconds=%.3f interval_seconds=%llu "
      "inflight=%llu inflight_bytes=%llu admission_rejected=%llu",
      u(s.sequence), options.node.c_str(), options.cluster.c_str(), u(s.timestamp_ms), elapsed, u(s.interval_seconds),
      u(s.admission.inflight), u(s.admission.inflight_bytes), u(s.admission.rejected - previous.admission.rejected));
  for (size_t i = 0; i < s.maintenance.tasks.size(); ++i) {
    const auto& t = s.maintenance.tasks[i];
    const auto& old = previous.maintenance.tasks[i];
    if (!t.started_at_us && t.started == old.started && t.completed == old.completed && t.failures == old.failures)
      continue;
    if (t.interval_us)
      LOG(INFO,
          "maintenance_summary task=%s started=%llu completed=%llu failed=%llu status=%s last_us=%llu delay_us=%llu "
          "running_us=%llu",
          MaintenanceStats::kNames[i], u(t.started), u(t.completed), u(t.failures),
          kytestore::client::CodeName(t.last_code), u(t.last_duration_us), u(t.last_delay_us),
          u(t.started_at_us ? s.monotonic_us - t.started_at_us : 0));
  }
  const auto& space = s.rpc.resources.metadata;
  const auto& disk = s.rpc.resources.disk_allocation;
  LOG(INFO,
      "disk_space seq=%llu logical_used_bytes=%llu logical_capacity_bytes=%llu physical_used_bytes=%llu "
      "physical_known=%u reclaim_pending=%llu usable_bytes=%llu free_bytes=%llu stop_writing_percent=%u "
      "watermark_rejections=%llu",
      u(s.sequence), u(space.logical_used_bytes), u(space.logical_capacity_bytes),
      u(space.physical_used_bytes.value_or(0)), unsigned(space.physical_used_bytes.has_value()),
      u(space.reclaim_pending), u(disk ? disk->total_units * disk->unit_bytes : 0),
      u(disk ? disk->free_units * disk->unit_bytes : 0), s.rpc.resources.stop_writing_capacity_rate,
      u(s.rpc.resources.watermark_rejections));
  LOG(INFO,
      "maintenance_progress chunk_meta_checkpoint_generation=%llu chunk_meta_checkpoint_base_chunk_journal_sn=%llu "
      "retention_pending=%llu retention_files=%llu repaired=%llu reclaimed=%llu audit_passes=%llu orphan=%llu "
      "missing=%llu duplicate=%llu invalid=%llu",
      u(s.journal.generation), u(s.journal.base_chunk_journal_sn), u(s.journal.retention_pending),
      u(s.journal.removed_files), u(s.recovery.repair.successes), u(s.recovery.reclaim.successes),
      u(s.blob_audit.passes), u(s.blob_audit.orphans), u(s.blob_audit.missing), u(s.blob_audit.duplicates),
      u(s.blob_audit.invalid));
  for (size_t i = 0; i < s.rpc.operations.size(); ++i) {
    if (RpcMetricsSnapshot::kOperations[i].empty()) continue;
    const auto& op = s.rpc.operations[i];
    const auto& old = previous.rpc.operations[i];
    if (op.requests == old.requests && op.completed == old.completed && op.bytes == old.bytes &&
        op.failed == old.failed)
      continue;
    const auto count = op.latency.count - old.latency.count;
    uint64_t seen = 0, p99 = 0;
    for (size_t j = 0; count && j < op.latency.buckets.size(); ++j) {
      seen += op.latency.buckets[j] - old.latency.buckets[j];
      if (seen >= count - count / 100) {
        p99 = MetricsHistogram::kBoundsUs[j];
        break;
      }
    }
    LOG(INFO,
        "metrics_operation seq=%llu operation=%.*s requests=%llu completed=%llu failed=%llu io_bytes=%llu qps=%.3f "
        "bytes_per_second=%.3f avg_us=%.3f p99_bucket_upper_us=%llu p99_unbounded=%d",
        u(s.sequence), int(RpcMetricsSnapshot::kOperations[i].size()), RpcMetricsSnapshot::kOperations[i].data(),
        u(op.requests - old.requests), u(op.completed - old.completed), u(op.failed - old.failed),
        u(op.bytes - old.bytes), elapsed ? (op.completed - old.completed) / elapsed : 0,
        elapsed ? (op.bytes - old.bytes) / elapsed : 0,
        count ? double(op.latency.sum_us - old.latency.sum_us) / count : 0, u(p99 == UINT64_MAX ? 0 : p99),
        p99 == UINT64_MAX);
  }
  for (size_t op = 0; op < s.rpc.io.size(); ++op) {
    const auto operation = IoOperationMetrics::kOperations[op];
    const auto& io = s.rpc.io[op];
    const auto& old = previous.rpc.io[op];
    for (size_t stage = 0; stage < io.stages.size(); ++stage) {
      const auto& h = io.stages[stage];
      const auto& before = old.stages[stage];
      const auto n = h.count - before.count;
      if (!n) continue;
      uint64_t seen = 0, p99 = 0;
      for (size_t b = 0; b < h.buckets.size(); ++b) {
        seen += h.buckets[b] - before.buckets[b];
        if (seen >= n - n / 100) {
          p99 = IoHistogram::kBoundsUs[b];
          break;
        }
      }
      LOG(INFO,
          "metrics_stage seq=%llu operation=%.*s stage=%.*s samples=%llu sum_us=%llu avg_us=%.3f "
          "p99_bucket_upper_us=%llu p99_unbounded=%d sample_every=%llu",
          u(s.sequence), int(operation.size()), operation.data(), int(IoOperationMetrics::kStages[stage].size()),
          IoOperationMetrics::kStages[stage].data(), u(n), u(h.sum_us - before.sum_us),
          double(h.sum_us - before.sum_us) / n, u(p99 == UINT64_MAX ? 0 : p99), p99 == UINT64_MAX,
          u(s.rpc.sample_every));
    }
    for (size_t i = 0; i < io.counters.size(); ++i)
      if (io.counters[i] != old.counters[i])
        LOG(INFO, "metrics_io seq=%llu operation=%.*s counter=%.*s delta=%llu", u(s.sequence), int(operation.size()),
            operation.data(), int(IoOperationMetrics::kCounters[i].size()), IoOperationMetrics::kCounters[i].data(),
            u(io.counters[i] - old.counters[i]));
  }
  const auto log_queue = [&](const char* name, const kytestore::metrics::QueueSnapshot& q,
                             const kytestore::metrics::QueueSnapshot& before) {
    if (!q.depth && !before.depth && q.entered == before.entered) return;
    LOG(INFO, "metrics_queue seq=%llu queue=%s depth=%llu lifetime_peak=%llu bytes=%llu oldest_us=%llu entries=%llu",
        u(s.sequence), name, u(q.depth), u(q.peak), u(q.bytes), u(q.oldest_us), u(q.entered - before.entered));
  };
  log_queue("writer_wait", s.rpc.writer_wait, previous.rpc.writer_wait);
  log_queue("repair_rpc", s.rpc.repair_rpc, previous.rpc.repair_rpc);
  log_queue("tail_wait", s.rpc.resources.tail_wait, previous.rpc.resources.tail_wait);
  log_queue("dma_wait", s.rpc.resources.dma_wait, previous.rpc.resources.dma_wait);
  log_queue("io_wait", s.rpc.resources.io_wait, previous.rpc.resources.io_wait);
  log_queue("io_pending", s.rpc.resources.io_pending, previous.rpc.resources.io_pending);
  log_queue("io_resume", s.rpc.resources.io_resume, previous.rpc.resources.io_resume);
  const auto& h = s.rpc.resources.handles;
  const auto& m = s.rpc.resources.metadata;
  LOG(INFO,
      "metrics_metadata seq=%llu records=%llu preparing=%llu locators=%llu bytes=%llu peak_bytes=%llu byte_limit=%llu "
      "record_limit=%llu rejected=%llu writable=%llu frozen=%llu sealed=%llu broken_readonly=%llu "
      "broken_not_available=%llu logical_deleted=%llu",
      u(s.sequence), u(m.records), u(m.preparing), u(m.locators), u(m.bytes), u(m.peak_bytes), u(m.byte_limit),
      u(m.record_limit), u(m.rejected), u(m.states[KYTESTORE_CHUNK_WRITABLE]),
      u(m.states[KYTESTORE_CHUNK_FROZEN_STATE]), u(m.states[KYTESTORE_CHUNK_SEALED_STATE]),
      u(m.states[KYTESTORE_CHUNK_BROKEN_READONLY]), u(m.states[KYTESTORE_CHUNK_BROKEN_NOT_AVAILABLE]),
      u(m.states[KYTESTORE_CHUNK_LOGICAL_DELETED]));
  LOG(INFO,
      "metrics_handles seq=%llu resident=%llu capacity=%llu pinned=%llu peak=%llu hits=%llu misses=%llu evictions=%llu "
      "busy=%llu close_errors=%llu",
      u(s.sequence), u(h.resident), u(h.capacity), u(h.pinned), u(h.peak), u(h.hits), u(h.misses), u(h.evictions),
      u(h.busy), u(h.close_errors));
  const auto& creates = s.rpc.resources.blob_creates;
  if (creates.limit)
    LOG(INFO, "metrics_blob_creates seq=%llu inflight=%llu peak=%llu limit=%llu rejected=%llu", u(s.sequence),
        u(creates.inflight), u(creates.peak), u(creates.limit),
        u(creates.rejected - previous.rpc.resources.blob_creates.rejected));
  LOG(INFO,
      "metrics_io_resources seq=%llu dma_live=%llu dma_capacity=%llu dma_pool_waits=%llu sampled_poll_gaps=%llu "
      "sampled_poll_gap_sum_us=%llu sampled_poll_gap_lifetime_max_us=%llu",
      u(s.sequence), u(s.rpc.resources.dma_live), u(s.rpc.resources.dma_capacity),
      u(s.rpc.resources.dma_waits - previous.rpc.resources.dma_waits),
      u(s.rpc.resources.poll_gap_count - previous.rpc.resources.poll_gap_count),
      u(s.rpc.resources.poll_gap_sum_us - previous.rpc.resources.poll_gap_sum_us), u(s.rpc.resources.poll_gap_max_us));
  LOG(INFO,
      "metrics_request_dma seq=%llu bytes=%llu peak_bytes=%llu capacity_bytes=%llu resident_bytes=%llu rejected=%llu",
      u(s.sequence), u(s.rpc.resources.request_dma_bytes), u(s.rpc.resources.request_dma_peak_bytes),
      u(s.rpc.resources.request_dma_capacity_bytes), u(s.rpc.resources.request_dma_resident_bytes),
      u(s.rpc.resources.request_dma_rejected - previous.rpc.resources.request_dma_rejected));
  for (size_t i = 1; i < s.rpc.errors.size(); ++i)
    if (s.rpc.errors[i] != previous.rpc.errors[i])
      LOG(INFO, "metrics_error seq=%llu code=%s count=%llu", u(s.sequence),
          kytestore::client::CodeName(static_cast<Code>(i)), u(s.rpc.errors[i] - previous.rpc.errors[i]));
  LOG(INFO,
      "metrics_resources seq=%llu memory_used=%llu memory_limit=%llu heap=%llu stacks=%llu external=%llu "
      "memory_rejected=%llu tail_cache_bytes=%llu metadata_records=%llu recovery_pending=%llu reclaim_pending=%llu "
      "chunk_journal_sn=%llu chunk_meta_checkpoint_status=%s store_fenced=%u",
      u(s.sequence), u(s.memory.used), u(s.memory.limit), u(s.memory.heap), u(s.memory.stacks), u(s.memory.external),
      u(s.memory.rejected), u(s.cached_tail_bytes), u(s.metadata_records), u(s.rpc.resources.metadata.recovery_pending),
      u(s.rpc.resources.metadata.reclaim_pending), u(s.chunk_journal_sn),
      kytestore::client::CodeName(s.chunk_meta_checkpoint_code), unsigned(s.rpc.store_fenced));
  LOG(INFO,
      "metrics_delivery seq=%llu attempts=%llu successes=%llu retries=%llu permanent_failures=%llu queued=%llu "
      "snapshot_skips=%llu queue_skips=%llu encode_failures=%llu last_http_status=%llu last_success_ms=%llu",
      u(s.sequence), u(s.reporter.attempts), u(s.reporter.successes), u(s.reporter.retries),
      u(s.reporter.permanent_failures), u(s.reporter.queued), u(s.reporter.snapshot_skips), u(s.reporter.queue_skips),
      u(s.reporter.encode_failures), u(s.reporter.last_http_status), u(s.reporter.last_success_ms));
}
}  // namespace kyte::v2::local
