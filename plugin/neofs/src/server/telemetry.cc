#include <cstdio>

#include "monitoring/openmetrics.h"
#include "server/shard_manager.h"

namespace neofs {
static constexpr std::string_view names[] = {"unknown",       "lookup",       "list",
                                             "read",          "stats",        "check_directory",
                                             "pread",         "read_ranges",  "mkdir",
                                             "mkdir_striped", "create",       "write",
                                             "unlink",        "rmdir",        "link",
                                             "rename",        "replace",      "append",
                                             "pwrite",        "truncate",     "open",
                                             "renew",         "close",        "ingest",
                                             "set_times",     "maintain",     "transaction",
                                             "coordinate",    "seek_extent",  "get_writer_lease",
                                             "recover_lease", "sync_tokens",  "freeze_directory",
                                             "allocate_data", "inspect_data", "publish_data",
                                             "release_data"};
static_assert(std::size(names) == static_cast<size_t>(Op::ReleaseData) + 1);

void Telemetry::Observe(uint16_t shard, uint64_t peer, std::string_view request, std::string_view reply,
                        const Status& result, uint64_t us, uint32_t trace_every) {
  // The addressed header precedes the operation byte. Check only the reply
  // status prefix so large, already serialized payloads stay untouched.
  const auto op = Operation(request);
  auto& c = rpc[op];
  auto status = static_cast<uint32_t>(result.code);
  if (result.ok())
    status = reply.size() >= 8 ? Decoder(reply.substr(4, 4)).U32() : static_cast<uint32_t>(KYTESTORE_PROTOCOL_ERROR);
  auto n = c.calls.fetch_add(1, std::memory_order_relaxed);
  c.micros.fetch_add(us, std::memory_order_relaxed);
  if (status) ++c.errors;
  if (us >= 100000) ++c.slow;
  if (trace_every && n % trace_every == 0)
    std::fprintf(stderr,
                 "NeoFS nm_rpc stage=handle shard=%u peer=%lu op=%s sample=%lu request_bytes=%zu "
                 "response_bytes=%zu elapsed_us=%lu status=%u cause=%d\n",
                 shard, peer, names[op].data(), n + 1, request.size(), reply.size(), us, status, result.cause_code);
}

// Prometheus scrapes use only the last FIFO snapshot, counters and cached
// placement. No calls to MS, Blob listing, journal reads or queued shard jobs.
Status ShardManager::Metrics(const FilesystemInfo& info, std::string& text) {
  const auto now = ShardLeases::Now();
  monitoring::OpenMetrics metrics(info, true, info_.sdk_id);
  // These counters belong to the shared runtime, so a takeover must not
  // multiply them by the number of mounted shards.
  kytestore::BlobSdkRuntime::Stats runtime{};
  if (auto s = runtime_.GetStats(runtime); !s.ok()) return s;
  metrics.Counter("nm_runtime_ticks", telemetry_.ticks);
  metrics.Counter("nm_runtime_maintenance", telemetry_.maintenance);
  metrics.Gauge("nm_blob_io_threads", runtime.io_threads);
  metrics.Gauge("nm_blob_control_threads", runtime.control_threads);
  const auto ingress = peer_.Ingress();
  metrics.Gauge("nm_peer_workers", ingress.limit);
  metrics.Gauge("nm_peer_inbound", ingress.connections);
  metrics.Gauge("nm_peer_exchanges", ingress.active);
  metrics.Gauge("nm_peer_peak_exchanges", ingress.peak);
  metrics.Gauge("nm_peer_callback_threads", ingress.callback_threads);
  metrics.Counter("nm_peer_dispatch", ingress.dispatched);
  metrics.Counter("nm_peer_throttle", ingress.throttled);
  metrics.Counter("nm_peer_rejections", ingress.rejected);
  {
    std::lock_guard lock(admission_);
    metrics.Gauge("nm_peer_active", active_);
    metrics.Counter("nm_peer_runtime_requests", runtime_calls_);
  }
  metrics.Gauge("nm_blob_inflight_rpcs", runtime.inflight_rpcs);
  metrics.Gauge("nm_blob_inflight_rpcs_peak", runtime.peak_inflight_rpcs);
  metrics.Gauge("nm_blob_inflight_rpcs_limit", runtime.plan.max_inflight_rpcs);
  metrics.Gauge("nm_blob_memory_reserved_bytes", runtime.memory_reserved_bytes);
  metrics.Gauge("nm_blob_memory_limit_bytes", runtime.plan.max_memory_bytes);
  metrics.Gauge("nm_blob_plugin_task_limit", runtime.plan.plugin_task_limit);
  metrics.Gauge("nm_blob_plugin_tasks", runtime.plugin_tasks);
  const auto& queue = telemetry_.scheduling;
  metrics.Counter("nm_fifo_requests", queue.jobs);
  metrics.Counter("nm_fifo_groups", queue.groups);
  metrics.Counter("nm_fifo_wait_us", queue.wait_us);
  metrics.Counter("nm_publish_requests", queue.publishes);
  metrics.Counter("nm_publish_groups", queue.batches);
  const auto wal = wal_.Stats();
  metrics.Gauge("nm_wal_queue_limit_bytes", wal_.Bytes());
  metrics.Gauge("nm_wal_queue_used_bytes", wal.used);
  metrics.Gauge("nm_wal_queue_peak_bytes", wal.peak);
  metrics.Counter("nm_wal_queue_waits", wal.waits);
  metrics.Counter("nm_publish_wal_groups", queue.wal_groups);
  metrics.Counter("nm_publish_overlap_groups", queue.overlap_groups);
  metrics.Counter("nm_publish_overlap_requests", queue.overlap_jobs);
  metrics.Counter("nm_publish_discarded_requests", queue.discarded);
  metrics.Counter("nm_publish_apply_us", queue.apply_us);
  metrics.Counter("nm_publish_commit_us", queue.commit_us);
  metrics.Counter("nm_publish_failures", queue.failures);
  metrics.Counter("nm_blob_plugin_completions", runtime.plugin_completed);
  metrics.Counter("nm_blob_plugin_rejections", runtime.plugin_rejected);
  std::vector<uint16_t> active;
  uint64_t backups = 0, age = 0, sampled = 0;
  Stats sum;
  for (size_t id = 0; id < shards_.size(); ++id) {
    auto local = Lookup(id);
    if (!local || !local->service.Healthy()) continue;
    active.push_back(id);
    if (!std::binary_search(node_.preferred.begin(), node_.preferred.end(), id)) ++backups;
    std::lock_guard lock(local->sample_mutex);
    if (!local->sampled) continue;
    ++sampled;
    if (local->sampled < static_cast<uint64_t>(now)) age = std::max<uint64_t>(age, now - local->sampled);
    const auto& s = local->snapshot;
    for (auto field :
         {&Stats::user_bytes, &Stats::file_count, &Stats::directory_count, &Stats::pages, &Stats::page_reads,
          &Stats::page_hits, &Stats::data_writing, &Stats::data_ready, &Stats::data_unpublished,
          &Stats::pending_unlinks, &Stats::data_gc_errors, &Stats::gc_sweep_errors, &Stats::data_gc_pending_bytes,
          &Stats::reclaimed_bytes, &Stats::data_gc_retired_bytes, &Stats::recovery_us, &Stats::append_us,
          &Stats::sync_us, &Stats::mutations})
      sum.*field = space::Add(sum.*field, s.*field);
  }
  metrics.Gauge("shard_count", shards_.size());
  metrics.Gauge("assigned_shards", active.size());
  metrics.Gauge("takeover_shards", backups);
  metrics.Gauge("sampled_shards", sampled);
  metrics.Gauge("local_sample_age_ms", age);
  metrics.Gauge("report_interval_ms", node_.space_report_ms);
  metrics.Type("shard_assignment", false);
  // Match the compact range convention used by KiteCache. Bound label
  // size even on 65,535 interleaved shards with alternating owners.
  for (size_t i = 0; i < active.size();) {
    const auto first = i;
    std::string range = ",shard_ids=\"";
    for (unsigned n = 0; n < 128 && i < active.size(); ++n) {
      if (n) range += ',';
      const auto start = active[i++];
      range += std::to_string(start);
      while (i < active.size() && active[i] == active[i - 1] + 1) ++i;
      if (active[i - 1] != start) range += "-" + std::to_string(active[i - 1]);
    }
    metrics.Sample("shard_assignment", i - first, range + '"');
  }
  metrics.Gauge("local_user_bytes", sum.user_bytes);
  metrics.Gauge("local_files", sum.file_count);
  metrics.Gauge("local_directories", sum.directory_count);
  metrics.Gauge("local_pages", sum.pages);
  metrics.Gauge("local_page_hits", sum.page_hits);
  metrics.Gauge("local_page_reads", sum.page_reads);
  metrics.Gauge("local_writing_blobs", sum.data_writing);
  metrics.Gauge("local_ready_blobs", sum.data_ready);
  metrics.Gauge("local_unpublished_blobs", sum.data_unpublished);
  metrics.Gauge("local_pending_unlinks", sum.pending_unlinks);
  metrics.Gauge("local_gc_pending_bytes", sum.data_gc_pending_bytes);
  metrics.Gauge("local_gc_errors", sum.data_gc_errors + sum.gc_sweep_errors);
  metrics.Gauge("local_gc_reclaimed_bytes", space::Add(sum.reclaimed_bytes, sum.data_gc_retired_bytes));
  metrics.Gauge("local_recovery_us", sum.recovery_us);
  metrics.Gauge("local_append_us", sum.append_us);
  metrics.Gauge("local_sync_us", sum.sync_us);
  metrics.Gauge("local_mutations", sum.mutations);
  const auto& t = telemetry_;
  metrics.Counter("unmounted_requests", t.unmounted);
  metrics.Counter("takeovers", t.takeovers);
  metrics.Counter("mount_deferrals", t.deferred);
  metrics.Counter("retirements", t.retirements);
  metrics.Counter("space_queries", t.queries);
  metrics.Counter("reports_accepted", t.accepted);
  metrics.Counter("reports_rejected", t.rejected);
  metrics.Counter("reports_ignored", t.ignored);
  metrics.Counter("report_failures", t.send_failures);
  metrics.Counter("snapshot_errors", t.snapshot_errors);
  auto ops = [&](std::string name, auto field) {
    metrics.Type(name, true);
    for (size_t i = 0; i < t.rpc.size(); ++i) {
      metrics.Sample(name + "_total", (t.rpc[i].*field).load(std::memory_order_relaxed),
                     ",op=\"" + std::string(names[i]) + "\"");
    }
  };
  ops("rpc_requests", &Telemetry::Counter::calls);
  ops("rpc_errors", &Telemetry::Counter::errors);
  ops("rpc_duration_us", &Telemetry::Counter::micros);
  ops("rpc_slow", &Telemetry::Counter::slow);

  // Export one global set only while serving the actual shard-zero grant.
  // The admin page treats two reporting owners as ambiguous during failover.
  auto zero = Lookup(0);
  uint64_t owner = 0;
  if (zero && zero->service.Healthy() && routes_.Owner(0, owner).ok() && owner == info_.sdk_id) {
    const auto u = zero->registry->Snapshot(ShardLeases::Now());
    metrics.Gauge("space_fence", zero->backend.Fence());
    metrics.Gauge("space_reported_shards", u.reported_shards);
    metrics.Gauge("space_stale_shards", u.stale_shards);
    metrics.Gauge("space_complete", u.Complete());
    metrics.Gauge("space_oldest_report_ms", u.oldest_report_ms);
    metrics.Gauge("capacity_bytes", u.capacity_bytes);
    metrics.Gauge("user_bytes", u.user_bytes);
    metrics.Gauge("over_capacity", u.capacity_bytes && u.user_bytes > u.capacity_bytes);
    metrics.Gauge("files", u.file_count);
    metrics.Gauge("directories", u.directory_count);
    metrics.Gauge("meta_bytes", u.meta_bytes);
    metrics.Gauge("data_bytes", u.data_bytes);
    metrics.Gauge("meta_physical_bytes", u.meta_physical_bytes);
    metrics.Gauge("data_physical_bytes", u.data_physical_bytes);
    metrics.Gauge("physical_bytes", space::Add(u.meta_physical_bytes, u.data_physical_bytes));
    metrics.Gauge("obsolete_data_bytes", u.obsolete_data_bytes);
    metrics.Gauge("pending_gc_bytes", u.pending_gc_bytes);
  }
  metrics.Finish(text);
  return {};
}
}  // namespace neofs
