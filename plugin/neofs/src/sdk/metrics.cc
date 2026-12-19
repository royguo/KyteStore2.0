#include "monitoring/openmetrics.h"
#include "registration.h"
#include "sdk/client_impl.h"

namespace neofs::sdk {
Status Client::GetConfigJson(std::string& text) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  const auto stats = GetClientStats();
  const auto& effective = stats.settings;
  Resources plan{};
  plan.cores = effective.resources.cpu_cores;
  plan.bytes = effective.resources.memory_bytes;
  plan.connections = effective.connections;
  kytestore::config::Registry r;
  Options o;
  registration::Common(r, o, plan);
  // Capture defaults before copying the API values. All sizing decisions come
  // from the opened client, including the inherited process limits.
  auto input = [&](const char* name, auto& field, const char* group, const char* help,
                   auto resolved) -> kytestore::config::Registry::Field& {
    auto& f = r.Custom(name, group, help,
                       [&field] {
                         if constexpr (requires { field.has_value(); })
                           return field ? std::to_string(*field) : std::string("auto");
                         else
                           return field ? std::to_string(field) : std::string("auto");
                       },
                       {});
    return f.Type("integer")
        .Effective([resolved] { return std::to_string(resolved); }, "resource budget")
        .DependsOn({"cpus", "memory-mib"});
  };
  input("shards", o.shard_count, "filesystem", "Filesystem shard count.", impl_->info.shard_count)
      .DependsOn({})
      .Effective([this] { return std::to_string(impl_->info.shard_count); }, "superblock");
  r.Bind("cache-extents", o.cache_extents, "reads", "Cache file extent maps.");
  r.Bind("auto-renew-files", o.auto_renew_files, "leases", "Renew open file tokens in the background.");
  input("batch-parallelism", o.batch_parallelism, "resources", "Threads per batch.", stats.parallelism);
  input("max-calls", o.max_calls, "resources", "Admitted concurrent calls.", stats.max_calls);
  input("max-lookups-per-rpc", o.max_lookups_per_rpc, "reads", "Names per lookup RPC.", effective.max_lookups_per_rpc);
  input("max-reads-per-rpc", o.max_reads_per_rpc, "reads", "Ranges per read RPC.", effective.max_reads_per_rpc);
  input("async-read-depth", o.async_read_depth, "reads", "Queued and running reads.", effective.async_read_depth);
  input("async-write-depth", o.async_write_depth, "writes", "Queued and running writes.", effective.async_write_depth);
  input("async-read-workers", o.async_read_workers, "reads", "Lazy read workers.", effective.async_read_workers);
  input("async-write-workers", o.async_write_workers, "writes", "Lazy write workers.", effective.async_write_workers);
  input("extent-cache-capacity-bytes", o.extent_cache_capacity_bytes, "reads", "Extent cache capacity.",
        effective.extent_cache_capacity_bytes)
      .Unit("bytes");
  input("read-ahead-bytes", o.streams.read_ahead_bytes, "streams", "Read ahead per stream.",
        effective.streams.read_ahead_bytes)
      .Unit("bytes");
  input("write-buffer-bytes", o.streams.write_buffer_bytes, "streams", "Write buffer per stream.",
        effective.streams.write_buffer_bytes)
      .Unit("bytes");
  input("read-budget-bytes", o.streams.read_budget_bytes, "streams", "All read windows.",
        *effective.streams.read_budget_bytes)
      .Unit("bytes");
  input("write-budget-bytes", o.streams.write_budget_bytes, "streams", "All write buffers.",
        *effective.streams.write_budget_bytes)
      .Unit("bytes");
  r.Observe("ingest-rpc-bytes", effective.ingest_rpc_bytes, 0u, "runtime", "Default ingest RPC payload.")
      .Source("derived")
      .Unit("bytes");
  r.Observe("ingest-rpc-files", effective.ingest_rpc_files, 0u, "runtime", "Default ingest RPC file count.")
      .Source("derived");
  o = impl_->requested;
  r.MarkApiInputs();
  text = kytestore::config::Json(r.Rows());
  return {};
}

Status Client::GetMetricsText(std::string& text) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  monitoring::OpenMetrics metrics(impl_->info, false, impl_->ops.PeerId());
  const auto s = GetClientStats();
  metrics.Counter("sdk_peer_rpcs", s.peer_rpcs);
  metrics.Counter("sdk_async_peer_rpcs", s.async_peer_rpcs);
  metrics.Counter("sdk_blob_reads", s.data_blob_reads);
  metrics.Counter("sdk_blob_read_bytes", s.data_blob_bytes);
  metrics.Counter("sdk_blob_read_retries", s.data_blob_retries);
  metrics.Counter("sdk_extent_hits", s.extent_cache_hits);
  metrics.Counter("sdk_extent_misses", s.extent_cache_misses);
  metrics.Counter("sdk_extent_invalidations", s.extent_invalidations);
  metrics.Gauge("sdk_extent_bytes", s.extent_cache_bytes);
  metrics.Counter("sdk_read_groups", s.read_groups);
  metrics.Counter("sdk_write_groups", s.write_groups);
  metrics.Counter("sdk_read_queue_rejections", s.queue_rejected);
  metrics.Counter("sdk_write_queue_rejections", s.write_rejected);
  metrics.Counter("sdk_admission_rejections", s.rejected);
  metrics.Counter("sdk_token_heartbeats", s.token_heartbeats);
  metrics.Counter("sdk_token_failures", s.token_failures);
  metrics.Counter("sdk_direct_appends", s.direct_appends);
  metrics.Counter("sdk_direct_write_bytes", s.direct_write_bytes);
  metrics.Counter("sdk_direct_append_us", s.direct_append_us);
  metrics.Counter("sdk_direct_syncs", s.direct_syncs);
  metrics.Counter("sdk_direct_sync_us", s.direct_sync_us);
  metrics.Counter("sdk_direct_publishes", s.direct_publishes);
  metrics.Counter("sdk_direct_publish_us", s.direct_publish_us);
  metrics.Counter("sdk_direct_errors", s.direct_errors);
  metrics.Counter("sdk_space_queries", s.space_queries);
  metrics.Counter("sdk_space_cache_hits", s.space_cache_hits);
  metrics.Counter("sdk_space_failures", s.space_failures);
  metrics.Counter("sdk_space_incomplete", s.space_incomplete);
  metrics.Finish(text);
  return {};
}
}  // namespace neofs::sdk
