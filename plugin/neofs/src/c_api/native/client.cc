#include <cstdio>

#include "../bridge.h"
#include "neofs/c/sdk.h"
namespace neofs::c_api {
using namespace neofs::sdk;
static thread_local char detail[512];
static thread_local kytestore_status_t cause = KYTESTORE_OK;
neofs_status_t Report(const Status& s) noexcept {
  cause = s.cause_code;
  std::snprintf(detail, sizeof(detail), "%s", s.message.empty() ? kytestore_status_label(s.code) : s.message.c_str());
  return s.code;
}
}  // namespace neofs::c_api

using namespace neofs::sdk;
using namespace neofs::c_api;

extern "C" {
const char* neofs_last_error(void) { return detail; }
neofs_status_t neofs_last_cause(void) { return cause; }
void neofs_options_init(neofs_options_t* options) {
  if (!options) return;
  *options = {};
  Options defaults;
  options->namespace_id = defaults.namespace_id;
  options->ipv4 = defaults.ipv4;
  options->auto_renew_files = defaults.auto_renew_files;
  options->cache_extents = defaults.cache_extents;
}
neofs_status_t neofs_set_process_limits(uint32_t cores, uint64_t bytes) {
  return Call([&]() -> Status { return SetProcessLimits({cores, bytes}); });
}
neofs_status_t neofs_open(const neofs_options_t* options, neofs_client_t** out) {
  return neofs_open_with_extent_cache(options, 0, out);
}
neofs_status_t neofs_open_with_extent_cache(const neofs_options_t* options, uint64_t capacity_bytes,
                                            neofs_client_t** out) {
  return neofs_open_with_connections(options, capacity_bytes, nullptr, out);
}
neofs_status_t neofs_open_with_connections(const neofs_options_t* options, uint64_t capacity_bytes,
                                           const neofs_connection_settings_t* connections, neofs_client_t** out) {
  return neofs_open_configured(options, capacity_bytes, connections, nullptr, out);
}
neofs_status_t neofs_open_configured(const neofs_options_t* options, uint64_t capacity_bytes,
                                     const neofs_connection_settings_t* connections,
                                     const neofs_stream_options_t* streams, neofs_client_t** out) {
  return Call([&]() -> Status {
    Require(options && options->coordinator_endpoints && out && options->auto_renew_files <= 1 &&
            options->cache_extents <= 1);
    Options opts;
    opts.coordinator_endpoints = options->coordinator_endpoints;
    opts.namespace_id = options->namespace_id;
    opts.shard_count = options->shard_count;
    opts.ipv4 = options->ipv4;
    opts.batch_parallelism = options->batch_parallelism;
    opts.port = options->port;
    opts.resources = {options->cpu_cores, options->memory_bytes};
    opts.async_read_workers = options->async_read_workers;
    opts.auto_renew_files = options->auto_renew_files;
    opts.cache_extents = options->cache_extents;
    opts.extent_cache_capacity_bytes = capacity_bytes;
    if (streams) {
      const auto& x = *streams;
      Require(x.read_ahead_bytes >= -1 && x.write_buffer_bytes >= -1 && x.read_budget_bytes >= -1 &&
              x.write_budget_bytes >= -1);
      if (x.read_ahead_bytes >= 0) opts.streams.read_ahead_bytes = x.read_ahead_bytes;
      if (x.write_buffer_bytes >= 0) opts.streams.write_buffer_bytes = x.write_buffer_bytes;
      if (x.read_budget_bytes >= 0) opts.streams.read_budget_bytes = x.read_budget_bytes;
      if (x.write_budget_bytes >= 0) opts.streams.write_budget_bytes = x.write_budget_bytes;
    }
    if (connections) {
      const auto& x = *connections;
      opts.connections = {x.peer_workers,
                          x.per_peer,
                          x.max_outbound,
                          x.max_inbound,
                          x.blob_io_threads,
                          x.blob_max_inflight_rpcs,
                          x.blob_connections_per_disk};
    }
    if (options->max_lookups_per_rpc) opts.max_lookups_per_rpc = options->max_lookups_per_rpc;
    if (options->max_reads_per_rpc) opts.max_reads_per_rpc = options->max_reads_per_rpc;
    if (options->max_calls) opts.max_calls = options->max_calls;
    if (options->async_read_depth) opts.async_read_depth = options->async_read_depth;
    auto ptr = std::make_unique<neofs_client_t>();
    auto s = ptr->sdk->Open(opts);
    if (s.ok()) *out = ptr.release();
    return s;
  });
}
neofs_status_t neofs_get_connection_settings(neofs_client_t* c, neofs_connection_settings_t* out) {
  return Call([&]() -> Status {
    Require(c && out);
    const auto x = c->sdk->GetClientStats().settings.connections;
    *out = {x.peer_workers,
            x.per_peer,
            x.max_outbound,
            x.max_inbound,
            x.blob_io_threads,
            x.blob_max_inflight_rpcs,
            x.blob_connections_per_disk};
    return {};
  });
}
void neofs_client_free(neofs_client_t* value) { delete value; }
neofs_status_t neofs_get_scheme(neofs_client_t* c, char* buffer, size_t capacity, size_t* required) {
  return Call([&]() -> Status {
    Require(c);
    return Text(buffer, capacity, required, [&](auto& x) { return c->sdk->GetScheme(x); });
  });
}
neofs_status_t neofs_get_uri(neofs_client_t* c, char* buffer, size_t capacity, size_t* required) {
  return Call([&]() -> Status {
    Require(c);
    return Text(buffer, capacity, required, [&](std::string& x) { return c->sdk->GetUri(x); });
  });
}
neofs_status_t neofs_get_working_directory(neofs_client_t* c, char* buffer, size_t capacity, size_t* required) {
  return Call([&]() -> Status {
    Require(c);
    return Text(buffer, capacity, required, [&](std::string& x) { return c->sdk->GetWorkingDirectory(x); });
  });
}
neofs_status_t neofs_resolve_path(neofs_client_t* c, const char* path, char* buffer, size_t capacity,
                                  size_t* required) {
  return Call([&]() -> Status {
    Require(c && path);
    return Text(buffer, capacity, required, [&](std::string& x) { return c->sdk->ResolvePath(path, x); });
  });
}
neofs_status_t neofs_make_qualified(neofs_client_t* c, const char* path, char* buffer, size_t capacity,
                                    size_t* required) {
  return Call([&]() -> Status {
    Require(c && path);
    return Text(buffer, capacity, required, [&](std::string& x) { return c->sdk->MakeQualified(path, x); });
  });
}
neofs_status_t neofs_set_working_directory(neofs_client_t* c, const char* path) {
  return Call([&]() -> Status {
    Require(c && path);
    return c->sdk->SetWorkingDirectory(path);
  });
}
uint64_t neofs_get_default_block_size(void) { return kDefaultBlockSize; }
uint16_t neofs_get_default_replication(void) { return kDefaultReplication; }
neofs_status_t neofs_get_filesystem_info(neofs_client_t* c, neofs_filesystem_info_t* out) {
  return Call([&]() -> Status {
    Require(c && out);
    FilesystemInfo x;
    auto s = c->sdk->GetFilesystemInfo(x);
    if (s.ok()) {
      *out = {x.cluster_id,  x.filesystem_id, x.version,       x.namespace_id,
              x.shard_count, x.segments,      x.segment_bytes, x.rpc_merge_filesize_upper_limit};
    }
    return s;
  });
}
neofs_status_t neofs_get_space_usage(neofs_client_t* c, uint32_t max_age_ms, neofs_space_usage_t* out) {
  return Call([&]() -> Status {
    Require(c && out);
    SpaceUsage u;
    auto s = c->sdk->GetSpaceUsage(u, max_age_ms);
    if (s.ok())
      *out = {u.capacity_bytes,      u.user_bytes,       u.file_count,          u.directory_count,
              u.meta_bytes,          u.data_bytes,       u.meta_physical_bytes, u.data_physical_bytes,
              u.obsolete_data_bytes, u.pending_gc_bytes, u.oldest_report_ms,    u.stale_after_ms,
              u.total_shards,        u.reported_shards,  u.stale_shards};
    return s;
  });
}
neofs_status_t neofs_stat_fs(neofs_client_t* c, neofs_usage_t* out) {
  return Call([&]() -> Status {
    Require(c && out);
    FilesystemUsage x;
    auto s = c->sdk->StatFS(x);
    if (s.ok()) {
      *out = {x.logical_bytes, x.physical_bytes};
    }
    return s;
  });
}
neofs_status_t neofs_fstat_fs(neofs_client_t* c, const neofs_file_t* file, neofs_usage_t* out) {
  return Call([&]() -> Status {
    Require(c && file && out);
    FilesystemUsage x;
    auto s = c->sdk->FStatFS(file->value, x);
    if (s.ok()) {
      *out = {x.logical_bytes, x.physical_bytes};
    }
    return s;
  });
}
neofs_status_t neofs_get_status(neofs_client_t* c, neofs_filesystem_status_t* out) {
  return Call([&]() -> Status {
    Require(c && out);
    FilesystemStatus x;
    auto s = c->sdk->GetStatus(x);
    if (s.ok()) {
      *out = {{x.used.logical_bytes, x.used.physical_bytes},
              x.capacity_bytes.value_or(UINT64_MAX),
              x.remaining_bytes.value_or(UINT64_MAX)};
    }
    return s;
  });
}
uint64_t neofs_summary_replicated_bytes(neofs_content_summary_t summary) {
  return ContentSummary{summary.file_count, summary.directory_count, summary.length}.ReplicatedBytes();
}
neofs_status_t neofs_get_content_summary(neofs_client_t* c, const char* path, neofs_content_summary_t* out) {
  return Call([&]() -> Status {
    Require(c && path && out);
    ContentSummary x;
    auto s = c->sdk->GetContentSummary(path, x);
    if (s.ok()) {
      *out = {x.file_count, x.directory_count, x.length};
    }
    return s;
  });
}
neofs_status_t neofs_get_config_json(neofs_client_t* c, char* buffer, size_t capacity, size_t* required) {
  return Call([&]() -> Status {
    Require(c);
    return Text(buffer, capacity, required, [&](std::string& value) { return c->sdk->GetConfigJson(value); });
  });
}
neofs_status_t neofs_get_metrics_text(neofs_client_t* c, char* buffer, size_t capacity, size_t* required) {
  return Call([&]() -> Status {
    Require(c);
    return Text(buffer, capacity, required, [&](std::string& value) { return c->sdk->GetMetricsText(value); });
  });
}
neofs_status_t neofs_get_stats(neofs_client_t* c, uint16_t shard, neofs_stats_t* out) {
  return Call([&]() -> Status {
    Require(c && out);
    Stats x;
    auto s = c->sdk->GetStats(shard, x);
    if (s.ok()) {
      *out = {x.pages,
              x.tail_bytes,
              x.live_bytes,
              x.page_reads,
              x.read_ranges,
              x.gap_bytes,
              x.read_calls,
              x.page_hits,
              x.appends,
              x.syncs,
              x.mutations,
              x.collections,
              x.copied_bytes,
              x.replay_bytes,
              x.segments,
              x.storage_bytes,
              x.checkpoint_bytes,
              x.recovery_page_bytes,
              x.relocation_read_bytes,
              x.relocated_bytes,
              x.delta_pages,
              x.delta_records,
              x.delta_bytes,
              x.append_us,
              x.sync_us,
              x.read_us,
              x.recovery_us,
              x.cleaning_us,
              x.content_hits,
              x.content_ranges,
              x.data_segments,
              x.data_storage_bytes,
              x.data_live_bytes,
              x.data_appends,
              x.data_syncs,
              x.data_bytes,
              x.data_gc_bytes,
              x.data_gc_scanned,
              x.pending_unlinks,
              x.data_gc_read_bytes,
              x.data_gc_skipped,
              x.data_gc_pending,
              x.data_gc_catalog_scans,
              x.data_gc_retired,
              x.sparse_segments,
              x.reclaimed_bytes,
              x.meta_physical_bytes,
              x.data_physical_bytes,
              x.data_gc_pending_bytes,
              x.data_gc_retired_bytes,
              x.data_gc_steps,
              x.data_gc_errors,
              x.data_gc_us,
              x.gc_sweep_unlinks,
              x.gc_sweep_errors,
              x.appended_bytes};
    }
    return s;
  });
}
neofs_status_t neofs_get_extent_cache_stats(neofs_client_t* c, neofs_extent_cache_stats_t* out) {
  return Call([&]() -> Status {
    Require(c && out);
    auto s = c->sdk->GetClientStats();
    *out = {s.settings.extent_cache_capacity_bytes, s.extent_cache_bytes, s.extent_cache_hits, s.extent_cache_misses,
            s.extent_invalidations};
    return {};
  });
}
neofs_status_t neofs_get_client_stats(neofs_client_t* c, neofs_client_stats_t* out) {
  return Call([&]() -> Status {
    Require(c && out);
    auto client_stats = c->sdk->GetClientStats();
    neofs_client_settings_t settings;
    {
      const auto& x = client_stats.settings;
      settings = {x.resources.cpu_cores, x.resources.memory_bytes, x.max_lookups_per_rpc, x.max_reads_per_rpc,
                  x.async_read_depth,    x.async_read_workers,     x.ingest_rpc_bytes,    x.ingest_rpc_files};
    }
    const auto& x = client_stats;
    *out = {x.read_rpcs, x.duplicates,    x.rejected,    x.parallelism,    x.max_calls, x.work_bytes,     x.create_rpcs,
            x.peer_rpcs, x.grouped_reads, x.read_groups, x.queue_rejected, settings,    x.async_peer_rpcs};
    return {};
  });
}

}  // extern "C"
