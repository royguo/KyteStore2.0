#pragma once
#include "kytestore/config/peer.h"
#include "kytestore/kitecache/kitecache.h"

namespace kytestore::kitecache {
// Descriptor::Prepare owns geometry and data protection normalization. Only
// inspect the prepared copy and retain the redacted snapshot before moving IDs.
inline std::string ConfigJson(const KiteCacheOptions& input, const KiteCacheOptions& o, const ResourcePlan& plan) {
  const KiteCacheOptions defaults;
  config::Registry r;
  r.Observe("cpu-cores", input.resources.cpu_cores, defaults.resources.cpu_cores, "resources",
            "Total CPU sizing budget including the Blob SDK and compaction.")
      .Unit("cores")
      .Effective([&] { return std::to_string(plan.limits.cpu_cores); }, "CPU affinity and cgroup quota");
  r.Observe("memory-bytes", input.resources.memory_bytes, defaults.resources.memory_bytes, "resources",
            "Total managed memory including Blob, Peer work and RocksDB.")
      .Unit("bytes")
      .Effective([&] { return std::to_string(plan.limits.memory_bytes); }, "address space and cgroup limits");
  r.Observe("max-inflight-rpcs", input.resources.max_inflight_rpcs, defaults.resources.max_inflight_rpcs, "resources",
            "Maximum physical CS RPCs across local buckets.")
      .Default("auto")
      .DependsOn({"cpu-cores", "memory-bytes"})
      .Effective([&] { return std::to_string(plan.blob.max_inflight_rpcs); }, "Blob runtime plan");
  auto report = [&](std::string key, auto value, std::string description) -> config::Registry::Field& {
    return r.Observe(key, decltype(value){}, decltype(value){}, "resources", description)
        .Default("auto")
        .DependsOn({"cpu-cores", "memory-bytes", "max-inflight-rpcs"})
        .Effective([value] { return std::to_string(value); }, "KiteCache resource plan");
  };
  report("blob-io-threads", plan.blob.io_threads, "Shared Photon workers.");
  report("blob-memory-bytes", plan.blob.max_memory_bytes, "Full managed allocation of the Blob runtime.").Unit("bytes");
  report("work-bytes", plan.work_bytes, "Allowance for request and reply buffers.").Unit("bytes");
  report("max-calls", plan.max_calls, "Concurrent application calls including outbound peer requests.");
  auto shards = [](const auto& ids) {
    std::string text;
    for (auto id : ids) {
      if (!text.empty()) text += ',';
      text += std::to_string(id);
    }
    return text;
  };
  r.Observe("shard-ids", shards(input.shard_ids), std::string{}, "placement", "Preferred reader or writer shards.")
      .Required()
      .Effective([&] { return shards(o.shard_ids); }, "canonical shard order");
  r.Observe("namespace-id", input.namespace_id, defaults.namespace_id, "placement", "Cache namespace ID.")
      .Effective([&] { return std::to_string(ResolveNamespaceId(o.namespace_id)); }, "default namespace");
  r.Observe("recovery-policy",
            std::string(o.recovery_policy == RecoveryPolicy::kBestEffort ? "best-effort" : "clean-start"),
            std::string("best-effort"), "engine", "Recovery on writer startup.");
  r.Observe("compression", std::string(o.compression == Compression::kSnappy ? "snappy" : "none"),
            std::string("snappy"), "engine", "Codec for new SSTs and separated values.");
  r.Observe("replica-type",
            std::string(o.replica_type == ReplicaType::Replica ? "replica"
                        : o.replica_type == ReplicaType::EcAw  ? "ec-aw"
                                                               : "ec-uaw"),
            std::string("replica"), "data", "Protection for data files. Control records retain three copies.");
  r.Observe("capacity-bytes", input.capacity_bytes, defaults.capacity_bytes, "placement",
            "Maximum user key and value bytes.")
      .Required()
      .Unit("bytes");
  r.Observe("shard-count", input.shard_count, defaults.shard_count, "placement", "Number of shards.").Required();
  r.Observe("bucket-count", input.bucket_count, defaults.bucket_count, "placement", "Independent eviction domains.")
      .Required();
  r.Observe("wait-ms", input.wait_ms, defaults.wait_ms, "placement", "Startup wait budget.").Unit("ms");
  r.Observe("run-as-read-follower", input.run_as_read_follower, defaults.run_as_read_follower, "placement",
            "Serve read-only views.");
  r.Observe("replica-count", input.replica_count, defaults.replica_count, "data",
            "Copies of each replicated data file.")
      .Default("auto")
      .Effective([&] { return std::to_string(o.replica_count); }, "data protection policy")
      .DependsOn({"replica-type"});
  r.Observe("ec-data-units", input.ec.data_units, defaults.ec.data_units, "data", "EC data rows.")
      .Default("auto")
      .Effective([&] { return std::to_string(o.ec.data_units); }, "data protection policy")
      .DependsOn({"replica-type"});
  r.Observe("ec-parity-units", input.ec.parity_units, defaults.ec.parity_units, "data", "EC parity rows.")
      .Default("auto")
      .Effective([&] { return std::to_string(o.ec.parity_units); }, "data protection policy")
      .DependsOn({"replica-type"});
  r.Observe("ec-stripe-size-bytes", input.ec.stripe_size_bytes, defaults.ec.stripe_size_bytes, "data",
            "Logical bytes per EC stripe.")
      .Default("auto")
      .Effective([&] { return std::to_string(o.ec.stripe_size_bytes); }, "data protection policy")
      .DependsOn({"replica-type"})
      .Unit("bytes");
  r.Observe("memtable-bytes", input.memtable_bytes, defaults.memtable_bytes, "engine",
            "Target bytes per MemTable per column family.")
      .Default("auto")
      .DependsOn({"max-memory-bytes", "run-as-read-follower"})
      .Effective([&] { return std::to_string(plan.memtable_bytes); }, "writer MemTable target")
      .Unit("bytes");
  r.Observe("max-memory-bytes", input.max_memory_bytes, defaults.max_memory_bytes, "engine",
            "Optional RocksDB sublimit shared by all buckets, including MemTables.")
      .Default("auto")
      .DependsOn({"memory-bytes", "blob-memory-bytes", "work-bytes"})
      .Effective([&] { return std::to_string(plan.rocksdb_bytes); }, "available after Blob and work allowances")
      .Unit("bytes");
  r.Observe("sst-bytes", input.sst_bytes, defaults.sst_bytes, "engine", "Target SST and separated file size.")
      .Unit("bytes");
  r.Observe("num-levels", input.num_levels, defaults.num_levels, "engine", "Total levels including L0.");
  r.Observe("blob-threshold-bytes", input.blob_threshold_bytes, defaults.blob_threshold_bytes, "engine",
            "Separate values at this threshold. Zero keeps them inline.")
      .Unit("bytes");
  r.Observe("l0-file-trigger", input.l0_file_trigger, defaults.l0_file_trigger, "engine",
            "L0 files before automatic compaction.");
  r.Observe("compaction-threads", input.compaction_threads, defaults.compaction_threads, "engine",
            "Concurrent compaction jobs across buckets.")
      .Default("auto")
      .DependsOn({"cpu-cores", "run-as-read-follower"})
      .Effective([&] { return std::to_string(plan.compaction_threads); }, "writer CPU share");
  r.Observe("publish-interval-ms", input.publish_interval_ms, defaults.publish_interval_ms, "engine",
            "Publish small writes to followers. Zero disables timer.")
      .Unit("ms");
  r.Observe("eviction-interval-ms", input.eviction.interval_ms, defaults.eviction.interval_ms, "eviction",
            "Delay between eviction rounds.")
      .Unit("ms");
  r.Observe("eviction-buckets-per-round", input.eviction.buckets_per_round, defaults.eviction.buckets_per_round,
            "eviction", "Buckets visited per eviction round.");
  r.Observe("eviction-keys-per-batch", input.eviction.keys_per_batch, defaults.eviction.keys_per_batch, "eviction",
            "Key deletes per write batch.");
  r.Observe("eviction-high-watermark-percent", input.eviction.high_watermark_percent,
            defaults.eviction.high_watermark_percent, "eviction", "Begin capacity eviction at this utilization.")
      .Unit("percent");
  r.Observe("eviction-low-watermark-percent", input.eviction.low_watermark_percent,
            defaults.eviction.low_watermark_percent, "eviction", "Stop eviction at this utilization.")
      .Unit("percent");
  r.Observe("eviction-delete-flush-interval-ms", input.eviction.delete_flush_interval_ms,
            defaults.eviction.delete_flush_interval_ms, "eviction", "Minimum delay between delete flushes.")
      .Unit("ms");
  r.Observe("house-cleaner-interval-ms", input.house_cleaner.interval_ms, defaults.house_cleaner.interval_ms,
            "house-cleaner", "Delay between garbage scans.")
      .Unit("ms");
  r.Observe("house-cleaner-startup-delay-ms", input.house_cleaner.startup_delay_ms,
            defaults.house_cleaner.startup_delay_ms, "house-cleaner", "Delay before first garbage scan.")
      .Unit("ms");
  r.Observe("house-cleaner-buckets-per-round", input.house_cleaner.buckets_per_round,
            defaults.house_cleaner.buckets_per_round, "house-cleaner", "Buckets scanned per round.");
  r.Observe("house-cleaner-page-size", input.house_cleaner.page_size, defaults.house_cleaner.page_size, "house-cleaner",
            "Names per Blob listing page.");
  r.Observe("house-cleaner-unlink-concurrency", input.house_cleaner.unlink_concurrency,
            defaults.house_cleaner.unlink_concurrency, "house-cleaner", "Parallel unlink requests.");
  r.Observe("follower-refresh-interval-ms", input.follower.refresh_interval_ms, defaults.follower.refresh_interval_ms,
            "follower", "Interval between background catch-ups.")
      .Unit("ms");
  r.Observe("follower-max-staleness-ms", input.follower.max_staleness_ms, defaults.follower.max_staleness_ms,
            "follower", "Maximum accepted view age.")
      .Unit("ms");
  r.Observe("follower-max-open-buckets", input.follower.max_open_buckets, defaults.follower.max_open_buckets,
            "follower", "Open bucket limit per reader.");
  r.Observe("follower-fallback-to-writer", input.follower.fallback_to_writer, defaults.follower.fallback_to_writer,
            "follower", "Forward unavailable reads to the writer.");
  config::RegisterPeer(r, input.peer, true);
  r.At("peer-read-only")
      .Effective([&] { return o.peer.read_only ? "true" : "false"; }, "KiteCache role")
      .DependsOn({"run-as-read-follower"});
  r.At("peer-workers")
      .Effective([&] { return std::to_string(o.peer.workers); }, "inbound CPU and frame allowance")
      .DependsOn({"cpu-cores", "peer-max-inbound", "work-bytes", "peer-max-message-bytes"});
  r.At("peer-max-outbound")
      .Effective([&] { return std::to_string(o.peer.max_outbound); }, "outbound call window")
      .DependsOn({"max-calls"});
  r.At("peer-max-per-peer")
      .Effective([&] { return std::to_string(o.peer.max_per_peer); }, "per-owner concurrency")
      .DependsOn({"peer-max-outbound", "peer-workers"});
  return config::Json(r.Rows());
}
}  // namespace kytestore::kitecache
