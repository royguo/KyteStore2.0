#pragma once
#include "kytestore/config/peer.h"
#include "kytestore/kitecache/kitecache.h"

namespace kytestore::kitecache {
// Descriptor::Prepare owns geometry and data protection normalization. Only
// inspect the prepared copy and retain the redacted snapshot before moving IDs.
inline std::string ConfigJson(const KiteCacheOptions& input, const KiteCacheOptions& o) {
  const KiteCacheOptions defaults;
  config::Registry r;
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
      .Unit("bytes");
  r.Observe("max-memory-bytes", input.max_memory_bytes, defaults.max_memory_bytes, "engine",
            "Soft shared RocksDB memory budget.")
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
            "Concurrent compaction jobs across buckets.");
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
  config::RegisterPeer(r, o.peer, true);
  return config::Json(r.Rows());
}
}  // namespace kytestore::kitecache
