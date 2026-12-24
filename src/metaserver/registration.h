#pragma once
#include "kytestore/config/registry.h"
#include "metaserver/metaserver.h"

namespace kyte::meta {
inline void RegisterOptions(kytestore::config::Registry& r, v2::MetaServerNetworkOptions& n, ServiceOptions& s,
                            std::string& seeds) {
  using Network = v2::MetaServerNetworkOptions;
  r.Bind("coordinator-endpoints", seeds, "discovery", "Coordinator seeds as host:port pairs")
      .Required()
      .Env("KYTE_COORDINATOR_ENDPOINTS");
  r.Bind("listen", n.address, "network", "RPC listener IPv4 address");
  r.Bind("advertise-address", n.advertise_address, "network", "Address registered with Coordinator")
      .DependsOn({"listen"})
      .Effective([&n] { return n.advertise_address.empty() ? n.address : n.advertise_address; }, "listen");
  r.Bind("port", n.port, "network", "RPC port, zero binds an available port").Range(0, UINT16_MAX);
  r.Bind("heartbeat-interval-seconds", n.heartbeat_interval_seconds, "discovery", "Coordinator heartbeat period")
      .Unit("s")
      .Range(1, coordinator::LeasePolicy::kMaxIntervalSeconds);
  r.Bind("rpc-workers", n.workers, "network", "Foreground RPC handler threads").Range(1, Network::kMaxRpcWorkers);
  r.Bind("metrics-log-interval-seconds", n.metrics_log_interval_seconds, "metrics",
         "Performance summary period, zero disables logging")
      .Unit("s")
      .Range(0, Network::kMaxMetricsLogIntervalSeconds);
  r.Bind("metadata-gc-interval-seconds", n.metadata_gc_interval_seconds, "metadata",
         "Idle MS reclaim and metadata GC period. Disk pressure reduces this to 1s")
      .Unit("s")
      .Range(1, MetadataGc::kMaxIntervalSeconds);
  auto millis = [&](const char* name, uint64_t& us, const char* help, uint64_t low, uint64_t high) {
    r.Custom(
         name, "metadata", help, [&us] { return std::to_string(us / 1000); },
         [&us](std::string_view text) {
           uint64_t v;
           if (!kytestore::config::Parse(text, v) || v > UINT64_MAX / 1000) return "invalid duration";
           us = v * 1000;
           return "";
         })
        .Type("integer")
        .Unit("ms")
        .Range(low, high);
  };
  millis("session-lease-ms", s.session_lease_us, "Writer session lifetime", 3000, 86400000);
  millis("physical-claim-lease-ms", s.claim_lease_us, "Base lease for a physical work claim", 1, 86400000);
  millis("placement-refresh-ms", s.placement_refresh_us, "Placement directory refresh period", 1,
         ServiceOptions::kMaxPlacementRefreshUs / 1000);
  millis("missing-chunk-grace-ms", s.missing_chunk_grace_us, "Wait before replacing a missing chunk", 1,
         UINT64_MAX / 1000);
  r.Bind("inventory-interval-seconds", s.inventory_interval_seconds, "metadata",
         "Disk inventory interval, zero pauses automatic scans")
      .Unit("s");
  r.Bind("creation-probe-max-attempts", s.creation_probe_max_attempts, "metadata",
         "Retry limit before deferring creation probes")
      .Range(1, UINT32_MAX);
  r.Bind("read-map-cache-bytes", s.read_map_cache_bytes, "metadata", "Sealed map cache size, zero disables caching")
      .Unit("bytes");
  r.Bind("writer-group-window", s.writer_group_window, "placement",
         "Maximum adaptive grant window, zero publishes every group")
      .Range(0, GroupGrant::kMaxWindow);
  r.Bind("writer-group-disk-reuse", s.grant_placement.reuse_disks, "placement",
         "Reuse eligible disks for subsequent grants");
  r.Bind("placement-preferred-percent", s.grant_placement.preferred_percent, "placement",
         "Share of preferred placement candidates")
      .Unit("%")
      .Range(1, 75);
  r.Bind("placement-candidates-per-slot", s.grant_placement.candidates_per_slot, "placement",
         "Candidate disks per replica slot")
      .Range(2, 16);
  r.Bind("physical-max-inflight", s.physical_max_inflight, "physical-io", "Concurrent background RPC packets")
      .Alias("physical-workers")
      .Range(1, ServiceOptions::kMaxPhysicalInflight)
      .Effective([&s] { return std::to_string(s.PhysicalDepth()); }, "executor capacity");
  r.Bind("physical-claim-workers", s.physical_claim_workers, "physical-io", "Concurrent storage claim workers")
      .Range(1, GroupClaimPolicy::kBuckets)
      .DependsOn({"physical-max-inflight"})
      .Effective([&s] { return std::to_string(s.ClaimWorkers()); }, "physical-max-inflight");
  r.Bind("id-batch-size", s.id_batch_size, "allocator", "Blob IDs per background refill").Range(1, UINT64_MAX);
  r.Bind("id-low-watermark", s.id_low_watermark, "allocator",
         "Remaining IDs that trigger refill, zero waits for exhaustion");
  r.Bind("unit-capacity-bytes", s.unit_capacity, "storage", "Usable bytes per physical chunk").Unit("bytes");
  r.Bind("redo-capacity-bytes", s.redo_capacity, "storage", "Maximum bytes per redo chunk").Unit("bytes");
}
}  // namespace kyte::meta
