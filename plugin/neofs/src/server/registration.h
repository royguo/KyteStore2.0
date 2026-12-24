#pragma once
#include "../registration.h"
#include "format/bootstrap.h"
#include "server/node_options.h"
#include "server/sizing.h"
#include "server/wal_budget.h"

namespace neofs::registration {
inline void Switch(Registry& r, const char* key, bool& enabled, const char* help) {
  r.Custom(
       key, "server", help, [&enabled] { return enabled ? "on" : "off"; },
       [&enabled](std::string_view v) -> std::string {
         if (v != "on" && v != "off") return "expected on or off";
         enabled = v == "on";
         return {};
       })
      .Type("on/off");
}
template <class T>
inline Registry::Field& Optional(Registry& r, const char* key, std::optional<T>& field, const char* help) {
  return r
      .Custom(
          key, "server", help, [&field] { return field ? std::to_string(*field) : "auto"; },
          [&field](std::string_view v) { return kytestore::config::Parse(v, field.emplace()) ? "" : "invalid count"; })
      .Type("integer");
}
inline void RegisterNode(Registry& r, NodeOptions& node) {
  r.Custom(
       "shard", "placement", "Preferred shard IDs in ascending order.",
       [&node] {
         std::string value;
         for (uint16_t id : node.preferred) {
           if (!value.empty()) value += ',';
           value += std::to_string(id);
         }
         return value.empty() ? std::string("auto") : value;
       },
       [&node](std::string_view v) -> std::string {
         auto& ids = node.preferred;
         for (;;) {
           auto comma = v.find(',');
           if (!kytestore::config::Parse(v.substr(0, comma), ids.emplace_back())) return "invalid shard ID";
           if (comma == v.npos) break;
           v.remove_prefix(comma + 1);
         }
         std::sort(ids.begin(), ids.end());
         return std::adjacent_find(ids.begin(), ids.end()) == ids.end() ? "" : "duplicate shard";
       })
      .Type("list")
      .DependsOn({"nm-id", "nm-count", "shards"});
  Optional(r, "nm-id", node.index, "Zero-based NM index for interleaved placement.");
  Optional(r, "nm-count", node.nodes, "Number of NMs for preferred shard assignment.").Range(1, UINT16_MAX);
  r.Bind("space-report-ms", node.space_report_ms, "monitoring", "Shard space reporting interval.")
      .Unit("ms")
      .Range(1000, 600000);
  Address(r, "metrics-ip", node.metrics_ip, "Metrics listener on the management network.");
  r.Bind("metrics-port", node.metrics_port, "monitoring", "Metrics HTTP port. Zero disables the listener.");
  r.Bind("trace-every", node.trace_every, "monitoring", "Trace every N metadata RPCs. Zero disables tracing.");
  Switch(r, "inspect", node.inspection, "Allow read-only filesystem metadata inspection on the metrics port.");
  Switch(r, "takeover", node.takeover, "Serve vacant shard slots temporarily.");
}
inline void Server(Registry& r, Config& c, ServerTuning& tuning, NodeOptions& node, bool mkfs, const Resources& plan) {
  Common(r, c.options, plan, true);
  if (!mkfs)
    RegisterNode(r, node);
  else
    r.Bind("capacity-bytes", c.capacity_bytes, "filesystem", "Advisory filesystem capacity. Zero sets no limit.")
        .Unit("bytes");
  r.Bind("shards", c.options.shard_count, "filesystem", "Logical shard count. Use the superblock on mount.")
      .Range(1, UINT16_MAX);
  r.Bind("segments", c.segments, "filesystem",
         "Repack threshold in checkpoint generations (minimum effective 2) and idle Data Blob reader limit.")
      .Range(1, kMaxSegments);
  r.Bind("segment-bytes", c.capacity, "filesystem", "Maximum bytes per segment including framing.")
      .Unit("bytes")
      .Range(32768, kytestore::BlobCreateOptions::kMaxCapacityBytes);
  r.Bind("lease-ms", c.lease_ms, "placement", "Shard ownership lease TTL.")
      .Unit("ms")
      .Range(3000, KYTESTORE_LEASE_MAX_TTL_MS);
  r.Bind("rpc-merge-filesize-upper-limit", c.rpc_merge_filesize_upper_limit, "filesystem",
         "Largest file merged in an ingest RPC.")
      .Unit("bytes")
      .Alias("rpc_merge_filesize_upper_limit")
      .Validate("a valid RPC file size", [](std::string_view s) {
        uint32_t n;
        return kytestore::config::Parse(s, n) && format::ValidRpcMergeFileSizeUpperLimit(n);
      });
  r.Bind("inlined-filesize-upper-limit", c.inlined_filesize_upper_limit, "writes",
         "Largest file inlined in the metadata index.")
      .Unit("bytes")
      .Range(0, kMaxInlinedFileSize)
      .Alias("inlined_filesize_upper_limit");
  r.Bind("gc-ms", c.gc_ms, "server", "Maintenance interval. Zero disables periodic cleaning.")
      .Unit("ms")
      .Range(0, 600000);
  Switch(r, "deltas", c.deltas, "Persist KyteTree delta pages between consolidations.");
  Switch(r, "verify-on-open", c.verify_on_open, "Check forward data references on mount.");
  Switch(r, "pack-on-open", c.pack_on_open, "Create a packed checkpoint on mount.");
  Optional(r, "cache-pages", tuning.cache_pages,
           "Page budget in 8 KiB units. Zero disables clean caching. WAL edits use at least 64 KiB of working space.")
      .Unit("pages")
      .DependsOn({"cpus", "memory-mib"})
      .Effective([&c] { return std::to_string(c.cache_pages); }, "resource budget");
}

// Keep the resolved plan visible to operators without reintroducing CLI
// overrides for the internal queues. Observe snapshots after SizeServer.
inline void ObserveServer(Registry& r, const Config& c, const Resources& plan) {
  auto derived = [&](const char* name, uint32_t value, const char* description) -> Registry::Field& {
    return r.Observe(name, value, value, "runtime", description)
        .Default("auto")
        .Source("derived")
        .DependsOn({"cpus", "memory-mib", "max-inflight-rpcs"});
  };
  derived("blob-io-threads", plan.connections.blob_io_threads, "Shared Blob IO workers.");
  derived("blob-connections-per-disk", plan.connections.blob_connections_per_disk, "Lazy connections per disk.");
  derived("peer-workers", plan.connections.peer_workers, "Inbound Peer concurrency limit.");
  derived("read-parallelism", c.read_parallelism, "Shared read lanes, including the caller.");
  derived("read-window", c.read_window, "Physical ranges per gather.");
  derived("read-group-items", c.read_group_items, "Files per queued owner read group.");
  derived("commit-bytes", c.commit_bytes, "Combined queued bytes.").Unit("bytes");
  derived("commit-items", c.commit_items, "Creates or ranges per publication.").DependsOn({"commit-bytes"});
  auto bytes = WalBudget::Limit(plan.bytes);
  r.Observe("wal-queue-bytes", bytes, uint64_t{0}, "runtime", "Shared estimated descriptor and WAL working space.")
      .Unit("bytes")
      .Default("auto")
      .DependsOn({"memory-mib"})
      .Source("derived");
  derived("wal-group-blocks", c.capacity < 2 * kSegmentIoBytes ? kMaxBatch : WalBudget::GroupItems(bytes),
          "Target descriptors per deferred group. The first RPC is indivisible.")
      .DependsOn({"wal-queue-bytes"});
}
}  // namespace neofs::registration
