#include <pthread.h>

#include <atomic>
#include <csignal>
#include <cstdio>

#include "../../../common/metrics_listener.h"
#include "components/runtime_call.h"
#include "format/bootstrap.h"
#include "resources.h"
#include "server/inspect.h"
#include "server/registration.h"
#include "server/shard_manager.h"

namespace neofs {
static_assert(std::atomic<bool>::is_always_lock_free);
static std::atomic<bool> stopped{false};
static void Stop(int) { stopped.store(true, std::memory_order_relaxed); }
namespace cfg = kytestore::config;
// The offline planner must not contact the cluster. Only a successful mount
// can turn inherited geometry into actual values and select preferred shards.
static cfg::Snapshot Settings(const cfg::Registry& r, bool mkfs, bool mounted) {
  auto rows = r.Rows();
  for (auto& row : rows) {
    if (!mkfs && !row.requested &&
        (row.name == "shards" || row.name == "segment-bytes" || row.name == "segments" ||
         row.name == "rpc-merge-filesize-upper-limit")) {
      row.source = "superblock";
      if (!mounted) row.value = "at mount";
    }
    if (row.name == "shard" && !row.requested) row.source = "derived";
  }
  return rows;
}
// The SDK process may also contain application threads with unknown stack needs.
// Only the dedicated server can tune the default before starting its own workers.
static Status SizeWorkerStacks() {
#if defined(__GLIBC__)
  pthread_attr_t attr;
  if (pthread_getattr_default_np(&attr)) return Error(KYTESTORE_INTERNAL);
  size_t stack = 0;
  int code = pthread_attr_getstacksize(&attr, &stack);
  if (!code && stack > 2 * kMiB) {
    code = pthread_attr_setstacksize(&attr, 2 * kMiB);
    if (!code) code = pthread_setattr_default_np(&attr);
  }
  pthread_attr_destroy(&attr);
  if (code) return {KYTESTORE_INTERNAL, "cannot provision server worker stacks"};
#endif
  return {};
}

static Status Serve(Config& c, bool mkfs, const format::Overrides& requested, const ServerTuning& tuning,
                    NodeOptions& node, Resources& r, cfg::Registry& registry, cfg::Action mode) {
  if (auto plan = SizeServer(c, tuning, AvailableResources(), r); !plan.ok()) return plan;
  if (!mkfs) {
    // A normal mount materializes the preferred set exactly once after loading the superblock.
    auto placement = mode != cfg::Action::Run && requested.shards
                         ? node.Resolve(c.options.shard_count)
                         : node.Validate(requested.shards ? c.options.shard_count : UINT16_MAX);
    if (!placement.ok()) return placement;
  }
  std::unique_ptr<kytestore::Sdk> client;
  kytestore::SdkOptions options;
  options.coordinator_endpoints = c.options.coordinator_endpoints;
  r.ConfigureBlob(options);
  // A durable group may span several physical writes. Keep these bounded inside the peer timeout,
  // leaving time to fail closed on an ambiguous append rather than resubmitting it.
  options.write_timeout_ms = 3000;
  registration::ObserveServer(registry, c, r);
  registry.Observe("blob-memory-bytes", options.max_memory_bytes, uint64_t{0}, "runtime", "Managed Blob SDK budget.")
      .Unit("bytes")
      .Default("auto")
      .DependsOn({"memory-mib"})
      .Source("derived");
  if (mode != cfg::Action::Run) {
    std::fputs(cfg::Report(mode, Settings(registry, mkfs, false)).c_str(), stdout);
    return {};
  }
  if (auto applied = SetProcessLimits({r.cores, r.bytes}); !applied.ok()) return applied;
  if (auto stacks = SizeWorkerStacks(); !stacks.ok()) return stacks;
  FilesystemInfo fs_info;
  auto s = format::Connect(options, c.options.namespace_id, client, mkfs ? nullptr : &fs_info);
  if (!s.ok()) return s;
  auto& sdk = *client;
  kytestore::BlobSdkRuntime runtime;
  if (auto status = sdk.GetRuntime(runtime); !status.ok()) return status;
  if (mkfs) s = components::RuntimeCall(runtime, [&] { return format::Initialize(sdk, c, fs_info); });
  if (!s.ok()) return s;
  s = format::Resolve(c, requested, fs_info);
  if (!s.ok()) return s;
  std::printf(
      "NeoFS superblock id=%lu/%lu version=%u namespace=%u shards=%u segments=%u segment_bytes=%lu "
      "rpc_merge_filesize_upper_limit=%u capacity_bytes=%lu\n",
      fs_info.cluster_id, fs_info.filesystem_id, fs_info.version, fs_info.namespace_id, fs_info.shard_count,
      fs_info.segments, fs_info.segment_bytes, fs_info.rpc_merge_filesize_upper_limit, fs_info.capacity_bytes);
  if (!mkfs) {
    if (auto status = node.Resolve(c.options.shard_count); !status.ok()) return status;
    registry.Observe("capacity-bytes", c.capacity_bytes, uint64_t{0}, "runtime", "Advisory filesystem capacity.")
        .Source("superblock")
        .Unit("bytes");
  }
  std::fputs(cfg::Text(Settings(registry, mkfs, true)).c_str(), stderr);
  if (mkfs) return {};
  c.shard = node.preferred.front();
  ShardManager manager(sdk, c, node, r.bytes);
  s = components::RuntimeCall(runtime, [&] { return manager.Open(r.MakePeerOptions(c.options)); });
  inspection::Endpoint inspection(runtime, manager, fs_info);
  kytestore::plugin::MetricsListener listener;
  if (s.ok() && node.metrics_port) {
    s = listener.Start([&](std::string& text) { return manager.Metrics(fs_info, text); }, node.metrics_ip,
                       node.metrics_port, inspection.Handler(node.inspection));
    std::fprintf(stderr, "NeoFS metrics namespace=%u port=%u report_ms=%u status=%d\n", c.options.namespace_id,
                 node.metrics_port, node.space_report_ms, s.code);
  }
  if (!s.ok()) return s;
  // Keep the ownership loop on one coroutine. The native process boundary
  // only joins it and drains Peer, metrics and the shard leases on shutdown.
  return components::RuntimeCall(runtime, [&]() -> Status {
    kytestore::BlobSdkEvent timer;
    while (!stopped.load(std::memory_order_relaxed)) {
      std::chrono::milliseconds delay{};
      if (auto status = manager.Tick(delay); !status.ok()) return status;
      auto wait = timer.WaitFor(delay);
      if (wait.code != KYTESTORE_DEADLINE_EXCEEDED) return wait;
    }
    return {};
  });
}
}  // namespace neofs

int main(int argc, char** argv) {
  neofs::Config config;
  const bool mkfs = argc >= 2 && std::string_view(argv[1]) == "mkfs";
  neofs::format::Overrides requested;
  neofs::ServerTuning tuning;
  neofs::NodeOptions node;
  namespace cfg = kytestore::config;
  cfg::Registry registry;
  neofs::Resources plan{};
  neofs::registration::Server(registry, config, tuning, node, mkfs, plan);
  std::vector<std::string_view> args;
  for (int i = mkfs ? 2 : 1; i < argc; ++i) args.emplace_back(argv[i]);
  auto mode = cfg::Action::Run;
  if (!cfg::Actions(args, mode)) return 2;
  if (mode == cfg::Action::Help || mode == cfg::Action::Generate) {
    if (mode == cfg::Action::Help) std::fputs("Usage: neofs_metaserver [mkfs] [--name=value ...]\n", stdout);
    std::fputs(cfg::Report(mode, registry.Rows()).c_str(), stdout);
    return 0;
  }
  cfg::Values flags;
  for (auto arg : args) {
    auto eq = arg.find('=');
    if (!arg.starts_with("--") || eq == arg.npos || eq + 1 == arg.size() ||
        !flags.emplace(arg.substr(2, eq - 2), arg.substr(eq + 1)).second) {
      std::fputs("expected unique --name=value options, see --help\n", stderr);
      return 2;
    }
  }
  requested.shards = flags.contains("shards");
  requested.segments = flags.contains("segments");
  requested.capacity = flags.contains("segment-bytes");
  requested.rpc_merge_filesize_upper_limit =
      flags.contains("rpc-merge-filesize-upper-limit") || flags.contains("rpc_merge_filesize_upper_limit");
  // SizeResources owns the established diagnostic and exit status for partial budgets.
  if (!flags.contains("cpus") || !flags.contains("memory-mib")) {
    registry.At("cpus").Required(false);
    registry.At("memory-mib").Required(false);
  }
  auto error = registry.Resolve({}, std::move(flags));
  if (!error.empty() || !config.options.ipv4 || !kytestore::plugin::ManagementAddress(node.metrics_ip)) {
    std::fprintf(stderr, "NeoFS configuration error: %s\n", error.empty() ? "invalid network address" : error.c_str());
    return 2;
  }
  std::signal(SIGINT, neofs::Stop);
  std::signal(SIGTERM, neofs::Stop);
  auto s = neofs::Serve(config, mkfs, requested, tuning, node, plan, registry, mode);
  if (!s.ok())
    std::fprintf(stderr, "NeoFS stopped shard=%u status=%d cause=%d %s\n", config.shard, s.code, s.cause_code,
                 s.message.c_str());
  return s.ok() ? 0 : 1;
}
