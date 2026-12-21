#include <new>

#include "common/settings.h"
#include "common/system_util.h"
#include "kytestore/config/registry.h"
#include "sdk/c_api/client_handle.h"
#include "sdk/runtime/blob_io_plan.h"

namespace kytestore::blob {
static constexpr kytestore_blob_status_t invalid{KYTESTORE_INVALID_ARGUMENT, KYTESTORE_OK};

// A file and the typed ABI share a candidate. Borrowed strings live until StartClient
// has parsed the endpoints and taken its immutable diagnostic snapshot.
static kytestore_blob_status_t Configure(kytestore_blob_sdk_options_t options, kytestore_blob_io_options_t io,
                                         kytestore_blob_cache_options_t cache, kytestore_transport_protocol_t transport,
                                         kytestore_rdma_params_t rdma, kytestore_blob_client_t** client,
                                         uint32_t cpu_budget = 0, uint32_t idle_ms = 0,
                                         const config::Values* file = nullptr) try {
  if (!client || *client || (transport != KYTESTORE_TRANSPORT_TCP && transport != KYTESTORE_TRANSPORT_RDMA) ||
      cache.policy != KYTESTORE_BLOB_CACHE_LRU ||
      (options.coordinator_endpoints.size && !options.coordinator_endpoints.data) ||
      (cache.directory.size && !cache.directory.data))
    return invalid;
  config::Registry r;
  auto copy = [](kytestore_blob_string_view_t view) {
    return view.size ? std::string(view.data, view.size) : std::string{};
  };
  auto seeds = copy(options.coordinator_endpoints);
  auto directory = copy(cache.directory);
  std::string protocol = transport == KYTESTORE_TRANSPORT_RDMA ? "RDMA" : "TCP";
  std::string policy = "lru";
  auto bind = [&](const char* name, auto& value, auto fallback, const char* group, const char* help,
                  const char* unit = "") -> config::Registry::Field& {
    auto& f = r.Bind(name, value, group, help).Default(config::Format(fallback)).Unit(unit);
    if (!file && value != std::decay_t<decltype(value)>{} && config::Format(value) != config::Format(fallback))
      f.Source("api", config::Format(value));
    return f;
  };
  bind("coordinator-endpoints", seeds, "", "discovery", "Comma-separated Coordinator seeds.").Required();
  bind("transport-protocol", protocol, "TCP", "network", "First transport attempted for data streams.")
      .Validate("TCP or RDMA", [](auto v) { return v == "TCP" || v == "RDMA"; });
  for (auto [key, value] : {std::pair{"rdma-max-sge", &rdma.max_sge}, {"rdma-direct-depth", &rdma.direct_depth}}) {
    auto& f =
        r.Custom(
             key, "network",
             value == &rdma.max_sge ? "Scatter/gather entries per work request."
                                    : "Outstanding direct operations per connection.",
             [value] { return *value ? std::to_string(*value) : "auto"; },
             [value](std::string_view s) -> std::string {
               return s == "auto" || (config::Parse(s, *value) && *value) ? "" : "expected auto or positive count";
             })
            .Type("auto or integer")
            .Default("auto");
    if (*value) f.Source("api", std::to_string(*value));
  }
  auto number = [&](const char* name, auto& value, uint64_t fallback, const char* group, const char* help,
                    const char* unit = "") -> config::Registry::Field& {
    auto& f = bind(name, value, fallback, group, help, unit);
    return f.Effective([&value, fallback] { return std::to_string(value ? value : fallback); }, "zero selects default");
  };
  number("request-timeout-ms", options.request_timeout_ms, KYTESTORE_BLOB_DEFAULT_TIMEOUT_MS, "network",
         "Control plane request deadline.", "ms");
  number("read-source-timeout-ms", options.read_source_timeout_ms, KYTESTORE_BLOB_DEFAULT_READ_SOURCE_TIMEOUT_MS,
         "network", "Budget for one physical read attempt.", "ms");
  number("read-source-cooldown-ms", options.read_source_cooldown_ms, KYTESTORE_BLOB_DEFAULT_READ_SOURCE_COOLDOWN_MS,
         "network", "Delay before retrying an unhealthy source.", "ms");
  number("max-memory-bytes", options.max_memory_bytes, KYTESTORE_BLOB_DEFAULT_MEMORY_BYTES, "resources",
         "Managed memory including SDK worker and active job stacks. Lane stacks and sockets are separate.", "bytes");
  bind("cpu-budget", cpu_budget, 0, "resources", "Shared Blob IO CPU budget. Zero selects defaults.", "cores");
  bind("io-threads", options.io_threads, 0, "resources", "Photon workers within the remaining CPU and memory budget.")
      .Range(0, KYTESTORE_BLOB_MAX_IO_THREADS)
      .DependsOn({"cpu-budget", "max-memory-bytes", "max-inflight-rpcs"});
  bind("max-inflight-rpcs", options.max_inflight_rpcs, 0, "resources",
       "Physical CS RPC budget across all disks. Zero sizes from CPU and memory, or 128 without a CPU budget.")
      .Range(0, KYTESTORE_BLOB_MAX_INFLIGHT_RPCS)
      .DependsOn({"cpu-budget", "max-memory-bytes"});
  number("read-timeout-ms", io.read_timeout_ms, KYTESTORE_BLOB_DEFAULT_IO_TIMEOUT_MS, "network",
         "End-to-end PRead and MultiPRead deadline.", "ms");
  number("write-timeout-ms", io.write_timeout_ms, KYTESTORE_BLOB_DEFAULT_IO_TIMEOUT_MS, "network",
         "Append admission and transmission budget.", "ms");
  bind("connections-per-disk", io.connections_per_disk, 0, "network",
       "Maximum concurrent lanes per disk. Zero selects six per worker up to 24, or eight without a CPU budget.")
      .DependsOn({"cpu-budget", "io-threads", "max-inflight-rpcs"});
  number("connection-idle-timeout-ms", idle_ms, KYTESTORE_BLOB_DEFAULT_CONNECTION_IDLE_TIMEOUT_MS, "network",
         "Reclaim unused data lanes and additional RTC sockets after this idle interval. Zero selects the default.",
         "ms");
  number("max-ec-append-batch-bytes", io.max_ec_append_batch_bytes, KYTESTORE_BLOB_DEFAULT_EC_APPEND_BATCH_BYTES,
         "writes", "Logical byte budget for grouping complete EC stripes.", "bytes");
  bind("chunk-cache-dir", directory, "", "cache", "Directory for this client's ephemeral SSD cache.");
  number("chunk-cache-capacity-bytes", cache.capacity_bytes, 0, "cache", "Local cache limit. Zero disables caching.",
         "bytes");
  number("chunk-cache-block-bytes", cache.block_bytes, KYTESTORE_BLOB_DEFAULT_CACHE_BLOCK_BYTES, "cache",
         "Logical chunk bytes per eviction file, a multiple of 4096.", "bytes");
  bind("chunk-cache-policy", policy, "lru", "cache", "Order of local cache eviction.").Validate("lru", [](auto v) {
    return v == "lru";
  });
  if (file && !r.Resolve(*file).empty()) return invalid;
  const auto plan = BlobIoPlan::Resolve(cpu_budget, options.max_memory_bytes, SystemUtil::NativeThreadStackBytes(),
                                        options.max_inflight_rpcs, options.io_threads);
  if (!plan.threads) return invalid;
  r.At("io-threads").Effective([&] { return std::to_string(plan.threads); }, plan.reason);
  const auto depth = plan.Inflight(options.max_inflight_rpcs, cpu_budget != 0, options.max_memory_bytes);
  r.At("max-inflight-rpcs")
      .Effective([depth] { return std::to_string(depth); }, options.max_inflight_rpcs ? "explicit"
                                                            : cpu_budget              ? "workers and memory"
                                                                                      : "default");
  const auto disk = plan.PerDisk(cpu_budget != 0, depth, io.connections_per_disk, idle_ms);
  r.At("connections-per-disk").Effective([&] { return std::to_string(disk.lanes); }, disk.reason);
  r.Observe("control-threads", 0u, 0u, "runtime", "Dedicated blocking control workers. MS and CO share the IO runtime.")
      .Source("derived")
      .Default("auto")
      .DependsOn({"cpu-budget"});
  r.Observe("worker-limit", plan.threads, plan.threads, "runtime", "Upper bound on SDK-owned worker threads.")
      .Source("derived")
      .Default("auto")
      .DependsOn({"io-threads", "control-threads"});
  // Preserve the original typed input for the registry's requested value.
  auto effective = options;
  effective.io_threads = plan.threads;
  effective.max_inflight_rpcs = depth;
  effective.coordinator_endpoints = {seeds.data(), seeds.size()};
  cache.directory = {directory.data(), directory.size()};
  transport = protocol == "RDMA" ? KYTESTORE_TRANSPORT_RDMA : KYTESTORE_TRANSPORT_TCP;
  return StartClient(effective, io, cache, transport, rdma, client, r, disk);
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK};
} catch (...) {
  return {KYTESTORE_INTERNAL, KYTESTORE_OK};
}
}  // namespace kytestore::blob

kytestore_blob_status_t kytestore_blob_client_init_with_rdma_params(
    kytestore_blob_sdk_options_t options, kytestore_blob_io_options_t io, kytestore_blob_cache_options_t cache,
    kytestore_transport_protocol_t transport, kytestore_rdma_params_t rdma, kytestore_blob_client_t** client) {
  return kytestore::blob::Configure(options, io, cache, transport, rdma, client);
}

kytestore_blob_status_t kytestore_blob_client_init_with_resources(kytestore_blob_sdk_options_t options,
                                                                  kytestore_blob_io_options_t io,
                                                                  kytestore_blob_cache_options_t cache,
                                                                  kytestore_transport_protocol_t transport,
                                                                  kytestore_rdma_params_t rdma, uint32_t cpu_budget,
                                                                  kytestore_blob_client_t** client) {
  return kytestore::blob::Configure(options, io, cache, transport, rdma, client, cpu_budget);
}

kytestore_blob_status_t kytestore_blob_client_init_with_connection_pool(
    kytestore_blob_sdk_options_t options, kytestore_blob_io_options_t io, kytestore_blob_cache_options_t cache,
    kytestore_transport_protocol_t transport, kytestore_rdma_params_t rdma, uint32_t cpu_budget,
    uint32_t connection_idle_timeout_ms, kytestore_blob_client_t** client) {
  return kytestore::blob::Configure(options, io, cache, transport, rdma, client, cpu_budget,
                                    connection_idle_timeout_ms);
}

kytestore_blob_status_t kytestore_blob_client_init_from_file(kytestore_blob_string_view_t path,
                                                             kytestore_blob_client_t** client) try {
  if (!client || *client || !path.data || !path.size) return kytestore::blob::invalid;
  kyte::config::Settings::Values file;
  auto status = kyte::config::Settings::ReadYaml({path.data, path.size}, file);
  if (!status.ok()) return {static_cast<kytestore_status_t>(status.code), KYTESTORE_OK};
  return kytestore::blob::Configure({}, {}, {}, KYTESTORE_TRANSPORT_TCP, {}, client, 0, 0, &file);
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK};
} catch (...) {
  return {KYTESTORE_INTERNAL, KYTESTORE_OK};
}
