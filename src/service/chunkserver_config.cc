#include "service/chunkserver_config.h"

#include <arpa/inet.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <sstream>

#include "chunkserver/chunk_types.h"
#include "common/settings.h"
#include "common/system_util.h"
#include "kytestore/config/registry.h"
#include "protocol/metadata_encoding.h"
#include "protocol/rtc_route.h"
#include "service/partition/resources.h"

namespace kyte::v2::local {
enum class ChunkServerConfigLoader::Key {
  NodeConfigDir,
  AdvertiseAddress,
  CoordinatorEndpoints,
  Heartbeat,
  RepairWindow,
  RepairRate,
  ScrubInterval,
  ScrubPages,
  RepairRetry,
  RepairSourceAttempts,
  RepairTopology,
  ListenAddress,
  ListenTransports,
  RdmaPort,
  RdmaBufferBudget,
  RdmaMaxSge,
  RdmaDirectDepth,
  AdminPort,
  DashboardAddress,
  DashboardPort,
  DashboardLog,
  ChunkMetaCheckpointInterval,
  ChunkMetaCheckpointBatch,
  JournalRecords,
  MetadataRecords,
  MetadataMemory,
  Memory,
  RuntimeReserve,
  WorkingHeadroom,
  RssHeadroom,
  DeploymentMemory,
  TailCache,
  StopWritingCapacityRate,
  RequestTimeout,
  DrainTimeout,
  Connections,
  ConnectionStack,
  AdminConnections,
  Inflight,
  InflightBytes,
  ControlQps,
  ReadQps,
  WriteQps,
  ReadRate,
  WriteRate,
  Window,
  FiberStack,
  OpenHandles,
  SpdkHandleCache,
  FdReserve,
  Cpus,
  Backpressure,
  Cpu,
  RtcWorkers,
  Partitions,
  PartitionGiB,
  RtcSmt,
  CpuLockFile,
  Helpers,
  Numa,
  DiskDataDir,
  DiskMetaDir,
  Format,
  ReadMergeMaxBytes,
  ReadMergeMaxHolePercent,
  ReadMergeIoCostPages,
  BatchPages,
  IoDepth,
  RequestDmaMemory,
  NoDmaCache,
  Hugepages,
  SpdkMemory,
  SpdkChunkSize,
  IoEngine,
  AioInterrupts,
  IdlePoll,
  RecoveryIoTimeout,
  CheckOnly,
  MetricsInterval,
  MetricsUrl,
  MetricsCluster,
  MetricsNode,
  MetricsToken,
  MetricsCa,
  MetricsTimeout,
  MetricsSample
};
struct ChunkServerConfigLoader::Option {
  Key key;            // Internal option selector.
  const char* name;   // External configuration or flag name.
  const char* group;  // Diagnostic category.
  const char* help;   // Operational meaning, including special values.
  const char* type;   // Command-line value type.
  const char* unit;   // External unit before conversion.
  bool flag = false;  // Option accepts flag syntax.
};
std::span<const ChunkServerConfigLoader::Option> ChunkServerConfigLoader::Options() {
  static constexpr Option options[] = {
      {Key::ControlQps, "max-control-qps", "admission", "Maximum control requests per second", "integer", "requests/s"},
      {Key::Window, "sample-window-us", "admission", "Duration of the admission rate measurement window", "integer",
       "us"},
      {Key::Inflight, "max-inflight", "admission", "Maximum requests in flight on this disk", "integer", ""},
      {Key::InflightBytes, "max-inflight-bytes", "admission", "Maximum payload bytes in flight on this disk", "integer",
       "bytes"},
      {Key::ReadQps, "max-read-qps", "admission", "Read request rate limit", "integer", "requests/s"},
      {Key::WriteQps, "max-write-qps", "admission", "Write request rate limit", "integer", "requests/s"},
      {Key::ReadRate, "read-mib-per-second", "admission", "Read bandwidth ceiling, zero disables the rate limit",
       "integer", "MiB/s"},
      {Key::WriteRate, "write-mib-per-second", "admission", "Write bandwidth ceiling, zero disables the rate limit",
       "integer", "MiB/s"},
      {Key::RepairWindow, "repair-window-pages", "repair", "Maximum pages buffered in one repair window", "integer",
       "pages"},
      {Key::RepairRate, "repair-io-mib-per-second", "repair", "Bandwidth budget for repair IO", "integer", "MiB/s"},
      {Key::ScrubInterval, "scrub-interval-us", "repair", "Time between background integrity scans", "integer", "us"},
      {Key::ScrubPages, "scrub-pages", "repair", "Pages processed in one scrub pass", "integer", "pages"},
      {Key::RepairRetry, "repair-retry-interval-us", "repair", "Delay between repair attempts", "integer", "us"},
      {Key::RepairSourceAttempts, "repair-source-attempts", "repair", "Maximum source attempts during repair",
       "integer", ""},
      {Key::RepairTopology, "mock-repair-topology", "repair", "Optional test repair topology file", "string", ""},
      {Key::ListenAddress, "listen-address", "network", "IPv4 address for the ChunkServer RPC listener", "string", ""},
      {Key::ListenTransports, "listen-transports", "network", "Enabled data transports, tcp, rdma or tcp,rdma",
       "string", ""},
      {Key::RdmaPort, "rdma-port", "network", "Port of the RDMA listener", "integer", ""},
      {Key::RdmaBufferBudget, "rdma-buffer-budget-mib", "network", "Memory reserved for registered RDMA buffers",
       "integer", "MiB"},
      {Key::RdmaMaxSge, "rdma-max-sge", "network", "Scatter entries per work request, auto probes the device", "string",
       ""},
      {Key::RdmaDirectDepth, "rdma-direct-depth", "network", "In-flight direct RDMA operations, auto probes the device",
       "string", ""},
      {Key::AdminPort, "admin-port", "network", "Port of the disk administration listener", "integer", ""},
      {Key::DashboardAddress, dashboard::Options::kAddress.data(), "dashboard", "IPv4 management interface", "string",
       ""},
      {Key::DashboardPort, dashboard::Options::kPort.data(), "dashboard",
       "Optional dashboard port, zero binds an available port", "integer", ""},
      {Key::DashboardLog, dashboard::Options::kLog.data(), "dashboard", "Log file exposed by this dashboard", "string",
       ""},
      {Key::ChunkMetaCheckpointInterval, "chunk-meta-checkpoint-interval-us", "metadata",
       "Time between chunk metadata checkpoints, zero disables the timer", "integer", "us"},
      {Key::ChunkMetaCheckpointBatch, "chunk-meta-checkpoint-batch-records", "metadata",
       "Maximum records per checkpoint batch", "integer", ""},
      {Key::JournalRecords, "journal-segment-records", "metadata", "Maximum records per journal segment", "integer",
       ""},
      {Key::Memory, "memory-limit-mib", "memory", "Process memory budget", "integer", "MiB"},
      {Key::MetadataRecords, "metadata-max-records", "memory", "Maximum local chunk metadata records", "integer", ""},
      {Key::MetadataMemory, "metadata-memory-mib", "memory", "Local metadata allocation budget", "integer", "MiB"},
      {Key::RuntimeReserve, "runtime-reserve-mib", "memory", "Reservation for external runtime allocations", "integer",
       "MiB"},
      {Key::WorkingHeadroom, "working-headroom-mib", "memory", "Spare capacity for working allocations", "integer",
       "MiB"},
      {Key::RssHeadroom, "rss-headroom-mib", "memory", "Resident memory allowance beyond managed allocations",
       "integer", "MiB"},
      {Key::DeploymentMemory, "deployment-memory-mib", "memory", "Maximum deployment allowance including headroom",
       "integer", "MiB"},
      {Key::TailCache, "tail-cache-mib", "memory", "Cache for recently written tails", "integer", "MiB"},
      {Key::StopWritingCapacityRate, "stop-writing-capacity-rate", "storage", "Usage threshold for stopping new writes",
       "integer", ""},
      {Key::RequestTimeout, "request-timeout-us", "network", "Deadline for handling a client request", "integer", "us"},
      {Key::DrainTimeout, "rejected-drain-timeout-us", "network", "Time allowed to drain a rejected payload", "integer",
       "us"},
      {Key::Connections, "max-connections", "network", "Maximum frontend connections", "integer", ""},
      {Key::ConnectionStack, "connection-stack-kib", "network", "Stack size for each connection", "integer", "KiB"},
      {Key::AdminConnections, "admin-max-connections", "network", "Maximum concurrent administration connections",
       "integer", ""},
      {Key::FiberStack, "fiber-stack-kib", "memory", "Stack size for each storage coroutine", "integer", "KiB"},
      {Key::OpenHandles, "max-open-handles", "storage", "Maximum open backend handles", "integer", ""},
      {Key::SpdkHandleCache, "spdk-handle-cache-mib", "storage", "Memory limit for cached SPDK handles", "integer",
       "MiB"},
      {Key::FdReserve, "fd-reserve", "storage", "File descriptors reserved outside the disk backend", "integer", ""},
      {Key::Cpus, "cpus", "placement", "Logical CPU budget including shared helpers, zero keeps static IO defaults",
       "integer", "cores"},
      {Key::Backpressure, "backpressure", "admission", "Adaptive foreground admission: off, observe or auto", "string",
       ""},
      {Key::Cpu, "cpu", "placement", "Exclusive logical CPU of the disk owner or auto", "string", ""},
      {Key::Partitions, "partition-count", "storage",
       "Logical partition count, zero adopts the disk layout or derives up to 12 at format", "integer", "partitions"},
      {Key::PartitionGiB, "partition-target-gib", "storage",
       "Format-time sizing unit for hash partitions, at least 256 GiB, with shared disk space", "integer", "GiB"},
      {Key::RtcWorkers, "rtc-workers", "placement",
       "TCP RTC workers per disk, automatic sizing uses up to 6 based on CPU, memory and partitions", "integer",
       "workers"},
      {Key::RtcSmt, "rtc-smt", "placement", "Permit RTCs to use free SMT siblings after whole cores are exhausted",
       "bool", "", true},
      {Key::CpuLockFile, "cpu-lock-file", "placement", "Absolute path of the shared host CPU reservation file",
       "string", ""},
      {Key::Helpers, "helper-cpus", "placement", "Comma separated helper CPUs or auto for one shared physical core",
       "string", ""},
      {Key::Numa, "numa-node", "placement", "Preferred NUMA node or auto for storage locality", "string", ""},
      {Key::DiskDataDir, "disk-data-dir", "storage", "Directory containing the disk data image", "string", ""},
      {Key::DiskMetaDir, "disk-meta-dir", "storage", "Directory for the disk journal and checkpoints", "string", ""},
      {Key::Format, "format-spdk", "storage", "Format the SPDK image during startup", "bool", "", true},
      {Key::ReadMergeMaxBytes, "read-merge-max-bytes", "read", "Maximum contiguous physical read after merging ranges",
       "integer", "bytes"},
      {Key::ReadMergeMaxHolePercent, "read-merge-max-hole-percent", "read",
       "Maximum percentage of unused bytes in a merged read", "integer", "%"},
      {Key::ReadMergeIoCostPages, "read-merge-io-cost-pages", "read",
       "Estimated cost of submitting a separate IO in pages", "integer", "pages"},
      {Key::BatchPages, "batch-pages", "storage", "Pages per backend batch", "integer", "pages"},
      {Key::IoDepth, "io-depth", "storage", "Maximum outstanding backend IO operations", "integer", ""},
      {Key::RequestDmaMemory, "request-dma-mib", "memory", "DMA buffer memory for active requests", "integer", "MiB"},
      {Key::NoDmaCache, "no-dma-cache", "memory", "Disable caching of DMA buffers", "bool", "", true},
      {Key::Hugepages, "hugepages", "memory", "Use huge pages for SPDK", "bool", "", true},
      {Key::SpdkMemory, "spdk-memory-mib", "memory", "SPDK runtime memory budget", "integer", "MiB"},
      {Key::SpdkChunkSize, "spdk-chunk-mib", "storage", "SPDK allocation unit size", "integer", "MiB"},
      {Key::IoEngine, "io-engine", "storage", "Storage IO engine selection", "string", ""},
      {Key::AioInterrupts, "spdk-aio-interrupts", "storage",
       "Use completion events for SPDK AIO, false selects polling", "bool", "", true},
      {Key::IdlePoll, "idle-poll-us", "storage", "Time spent polling after the last activity", "integer", "us"},
      {Key::RecoveryIoTimeout, "recovery-io-timeout-us", "storage", "Timeout for a recovery IO at startup", "integer",
       "us"},
      {Key::CheckOnly, "check-config", "startup", "Validate startup settings without opening storage", "bool", "",
       true},
      {Key::MetricsInterval, "metrics-interval-seconds", "metrics", "Period between metrics snapshots", "integer", "s"},
      {Key::MetricsUrl, "metrics-remote-write-url", "metrics", "Remote write endpoint for metrics", "string", ""},
      {Key::MetricsCluster, "metrics-cluster", "metrics", "Cluster label on remote metrics", "string", ""},
      {Key::MetricsNode, "metrics-node", "metrics", "Instance label, derived from hostname when omitted", "string", ""},
      {Key::MetricsToken, "metrics-bearer-token-file", "metrics", "Path to the remote write credential", "string", ""},
      {Key::MetricsCa, "metrics-ca-file", "metrics", "Trust store for remote write", "string", ""},
      {Key::MetricsTimeout, "metrics-timeout-ms", "metrics", "Remote write timeout", "integer", "ms"},
      {Key::MetricsSample, "metrics-sample-every", "metrics", "Sample one out of this many IO requests", "integer", ""},
      {Key::CoordinatorEndpoints, "coordinator-endpoints", "membership", "Coordinator seed addresses for registration",
       "string", ""},
      {Key::NodeConfigDir, "node-config-dir", "membership", "Directory holding this node's durable identity", "string",
       ""},
      {Key::AdvertiseAddress, "advertise-address", "membership", "RPC address advertised to clients", "string", ""},
      {Key::Heartbeat, "heartbeat-interval-seconds", "membership", "Time between membership renewals", "integer", "s"}};
  return options;
}
std::optional<std::string> ChunkServerConfigLoader::ReadEnvironment(std::string_view name) {
  const auto* value = std::getenv(std::string(name).c_str());
  return value ? std::optional<std::string>(value) : std::nullopt;
}
Result ChunkServerConfigLoader::Assign(ChunkServerConfig& c, Key key, std::string_view text) {
  if (key == Key::DashboardAddress || key == Key::DashboardPort || key == Key::DashboardLog) {
    const auto name = key == Key::DashboardAddress ? dashboard::Options::kAddress
                      : key == Key::DashboardPort  ? dashboard::Options::kPort
                                                   : dashboard::Options::kLog;
    return c.dashboard.Assign(name, text) ? Result{} : Result{Code::kInvalidArgument, "invalid " + std::string(name)};
  }
  if (key == Key::IoEngine) {
    for (const auto& [engine, name] : kIoEngines) {
      if (text == name) {
        c.io_engine = engine;
        return {};
      }
    }
    return {Code::kInvalidArgument, "io-engine must be auto, spdk-aio, spdk-uring or photon-uring"};
  }
  if (key == Key::CoordinatorEndpoints)
    return coordinator::MembershipPolicy::ParseEndpoints(text, c.membership.coordinator_endpoints);
  using kytestore::SystemUtil;
  if (key == Key::RdmaMaxSge || key == Key::RdmaDirectDepth) {
    uint64_t value = 0;
    if (text != "auto" && (!SystemUtil::ParseUnsigned(text, value) || !value || value > UINT32_MAX))
      return {Code::kInvalidArgument, "RDMA QP option expects auto or a positive 32-bit integer"};
    auto& setting = key == Key::RdmaMaxSge ? c.rpc.rdma_qp.max_sge : c.rpc.rdma_qp.direct_depth;
    setting = unsigned(value);
    return {};
  }
  if (key == Key::MetricsUrl) {
    c.metrics.remote_write_url = text;
    return {};
  }
  if (key == Key::RepairTopology) {
    c.mock_repair_topology = text;
    return {};
  }
  if (key == Key::NodeConfigDir) {
    if (text.empty() || text.find('\0') != text.npos) return {Code::kInvalidArgument, "invalid node-config-dir"};
    c.membership.node_config_dir = text;
    return {};
  }
  if (key == Key::ListenTransports) {
    using Mode = kytestore::ChunkListenerMode;
    if (text == "tcp")
      c.rpc.listen_mode = Mode::Tcp;
    else if (text == "rdma")
      c.rpc.listen_mode = Mode::Rdma;
    else if (text == "tcp,rdma" || text == "rdma,tcp")
      c.rpc.listen_mode = Mode::Both;
    else
      return {Code::kInvalidArgument, "listen-transports expects tcp, rdma or tcp,rdma"};
    return {};
  }
  if (key == Key::ListenAddress || key == Key::AdvertiseAddress) {
    in_addr ip{};
    std::string address(text);
    if (address.find('\0') != address.npos || ::inet_pton(AF_INET, address.c_str(), &ip) != 1)
      return {Code::kInvalidArgument, "requires an IPv4 address"};
    if (key == Key::AdvertiseAddress) {
      if (ip.s_addr == INADDR_ANY) return {Code::kInvalidArgument, "cannot advertise wildcard IP"};
      c.membership.advertise_address = std::move(address);
    } else
      c.rpc.listen_address = std::move(address);
    return {};
  }
  if (key == Key::MetricsCluster) {
    c.metrics.cluster = text;
    return {};
  }
  if (key == Key::MetricsNode) {
    if (text.size() > KYTESTORE_NODE_ID_MAX || text.find('\0') != text.npos)
      return {Code::kInvalidArgument, "invalid node identity"};
    c.metrics.node = text;
    return {};
  }
  if (key == Key::MetricsToken) {
    c.metrics.bearer_token_file = text;
    return {};
  }
  if (key == Key::MetricsCa) {
    c.metrics.ca_file = text;
    return {};
  }
  if (key == Key::DiskDataDir) {
    c.disk_data_dir = text;
    return {};
  }
  if (key == Key::DiskMetaDir) {
    c.disk_meta_dir = text;
    return {};
  }
  if (key == Key::Backpressure) {
    using kytestore::admission::Mode;
    if (text == "off")
      c.rpc.admission.backpressure = Mode::Off;
    else if (text == "observe")
      c.rpc.admission.backpressure = Mode::Observe;
    else if (text == "auto")
      c.rpc.admission.backpressure = Mode::Auto;
    else
      return {Code::kInvalidArgument, "backpressure must be off, observe or auto"};
    return {};
  }
  if (key == Key::CpuLockFile) {
    if (text.empty() || text.front() != '/' || text.back() == '/' || text.find('\0') != text.npos)
      return {Code::kInvalidArgument, "cpu-lock-file requires an absolute file path"};
    c.placement.cpu_lock_file = text;
    return {};
  }
  if (text == "auto" && (key == Key::Cpu || key == Key::Helpers || key == Key::Numa)) {
    if (key == Key::Cpu) c.placement.owner_cpu = -1;
    if (key == Key::Helpers) c.placement.helper_cpus.clear();
    if (key == Key::Numa) c.placement.numa_node = -1;
    return {};
  }
  if (key == Key::Helpers) {
    if (text.empty()) return {Code::kInvalidArgument, "empty helper CPU list"};
    c.placement.helper_cpus.clear();
    while (!text.empty()) {
      const auto end = text.find(',');
      const auto token = text.substr(0, end);
      uint64_t cpu = 0;
      if (!SystemUtil::ParseUnsigned(token, cpu) || cpu >= 1024 ||
          std::find(c.placement.helper_cpus.begin(), c.placement.helper_cpus.end(), cpu) !=
              c.placement.helper_cpus.end())
        return {Code::kInvalidArgument, "helper-cpus requires distinct comma-separated CPU numbers"};
      c.placement.helper_cpus.push_back(cpu);
      if (end == text.npos) break;
      text.remove_prefix(end + 1);
      if (text.empty()) return {Code::kInvalidArgument, "trailing helper CPU separator"};
    }
    return {};
  }
  if (key == Key::Format || key == Key::Hugepages || key == Key::NoDmaCache || key == Key::AioInterrupts ||
      key == Key::CheckOnly || key == Key::RtcSmt) {
    if (text != "true" && text != "false" && text != "1" && text != "0")
      return {Code::kInvalidArgument, "boolean requires true/false or 1/0"};
    const bool value = text == "true" || text == "1";
    if (key == Key::Format) c.spdk.format = value;
    if (key == Key::Hugepages) c.spdk.no_huge = !value;
    if (key == Key::NoDmaCache) c.spdk.cache_dma_buffers = !value;
    if (key == Key::AioInterrupts) c.spdk.aio_interrupts = value;
    if (key == Key::CheckOnly) c.check_only = value;
    if (key == Key::RtcSmt) c.placement.rtc_smt = value;
    return {};
  }
  const bool foreground_rate = key == Key::ControlQps || key == Key::ReadQps || key == Key::WriteQps ||
                               key == Key::ReadRate || key == Key::WriteRate;
  if (foreground_rate && text == "-1") text = "0";
  uint64_t n = 0;
  if (!SystemUtil::ParseUnsigned(text, n)) return {Code::kInvalidArgument, "invalid unsigned integer"};
  if (key == Key::RdmaPort && n > UINT16_MAX) return {Code::kInvalidArgument, "rdma-port exceeds 65535"};
  if (key == Key::AdminPort && n > 65535) return {Code::kInvalidArgument, "admin port exceeds 65535"};
  if ((key == Key::Cpu || key == Key::Numa) && n >= 1024)
    return {Code::kInvalidArgument, "CPU/NUMA index must be below 1024"};
  if ((key == Key::BatchPages || key == Key::IoDepth || key == Key::RequestDmaMemory || key == Key::SpdkMemory ||
       key == Key::IdlePoll) &&
      n > UINT32_MAX)
    return {Code::kInvalidArgument, "32-bit option overflow"};
  const auto scaled = [&](uint64_t& field, unsigned shift) -> Result {
    if (n > (uint64_t(INT64_MAX) >> shift)) return {Code::kInvalidArgument, "byte size overflow"};
    field = n << shift;
    return {};
  };
  switch (key) {
    case Key::RdmaBufferBudget:
      if (!n) return {Code::kInvalidArgument, "RDMA buffer budget must be positive"};
      return scaled(c.rpc.connections.rdma_buffer_budget_bytes, 20);
    case Key::Heartbeat:
      c.membership.interval_seconds = n;
      break;
    case Key::MetricsSample:
      c.rpc.metrics_sample_every = n;
      break;
    case Key::MetricsInterval:
      c.metrics.interval_seconds = n;
      break;
    case Key::MetricsTimeout:
      c.metrics.timeout_ms = n;
      break;
    case Key::RdmaPort:
      c.rpc.rdma_port = n;
      break;
    case Key::AdminPort:
      c.admin_port = n;
      break;
    case Key::ChunkMetaCheckpointInterval:
      c.chunk_meta_checkpoint.interval_us = n;
      break;
    case Key::ChunkMetaCheckpointBatch:
      c.chunk_meta_checkpoint.batch_records = n;
      break;
    case Key::JournalRecords:
      c.journal.max_segment_records = n;
      break;
    case Key::MetadataRecords:
      c.metadata.max_records = n;
      break;
    case Key::MetadataMemory:
      return scaled(c.metadata.max_bytes, 20);
    case Key::Memory:
      return scaled(c.memory.limit_bytes, 20);
    case Key::RuntimeReserve:
      return scaled(c.memory.runtime_reserve_bytes, 20);
    case Key::WorkingHeadroom:
      return scaled(c.memory.working_headroom_bytes, 20);
    case Key::RssHeadroom:
      return scaled(c.memory.rss_headroom_bytes, 20);
    case Key::DeploymentMemory:
      return scaled(c.memory.deployment_limit_bytes, 20);
    case Key::TailCache:
      return scaled(c.store.tail_cache_bytes, 20);
    case Key::StopWritingCapacityRate:
      if (!ChunkStoreOptions::ValidStopWritingCapacityRate(n))
        return {Code::kInvalidArgument, "stop-writing-capacity-rate must be 1..100 percent"};
      c.store.stop_writing_capacity_rate = n;
      break;
    case Key::RequestTimeout:
      c.rpc.request_timeout_us = n;
      break;
    case Key::DrainTimeout:
      c.rpc.rejected_drain_timeout_us = n;
      break;
    case Key::Connections:
      if (!n || n > UINT32_MAX) return {Code::kInvalidArgument, "max-connections out of range"};
      c.rpc.connections.max_connections = static_cast<uint32_t>(n);
      break;
    case Key::ConnectionStack:
      return scaled(c.rpc.connections.stack_bytes, 10);
    case Key::AdminConnections:
      c.admin.max_connections = n;
      break;
    case Key::Partitions:
      if (n > kytestore::wire::RtcRoute::kMaxPartitions)
        return {Code::kInvalidArgument, "partition-count out of range"};
      c.partitions = n;
      break;
    case Key::PartitionGiB:
      if (n < ChunkServerConfig::kMinPartitionGiB || n > 65536)
        return {Code::kInvalidArgument, "partition-target-gib must be between 256 and 65536"};
      c.partition_gib = n;
      break;
    case Key::RtcWorkers:
      if (!n || n > kytestore::wire::RtcRoute::kMaxWorkers) return {Code::kInvalidArgument, "rtc-workers out of range"};
      c.placement.rtc_workers = n;
      break;
    case Key::Cpus:
      if (n > 1024) return {Code::kInvalidArgument, "cpus exceeds 1024"};
      c.placement.cpus = n;
      break;
    case Key::Inflight:
      c.rpc.admission.max_inflight = n;
      break;
    case Key::InflightBytes:
      c.rpc.admission.max_inflight_bytes = n;
      break;
    case Key::ControlQps:
      c.rpc.admission.control.max_qps = n;
      break;
    case Key::ReadQps:
      c.rpc.admission.read.max_qps = n;
      break;
    case Key::WriteQps:
      c.rpc.admission.write.max_qps = n;
      break;
    case Key::ReadRate:
      c.rpc.admission.read.mib_per_second = n;
      break;
    case Key::WriteRate:
      c.rpc.admission.write.mib_per_second = n;
      break;
    case Key::Window:
      c.rpc.admission.sample_window_us = n;
      break;
    case Key::FiberStack:
      return scaled(c.fiber_stack_bytes, 10);
    case Key::OpenHandles:
      if (n > HandleCacheOptions::kMaxOpenHandles) return {Code::kInvalidArgument, "open handle limit too large"};
      c.handles.max_open_handles = n;
      break;
    case Key::SpdkHandleCache:
      return scaled(c.spdk.handle_cache_bytes, 20);
    case Key::FdReserve:
      c.fd_reserve = n;
      break;
    case Key::Cpu:
      c.placement.owner_cpu = n;
      break;
    case Key::Numa:
      c.placement.numa_node = n;
      break;
    case Key::RepairRate:
      if (n > UINT32_MAX) return {Code::kInvalidArgument, "repair-io-mib-per-second out of range"};
      c.repair.io_mib_per_second = n;
      break;
    case Key::ScrubInterval:
      c.repair.scrub_interval_us = n;
      break;
    case Key::ScrubPages:
      c.repair.scrub_pages = n;
      break;
    case Key::RepairRetry:
      c.repair.retry_interval_us = n;
      break;
    case Key::RepairSourceAttempts:
      c.repair.attempts_per_source_set = n;
      break;
    case Key::RepairWindow:
      if (!n || n > ChunkRepairOptions::kMaxWindowPages)
        return {Code::kInvalidArgument, "repair-window-pages out of range"};
      c.repair.window_pages = n;
      break;
    case Key::ReadMergeMaxBytes:
      c.rpc.read_merge.max_bytes = n;
      break;
    case Key::ReadMergeMaxHolePercent:
      c.rpc.read_merge.max_hole_percent = n;
      break;
    case Key::ReadMergeIoCostPages:
      c.rpc.read_merge.io_cost_pages = n;
      break;
    case Key::BatchPages:
      c.spdk.batch_pages = n;
      break;
    case Key::IoDepth:
      c.spdk.max_inflight_io = n;
      break;
    case Key::RequestDmaMemory:
      c.spdk.request_dma_mib = n;
      break;
    case Key::SpdkMemory:
      c.spdk.memory_mib = n;
      break;
    case Key::SpdkChunkSize:
      return scaled(c.spdk.chunk_bytes, 20);
    case Key::IdlePoll:
      c.spdk.idle_poll_us = n;
      break;
    case Key::RecoveryIoTimeout:
      c.recovery_io_timeout_us = n;
      break;
    default:
      return {Code::kInternal, "unhandled configuration key"};
  }
  return {};
}
// Use the existing codecs for backend-specific units and error codes. Registration
// is shared by the command line, configuration file, help and dashboard.
void ChunkServerConfigLoader::Register(kytestore::config::Registry& registry, ChunkServerConfig& c, Result& failure) {
  registry.Bind("port", c.port, "network", "RPC service port, zero binds an available port")
      .Required()
      .Env("KYTE_PORT")
      .Range(0, UINT16_MAX);
  for (const auto& option : Options()) {
    std::string env = "KYTE_";
    for (char ch : std::string_view(option.name))
      env += ch == '-' ? '_' : char(ch >= 'a' && ch <= 'z' ? ch - 'a' + 'A' : ch);
    const auto k = option.key;
    auto& field = registry
                      .Custom(
                          option.name, option.group, option.help,
                          [&c, k] {
                            if (k == Key::MetricsUrl) return c.metrics.remote_write_url;
                            if (k == Key::MetricsToken) return c.metrics.bearer_token_file;
                            if (k == Key::MetricsCa) return c.metrics.ca_file;
                            return Value(c, k);
                          },
                          [&c, &failure, k](std::string_view text) {
                            failure = Assign(c, k, text);
                            return failure.ok()              ? std::string{}
                                   : failure.message.empty() ? std::string("invalid value")
                                                             : failure.message;
                          })
                      .Type(option.type)
                      .Unit(option.unit)
                      .Env(env)
                      .Dynamic(IsOnline(k, true, true))
                      .Sensitive(k == Key::MetricsToken || k == Key::MetricsCa || k == Key::MetricsUrl);
    // Only opt in to automatic sizing with an explicit CPU budget. Registry
    // resolves prerequisites first, so overrides also size dependent limits.
    if (k == Key::RtcWorkers) {
      field.Automatic({"cpus", "helper-cpus", "memory-limit-mib", "partition-count", "listen-transports", "io-engine"},
                      [&c]() -> std::optional<std::string> {
                        if (!c.placement.cpus || c.rpc.listen_mode != kytestore::ChunkListenerMode::Tcp ||
                            !DiskResources::UsesSpdkAio(c.io_engine))
                          return {};
                        return std::to_string(DiskResources::Workers(c.placement.cpus, c.memory.limit_bytes >> 20,
                                                                     c.partitions, c.placement.helper_cpus.size()));
                      });
    } else if (k == Key::AioInterrupts) {
      field.Automatic({"io-engine"},
                      [&c] { return kytestore::config::Format(DiskResources::UsesSpdkAio(c.io_engine)); });
    } else if (k == Key::Backpressure) {
      field.Automatic(
          {"cpus"},
          [&c]() -> std::optional<std::string> {
            if (!c.placement.cpus) return {};
            return "auto";
          },
          "default");
    } else if (k == Key::Inflight) {
      field.Automatic({"cpus", "io-depth"}, [&c]() -> std::optional<std::string> {
        if (!c.placement.cpus) return {};
        return std::to_string(DiskResources::Inflight(c.spdk.max_inflight_io));
      });
    } else if (k == Key::IoDepth) {
      field.Automatic({"cpus", "rtc-workers", "memory-limit-mib", "spdk-memory-mib", "batch-pages"},
                      [&c]() -> std::optional<std::string> {
                        if (!c.placement.cpus) return {};
                        return std::to_string(DiskResources::Depth(c.placement.rtc_workers, c.memory.limit_bytes >> 20,
                                                                   c.spdk.memory_mib, c.spdk.batch_pages));
                      });
    } else if (k == Key::SpdkMemory) {
      field.Automatic({"cpus", "rtc-workers", "memory-limit-mib"}, [&c]() -> std::optional<std::string> {
        if (!c.placement.cpus) return {};
        return std::to_string(DiskResources::SpdkMiB(c.placement.rtc_workers, c.memory.limit_bytes >> 20));
      });
    } else if (k == Key::RequestDmaMemory) {
      field.Automatic({"cpus", "spdk-memory-mib"}, [&c]() -> std::optional<std::string> {
        if (!c.placement.cpus) return {};
        return std::to_string(DiskResources::DmaMiB(c.spdk.memory_mib));
      });
    } else if (k == Key::Connections || k == Key::MetadataMemory || k == Key::TailCache || k == Key::InflightBytes ||
               k == Key::ReadQps || k == Key::WriteQps) {
      field.Automatic({"cpus", "memory-limit-mib"}, [&c, k]() -> std::optional<std::string> {
        const uint64_t cpus = c.placement.cpus;
        if (!cpus) return {};
        const uint64_t mib = c.memory.limit_bytes >> 20;
        // These are disk-wide budgets. Partition routing divides connection
        // and queue limits between RTCs when mounting the disk.
        if (k == Key::Connections) return std::to_string(std::clamp<uint64_t>(mib * 2, 256, 200000));
        if (k == Key::MetadataMemory || k == Key::TailCache)
          return std::to_string(std::clamp<uint64_t>(mib / 16, 16, 1024));
        if (k == Key::InflightBytes) return std::to_string(std::clamp<uint64_t>(mib / 4, 160, 1024) << 20);
        return "0";
      });
    }
  }
}
Result ChunkServerConfigLoader::Parse(std::span<const std::string_view> args, ChunkServerConfig& output,
                                      const Environment& environment) try {
  ChunkServerConfig c;
  config::Settings settings;
  std::vector<std::string_view> remaining;
  auto loaded = config::Settings::ReadServerFile("chunkserver", args, settings.file, remaining);
  if (!loaded.ok()) return loaded;
  const auto options = Options();
  auto definition = [&](std::string_view name) {
    return std::find_if(options.begin(), options.end(), [&](const auto& option) { return name == option.name; });
  };
  for (const auto& [key, value] : settings.file)
    if (key != "port" && definition(key) == options.end()) return {Code::kInvalidArgument, "unknown option: " + key};
  for (auto arg : remaining) {
    std::string_view name = "port", value = arg;
    if (arg.starts_with("nvme://")) return {Code::kUnsupported, "raw NVMe targets are disabled"};
    if (arg.starts_with("--")) {
      arg.remove_prefix(2);
      const auto separator = arg.find('=');
      name = arg.substr(0, separator);
      const auto option = definition(name);
      if (option == options.end() && name != "port")
        return {Code::kInvalidArgument, "unknown option: " + std::string(name)};
      if (separator == arg.npos && (name == "port" || !option->flag))
        return {Code::kInvalidArgument, "missing value: " + std::string(name)};
      value = separator == arg.npos ? std::string_view("true") : arg.substr(separator + 1);
    }
    if (!settings.flags.emplace(name, value).second) {
      if (name == "port") return {Code::kInvalidArgument, "expected one numeric service port"};
      return {Code::kInvalidArgument, "duplicate option: " + std::string(name)};
    }
  }
  kytestore::config::Registry registry;
  Result failure;
  Register(registry, c, failure);
  auto error = registry.Resolve(std::move(settings.file), std::move(settings.flags), environment);
  if (!error.empty()) return {failure.ok() ? Code::kInvalidArgument : failure.code, std::move(error)};
  auto rows = registry.Rows();
  for (auto& row : rows) {
    if (row.source == "command-line") c.origins[row.name] = ConfigOrigin::CommandLine;
    if (row.source == "environment") c.origins[row.name] = ConfigOrigin::Environment;
    if (row.source == "derived") c.origins[row.name] = ConfigOrigin::Derived;
    if (row.source == "file") c.origins[row.name] = ConfigOrigin::File;
  }
  c.startup = std::make_shared<const kytestore::config::Snapshot>(std::move(rows));
  // Without seeds a disk serves standalone. Reject an obsolete cluster setting before mounting it.
  if (c.membership.coordinator_endpoints.empty() && !environment("KYTE_ROOTSERVER_ENDPOINTS").value_or("").empty())
    return {Code::kInvalidArgument, "replace KYTE_ROOTSERVER_ENDPOINTS with KYTE_COORDINATOR_ENDPOINTS"};
  if (environment("KYTE_BACKEND") || environment("KYTE_NAMESPACE") || environment("KYTE_META_DIR"))
    return {Code::kInvalidArgument, "use KYTE_DISK_DATA_DIR and KYTE_DISK_META_DIR for disk storage"};
  auto result = Validate(c);
  if (!result.ok()) return result;
  output = std::move(c);
  return {};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
}

Result SpdkOptionsValidator::Validate(const SpdkChunkOptions& o, bool require_identity) {
  if (o.device == SpdkChunkOptions::Device::Nvme) return {Code::kUnsupported, "raw NVMe targets are disabled"};
  if (o.aio_interrupts && o.device != SpdkChunkOptions::Device::Aio)
    return {Code::kInvalidArgument, "spdk-aio-interrupts requires the SPDK AIO backend"};
  if ((!o.node_id.empty() && !MetadataEncoding::ValidStorageId(o.node_id)) ||
      (!o.disk_id.empty() && !MetadataEncoding::ValidStorageId(o.disk_id)) ||
      (o.device != SpdkChunkOptions::Device::Malloc && o.device != SpdkChunkOptions::Device::Aio) ||
      (o.device == SpdkChunkOptions::Device::Malloc &&
       (o.device_bytes < 16 * RuntimeDefaults::kSpdkClusterBytes || o.device_bytes % kPageBytes ||
        o.chunk_bytes > o.device_bytes)) ||
      o.chunk_bytes > (1ULL << 30) || !o.batch_pages || o.batch_pages > ChunkStoreOptions::kMaxIoBatchPages ||
      !o.handles.max_open_handles || o.handles.max_open_handles > HandleCacheOptions::kMaxOpenHandles ||
      !o.handle_cache_bytes || !o.max_inflight_io || o.max_inflight_io > SpdkChunkOptions::kMaxIoDepth ||
      o.idle_poll_us > 100000 || !o.request_dma_mib || o.request_dma_mib > o.memory_mib || o.memory_mib < 128 ||
      o.memory_mib > 4096 || o.numa_node < -1 || o.numa_node >= 1024 ||
      (o.device != SpdkChunkOptions::Device::Malloc &&
       (o.address.empty() || (require_identity && o.disk_id.size() != 32))))
    return {Code::kInvalidArgument, "invalid SPDK device/chunk/memory/NUMA options"};
  // Append may cross the default chunk capacity and explicit Create may choose a larger one.
  constexpr auto max_request_pages = ChunkBuffer::Pages(kPayloadBytes - 1, KYTESTORE_CHUNK_IO_LIMIT);
  const auto request_bytes = ChunkBuffer::Blocks(max_request_pages, o.batch_pages) * o.batch_pages * kPageBytes;
  if (request_bytes > (uint64_t(o.request_dma_mib) << 20)) {
    constexpr uint64_t mib = 1ULL << 20;
    return {Code::kInvalidArgument,
            "request-dma-mib cannot hold one maximum-size IO including page/block overhead: configured=" +
                std::to_string(o.request_dma_mib) + " MiB, minimum=" + std::to_string((request_bytes + mib - 1) / mib) +
                " MiB, batch-pages=" + std::to_string(o.batch_pages)};
  }
  const uint64_t fixed =
      (uint64_t(o.memory_mib + o.request_dma_mib) << 20) + uint64_t(o.batch_pages) * o.max_inflight_io * kPageBytes;
  if (o.device == SpdkChunkOptions::Device::Malloc && o.device_bytes > uint64_t(INT64_MAX) - fixed)
    return {Code::kInvalidArgument, "SPDK reservation overflow"};
  return {};
}
uint64_t SpdkOptionsValidator::ReservationBytes(const SpdkChunkOptions& o) {
  return (uint64_t(o.memory_mib + o.request_dma_mib * o.workers) << 20) +
         uint64_t(o.batch_pages) * o.max_inflight_io * o.workers * kPageBytes +
         (o.device == SpdkChunkOptions::Device::Malloc ? o.device_bytes : 0);
}
uint64_t SpdkOptionsValidator::LogicalCapacity(const SpdkChunkOptions& o) {
  if (!o.chunk_bytes) return kytestore::client::ChunkCreateProfile::kDefaultCapacityBytes;
  const auto cluster = RuntimeDefaults::kSpdkClusterBytes;
  return (((o.chunk_bytes + cluster - 1) / cluster * cluster) / kPageBytes - 2) * kPayloadBytes;
}
bool ChunkServerConfigLoader::IsOnline(Key key, bool host, bool metrics) {
  switch (key) {
    case Key::ControlQps:
    case Key::Backpressure:
    case Key::ReadQps:
    case Key::WriteQps:
    case Key::ReadRate:
    case Key::WriteRate:
    case Key::Window:
    case Key::Inflight:
    case Key::InflightBytes:
    case Key::MetricsSample:
    case Key::RequestTimeout:
    case Key::DrainTimeout:
      return true;
    case Key::MetricsInterval:
    case Key::MetricsTimeout:
      return metrics;
    case Key::Heartbeat:
      return host;
    case Key::IdlePoll:
    case Key::StopWritingCapacityRate:
      return host;
    case Key::ChunkMetaCheckpointInterval:
    case Key::ChunkMetaCheckpointBatch:
    case Key::JournalRecords:
    case Key::ScrubPages:
    case Key::ScrubInterval:
    case Key::RepairRetry:
    case Key::RepairSourceAttempts:
    case Key::RepairRate:
    case Key::RepairWindow:
      return host;
    default:
      return false;
  }
}
Result ChunkServerConfigLoader::AssignOnline(ChunkServerConfig& c, std::string_view key, std::string_view value,
                                             bool host, bool metrics) {
  std::string name(key);
  if (name.find('-') != name.npos) return {Code::kInvalidArgument, "use underscore names for online parameters"};
  std::replace(name.begin(), name.end(), '_', '-');
  for (const auto& option : Options()) {
    if (name == option.name && IsOnline(option.key, host, metrics)) {
      auto result = Assign(c, option.key, value);
      if (result.ok()) c.origins[name] = ConfigOrigin::Runtime;
      return result;
    }
  }
  return {Code::kInvalidArgument, "unknown or startup-only parameter"};
}
std::string ChunkServerConfigLoader::OnlineText(const ChunkServerConfig& c, bool host, bool metrics) {
  std::string text = "OK";
  for (const auto& option : Options())
    if (IsOnline(option.key, host, metrics)) {
      std::string name = option.name;
      std::replace(name.begin(), name.end(), '-', '_');
      text += " " + name + "=" + Value(c, option.key);
    }
  return text + "\n";
}
Result ChunkServerConfigLoader::ValidateOnline(const ChunkServerConfig& c) {
  if (!ChunkStoreOptions::ValidStopWritingCapacityRate(c.store.stop_writing_capacity_rate))
    return {Code::kInvalidArgument, "stop-writing-capacity-rate must be 1..100 percent"};
  if (!c.membership.interval_seconds || c.membership.interval_seconds > MembershipOptions::kMaxIntervalSeconds)
    return {Code::kInvalidArgument, "heartbeat interval must be 1..86400 seconds"};
  const auto& r = c.repair;
  if (!r.ValidSourceAttempts()) return {Code::kInvalidArgument, "repair-source-attempts out of range"};
  if (!r.io_mib_per_second) return {Code::kInvalidArgument, "repair-io-mib-per-second must be positive"};
  if (!r.window_pages || r.window_pages > ChunkRepairOptions::kMaxWindowPages || !r.scrub_pages ||
      r.scrub_pages > ChunkRepairOptions::kMaxScrubPages || (r.scrub_interval_us && r.scrub_interval_us < 1000) ||
      r.scrub_interval_us > RuntimeDefaults::kMaxMaintenanceIntervalUs || r.retry_interval_us < 1000000 ||
      r.retry_interval_us > RuntimeDefaults::kMaxMaintenanceIntervalUs)
    return {Code::kInvalidArgument,
            "invalid repair window, scrub batch, scrub interval (0 or >=1ms), or retry interval (>=1s)"};
  if (!c.recovery_io_timeout_us || c.recovery_io_timeout_us > RuntimeDefaults::kMaxTimeoutUs)
    return {Code::kInvalidArgument, "invalid recovery IO timeout"};
  const auto& merge = c.rpc.read_merge;
  if (merge.max_bytes % kPageBytes || merge.max_bytes > ChunkStoreOptions::kMaxIoBatchPages * kPageBytes ||
      merge.max_hole_percent > 50 || merge.io_cost_pages > ChunkStoreOptions::kMaxIoBatchPages)
    return {Code::kInvalidArgument,
            "read-merge requires a page-aligned byte limit up to 1 MiB, hole percent <= 50 and IO cost <= 256 pages"};
  if (!c.rpc.request_timeout_us || c.rpc.request_timeout_us > RuntimeDefaults::kMaxTimeoutUs ||
      !c.rpc.rejected_drain_timeout_us || c.rpc.rejected_drain_timeout_us > RuntimeDefaults::kMaxTimeoutUs ||
      c.rpc.metrics_sample_every > PhotonChunkServerOptions::kMaxMetricsSampleEvery)
    return {Code::kInvalidArgument, "invalid RPC deadline or metrics sample interval"};
  if (!c.chunk_meta_checkpoint.batch_records ||
      c.chunk_meta_checkpoint.batch_records > ChunkMetaCheckpointOptions::kMaxBatchRecords ||
      c.chunk_meta_checkpoint.interval_us > RuntimeDefaults::kMaxMaintenanceIntervalUs ||
      !c.journal.max_segment_records || c.journal.max_segment_records > JournalOptions::kMaxRecords ||
      c.spdk.idle_poll_us > 100000)
    return {Code::kInvalidArgument, "invalid checkpoint, journal segment or poll interval"};
  std::string reason;
  if (!kyte::AdmissionController::ValidateConfig(c.rpc.admission, &reason)) return {Code::kInvalidArgument, reason};
  return MetricsConfig::Validate(c.metrics);
}
Result ChunkServerConfigLoader::ResolveStorage(ChunkServerConfig& c) {
  if (c.disk_data_dir.empty() || c.disk_meta_dir.empty())
    return {Code::kInvalidArgument, "disk-data-dir and disk-meta-dir are both required"};
  for (const std::string_view path : {std::string_view(c.disk_data_dir), std::string_view(c.disk_meta_dir)}) {
    if (path.starts_with("nvme://")) return {Code::kUnsupported, "raw NVMe targets are disabled"};
    if (path.find('\0') != path.npos || path.find("://") < path.find('/'))
      return {Code::kInvalidArgument, "disk-data-dir and disk-meta-dir require filesystem paths"};
  }
  const bool ring = c.StoresChunksInFiles() || c.io_engine == ChunkIoEngine::SpdkUring;
#ifndef KYTE_IO_ENGINE_EXPERIMENTS
  if (ring) return {Code::kUnsupported, "io_uring engines require KYTE_ENABLE_IO_ENGINE_EXPERIMENTS"};
#endif
  if (ring && c.spdk.aio_interrupts)
    return {Code::kInvalidArgument, "spdk-aio-interrupts requires the Linux AIO driver"};
  c.spdk.device = SpdkChunkOptions::Device::Aio;
  c.spdk.address = (std::filesystem::path(c.disk_data_dir) / ChunkServerConfig::kAioImageName).string();
  if (c.StoresChunksInFiles()) {
    if (!c.origins.contains("max-open-handles") && c.handles.max_open_handles == HandleCacheOptions::kMaxOpenHandles)
      c.handles.max_open_handles = HandleCacheOptions::kDefaultFileHandles;
    if (c.handles.max_open_handles > HandleCacheOptions::kMaxFileHandles)
      return {Code::kInvalidArgument, "file handle limit exceeds the supported descriptor count"};
  }
  c.spdk.handles = c.handles;
  c.spdk.numa_node = c.placement.numa_node;
  return SpdkOptionsValidator::Validate(c.spdk, false);
}
Result ChunkServerConfigLoader::Validate(ChunkServerConfig& c) {
  if (c.membership.advertise_address.empty()) {
    if (c.rpc.listen_address == "0.0.0.0")
      return {Code::kInvalidArgument, "advertise-address required with wildcard listen-address"};
    c.membership.advertise_address = c.rpc.listen_address;
    c.origins["advertise-address"] = ConfigOrigin::Derived;
  }
  auto online = ValidateOnline(c);
  if (!online.ok()) return online;
  if (!c.handles.max_open_handles || c.handles.max_open_handles > HandleCacheOptions::kMaxOpenHandles)
    return {Code::kInvalidArgument, "invalid max-open-handles"};
  if (!c.metadata.max_records || c.metadata.max_records > MetadataOptions::kMaxRecords ||
      c.metadata.max_bytes < (1ULL << 20))
    return {Code::kInvalidArgument, "invalid metadata record or byte limit"};

  using Mode = kytestore::ChunkListenerMode;
  if (c.rpc.listen_mode == Mode::Tcp && c.rpc.rdma_port)
    return {Code::kInvalidArgument, "rdma-port requires an RDMA listener"};
  if (c.rpc.listen_mode == Mode::Both && c.port && c.port == c.rpc.rdma_port)
    return {Code::kInvalidArgument, "dual listeners require distinct configured ports"};
  if (c.rpc.listen_mode != Mode::Rdma && c.port && c.port == c.admin_port)
    return {Code::kInvalidArgument, "conflicting service/admin ports"};
  if (c.placement.owner_cpu < -1 || c.placement.owner_cpu >= 1024 || c.placement.numa_node < -1 ||
      c.placement.numa_node >= 1024)
    return {Code::kInvalidArgument, "invalid CPU/NUMA index"};
  if (c.partitions && c.origins.contains("partition-target-gib") &&
      c.origins.at("partition-target-gib") != ConfigOrigin::Default)
    return {Code::kInvalidArgument, "partition-count and partition-target-gib are mutually exclusive"};
  if (c.partitions && c.placement.rtc_workers > c.partitions)
    return {Code::kInvalidArgument, "rtc-workers exceeds partition-count"};
  if (!c.placement.rtc_workers || c.placement.rtc_workers > kytestore::wire::RtcRoute::kMaxWorkers ||
      (c.placement.rtc_workers > 1 && c.rpc.listen_mode != Mode::Tcp))
    return {Code::kInvalidArgument, "multiple RTC workers require TCP-only listeners"};
  if (c.rpc.connections.max_connections < c.placement.rtc_workers)
    return {Code::kInvalidArgument, "max-connections must cover at least one lane across all RTC workers"};
  if (c.placement.cpus && c.placement.cpus <= c.placement.rtc_workers)
    return {Code::kInvalidArgument, "cpus must cover rtc-workers and a separate helper"};
  auto storage = ResolveStorage(c);
  if (!storage.ok()) return storage;
  if (!c.rpc.connections.Valid() || !c.admin.max_connections ||
      c.admin.max_connections > ChunkServerAdminOptions::kMaxConnections ||
      !RuntimeDefaults::ValidFiberStackBytes(c.fiber_stack_bytes) || !c.store.max_chunk_bytes ||
      c.store.max_chunk_bytes > uint64_t(INT64_MAX) || c.fd_reserve < 16 || c.fd_reserve > 10000000)
    return {Code::kInvalidArgument,
            "invalid connection, deadline, stack, chunk_meta_checkpoint, journal, capacity or FD limit"};
  if (c.memory.limit_bytes < (128ULL << 20) || c.memory.limit_bytes > uint64_t(INT64_MAX) ||
      c.memory.runtime_reserve_bytes < (16ULL << 20) || c.memory.working_headroom_bytes < (16ULL << 20) ||
      c.memory.rss_headroom_bytes < (16ULL << 20))
    return {Code::kInvalidArgument, "invalid memory limit/headroom"};
  auto& plan = c.memory_plan;
  plan = {};
  plan.external_bytes = c.memory.runtime_reserve_bytes + MetricsOptions::kExternalReserveBytes;
  plan.external_bytes += SpdkOptionsValidator::ReservationBytes(c.spdk);
  if (c.rpc.listen_mode != Mode::Tcp) plan.external_bytes += c.rpc.connections.rdma_buffer_budget_bytes;
  const uint64_t fibers = 3 + c.admin.max_connections + (c.rpc.listen_mode == Mode::Both);
  plan.control_stack_bytes = (c.placement.rtc_workers - 1) * RuntimeDefaults::kFiberStackBytes +
                             RuntimeDefaults::kSchedulerStackBytes + RuntimeDefaults::kRetentionStackBytes +
                             RuntimeDefaults::kNativePhotonStacks * RuntimeDefaults::kFiberStackBytes +
                             fibers * c.fiber_stack_bytes +
                             c.Maintenance().Enabled() * RuntimeDefaults::MaintenanceFiberStack(c.fiber_stack_bytes);
  // SPDK payloads now live in the externally reserved request pool, replacing
  // heap request/response buffers. Plan max(admission, DMA capacity), not their
  // sum; fixed request descriptors/error messages use working headroom.
  const uint64_t dma_requests = uint64_t(c.spdk.request_dma_mib) << 20;
  const uint64_t request_workspace =
      c.rpc.admission.max_inflight_bytes > dma_requests ? c.rpc.admission.max_inflight_bytes - dma_requests : 0;
  uint64_t fixed = 0;
  for (const auto bytes : {plan.external_bytes, plan.control_stack_bytes, c.memory.working_headroom_bytes,
                           c.store.tail_cache_bytes, request_workspace, c.metadata.max_bytes}) {
    if (bytes > c.memory.limit_bytes - fixed)
      return {Code::kInvalidArgument, "memory plan exceeds memory-limit-mib; reduce budgets or increase limit"};
    fixed += bytes;
  }
  plan.fixed_bytes = fixed;
  c.rpc.admission_byte_ceiling = c.rpc.admission.max_inflight_bytes;
  if (c.memory.rss_headroom_bytes > uint64_t(INT64_MAX) - c.memory.limit_bytes)
    return {Code::kInvalidArgument, "deployment envelope overflow"};
  plan.required_deployment_bytes = c.memory.limit_bytes + c.memory.rss_headroom_bytes;
  if (c.memory.deployment_limit_bytes && c.memory.deployment_limit_bytes < plan.required_deployment_bytes)
    return {Code::kInvalidArgument, "deployment-memory-mib must cover managed budget plus RSS headroom"};
  return {};
}
std::string_view ChunkServerConfigLoader::IoEngineName(ChunkIoEngine engine) {
  for (const auto& [value, name] : kIoEngines)
    if (value == engine) return name;
  return "invalid";
}
std::string_view ChunkServerConfigLoader::BackendName(const ChunkServerConfig& c) {
  if (c.io_engine != ChunkIoEngine::Automatic) return IoEngineName(c.io_engine);
  return IoEngineName(ChunkIoEngine::SpdkAio);
}
std::string ChunkServerConfigLoader::Value(const ChunkServerConfig& c, Key k) {
  const auto number = [](uint64_t n) { return std::to_string(n); };
  switch (k) {
    case Key::CoordinatorEndpoints: {
      std::string value;
      for (const auto& e : c.membership.coordinator_endpoints) {
        if (!value.empty()) value += ',';
        value += e.ip + ':' + std::to_string(e.port);
      }
      return value.empty() ? "standalone" : value;
    }
    case Key::NodeConfigDir:
      return c.membership.node_config_dir;
    case Key::Heartbeat:
      return number(c.membership.interval_seconds);
    case Key::AdvertiseAddress:
      return c.membership.advertise_address;
    case Key::MetadataRecords:
      return number(c.metadata.max_records);
    case Key::MetadataMemory:
      return number(c.metadata.max_bytes >> 20);
    case Key::MetricsSample:
      return number(c.rpc.metrics_sample_every);
    case Key::MetricsInterval:
      return number(c.metrics.interval_seconds);
    case Key::MetricsTimeout:
      return number(c.metrics.timeout_ms);
    case Key::MetricsUrl:
      return c.metrics.remote_write_url.empty() ? "disabled" : "configured (URL redacted)";
    case Key::MetricsCluster:
      return c.metrics.cluster;
    case Key::MetricsNode:
      return c.metrics.node.empty() ? "hostname (derived at startup)" : c.metrics.node;
    case Key::MetricsToken:
      return c.metrics.bearer_token_file.empty() ? "disabled" : "configured (path redacted)";
    case Key::MetricsCa:
      return c.metrics.ca_file.empty() ? "system trust store" : "configured (path redacted)";
    case Key::IoEngine:
      return std::string(IoEngineName(c.io_engine));
    case Key::ListenTransports:
      return c.rpc.listen_mode == kytestore::ChunkListenerMode::Tcp    ? "tcp"
             : c.rpc.listen_mode == kytestore::ChunkListenerMode::Rdma ? "rdma"
                                                                       : "tcp,rdma";
    case Key::RdmaPort:
      return number(c.rpc.rdma_port);
    case Key::RdmaBufferBudget:
      return number(c.rpc.connections.rdma_buffer_budget_bytes >> 20);
    case Key::RdmaMaxSge:
      return c.rpc.rdma_qp.max_sge ? number(c.rpc.rdma_qp.max_sge) : "auto";
    case Key::RdmaDirectDepth:
      return c.rpc.rdma_qp.direct_depth ? number(c.rpc.rdma_qp.direct_depth) : "auto";
    case Key::ListenAddress:
      return c.rpc.listen_address;
    case Key::DashboardAddress:
      return c.dashboard.address;
    case Key::DashboardPort:
      return c.dashboard.port ? number(*c.dashboard.port) : "disabled";
    case Key::DashboardLog:
      return c.dashboard.log_file.empty() ? "auto" : c.dashboard.log_file;
    case Key::AdminPort:
      return number(c.admin_port);
    case Key::ChunkMetaCheckpointInterval:
      return number(c.chunk_meta_checkpoint.interval_us);
    case Key::ChunkMetaCheckpointBatch:
      return number(c.chunk_meta_checkpoint.batch_records);
    case Key::JournalRecords:
      return number(c.journal.max_segment_records);
    case Key::Memory:
      return number(c.memory.limit_bytes >> 20);
    case Key::RuntimeReserve:
      return number(c.memory.runtime_reserve_bytes >> 20);
    case Key::WorkingHeadroom:
      return number(c.memory.working_headroom_bytes >> 20);
    case Key::RssHeadroom:
      return number(c.memory.rss_headroom_bytes >> 20);
    case Key::DeploymentMemory:
      return number(c.memory.deployment_limit_bytes >> 20);
    case Key::TailCache:
      return number(c.store.tail_cache_bytes >> 20);
    case Key::StopWritingCapacityRate:
      return number(c.store.stop_writing_capacity_rate);
    case Key::RequestTimeout:
      return number(c.rpc.request_timeout_us);
    case Key::DrainTimeout:
      return number(c.rpc.rejected_drain_timeout_us);
    case Key::Connections:
      return number(c.rpc.connections.max_connections);
    case Key::ConnectionStack:
      return number(c.rpc.connections.stack_bytes >> 10);
    case Key::AdminConnections:
      return number(c.admin.max_connections);
    case Key::Cpus:
      return number(c.placement.cpus);
    case Key::Backpressure:
      return std::string(kytestore::admission::Name(c.rpc.admission.backpressure));
    case Key::Inflight:
      return number(c.rpc.admission.max_inflight);
    case Key::InflightBytes:
      return number(c.rpc.admission.max_inflight_bytes);
    case Key::ControlQps:
      return number(c.rpc.admission.control.max_qps);
    case Key::ReadQps:
      return number(c.rpc.admission.read.max_qps);
    case Key::WriteQps:
      return number(c.rpc.admission.write.max_qps);
    case Key::ReadRate:
      return number(c.rpc.admission.read.mib_per_second);
    case Key::WriteRate:
      return number(c.rpc.admission.write.mib_per_second);
    case Key::Window:
      return number(c.rpc.admission.sample_window_us);
    case Key::FiberStack:
      return number(c.fiber_stack_bytes >> 10);
    case Key::OpenHandles:
      return number(c.handles.max_open_handles);
    case Key::SpdkHandleCache:
      return number(c.spdk.handle_cache_bytes >> 20);
    case Key::FdReserve:
      return number(c.fd_reserve);
    case Key::Cpu:
      return c.placement.owner_cpu < 0 ? "auto" : number(c.placement.owner_cpu);
    case Key::Numa:
      return c.placement.numa_node < 0 ? "auto" : number(c.placement.numa_node);
    case Key::Partitions:
      return number(c.partitions);
    case Key::PartitionGiB:
      return number(c.partition_gib);
    case Key::RtcWorkers:
      return number(c.placement.rtc_workers);
    case Key::RtcSmt:
      return c.placement.rtc_smt ? "true" : "false";
    case Key::CpuLockFile:
      return c.placement.cpu_lock_file;
    case Key::Helpers: {
      std::string out;
      for (auto cpu : c.placement.helper_cpus) {
        if (!out.empty()) out += ',';
        out += number(cpu);
      }
      return out.empty() ? "auto" : out;
    }
    case Key::DiskDataDir:
      return c.disk_data_dir;
    case Key::DiskMetaDir:
      return c.disk_meta_dir;
    case Key::Format:
      return c.spdk.format ? "true" : "false";
    case Key::RepairTopology:
      return c.mock_repair_topology.empty() ? "disabled" : c.mock_repair_topology;
    case Key::ScrubInterval:
      return number(c.repair.scrub_interval_us);
    case Key::ScrubPages:
      return number(c.repair.scrub_pages);
    case Key::RepairRetry:
      return number(c.repair.retry_interval_us);
    case Key::RepairSourceAttempts:
      return number(c.repair.attempts_per_source_set);
    case Key::RepairRate:
      return number(c.repair.io_mib_per_second);
    case Key::RepairWindow:
      return number(c.repair.window_pages);
    case Key::ReadMergeMaxBytes:
      return number(c.rpc.read_merge.max_bytes);
    case Key::ReadMergeMaxHolePercent:
      return number(c.rpc.read_merge.max_hole_percent);
    case Key::ReadMergeIoCostPages:
      return number(c.rpc.read_merge.io_cost_pages);
    case Key::BatchPages:
      return number(c.spdk.batch_pages);
    case Key::IoDepth:
      return number(c.spdk.max_inflight_io);
    case Key::RequestDmaMemory:
      return number(c.spdk.request_dma_mib);
    case Key::NoDmaCache:
      return c.spdk.cache_dma_buffers ? "false" : "true";
    case Key::Hugepages:
      return c.spdk.no_huge ? "false" : "true";
    case Key::SpdkMemory:
      return number(c.spdk.memory_mib);
    case Key::SpdkChunkSize:
      return number(c.spdk.chunk_bytes >> 20);
    case Key::IdlePoll:
      return number(c.spdk.idle_poll_us);
    case Key::AioInterrupts:
      return c.spdk.aio_interrupts ? "true" : "false";
    case Key::RecoveryIoTimeout:
      return number(c.recovery_io_timeout_us);
    case Key::CheckOnly:
      return c.check_only ? "true" : "false";
  }
  return {};
}
static const char* OriginName(ConfigOrigin origin) {
  switch (origin) {
    case ConfigOrigin::Runtime:
      return "runtime";
    case ConfigOrigin::File:
      return "file";
    case ConfigOrigin::Environment:
      return "environment";
    case ConfigOrigin::CommandLine:
      return "command-line";
    case ConfigOrigin::Derived:
      return "derived";
    default:
      return "default";
  }
}
std::vector<dashboard::Setting> ChunkServerConfigLoader::Settings(const ChunkServerConfig& c) {
  auto source = [&](const char* name) {
    auto it = c.origins.find(name);
    return OriginName(it == c.origins.end() ? ConfigOrigin::Default : it->second);
  };
  ChunkServerConfig defaults;
  Result failure;
  kytestore::config::Registry registry;
  if (!c.startup) Register(registry, defaults, failure);
  auto rows = c.startup ? *c.startup : registry.Rows();
  rows.front().value = std::to_string(c.port);
  size_t i = 1;
  for (const auto& option : Options()) {
    auto& r = rows.at(i++);
    // Disk paths are validated as a pair in Validate so the CLI retains its actionable error.
    if (option.key == Key::DiskDataDir || option.key == Key::DiskMetaDir) {
      r.required = true;
      r.fallback = "required";
    }
    r.source = source(option.name);
    auto current = Value(c, option.key);
    if (r.source == "runtime")
      r.requested = current;
    else if (!r.sensitive && current != r.value && r.source == "default") {
      r.source = "derived";
      r.reason = "storage plan";
    }
    if (r.source == "derived" && current != r.value && option.key != Key::Partitions)
      r.reason = "resolved disk layout and resource budget";
    r.value = std::move(current);
  }
  if (!c.rpc.rtc_cpus.empty()) {
    std::string ids;
    for (unsigned id : c.rpc.rtc_cpus) {
      if (!ids.empty()) ids += ",";
      ids += std::to_string(id);
    }
    rows.push_back({"rtc-cpus", std::move(ids), "derived"});
  }
  rows.push_back({"backend", std::string(BackendName(c)), "derived"});
  if (c.origins.contains("device-mib"))
    rows.push_back({"device-mib", std::to_string(c.spdk.device_bytes >> 20), "derived"});
  return rows;
}
std::string ChunkServerConfigLoader::Describe(const ChunkServerConfig& c) {
  std::ostringstream out;
  out << kytestore::config::Text(Settings(c));
  out << "memory_plan external=" << c.memory_plan.external_bytes
      << " control_stacks=" << c.memory_plan.control_stack_bytes << " fixed=" << c.memory_plan.fixed_bytes
      << " deployment_required=" << c.memory_plan.required_deployment_bytes << '\n';
  return out.str();
}
std::string ChunkServerConfigLoader::Usage() {
  std::string result =
      "usage: kytestore_chunkserver [PORT] [--config FILE.yml] [--disk-data-dir=DIR --disk-meta-dir=DIR] [options]\n"
      "SPDK AIO opens device.img in the data directory. Precedence: CLI, KYTE_UPPER_CASE environment, YAML, "
      "defaults.\n";
  return result + kytestore::config::Report(kytestore::config::Action::Help, Settings({}));
}
}  // namespace kyte::v2::local
