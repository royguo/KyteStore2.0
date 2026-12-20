#pragma once
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "chunkserver/io/read_merge_planner.h"
#include "client/chunk_profile.h"
#include "coordinator/membership.h"
#include "kytestore/c/io_limits.h"
#include "kytestore/chunk_options.h"
#include "service/admission.h"
#include "transport/rdma/queue_pair.h"

namespace kyte::v2::local {
// All storage/host defaults live here; no runner owns a second copy.
struct RuntimeDefaults {
  static constexpr uint64_t kFiberStackBytes = 8ULL << 20;
  static constexpr bool ValidFiberStackBytes(uint64_t bytes) {
    return bytes >= (256ULL << 10) && bytes <= kFiberStackBytes && bytes % 4096 == 0;
  }
  static constexpr uint64_t kSchedulerStackBytes = 512ULL << 10;
  static constexpr uint64_t kRetentionStackBytes = 512ULL << 10;
  static constexpr uint64_t MaintenanceFiberStack(uint64_t configured) {
    constexpr uint64_t maximum = 512ULL << 10;
    return configured < maximum ? configured : maximum;
  }
  static constexpr uint64_t kNativePhotonStacks = 3;
  static constexpr uint64_t kSpdkClusterBytes = 1ULL << 20;
  static constexpr uint64_t kRecoveryIoTimeoutUs = 5000000;
  static constexpr uint64_t kMaxTimeoutUs = 60000000;
  static constexpr uint64_t kMaxMaintenanceIntervalUs = 86400000000ULL;
};
struct ServerMemoryOptions {
  uint64_t limit_bytes = 1024ULL << 20;           // Cap for managed process charges in bytes.
  uint64_t runtime_reserve_bytes = 64ULL << 20;   // Bytes reserved for runtime work.
  uint64_t working_headroom_bytes = 64ULL << 20;  // Bytes reserved for transient working state.
  uint64_t rss_headroom_bytes = 256ULL << 20;     // Allowance for additional resident memory in bytes.
  uint64_t deployment_limit_bytes = 0;            // Declared deployment envelope, not an OS limit setter.
};
struct ServerPlacementOptions {
  unsigned cpus = 0;                  // Logical CPU budget including helpers. Zero keeps static IO defaults.
  int owner_cpu = -1;                 // CPU for RTC 0, the disk owner.
  int numa_node = -1;                 // Preferred NUMA node. Automatic placement can spill to another node.
  std::vector<unsigned> helper_cpus;  // Logical CPUs available for auxiliary work. Empty selects a shared core.
  unsigned rtc_workers = 1;           // Fixed TCP RTC count, including the disk owner.
  bool rtc_smt = false;               // Allow SMT siblings of other opted-in RTCs after exhausting whole cores.
  std::string cpu_lock_file = "/dev/shm/kytestore-cs.cpu.lock";  // One local file shared by all CS processes on a host.
};
struct MembershipOptions : coordinator::LeasePolicy {
  static constexpr uint64_t kDependencyRetryUs = 1000000;
  std::vector<kytestore::ChunkServerEndpoint> coordinator_endpoints;  // Discovery seeds for Coordinator.
  std::string node_config_dir = "/var/lib/kytestore";   // Node-wide directory shared by the disk processes.
  std::string advertise_address;                        // Network address advertised to peers.
  uint64_t interval_seconds = kDefaultIntervalSeconds;  // Registration heartbeat period in seconds.
};
struct MetricsOptions {
  static constexpr uint64_t kMinIntervalSeconds = 1, kMaxIntervalSeconds = 86400;
  static constexpr uint64_t kExternalReserveBytes = 16ULL << 20;  // Native worker stack and C libraries.
  // Bound one serialized snapshot including all RTCs, IO size buckets and escaped labels.
  static constexpr size_t kQueueSlots = 4, kMaxEncodedBytes = 512 << 10;
  static constexpr uint64_t kDefaultIntervalSeconds = 30;
  uint64_t interval_seconds = kDefaultIntervalSeconds;  // Seconds between aggregated reports.
  uint64_t timeout_ms = 2000;                           // Deadline for one upload in milliseconds.
  std::string remote_write_url;                         // Prometheus remote-write destination.
  std::string cluster = "default";                      // Cluster label for exported series.
  std::string node;                                     // Node label for exported series.
  std::string bearer_token_file;                        // File containing the optional bearer token.
  std::string ca_file;                                  // CA certificate path for TLS verification.
};
struct HandleCacheOptions {
  static constexpr uint32_t kMaxOpenHandles = 131072;  // One handle per 64 MiB Chunk on an 8 TiB disk.
  static constexpr uint32_t kDefaultFileHandles = 256;
  static constexpr uint32_t kMaxFileHandles = 65536;
  uint32_t max_open_handles = kDefaultFileHandles;  // Maximum cached physical objects, including pinned opens.
};
struct MetadataOptions {
  static constexpr size_t kMaxRecords = 10000000;
  size_t max_records = kMaxRecords;  // Maximum admitted local Chunk records.
  uint64_t max_bytes = 64ULL << 20;  // Memory budget for local metadata in bytes.
};
struct ChunkStoreOptions {
  static constexpr uint64_t kWriteSeqReservationSize = uint64_t{1} << 40;
  static constexpr size_t kMaxIoBatchPages = 256;
  uint64_t max_chunk_bytes =
      kytestore::client::ChunkCreateProfile::kDefaultCapacityBytes;  // Default maximum logical Chunk size in bytes.
  uint64_t tail_cache_bytes = 64ULL << 20;                           // Budget for cached tail pages in bytes.
  unsigned stop_writing_capacity_rate = 90;                          // Percent of usable physical capacity.
  static constexpr bool ValidStopWritingCapacityRate(uint64_t rate) { return rate >= 1 && rate <= 100; }
};
struct RpcConnectionResources {
  static constexpr uint64_t kSocketBytes =
      KYTESTORE_DATA_SOCKET_ALLOWANCE_BYTES;                // Estimated kernel and transport bytes per open socket.
  static constexpr uint64_t kMaxCachedBytes = 32ULL << 20;  // Maximum idle handler stack bytes per RTC owner.
  static constexpr uint64_t kCacheLifetimeUs = 1'000'000;   // Maximum time to retain a disconnected handler.
  uint32_t max_connections = 200000;  // Maximum open data sockets per CS, including peers awaiting their disk bind.
  uint64_t stack_bytes =
      KYTESTORE_DATA_CONNECTION_STACK_BYTES;  // Virtual bytes per data-handler stack outside managed memory.
  uint64_t rdma_buffer_budget_bytes = 64ULL
                                      << 20;  // Budget for RDMA stream slabs and locally registered storage pages.
  uint64_t fd_ceiling = UINT64_MAX;  // First descriptor reserved for other work, derived from the soft NOFILE limit.
  bool Valid() const { return max_connections && RuntimeDefaults::ValidFiberStackBytes(stack_bytes); }
};
struct PhotonChunkServerOptions {
  std::vector<unsigned> rtc_cpus;  // CPU assignments in negotiated worker order. Empty for embedded single-RTC use.
  kytestore::ChunkListenerMode listen_mode = kytestore::ChunkListenerMode::Tcp;  // Enabled data listeners on this disk.
  uint16_t rdma_port = 0;                           // Separate RDMA port; zero asks RDMA CM for an available port.
  kytestore::wire::rdma::QueuePairOptions rdma_qp;  // Per-connection policy for native RDMA data placement.
  static constexpr uint64_t kDefaultMetricsSampleEvery = 64, kMaxMetricsSampleEvery = 1000000;
  // Fixed startup resource limits, separate from online admission settings.
  RpcConnectionResources connections;                          // Startup resource allowances for the data listener.
  uint64_t metrics_sample_every = kDefaultMetricsSampleEvery;  // 0: timing disabled, 1: all, N: probability 1/N.
  uint64_t request_timeout_us = 5000000;                       // Request deadline in microseconds.
  uint64_t rejected_drain_timeout_us = 250000;                 // Budget in microseconds for draining a rejected frame.
  ReadMergeOptions read_merge;                                 // Per-request physical IO policy for sparse Chunk reads.
  kyte::AdmissionConfig admission;                             // Per-class rate and in-flight limits.
  uint64_t admission_byte_ceiling = UINT64_MAX;                // Startup ceiling for online changes.
  std::string listen_address = "127.0.0.1";                    // Address to bind for frontend RPCs.
  // Host identity and mounted disk identity used in Append responses.
  std::string node_id;  // Stable node identity verified at connection bind.
  std::string disk_id;  // Stable disk identity verified at connection bind.
};
struct ChunkRepairOptions {
  static constexpr size_t kMaxAttemptsPerSourceSet = 8;
  static constexpr size_t kMaxSourceSetsPerJob = 9;
  static constexpr size_t kMaxWindowPages = 4096;
  static constexpr size_t kMaxInflightSourceBytes = KYTESTORE_CHUNK_IO_LIMIT;
  static constexpr uint64_t kViewLifetimeUs = 60000000;
  size_t window_pages = 1024;        // Maximum pages transferred per repair window.
  uint32_t io_mib_per_second = 128;  // Shared by scrub, incoming replicas, donor reads and target IO.
  static constexpr size_t kMaxScrubPages = 64, kDirectorySlotsPerTick = 64;
  uint64_t scrub_interval_us = 10000;     // Zero pauses the sweep.
  size_t scrub_pages = 8;                 // Page budget per scrub iteration.
  uint64_t retry_interval_us = 30000000;  // Minimum delay between sweeps of failed repairs.
  size_t attempts_per_source_set = 3;     // Includes the initial attempt.
  constexpr bool ValidSourceAttempts() const {
    return attempts_per_source_set >= 1 && attempts_per_source_set <= kMaxAttemptsPerSourceSet;
  }
};
struct ChunkServerAdminOptions {
  static constexpr size_t kMaxConnections = 16;
  size_t max_connections = 4;               // Maximum concurrent administrative connections.
  uint64_t timeout_us = 1000000;            // Administrative request deadline in microseconds.
  uint64_t min_accept_interval_us = 10000;  // Minimum time between accepted connections in microseconds.
};
struct ChunkMetaCheckpointOptions {
  static constexpr size_t kMaxBatchRecords = 65536;
  static constexpr size_t kDeltaBytes = 4ULL << 20;
  uint64_t interval_us = 60000000;  // Desired checkpoint interval in microseconds.
  size_t batch_records = 256;       // Maximum records gathered per snapshot batch.
};
struct JournalOptions {
  static constexpr uint64_t kBacklogSegments = 32;
  static constexpr uint64_t kMaxRecords = 10000000;
  // Maximum lifecycle records in one segment. Rotation only switches journal files.
  std::uint64_t max_segment_records = 65536;  // 256 MiB of lifecycle operations.
  bool owner_io = false;                      // Partitioned disks submit lifecycle IO on the owning RTC.
};
enum class ChunkIoEngine { Automatic, SpdkAio, SpdkUring, PhotonUring };
struct SpdkChunkOptions {
  static constexpr uint32_t kMaxIoDepth = 256;
  HandleCacheOptions handles{HandleCacheOptions::kMaxOpenHandles};  // Maximum open SPDK blobs on this disk.
  uint64_t handle_cache_bytes = 300ULL << 20;  // Demand-charged estimate of SPDK heap for open blobs, in bytes.
  uint64_t device_bytes = 128ULL << 20;        // Usable backing image size in bytes.
  uint64_t chunk_bytes = 0;   // Optional physical reservation override, rounded to allocation clusters.
  uint32_t memory_mib = 256;  // Memory reserved for SPDK in MiB.
  enum class Device { Malloc, Aio, Nvme } device = Device::Malloc;  // Backing device or image name.
  std::string address;                                              // Existing AIO image path, or PCI BDF for NVMe.
  // Set by the runner; bound to the spdk blob holding the Blobstore identity.
  std::string disk_id;            // Expected disk identity.
  std::string node_id;            // Expected owning node identity.
  uint32_t namespace_id = 1;      // NVMe namespace selector.
  bool format = false;            // Initialize a new spdk blobstore on this target.
  bool no_huge = true;            // NVMe requires registered device-accessible memory.
  uint32_t batch_pages = 64;      // Maximum pages per backend I/O batch.
  uint32_t max_inflight_io = 32;  // Maximum concurrent backend requests.
  // Network-held pages have a separate capacity, reserved in the process budget.
  uint32_t request_dma_mib = 128;  // Request DMA reservation in MiB.
  bool cache_dma_buffers = true;   // Retain released DMA buffers for reuse within the configured pools.
  bool aio_interrupts = false;     // Opt in to completion events on CPU-constrained AIO hosts.
  uint32_t idle_poll_us = 50;      // Idle polling delay in microseconds.
  int numa_node = -1;              // -1: allocate on the owner CPU's NUMA node/default policy.
  // Derived internally after reading the persistent partition table.
  unsigned partition = 0, partitions = 1, workers = 1;
};
}  // namespace kyte::v2::local
