#pragma once
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "chunkserver/chunk_result.h"
#include "common/dashboard.h"
#include "service/chunkserver_options.h"
#include "service/metrics_types.h"

namespace kytestore::config {
class Registry;
}
namespace kyte::v2::local {
enum class ConfigOrigin { Default, File, Environment, CommandLine, Derived, Runtime };
struct ServerMemoryPlan {
  uint64_t external_bytes = 0;             // Bytes reserved for external runtime work.
  uint64_t control_stack_bytes = 0;        // Bytes charged for control coroutine stacks.
  uint64_t fixed_bytes = 0;                // Managed startup reservations and request workspace in bytes.
  uint64_t required_deployment_bytes = 0;  // Minimum deployment allowance including headroom in bytes.
};
struct ChunkServerConfig {
  static constexpr char kAioImageName[] = "device.img";
  static constexpr char kFileChunkDirectory[] = "chunks";
  std::string disk_data_dir;                           // Directory containing this disk's data image.
  std::string disk_meta_dir;                           // Directory containing this disk's journal and checkpoints.
  std::string mock_repair_topology;                    // Optional fixture providing repair authority.
  uint16_t port = 0;                                   // Frontend RPC listening port.
  uint16_t admin_port = 0;                             // Administrative HTTP listening port.
  dashboard::Options dashboard;                        // Optional independent read-only process listener.
  PhotonChunkServerOptions rpc;                        // RPC transport and admission limits.
  ChunkServerAdminOptions admin;                       // Administrative listener limits.
  MetricsOptions metrics;                              // Local sampling and remote reporting configuration.
  MembershipOptions membership;                        // Service registration and heartbeat configuration.
  ChunkStoreOptions store;                             // Chunk capacity and write admission policy.
  ChunkRepairOptions repair;                           // Background repair and scrub limits.
  MetadataOptions metadata;                            // Local metadata admission budget.
  ChunkMetaCheckpointOptions chunk_meta_checkpoint;    // Chunk metadata checkpoint policy.
  JournalOptions journal;                              // Journal segmentation policy.
  ChunkIoEngine io_engine = ChunkIoEngine::Automatic;  // Selected storage I/O backend.
  SpdkChunkOptions spdk{.device = SpdkChunkOptions::Device::Aio};  // SPDK backend initialization parameters.
  HandleCacheOptions handles = spdk.handles;  // Resolved slot limit for the selected storage backend.
  ServerMemoryOptions memory;                 // Process memory constraints.
  ServerPlacementOptions placement;           // CPU affinity and NUMA placement.
  uint64_t fiber_stack_bytes = RuntimeDefaults::kFiberStackBytes;  // Stack bytes per storage coroutine.
  uint64_t fd_reserve = 64;                                        // Descriptors held in reserve at startup.
  uint64_t recovery_io_timeout_us =
      RuntimeDefaults::kRecoveryIoTimeoutUs;                 // Budget for one startup recovery I/O in microseconds.
  bool check_only = false;                                   // Validate the configuration and exit.
  std::map<std::string, ConfigOrigin, std::less<>> origins;  // Source of each resolved option for diagnostics.
  std::shared_ptr<const kytestore::config::Snapshot>
      startup;                   // Redacted inputs and defaults retained across live updates.
  ServerMemoryPlan memory_plan;  // Derived process and deployment memory charges.
  bool StoresChunksInFiles() const { return io_engine == ChunkIoEngine::PhotonUring; }
  MaintenanceSchedule Maintenance() const {
    return MaintenanceSchedule::Host(chunk_meta_checkpoint.interval_us, metrics.interval_seconds,
                                     !StoresChunksInFiles(), repair.scrub_interval_us, membership.interval_seconds);
  }
};
struct ProcessResourceReport {
  int owner_cpu = -1;                  // CPU selected for the storage owner.
  int numa_node = -1;                  // NUMA node selected for placement.
  std::vector<unsigned> allowed_cpus;  // Logical CPUs permitted to this process.
  std::vector<unsigned> helper_cpus;   // CPUs available for helper threads.
  uint64_t fd_limit = 0;               // Process descriptor limit.
  uint64_t open_fds = 0;               // Descriptors open at inspection.
  uint64_t required_fds = 0;           // Projected descriptor requirement.
  uint64_t cgroup_memory_limit = 0;    // Detected cgroup memory limit in bytes.
  bool shared_cpu = false;             // Owner CPU is shared with other permitted work.
};
class ChunkServerConfigLoader {
 public:
  using Environment = std::function<std::optional<std::string>(std::string_view)>;
  static Result Parse(std::span<const std::string_view> arguments, ChunkServerConfig& output,
                      const Environment& environment = ReadEnvironment);
  static Result Validate(ChunkServerConfig& config);
  static Result AssignOnline(ChunkServerConfig&, std::string_view key, std::string_view value, bool host, bool metrics);
  static std::string OnlineText(const ChunkServerConfig&, bool host, bool metrics);
  static Result ValidateOnline(const ChunkServerConfig&);
  static std::vector<dashboard::Setting> Settings(const ChunkServerConfig&);
  static std::string Describe(const ChunkServerConfig& config);
  static std::string Usage();
  static std::string_view BackendName(const ChunkServerConfig& config);
  static std::optional<std::string> ReadEnvironment(std::string_view name);

 private:
  static constexpr std::pair<ChunkIoEngine, std::string_view> kIoEngines[] = {
      {ChunkIoEngine::Automatic, "auto"},
      {ChunkIoEngine::SpdkAio, "spdk-aio"},
      {ChunkIoEngine::SpdkUring, "spdk-uring"},
      {ChunkIoEngine::PhotonUring, "photon-uring"}};
  static std::string_view IoEngineName(ChunkIoEngine engine);
  enum class Key;
  struct Option;
  static std::span<const Option> Options();
  static void Register(kytestore::config::Registry&, ChunkServerConfig&, Result&);
  static Result Assign(ChunkServerConfig&, Key, std::string_view);
  static Result ResolveStorage(ChunkServerConfig&);
  static bool IsOnline(Key, bool host, bool metrics);
  static std::string Value(const ChunkServerConfig&, Key);
};
// Backend entry validation is shared by the host and direct ChunkFS users.
class SpdkOptionsValidator {
 public:
  static Result Validate(const SpdkChunkOptions&, bool require_disk_identity = true);
  static uint64_t ReservationBytes(const SpdkChunkOptions&);
  static uint64_t LogicalCapacity(const SpdkChunkOptions&);
};
}  // namespace kyte::v2::local
