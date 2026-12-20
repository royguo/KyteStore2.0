#pragma once
#include <sched.h>

#include <array>
#include <filesystem>
#include <optional>

#include "service/chunkserver_config.h"
#include "service/cpu/reservation.h"
namespace kyte::v2::local {
struct ProcessResourceReport {
  std::vector<unsigned> rtc_cpus;      // RTC index to CPU ID in binding order.
  int owner_cpu = -1;                  // CPU selected for the storage owner.
  int numa_node = -1;                  // NUMA node selected for placement.
  std::vector<unsigned> allowed_cpus;  // Logical CPUs permitted to this process.
  std::vector<unsigned> helper_cpus;   // CPUs available for helper threads.
  uint64_t fd_limit = 0;               // Process descriptor limit.
  uint64_t open_fds = 0;               // Descriptors open at inspection.
  uint64_t required_fds = 0;           // Projected descriptor requirement.
  uint64_t cgroup_memory_limit = 0;    // Detected cgroup memory limit in bytes.
  bool sibling_busy = false;           // Another RTC already held a sibling at allocation time.
  cpu::Topology topology;              // Host topology snapshot and NUMA preference used for reservation.
};

class ProcessResources {
 public:
  ProcessResources() = default;
  ~ProcessResources();
  ProcessResources(const ProcessResources&) = delete;
  ProcessResources& operator=(const ProcessResources&) = delete;
  // Read-only: no disk formatting, directory creation or affinity changes.
  static Result Inspect(ChunkServerConfig&, ProcessResourceReport&);
  // Smallest visible cgroup v2 memory.max in bytes, or empty when no finite limit is available.
  static std::optional<uint64_t> CgroupMemoryLimit(const std::filesystem::path& root = "/sys/fs/cgroup",
                                                   const std::filesystem::path& membership = "/proc/self/cgroup");
  static std::string Describe(const ProcessResourceReport&);
  // Recheck host reservations under lock. Concurrent CS launches can change the preflight selection.
  Result Apply(const ChunkServerConfig&, ProcessResourceReport&);

 private:
  cpu::Reservation reservation_;  // Holds the RTC and helper cores until affinity is restored.
  static Result InspectStorage(ChunkServerConfig&, unsigned available_workers);
  cpu_set_t original_cpus_{};
  bool affinity_changed_ = false, numa_changed_ = false, helpers_configured_ = false;
  int original_policy_ = 0;
  std::array<unsigned long, 1024 / (8 * sizeof(unsigned long))> original_nodes_{};
};
}  // namespace kyte::v2::local
