#pragma once
#include <filesystem>
#include <span>
#include <vector>

#include "chunkserver/chunk_result.h"

namespace kyte::v2::local::cpu {
struct Core {
  int node = -1;                   // NUMA node, or -1 when sysfs exposes no node.
  std::vector<unsigned> siblings;  // All logical IDs of this core, including threads outside this process's cpuset.
  std::vector<unsigned> allowed;   // Ascending subset of siblings available to this CS.
};

struct Topology {
  std::vector<Core> cores;  // Ordered by the lowest allowed logical CPU on each physical core.
  int preferred = -1;       // Device NUMA node, falling back to the node of the CPU running startup.

  static Result Discover(std::span<const unsigned> allowed, const std::filesystem::path& data_dir, Topology& out,
                         const std::filesystem::path& sys = "/sys");
  static int DeviceNode(const std::filesystem::path& device);
};
}  // namespace kyte::v2::local::cpu
