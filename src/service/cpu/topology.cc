#include "service/cpu/topology.h"

#include <sched.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>

#include <algorithm>
#include <fstream>
#include <string_view>

#include "common/system_util.h"

namespace kyte::v2::local::cpu {
namespace fs = std::filesystem;

static bool Siblings(std::string_view list, std::vector<unsigned>& ids) {
  while (!list.empty()) {
    const auto comma = list.find(',');
    const auto range = list.substr(0, comma);
    const auto dash = range.find('-');
    uint64_t first, last;
    if (!kytestore::SystemUtil::ParseUnsigned(range.substr(0, dash), first)) return false;
    last = first;
    if (dash != range.npos && !kytestore::SystemUtil::ParseUnsigned(range.substr(dash + 1), last)) return false;
    if (first > last || last >= CPU_SETSIZE || (!ids.empty() && first <= ids.back())) return false;
    for (auto i = first; i <= last; ++i) ids.push_back(i);
    if (comma == list.npos) return true;
    list.remove_prefix(comma + 1);
  }
  return false;
}

// A partition and its parent block device may have no NUMA attributes. Follow the
// canonical sysfs path towards the PCI controller. Virtual filesystems often have no device.
int Topology::DeviceNode(const fs::path& device) {
  std::error_code error;
  auto path = fs::canonical(device, error);
  for (; !error && path.has_relative_path(); path = path.parent_path()) {
    int node;
    if (std::ifstream(path / "numa_node") >> node && node >= 0) return node;
    if (std::ifstream(path / "device/numa_node") >> node && node >= 0) return node;
  }
  return -1;
}

static int CpuNode(const fs::path& path) {
  std::error_code error;
  for (const auto& entry : fs::directory_iterator(path, error)) {
    const auto name = entry.path().filename().string();
    uint64_t node;
    if (name.starts_with("node") && kytestore::SystemUtil::ParseUnsigned(std::string_view(name).substr(4), node) &&
        node < 1024)
      return int(node);
  }
  return -1;
}

Result Topology::Discover(std::span<const unsigned> allowed, const fs::path& data_dir, Topology& out,
                          const fs::path& sys) {
  Topology result;
  struct stat device {};
  if (::stat(data_dir.c_str(), &device) == 0)
    result.preferred = DeviceNode(sys / "dev/block" /
                                  (std::to_string(major(device.st_dev)) + ":" + std::to_string(minor(device.st_dev))));
  const int current = ::sched_getcpu();
  cpu_set_t seen{};
  for (const auto id : allowed) {
    if (CPU_ISSET(id, &seen)) continue;
    auto& core = result.cores.emplace_back();
    const auto path = sys / "devices/system/cpu" / ("cpu" + std::to_string(id));
    core.node = CpuNode(path);
    std::string list;
    if (!(std::ifstream(path / "topology/thread_siblings_list") >> list) || !Siblings(list, core.siblings) ||
        !std::ranges::binary_search(core.siblings, id))
      return {Code::kInvalidArgument, "missing or invalid CPU sibling topology for CPU " + std::to_string(id)};
    for (auto sibling : core.siblings) {
      if (CPU_ISSET(sibling, &seen)) return {Code::kInvalidArgument, "overlapping CPU sibling lists"};
      CPU_SET(sibling, &seen);
      if (std::ranges::binary_search(allowed, sibling)) core.allowed.push_back(sibling);
      if (int(sibling) == current && result.preferred < 0) result.preferred = core.node;
    }
  }
  if (result.cores.empty()) return {Code::kInvalidArgument, "no allowed CPU"};
  out = std::move(result);
  return {};
}
}  // namespace kyte::v2::local::cpu
