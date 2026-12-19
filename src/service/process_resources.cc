#include "service/process_resources.h"

#include <linux/mempolicy.h>
#include <pthread.h>
#include <sys/resource.h>
#include <sys/stat.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <sstream>

#include "common/system_util.h"
#include "common/thread_placement.h"
#include "protocol/metadata_format.h"

namespace kyte::v2::local {
int ProcessResources::CpuNode(unsigned cpu) {
  const auto path = "/sys/devices/system/cpu/cpu" + std::to_string(cpu);
  std::error_code error;
  for (const auto& entry : std::filesystem::directory_iterator(path, error)) {
    const auto name = entry.path().filename().string();
    uint64_t node = 0;
    if (name.starts_with("node") && kytestore::SystemUtil::ParseUnsigned(std::string_view(name).substr(4), node))
      return node;
  }
  return -1;
}
std::optional<uint64_t> ProcessResources::CgroupMemoryLimit(const std::filesystem::path& root,
                                                            const std::filesystem::path& membership) {
  std::filesystem::path relative;
  std::ifstream groups(membership);
  std::string line;
  while (std::getline(groups, line)) {
    if (!line.starts_with("0::/")) continue;
    relative = std::filesystem::path(line.substr(3)).lexically_normal().relative_path();
    break;
  }
  // A container may see its own cgroup at the mount root or inherit a smaller limit from an ancestor.
  std::optional<uint64_t> limit;
  for (;;) {
    std::ifstream file(root / relative / "memory.max");
    std::string value;
    uint64_t bytes;
    if (file >> value && kytestore::SystemUtil::ParseUnsigned(value, bytes) && (!limit || bytes < *limit))
      limit = bytes;
    if (relative.empty()) return limit;
    relative = relative.parent_path();
  }
}
Result ProcessResources::InspectStorage(ChunkServerConfig& c) {
  namespace fs = std::filesystem;
  const auto data = fs::weakly_canonical(fs::absolute(c.disk_data_dir));
  const auto metadata = fs::weakly_canonical(fs::absolute(c.disk_meta_dir));
  const auto node = fs::weakly_canonical(fs::absolute(c.membership.node_config_dir));
  if (data == metadata || node == metadata || data == node)
    return {Code::kInvalidArgument, "use distinct directories for disk data, disk metadata and node config"};
  if (!fs::is_directory(data)) return {Code::kInvalidArgument, "disk-data-dir must be an existing directory"};
  if (c.StoresChunksInFiles()) {
    if (c.spdk.format && !fs::is_empty(data))
      return {Code::kConflict, "photon-uring initialization requires an empty directory"};
    if (!c.spdk.format && !fs::is_directory(data / ChunkServerConfig::kFileChunkDirectory))
      return {Code::kCorruption, "missing photon-uring chunk directory"};
  } else if (c.spdk.device == SpdkChunkOptions::Device::Aio) {
    struct stat st {};
    if (::lstat(c.spdk.address.c_str(), &st) != 0)
      return {kytestore::client::IoCode(errno), "stat AIO image: " + std::string(std::strerror(errno))};
    if (!S_ISREG(st.st_mode) || st.st_size < off_t(16 * RuntimeDefaults::kSpdkClusterBytes) || st.st_size % 4096 ||
        c.spdk.chunk_bytes > uint64_t(st.st_size))
      return {Code::kInvalidArgument, "AIO image must be a regular aligned file large enough for the chunk"};
    if (::access(c.spdk.address.c_str(), R_OK | W_OK)) return {Code::kIoError, "AIO image is not readable/writable"};
    c.spdk.device_bytes = st.st_size;
    c.origins["device-mib"] = ConfigOrigin::Derived;
  }
  if (fs::exists(metadata)) {
    if (!fs::is_directory(metadata)) return {Code::kInvalidArgument, "metadata path is not a directory"};
    if (::access(metadata.c_str(), R_OK | W_OK | X_OK)) return {Code::kIoError, "metadata directory is not accessible"};
    if (c.spdk.format)
      for (const auto& entry : fs::directory_iterator(metadata)) {
        const auto name = entry.path().filename().string();
        if (name == DiskIdentityFormat::kName || name.starts_with(ChunkMetaCheckpointFormat::kFilePrefix) ||
            name.starts_with("chunk_op_journal") || name.ends_with(".chunk"))
          return {Code::kInvalidArgument, "format-spdk requires a fresh metadata directory"};
      }
  } else {
    auto parent = fs::absolute(metadata).parent_path();
    while (!fs::exists(parent)) parent = parent.parent_path();
    if (!fs::is_directory(parent) || ::access(parent.c_str(), W_OK | X_OK))
      return {Code::kIoError, "metadata parent is not writable"};
  }
  return {};
}
Result ProcessResources::Inspect(ChunkServerConfig& c, ProcessResourceReport& report) try {
  ProcessResourceReport found;
  cpu_set_t allowed{};
  if (::sched_getaffinity(0, sizeof(allowed), &allowed)) return {Code::kIoError, "read CPU affinity"};
  for (unsigned cpu = 0; cpu < CPU_SETSIZE; ++cpu)
    if (CPU_ISSET(cpu, &allowed)) found.allowed_cpus.push_back(cpu);
  if (found.allowed_cpus.empty()) return {Code::kInvalidArgument, "no allowed CPU"};
  found.owner_cpu = c.placement.owner_cpu;
  if (found.owner_cpu < 0) {
    found.owner_cpu = ::sched_getcpu();
    if (found.owner_cpu < 0 || !CPU_ISSET(found.owner_cpu, &allowed)) found.owner_cpu = found.allowed_cpus.front();
  }
  if (found.owner_cpu >= CPU_SETSIZE || !CPU_ISSET(found.owner_cpu, &allowed))
    return {Code::kInvalidArgument, "owner CPU is outside allowed affinity"};
  found.numa_node = CpuNode(found.owner_cpu);
  if (c.placement.numa_node >= 0 && c.placement.numa_node != found.numa_node)
    return {Code::kInvalidArgument, "owner CPU does not belong to requested NUMA node"};
  found.helper_cpus = c.placement.helper_cpus;
  if (found.helper_cpus.empty()) {
    for (auto cpu : found.allowed_cpus)
      if (int(cpu) != found.owner_cpu && CpuNode(cpu) == found.numa_node) found.helper_cpus.push_back(cpu);
    if (found.helper_cpus.empty())
      for (auto cpu : found.allowed_cpus)
        if (int(cpu) != found.owner_cpu) found.helper_cpus.push_back(cpu);
    if (found.helper_cpus.empty()) {
      found.helper_cpus.push_back(found.owner_cpu);
      found.shared_cpu = true;
    }
  } else
    for (auto cpu : found.helper_cpus) {
      if (cpu >= CPU_SETSIZE || !CPU_ISSET(cpu, &allowed) || int(cpu) == found.owner_cpu)
        return {Code::kInvalidArgument, "helper CPUs must be allowed and exclude owner CPU"};
    }
  if (auto budget = c.placement.cpus) {
    if (budget > found.allowed_cpus.size()) return {Code::kInvalidArgument, "cpus exceeds allowed CPU affinity"};
    if (!c.placement.helper_cpus.empty() && found.helper_cpus.size() >= budget)
      return {Code::kInvalidArgument, "owner and helper CPUs exceed cpus"};
    if (budget == 1) {
      found.helper_cpus = {static_cast<unsigned>(found.owner_cpu)};
      found.shared_cpu = true;
    } else if (found.helper_cpus.size() >= budget) {
      found.helper_cpus.resize(budget - 1);
    }
  }
  struct rlimit files {};
  if (::getrlimit(RLIMIT_NOFILE, &files)) return {Code::kIoError, "read NOFILE limit"};
  found.fd_limit = files.rlim_cur;
  for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
    (void)entry;
    ++found.open_fds;
  }
  auto result = InspectStorage(c);
  if (!result.ok()) return result;
  // A data socket can consume a descriptor below this watermark. Keep room for listeners,
  // maintenance and the configured storage handle cache even when clients keep sockets open.
  const auto reserved = c.Maintenance().Fds() + c.fd_reserve + c.admin.max_connections +
                        (c.dashboard.port ? dashboard::Options::kHttpWorkers + 2 : 0) +
                        (c.StoresChunksInFiles() ? c.handles.max_open_handles : 0);
  found.required_fds = found.open_fds + reserved + 1;
  if (found.required_fds > found.fd_limit)
    return {Code::kInvalidArgument, "NOFILE cannot cover storage, listeners, connections and FD reserve"};
  c.rpc.connections.fd_ceiling = found.fd_limit - reserved;
  found.cgroup_memory_limit = CgroupMemoryLimit().value_or(0);
  if (found.cgroup_memory_limit && c.memory_plan.required_deployment_bytes > found.cgroup_memory_limit)
    return {Code::kInvalidArgument, "cgroup memory.max is below managed budget plus RSS headroom"};
  report = std::move(found);
  return {};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (const std::filesystem::filesystem_error& error) {
  return {kytestore::client::IoCode(error.code().value()), error.what()};
}

Result ProcessResources::Apply(const ChunkServerConfig& config, const ProcessResourceReport& report) {
  if (affinity_changed_) return {Code::kConflict, "process resources already applied"};
  if (::sched_getaffinity(0, sizeof(original_cpus_), &original_cpus_))
    return {Code::kIoError, "capture owner affinity"};
  cpu_set_t owner{};
  CPU_ZERO(&owner);
  CPU_SET(report.owner_cpu, &owner);
  if (::sched_setaffinity(0, sizeof(owner), &owner)) return {Code::kIoError, "bind owner CPU"};
  affinity_changed_ = true;
  if (config.placement.numa_node >= 0) {
    if (::syscall(SYS_get_mempolicy, &original_policy_, original_nodes_.data(), 1024, nullptr, 0) < 0)
      return {kytestore::client::IoCode(errno), "read NUMA policy: " + std::string(std::strerror(errno))};
    decltype(original_nodes_) nodes{};
    nodes[report.numa_node / (8 * sizeof(unsigned long))] |= 1UL << (report.numa_node % (8 * sizeof(unsigned long)));
    if (::syscall(SYS_set_mempolicy, MPOL_BIND, nodes.data(), 1024) < 0)
      return {kytestore::client::IoCode(errno), "bind NUMA memory: " + std::string(std::strerror(errno))};
    numa_changed_ = true;
  }
  kytestore::ThreadPlacement::Configure(report.helper_cpus);
  helpers_configured_ = true;
  ::pthread_setname_np(::pthread_self(), "kyte-owner");
  return {};
}
ProcessResources::~ProcessResources() {
  if (helpers_configured_) kytestore::ThreadPlacement::Reset();
  if (numa_changed_) ::syscall(SYS_set_mempolicy, original_policy_, original_nodes_.data(), 1024);
  if (affinity_changed_) ::sched_setaffinity(0, sizeof(original_cpus_), &original_cpus_);
}
std::string ProcessResources::Describe(const ProcessResourceReport& r) {
  std::ostringstream out;
  out << "resources owner_cpu=" << r.owner_cpu << " numa_node=" << r.numa_node << " helper_cpus=";
  for (size_t i = 0; i < r.helper_cpus.size(); ++i) out << (i ? "," : "") << r.helper_cpus[i];
  out << " shared_cpu=" << r.shared_cpu << " fd_limit=" << r.fd_limit << " required_fds=" << r.required_fds
      << " cgroup_memory_limit=" << r.cgroup_memory_limit << '\n';
  return out.str();
}
}  // namespace kyte::v2::local
