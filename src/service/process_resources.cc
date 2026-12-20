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
#include "service/partition/layout.h"

namespace kyte::v2::local {
static cpu::Request CpuRequest(const ServerPlacementOptions& options) {
  return {options.owner_cpu, options.numa_node, options.helper_cpus, options.rtc_smt, options.rtc_workers};
}

static void PublishPlacement(ProcessResourceReport& report, cpu::Placement plan, unsigned budget) {
  // Reserve the entire helper core even when the configured budget admits only one of its SMT threads.
  if (budget && plan.helpers.size() + plan.workers.size() > budget) plan.helpers.resize(budget - plan.workers.size());
  report.rtc_cpus = std::move(plan.workers);
  report.owner_cpu = plan.owner;
  report.numa_node = plan.node;
  report.helper_cpus = std::move(plan.helpers);
  report.sibling_busy = plan.sibling_busy;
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
Result ProcessResources::InspectStorage(ChunkServerConfig& c, unsigned available_workers) {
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
  if (auto r = DiskLayout::Inspect(c, available_workers); !r.ok()) return r;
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
  const auto& policy = c.placement;
  if (policy.cpus > found.allowed_cpus.size()) return {Code::kInvalidArgument, "cpus exceeds allowed CPU affinity"};
  if (policy.cpus && policy.cpus <= policy.rtc_workers)
    return {Code::kInvalidArgument, "cpus must allow separate RTC and shared helper cores"};
  auto status = cpu::Topology::Discover(found.allowed_cpus, c.disk_data_dir, found.topology);
  if (!status.ok()) return status;
  if (policy.numa_node >= 0) {
    if (!std::filesystem::is_directory("/sys/devices/system/node/node" + std::to_string(policy.numa_node)))
      return {Code::kInvalidArgument, "requested NUMA node does not exist"};
    found.topology.preferred = policy.numa_node;
  }
  if (policy.cpus && policy.helper_cpus.size() + policy.rtc_workers > policy.cpus)
    return {Code::kInvalidArgument, "owner and helper CPUs exceed cpus"};
  // The CPU budget counts logical CPUs. Preview the actual physical cores (including reservations
  // held by other disks) before deriving the final SPDK and admission budgets. An explicit count
  // is always strict, as is Apply if another process claims a core between preview and startup.
  cpu::Placement plan;
  auto request = CpuRequest(policy);
  const auto origin = c.origins.find("rtc-workers");
  request.up_to = origin != c.origins.end() && origin->second == ConfigOrigin::Derived;
  if (request.up_to) {
    status = cpu::Reservation::Preview(policy.cpu_lock_file, found.topology, request, plan);
    if (!status.ok()) return status;
  }
  status = InspectStorage(c, request.up_to ? plan.workers.size() : policy.rtc_workers);
  if (!status.ok()) return status;
  if (plan.workers.size() != policy.rtc_workers) {
    status = cpu::Reservation::Preview(policy.cpu_lock_file, found.topology, CpuRequest(policy), plan);
    if (!status.ok()) return status;
  }
  PublishPlacement(found, std::move(plan), policy.cpus);
  struct rlimit files {};
  if (::getrlimit(RLIMIT_NOFILE, &files)) return {Code::kIoError, "read NOFILE limit"};
  found.fd_limit = files.rlim_cur;
  for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
    (void)entry;
    ++found.open_fds;
  }
  // A data socket can consume a descriptor below this watermark. Keep room for listeners,
  // maintenance and the configured storage handle cache even when clients keep sockets open.
  constexpr unsigned kCpuLockFds = 1;
  // One event engine per extra VCPU and enough descriptors for one SDK
  // lane to reach the complete set of workers, including the primary.
  constexpr unsigned kEventFdsPerWorker = 3;
  const auto reserved = 12ULL * (c.partitions - 1) + kCpuLockFds + kEventFdsPerWorker * (policy.rtc_workers - 1) +
                        c.Maintenance().Fds() + c.fd_reserve + c.admin.max_connections +
                        (c.dashboard.port ? dashboard::Options::kHttpWorkers + 2 : 0) +
                        (c.StoresChunksInFiles() ? c.handles.max_open_handles : 0);
  found.required_fds = found.open_fds + reserved + policy.rtc_workers;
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

Result ProcessResources::Apply(const ChunkServerConfig& config, ProcessResourceReport& report) {
  if (affinity_changed_) return {Code::kConflict, "process resources already applied"};
  if (::sched_getaffinity(0, sizeof(original_cpus_), &original_cpus_))
    return {Code::kIoError, "capture owner affinity"};
  if (size_t(CPU_COUNT(&original_cpus_)) != report.allowed_cpus.size() ||
      std::ranges::any_of(report.allowed_cpus, [&](auto id) { return !CPU_ISSET(id, &original_cpus_); }))
    return {Code::kConflict, "CPU affinity changed during preflight"};
  cpu::Placement plan;
  auto status =
      reservation_.Acquire(config.placement.cpu_lock_file, report.topology, CpuRequest(config.placement), plan);
  if (!status.ok()) return status;
  cpu_set_t owner{};
  CPU_ZERO(&owner);
  CPU_SET(plan.owner, &owner);
  if (::sched_setaffinity(0, sizeof(owner), &owner)) return {Code::kIoError, "bind owner CPU"};
  affinity_changed_ = true;
  if (config.placement.numa_node >= 0) {
    if (plan.node < 0) return {Code::kInvalidArgument, "cannot resolve NUMA memory policy"};
    if (::syscall(SYS_get_mempolicy, &original_policy_, original_nodes_.data(), 1024, nullptr, 0) < 0)
      return {kytestore::client::IoCode(errno), "read NUMA policy: " + std::string(std::strerror(errno))};
    decltype(original_nodes_) nodes{};
    nodes[plan.node / (8 * sizeof(unsigned long))] |= 1UL << (plan.node % (8 * sizeof(unsigned long)));
    if (::syscall(SYS_set_mempolicy, MPOL_BIND, nodes.data(), 1024) < 0)
      return {kytestore::client::IoCode(errno), "bind NUMA memory: " + std::string(std::strerror(errno))};
    numa_changed_ = true;
  }
  PublishPlacement(report, std::move(plan), config.placement.cpus);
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
  out << " rtc_cpus=";
  for (size_t i = 0; i < r.rtc_cpus.size(); ++i) out << (i ? "," : "") << r.rtc_cpus[i];
  out << " preferred_numa_node=" << r.topology.preferred << " rtc_sibling_busy=" << r.sibling_busy
      << " fd_limit=" << r.fd_limit << " required_fds=" << r.required_fds
      << " cgroup_memory_limit=" << r.cgroup_memory_limit << '\n';
  return out.str();
}
}  // namespace kyte::v2::local
