#pragma once

#include <dirent.h>
#if defined(__GLIBC__)
#include <malloc.h>
#endif
#include <sched.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <fstream>

#include "kytestore/cpp/status.h"

namespace kytestore::process {
// Optional Linux process isolation for applications that own their entire process.
// Zero leaves a dimension unchanged. Set once before starting the SDK or any other threads.
// The address-space ceiling includes executable mappings, stacks and allocator overhead.
struct Limits {
  uint32_t cpu_cores = 0;     // Number of logical CPUs in the inherited affinity mask.
  uint64_t memory_bytes = 0;  // Hard address-space limit in bytes. Can only be lowered.
};

inline bool SingleThreaded() {
  auto* dir = opendir("/proc/self/task");
  if (!dir) return false;
  unsigned count = 0;
  while (auto* entry = readdir(dir))
    if (entry->d_name[0] != '.') ++count;
  closedir(dir);
  return count == 1;
}

inline Status SetLimits(Limits limits) {
  constexpr uint64_t kMiB = 1ULL << 20;
  if (!limits.cpu_cores && !limits.memory_bytes) return {};
  if (limits.memory_bytes && limits.memory_bytes < 256 * kMiB)
    return {KYTESTORE_INVALID_ARGUMENT, "process limit needs at least 256 MiB of address space"};
  if (!SingleThreaded()) return {KYTESTORE_BUSY, "set process limits before starting any threads"};
  struct rlimit space {};
  if (limits.memory_bytes) {
    if (getrlimit(RLIMIT_AS, &space)) return {KYTESTORE_IO_ERROR, "cannot read RLIMIT_AS"};
    space.rlim_cur = space.rlim_max = std::min<rlim_t>(space.rlim_cur, limits.memory_bytes);
    std::ifstream usage("/proc/self/statm");
    uint64_t pages = 0;
    if (!(usage >> pages) || space.rlim_cur <= pages * sysconf(_SC_PAGESIZE) + 64 * kMiB)
      return {KYTESTORE_OUT_OF_MEMORY, "address space too small for process and runtime"};
  }
  cpu_set_t initial, selected;
  if (limits.cpu_cores) {
    if (sched_getaffinity(0, sizeof(initial), &initial)) return {KYTESTORE_IO_ERROR, "cannot read CPU affinity"};
    CPU_ZERO(&selected);
    // Start where Linux placed this process. Co-located owners should not all
    // be forced onto the first CPU of their inherited affinity mask.
    int start = std::max(0, sched_getcpu());
    uint32_t count = 0;
    for (int offset = 0; offset < CPU_SETSIZE && count < limits.cpu_cores; ++offset) {
      int i = (start + offset) % CPU_SETSIZE;
      if (CPU_ISSET(i, &initial)) {
        CPU_SET(i, &selected);
        ++count;
      }
    }
    if (sched_setaffinity(0, sizeof(selected), &selected)) return {KYTESTORE_IO_ERROR, "cannot restrict CPU affinity"};
  }
  if (limits.memory_bytes && setrlimit(RLIMIT_AS, &space)) {
    if (limits.cpu_cores) sched_setaffinity(0, sizeof(initial), &initial);
    return {KYTESTORE_IO_ERROR, "cannot lower RLIMIT_AS"};
  }
#if defined(__GLIBC__)
  // A glibc thread arena can reserve 64 MiB of virtual space even for tiny
  // allocations. Cap arenas only when the host explicitly opts into RLIMIT_AS.
  if (limits.memory_bytes)
    mallopt(M_ARENA_MAX, static_cast<int>(std::clamp<uint64_t>(space.rlim_cur / (256 * kMiB), 1, 8)));
#endif
  return {};
}

inline Limits Available() {
  // The kernel enforces inherited limits. Use visible cgroup v2 bounds as extra sizing hints.
  cpu_set_t set;
  uint32_t cpus = sched_getaffinity(0, sizeof(set), &set) == 0 ? CPU_COUNT(&set) : 1;
  struct rlimit space {};
  uint64_t bytes = getrlimit(RLIMIT_AS, &space) == 0 ? space.rlim_cur : RLIM_INFINITY;
  uint64_t quota, period, ram;
  if (std::ifstream("/sys/fs/cgroup/cpu.max") >> quota >> period && period)
    cpus = std::min<uint64_t>(cpus, std::max<uint64_t>(1, quota / period));
  if (std::ifstream("/sys/fs/cgroup/memory.max") >> ram) bytes = std::min(bytes, ram);
  return {cpus, bytes};
}

}  // namespace kytestore::process
