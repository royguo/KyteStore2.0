#include "service/cpu/reservation.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <utility>

namespace kyte::v2::local::cpu {
struct LockFile {
  int fd = -1;  // Scoped during planning. Ownership transfers only after every byte has been locked.
  ~LockFile() {
    if (fd >= 0) ::close(fd);
  }

  static Result Error(const std::string& operation) {
    const int e = errno;
    return {kytestore::client::IoCode(e), operation + ": " + std::strerror(e)};
  }

  Result Open(const std::string& path, bool create) {
    fd = ::open(path.c_str(), O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK | (create ? O_RDWR | O_CREAT : O_RDONLY), 0600);
    if (fd < 0) {
      if (!create && errno == ENOENT) return {};
      return Error("open CPU lock file " + path);
    }
    struct stat info {};
    if (::fstat(fd, &info)) return Error("stat CPU lock file");
    if (!S_ISREG(info.st_mode)) return {Code::kInvalidArgument, "CPU lock file must be a regular file"};
    return {};
  }

  // flock serializes startup only. Linux OFD byte-range locks survive the end of
  // that critical section and cannot be dropped by closing an unrelated descriptor.
  Result Gate(int operation) const {
    while (::flock(fd, operation) < 0)
      if (errno != EINTR) return Error("serialize CPU placement");
    return {};
  }

  Result Plan(const Topology& topology, const Request& request, Placement& out) const {
    Occupancy used{};
    if (fd >= 0) {
      for (const auto& core : topology.cores) {
        for (auto cpu : core.siblings) {
          struct flock query {};
          query.l_type = F_WRLCK;
          query.l_start = cpu;
          query.l_len = 1;
          if (::fcntl(fd, F_OFD_GETLK, &query) < 0) return Error("inspect CPU reservation");
          if (query.l_type == F_WRLCK) used[cpu] = Use::Rtc;
          if (query.l_type == F_RDLCK) used[cpu] = Use::Helper;
        }
      }
    }
    return Placement::Plan(topology, request, used, out);
  }

  Result Claim(const Topology& topology, const Placement& selected, bool smt) const {
    for (const auto& core : topology.cores) {
      const bool rtc =
          std::ranges::any_of(selected.workers, [&](auto id) { return std::ranges::binary_search(core.allowed, id); });
      if (!rtc &&
          std::ranges::none_of(selected.helpers, [&](auto id) { return std::ranges::binary_search(core.allowed, id); }))
        continue;
      // Include siblings hidden by this CS's cpuset. Another disk process may see
      // a disjoint set of logical CPUs that are on the very same physical core.
      for (auto cpu : core.siblings) {
        if (smt && rtc && std::ranges::find(selected.workers, cpu) == selected.workers.end()) continue;
        struct flock lock {};
        lock.l_type = rtc ? F_WRLCK : F_RDLCK;
        lock.l_start = cpu;
        lock.l_len = 1;
        if (::fcntl(fd, F_OFD_SETLK, &lock) < 0) return Error("reserve CPU " + std::to_string(cpu));
      }
    }
    return {};
  }
};

Reservation::~Reservation() {
  if (fd_ >= 0) ::close(fd_);
}

Result Reservation::Preview(const std::string& path, const Topology& topology, const Request& request, Placement& out) {
  LockFile file;
  auto s = file.Open(path, false);
  return s.ok() ? file.Plan(topology, request, out) : s;
}

Result Reservation::Acquire(const std::string& path, const Topology& topology, const Request& request, Placement& out) {
  if (fd_ >= 0) return {Code::kConflict, "CPU reservation already active"};
  if (request.up_to) return {Code::kInvalidArgument, "claim requires the exact preflight RTC count"};
  LockFile file;
  auto s = file.Open(path, true);
  if (!s.ok()) return s;
  s = file.Gate(LOCK_EX);
  if (!s.ok()) return s;
  Placement selected;
  s = file.Plan(topology, request, selected);
  if (!s.ok()) return s;
  s = file.Claim(topology, selected, request.smt);
  if (!s.ok()) return s;
  s = file.Gate(LOCK_UN);
  if (!s.ok()) return s;
  fd_ = std::exchange(file.fd, -1);
  out = std::move(selected);
  return {};
}
}  // namespace kyte::v2::local::cpu
