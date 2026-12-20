#include <signal.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>

#include "service/cpu/reservation.h"

namespace kytestore::tests::cpu_placement {
using namespace kyte::v2::local;
using namespace kyte::v2::local::cpu;
namespace fs = std::filesystem;

static Topology Host() {
  Topology t;
  t.preferred = 1;
  for (unsigned i = 0; i < 6; ++i) t.cores.push_back({int(i / 3), {i, i + 8}, {i, i + 8}});
  return t;
}

static void Discovery(const fs::path& root) {
  const auto sys = root / "sys";
  const auto controller = sys / "devices/pci";
  const auto partition = controller / "block/nvme0n1/nvme0n1p1";
  fs::create_directories(partition);
  std::ofstream(controller / "numa_node") << "3\n";
  assert(Topology::DeviceNode(partition) == 3 && Topology::DeviceNode(root / "absent") == -1);
  struct stat disk {};
  assert(::stat(root.c_str(), &disk) == 0);
  fs::create_directories(sys / "dev/block");
  const auto dev = std::to_string(major(disk.st_dev)) + ":" + std::to_string(minor(disk.st_dev));
  fs::create_directory_symlink(fs::absolute(partition), sys / "dev/block" / dev);
  const auto path = sys / "devices/system/cpu/cpu3";
  fs::create_directories(path / "topology");
  fs::create_directory(path / "node2");
  const auto list = path / "topology/thread_siblings_list";
  const unsigned allowed[] = {3, 7};
  Topology t;
  for (const char* invalid : {"", "1-2", "3,", "3-1", "3,2", "3-1024", "3,x"}) {
    std::ofstream(list) << invalid;
    assert(Topology::Discover(allowed, root, t, sys).code == Code::kInvalidArgument);
  }
  std::ofstream(list) << "1-3,7\n";
  assert(Topology::Discover(allowed, root, t, sys).ok());
  assert(t.preferred == 3);  // Disk locality wins even when its own CPUs are outside our cpuset.
  assert(t.cores.size() == 1 && t.cores.front().node == 2);
  assert(t.cores.front().siblings == std::vector<unsigned>({1, 2, 3, 7}));
  assert(t.cores.front().allowed == std::vector<unsigned>({3, 7}));
  Placement p;
  assert(Placement::Plan(t, {}, {}, p).code == Code::kBusy);
}

static void Policy() {
  auto t = Host();
  Placement p;
  Occupancy used{};
  assert(Placement::Plan(t, {}, used, p).ok());
  assert(p.owner == 3 && p.node == 1 && p.helpers == std::vector<unsigned>({5, 13}));
  used[3] = Use::Rtc;
  used[5] = Use::Helper;
  Request r{.smt = true};
  assert(Placement::Plan(t, r, used, p).ok() && p.owner == 4 && !p.sibling_busy);
  used[4] = Use::Rtc;
  assert(Placement::Plan(t, r, used, p).ok() && p.owner == 0 && p.node == 0 && !p.sibling_busy);
  assert(p.helpers == std::vector<unsigned>({2, 10}));
  used[0] = used[1] = Use::Rtc;
  used[2] = Use::Helper;
  assert(Placement::Plan(t, {}, used, p).code == Code::kBusy);
  assert(Placement::Plan(t, r, used, p).ok() && p.owner == 11 && p.sibling_busy);
  used[11] = used[12] = Use::Rtc;
  assert(Placement::Plan(t, r, used, p).ok() && p.owner == 8 && p.sibling_busy);
  used[8] = used[9] = Use::Rtc;
  assert(Placement::Plan(t, r, used, p).code == Code::kBusy);
  assert(p.owner == 8);  // A failed selection never publishes partial output.

  const unsigned helpers[] = {3, 12};
  assert(Placement::Plan(t, {.numa = 0, .helpers = helpers}, {}, p).ok() && p.owner == 0);
  assert(p.helpers == std::vector<unsigned>({3, 12}));
  assert(Placement::Plan(t, {.owner = 11, .helpers = helpers}, {}, p).code == Code::kInvalidArgument);
  assert(Placement::Plan(t, {.owner = 8, .numa = 1}, {}, p).code == Code::kInvalidArgument);
  assert(Placement::Plan(t, {.helpers = helpers}, used, p).code == Code::kBusy);
  assert(Placement::Plan(t, {.owner = 10, .smt = true}, used, p).code == Code::kBusy);
  assert(Placement::Plan(t, {.owner = 99}, {}, p).code == Code::kInvalidArgument);
  used = {};
  used[0] = Use::Helper;
  assert(Placement::Plan(t, {.numa = 0}, used, p).ok() && p.owner == 1 && p.helpers.front() == 0);
  // Only one allowed core is local. Keep the RTC local and share a remote helper before consuming a new core.
  t.cores.resize(4);
  assert(Placement::Plan(t, {}, used, p).ok() && p.owner == 3 && p.helpers.front() == 0);
  used[3] = Use::Rtc;
  assert(Placement::Plan(t, {}, used, p).ok() && p.owner == 1 && p.node == 0);
}

static void Groups(const fs::path& root) {
  const auto t = Host();
  const std::string file = root / "multi.lock";
  Placement p;
  assert(Placement::Plan(t, {.count = 0}, {}, p).code == Code::kInvalidArgument);
  assert(Placement::Plan(t, {.count = 5}, {}, p).ok());
  assert(p.workers == std::vector<unsigned>({3, 4, 0, 1, 2}) && !p.sibling_busy);
  const auto last = p.workers;
  assert(Placement::Plan(t, {.count = 6}, {}, p).code == Code::kBusy);
  assert(p.workers == last);
  assert(Placement::Plan(t, {.count = 10, .up_to = true}, {}, p).ok());
  assert(p.workers == last && !p.sibling_busy);
  assert(Placement::Plan(t, {.owner = 1023, .count = 10, .up_to = true}, {}, p).code == Code::kInvalidArgument);
  assert(Placement::Plan(t, {.smt = true, .count = 10}, {}, p).ok());
  assert(p.workers == std::vector<unsigned>({3, 4, 0, 1, 2, 11, 12, 8, 9, 10}) && p.sibling_busy);
  assert(Placement::Plan(t, {.owner = 9, .count = 3}, {}, p).ok());
  assert(p.workers == std::vector<unsigned>({9, 0, 3}) && p.helpers.front() == 2);

  Reservation first, second;
  assert(first.Acquire(file, t, {.count = 2}, p).ok());
  assert(p.workers == std::vector<unsigned>({3, 4}));
  auto narrow = t;
  for (auto& core : narrow.cores) core.allowed.erase(core.allowed.begin());
  assert(second.Acquire(file, narrow, {.owner = 12, .smt = true}, p).code == Code::kBusy);
  // A computed count can shrink across disks, but a reservation must claim the exact published count.
  assert(Reservation::Preview(file, narrow, {.count = 6, .up_to = true}, p).ok());
  // Only two owner cores remain on node 0 once the local helper is selected.
  assert(p.workers == std::vector<unsigned>({8, 9}) && p.helpers.front() == 10 && !p.sibling_busy);
  assert(second.Acquire(file, narrow, {.count = 6, .up_to = true}, p).code == Code::kInvalidArgument);
  assert(Reservation::Preview(file, t, {.count = 2}, p).ok());
  const auto available = p.workers;
  // A failed four-worker reservation must leave all remaining cores available.
  assert(second.Acquire(file, t, {.count = 4}, p).code == Code::kBusy);
  assert(p.workers == available);
  const unsigned shared[] = {5};
  assert(second.Acquire(file, t, {.helpers = shared, .count = 3}, p).ok());
  assert(p.workers == std::vector<unsigned>({0, 1, 2}));
  assert(Reservation::Preview(file, t, {}, p).code == Code::kBusy);
  assert(Reservation::Preview(file, t, {.count = 6, .up_to = true}, p).code == Code::kBusy);
}

static void Locks(const fs::path& root) {
  const std::string file = root / "host.lock";
  const auto t = Host();
  Placement p;
  assert(Reservation::Preview(file, t, {}, p).ok() && !fs::exists(file));
  const auto alias = root / "link";
  fs::create_symlink("host.lock", alias);
  assert(!Reservation{}.Acquire(alias, t, {}, p).ok());
  assert(!Reservation{}.Acquire(root.string(), t, {}, p).ok());
  assert(!Reservation::Preview(root.string(), t, {}, p).ok());
  {
    Reservation first, other;
    assert(first.Acquire(file, t, {}, p).ok() && p.owner == 3);
    assert(first.Acquire(file, t, {}, p).code == Code::kConflict);
    assert(Reservation::Preview(file, t, {}, p).ok() && p.owner == 4);
    assert(Reservation::Preview(file, t, {.owner = 3}, p).code == Code::kBusy);
    assert(Reservation::Preview(file, t, {.owner = 5}, p).code == Code::kBusy);
    // A contender with SMT disabled also rejects a free thread on a partially held core.
    const std::string mixed = root / "mixed.lock";
    Reservation opted;
    assert(opted.Acquire(mixed, t, {.smt = true}, p).ok() && p.owner == 3);
    assert(Reservation::Preview(mixed, t, {.owner = 11}, p).code == Code::kBusy);
    // Separate masks still share the physical core and may only share the BG reservation.
    auto narrow = t;
    for (auto& core : narrow.cores) core.allowed.erase(core.allowed.begin());
    assert(other.Acquire(file, narrow, {.owner = 11, .smt = true}, p).code == Code::kBusy);
    assert(other.Acquire(file, narrow, {.owner = 13, .smt = true}, p).code == Code::kBusy);
    assert(other.Acquire(file, narrow, {}, p).ok() && p.owner == 12 && p.helpers == std::vector<unsigned>({13}));
  }
  Reservation holders[9];
  const unsigned expected[] = {3, 4, 0, 1, 11, 12, 8, 9};
  for (size_t i = 0; i < std::size(expected); ++i) {
    assert(holders[i].Acquire(file, t, {.smt = true}, p).ok());
    assert(unsigned(p.owner) == expected[i] && p.sibling_busy == (i >= 4));
  }
  assert(holders[8].Acquire(file, t, {.smt = true}, p).code == Code::kBusy);
}

// Independent open descriptions race under a common start barrier. A killed process
// frees its owner while the other disks continue to share their helper reservations.
static void Race(const fs::path& root, unsigned width) {
  const std::string file = root / "race.lock";
  const auto t = Host();
  int start[2], replies[2];
  assert(!pipe(start) && !pipe(replies));
  struct Reply {
    pid_t pid;  // CS process holding the reservation.
    int owner;  // Selected logical CPU, or -1 for exhaustion.
  };
  pid_t pids[5];
  for (auto& pid : pids) {
    pid = fork();
    assert(pid >= 0);
    if (!pid) {
      close(start[1]);
      close(replies[0]);
      char go;
      if (read(start[0], &go, 1) != 1) _exit(2);
      Reservation hold;
      Placement p;
      const auto result = hold.Acquire(file, t, {.count = width}, p);
      if (result.ok() && p.workers.size() != width) _exit(5);
      if (!result.ok() && result.code != Code::kBusy) _exit(3);
      Reply response{getpid(), p.owner};
      if (write(replies[1], &response, sizeof(response)) != sizeof(response)) _exit(4);
      if (p.owner >= 0) {
        alarm(10);
        pause();
      }
      _exit(0);
    }
  }
  close(start[0]);
  close(replies[1]);
  assert(write(start[1], "start", 5) == 5);
  close(start[1]);
  std::vector<int> got;
  pid_t victim = 0;
  for (size_t i = 0; i < std::size(pids); ++i) {
    Reply reply{};
    assert(read(replies[0], &reply, sizeof(reply)) == sizeof(reply));
    got.push_back(reply.owner);
    if (reply.owner == 3) victim = reply.pid;
  }
  close(replies[0]);
  std::ranges::sort(got);
  const auto expected = width == 1 ? std::vector<int>{-1, 0, 1, 3, 4} : std::vector<int>{-1, -1, -1, 0, 3};
  assert(got == expected && victim > 0);
  assert(!kill(victim, SIGKILL));
  int status;
  assert(waitpid(victim, &status, 0) == victim && WIFSIGNALED(status));
  Reservation replacement;
  Placement p;
  assert(replacement.Acquire(file, t, {.count = width}, p).ok() && p.owner == 3 && p.helpers.front() == 5);
  if (width == 2) assert(p.workers == std::vector<unsigned>({3, 4}));
  for (auto pid : pids) {
    if (pid == victim) continue;
    kill(pid, SIGTERM);
    assert(waitpid(pid, &status, 0) == pid);
  }
}

int Entry(int argc, char** argv) {
  assert(argc == 2);
  Discovery(argv[1]);
  Policy();
  Locks(argv[1]);
  Groups(argv[1]);
  Race(argv[1], 1);
  Race(argv[1], 2);
  std::cout << "PASS CS CPU topology, NUMA fallback, SMT isolation, parallel startup and crash release\n";
  return 0;
}
}  // namespace kytestore::tests::cpu_placement
