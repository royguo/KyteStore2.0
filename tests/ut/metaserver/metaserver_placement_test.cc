#include <algorithm>
#include <barrier>
#include <cassert>
#include <map>
#include <set>
#include <thread>

#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_placement {
using namespace meta_fixture;
using kyte::coordinator::LiveDisk;
using Disks = std::vector<LiveDisk>;

Disks Directory(unsigned nodes, unsigned per_node) {
  Disks disks;
  for (unsigned i = 0; i < nodes * per_node; ++i)
    disks.push_back({std::to_string(i / per_node), std::to_string(1000 + i), {"127.0.0.1", uint16_t(2000 + i)}, i + 1});
  return disks;
}

void Selection() {
  auto disks = Directory(4, 2);
  auto unavailable = Directory(3, 1);
  unavailable[0].accepts_new_groups = false;
  unavailable[1].remaining_lease_us = 0;
  unavailable[2].session = 0;
  disks.insert(disks.end(), unavailable.begin(), unavailable.end());
  const PlacementPolicy policy(disks);
  std::reverse(disks.begin(), disks.end());
  const PlacementPolicy reversed(std::move(disks));
  Disks plan, again;
  unsigned roles[4][8]{};
  for (unsigned operation = 1; operation <= 4096; ++operation) {
    const auto seed = PlacementPolicy::Seed({91, 15}, {17, operation});
    assert(policy.Select(4, seed, plan).ok() && reversed.Select(4, seed, again).ok());
    std::set<std::string> nodes;
    for (size_t i = 0; i < plan.size(); ++i) {
      assert(plan[i].disk_id == again[i].disk_id && nodes.insert(plan[i].node_id).second);
      ++roles[i][plan[i].session - 1];
    }
    assert(plan.size() == 4);
  }
  for (const auto& role : roles)
    for (auto hits : role) assert(hits > 380 && hits < 650);
  auto shortage = policy.Select(5, 0, plan);
  assert(shortage.code == KYTESTORE_UNAVAILABLE && plan.empty());
  assert(shortage.message.find("available nodes=4, eligible disks=8") != std::string::npos);
  assert(policy.Select(0, 1, plan).code == KYTESTORE_INVALID_ARGUMENT);
  assert(policy.Select(ReadMapInfo::kMaxSlots + 1, 1, plan).code == KYTESTORE_INVALID_ARGUMENT);

  auto skewed = Directory(1, 4);
  skewed.front().node_id = "second";
  const PlacementPolicy weighted(std::move(skewed));
  unsigned heavy = 0;
  for (unsigned seed = 0; seed < 4096; ++seed) {
    assert(weighted.Select(2, seed, plan).ok() && plan[0].node_id != plan[1].node_id);
    heavy += plan[0].node_id == "0";
  }
  assert(heavy > 2850 && heavy < 3280);
  const PlacementPolicy wide(Directory(70, 2));
  assert(wide.Select(ReadMapInfo::kMaxSlots, 42, plan).ok());
  std::set<std::string> nodes;
  for (const auto& d : plan) assert(nodes.insert(d.node_id).second);
  assert(nodes.size() == ReadMapInfo::kMaxSlots);
}

static void GrantLocality() {
  auto disks = Directory(96, 8);
  disks[0].session = 0;
  disks[1].remaining_lease_us = 0;
  disks[2].accepts_new_groups = false;
  const PlacementPolicy policy(disks);
  const BlobId blob{27, 99};
  const OperationId op{81, UINT64_MAX - 3};  // Cross the low word boundary within this grant.
  std::array<GroupPlacement, 16> spread, local, replay;
  assert(policy.SelectWindow(8, blob, op, spread, {}).ok());
  assert(policy.SelectWindow(8, blob, op, local, {.reuse_disks = true}).ok());
  assert(policy.SelectWindow(8, blob, op, replay, {.reuse_disks = true}).ok());
  auto same = [](const Disks& a, const Disks& b) {
    return std::ranges::equal(a, b, {}, &LiveDisk::disk_id, &LiveDisk::disk_id);
  };
  std::set<std::string> global_disks, local_disks;
  std::set<std::string> preferred, preferred_nodes;
  std::map<std::string, size_t> preferred_uses;
  size_t possible_skips = 0;
  Disks sample;
  assert(policy.Select(32, ~PlacementPolicy::Seed(blob, op), sample).ok());
  for (const auto& d : sample) {
    preferred.insert(d.disk_id);
    preferred_nodes.insert(d.node_id);
  }
  unsigned local_roles = 0, global_roles = 0;
  for (size_t i = 0; i < local.size(); ++i) {
    const auto key = PlacementPolicy::Seed(blob, {op.high, op.low + i});
    assert(policy.Select(8, key, sample).ok() && same(spread[i].disks, sample));
    assert(same(local[i].disks, replay[i].disks));
    assert(policy.Select(4, key, sample).ok());
    for (const auto& d : sample) possible_skips += preferred_nodes.contains(d.node_id);
    std::set<std::string> nodes;
    unsigned hits = 0;
    for (size_t slot = 0; slot < 8; ++slot) {
      const auto& d = local[i].disks.at(slot);
      assert(d.accepts_new_groups && d.session && d.remaining_lease_us && nodes.insert(d.node_id).second);
      if (preferred.contains(d.disk_id)) {
        ++hits;
        if (std::ranges::find(sample, d.disk_id, &LiveDisk::disk_id) == sample.end()) ++preferred_uses[d.disk_id];
        local_roles |= 1U << slot;
      } else {
        global_roles |= 1U << slot;
      }
      global_disks.insert(spread[i].disks[slot].disk_id);
      local_disks.insert(d.disk_id);
    }
    assert(hits >= 4);
  }
  assert(local_disks.size() < global_disks.size() && local_roles == 255 && global_roles == 255);
  // Each full turn visits a disk once. Global slots can force skips, but never concentrate the preferred draws.
  const auto max_visits = (4 * local.size() + possible_skips + preferred.size() - 1) / preferred.size();
  for (const auto& entry : preferred_uses) assert(entry.second <= max_visits);

  // Short grants, narrow directories and groups too wide for the pool retain the full-directory placement.
  auto unchanged = [&](const PlacementPolicy& directory, size_t width, size_t count,
                       std::span<const ChunkServerTarget> avoid = {}, std::span<const ChunkServerTarget> failed = {}) {
    assert(directory.SelectWindow(width, blob, op, std::span(local).first(count), {.reuse_disks = true}, avoid, failed)
               .ok());
    for (size_t i = 0; i < count; ++i) {
      assert(directory.Select(width, PlacementPolicy::Seed(blob, {op.high, op.low + i}), sample, avoid, failed).ok());
      assert(same(local[i].disks, sample));
    }
  };
  unchanged(policy, 8, 1);
  unchanged(policy, 8, 7);
  unchanged(policy, 1, 4);
  unchanged(PlacementPolicy(Directory(9, 2)), 8, 4);
  unchanged(policy, ReadMapInfo::kMaxSlots, 4);
  const auto& first = spread.front().disks.front();
  const std::array<ChunkServerTarget, 1> incident{{{first.node_id, first.disk_id}}};
  unchanged(policy, 8, 16, incident);
  unchanged(policy, 8, 16, {}, incident);
  assert(PlacementPolicy(Directory(7, 16)).SelectWindow(8, blob, op, local, {.reuse_disks = true}).code ==
         KYTESTORE_UNAVAILABLE);
}

void DirectoryRefresh() {
  Faults faults;
  CoordinatorClient coordinator(faults);
  constexpr auto nodes = kyte::coordinator::DiskPage::kMaxEntries + 6;
  coordinator.disks = Directory(nodes, 2);
  PlacementDirectory cache(coordinator, 5'000'000);
  const Call call{7, 1'000'000};
  assert(!cache.Cached(1) && !coordinator.list_calls);
  std::barrier gate(8);
  std::vector<std::thread> threads;
  for (unsigned i = 0; i < 8; ++i) {
    threads.emplace_back([&] {
      gate.arrive_and_wait();
      std::shared_ptr<const PlacementPolicy> view;
      assert(cache.Get(call, 64, view).ok() && view->NodeCount() == nodes);
    });
  }
  for (auto& t : threads) t.join();
  assert(coordinator.list_calls == 3);
  std::shared_ptr<const PlacementPolicy> view;
  assert(cache.Refresh(call).ok() && cache.Get(call, 14, view).ok() && coordinator.list_calls == 3);
  assert(cache.Cached(nodes) == view && !cache.Cached(nodes + 1) && coordinator.list_calls == 3);
  Disks plan;
  assert(view->Select(14, 42, plan).ok());
  const auto stable = view;
  faults.Once("ms.coordinator.list_next", KYTESTORE_UNAVAILABLE);
  PlacementDirectory cold(coordinator, 5'000'000);
  assert(cold.Get(call, 2, view).code == KYTESTORE_UNAVAILABLE && !view);
  assert(cold.Get(call, 2, view).code == KYTESTORE_UNAVAILABLE && coordinator.list_calls == 5);
  assert(cache.Get(call, 5, view).ok() && view == stable && coordinator.list_calls == 5);

  coordinator.disks = Directory(2, 1);
  coordinator.disks[0].remaining_lease_us = 20'000;
  PlacementDirectory expiring(coordinator, 5'000'000);
  assert(expiring.Get(call, 2, view).ok() && view->NodeCount() == 2);
  const auto pinned = view;
  const auto fetches = coordinator.list_calls.load();
  coordinator.disks[0].accepts_new_groups = false;
  std::this_thread::sleep_for(std::chrono::milliseconds(30));
  assert(!expiring.Cached(1) && coordinator.list_calls == fetches);
  assert(expiring.Get(call, 2, view).ok());
  assert(pinned != view && pinned->NodeCount() == 2 && expiring.Cached(1) == view && !expiring.Cached(2));
  assert(view->Select(2, 1, plan).code == KYTESTORE_UNAVAILABLE);
  assert(view->Select(1, 1, plan).ok() && plan.front().disk_id == coordinator.disks.back().disk_id);
}

static void AdminPlacement() {
  auto disks = Directory(10, 2);
  disks[0].access = kyte::coordinator::DiskAccess::NoAllocate;
  disks[1].access = kyte::coordinator::DiskAccess::Offline;
  disks[1].policy_revision = 2;
  PlacementPolicy policy(disks);
  assert(policy.DiskCount() == 18 && policy.NodeCount() == 9 && policy.IsOffline(disks[1].disk_id));
  assert(!policy.IsOffline(disks[0].disk_id));
  std::reverse(disks.begin(), disks.end());
  assert(policy.OfflineGeneration() == PlacementPolicy(disks).OfflineGeneration());
  ++disks[disks.size() - 2].policy_revision;
  assert(policy.OfflineGeneration() != PlacementPolicy(disks).OfflineGeneration());
  std::vector<GroupPlacement> groups(32);
  const GrantPlacementOptions config{true, 75, 2};
  assert(config.Valid() && config.PreferredSlots(4) == 3);
  assert(policy.SelectWindow(4, {1, 2}, {3, 4}, groups, config).ok());
  for (const auto& group : groups) {
    std::set<std::string> nodes;
    for (const auto& disk : group.disks) assert(disk.node_id != "0" && nodes.insert(disk.node_id).second);
  }
  assert(policy.SelectWindow(4, {1, 2}, {3, 4}, groups, {true, 99, 1}).code == KYTESTORE_INVALID_ARGUMENT);
}

static void OfflineScanReplay() {
  Fixture f;
  const auto id = f.SeedSealedGroup("cold-disk");
  assert(f.Pump().ok());
  ReadView view;
  assert(f.a->GetChunks(f.call, id, {0, 8}, view).ok());
  const auto group_id = view.chunks.at(0).plan.key.chunk_id;
  const auto target = view.chunks.at(0).plan.replicas.at(0).target;
  assert(f.store
             .Run(f.call, true,
                  [&](Transaction& tx) -> Status {
                    for (size_t i = 1; i <= ServiceOptions::kOfflineScanPageGroups; ++i) {
                      GroupRecord private_group;
                      private_group.chunk.plan.key.chunk_id = group_id + i;
                      tx.Put({Table::Group, group_id + i}, private_group);
                    }
                    return {};
                  })
             .ok());
  auto d = std::ranges::find(f.coordinator.disks, target.disk_id, &LiveDisk::disk_id);
  assert(d != f.coordinator.disks.end());
  d->access = kyte::coordinator::DiskAccess::NoAllocate;
  f.Restart();
  assert(f.a->RefreshPlacement(f.call).ok());
  OfflineScanPoll poll;
  bool more = true;
  f.faults.Once("ms.store.gc_admission", KYTESTORE_BUSY);
  assert(f.a->ReconcileOffline(f.call, poll, more).ok() && !more);  // Healthy or drained disks require no SQL.
  d->access = kyte::coordinator::DiskAccess::Offline;
  ++d->policy_revision;
  f.Restart();
  assert(f.a->RefreshPlacement(f.call).ok() && f.b->RefreshPlacement(f.call).ok());
  assert(f.a->ReconcileOffline(f.call, poll, more).code == KYTESTORE_BUSY);
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->ReconcileOffline(f.call, poll, more).code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.b->ReconcileOffline(f.call, poll, more).ok() && !more);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    assert(tx.Required<OfflineScanRecord>({Table::OfflineScan}).due_us > tx.NowMicros());
                    const auto& group = tx.Required<GroupRecord>({Table::Group, group_id});
                    assert(group.incidents.size() == 1);
                    const auto& task = tx.Required<TaskRecord>({Table::Work, group.incidents[0].task_id});
                    assert(task.work.target.replica.target == target &&
                           task.work.Operation() == ReplicaWork::CheckChunk);
                    return {};
                  })
             .ok());
}
int Entry(int, char**) {
  Selection();
  AdminPlacement();
  OfflineScanReplay();
  GrantLocality();
  DirectoryRefresh();
  return 0;
}
}  // namespace kytestore::tests::metaserver_placement
