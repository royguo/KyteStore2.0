#include "metaserver/placement.h"

#include <algorithm>
#include <tuple>

#include "common/splitmix64.h"
#include "metaserver/arguments.h"

namespace kyte::meta {
PlacementPolicy::PlacementPolicy(std::vector<coordinator::LiveDisk> disks) : disks_(std::move(disks)) {
  for (const auto& d : disks_)
    if (d.access == coordinator::DiskAccess::Offline) offline_.emplace_back(d.disk_id, d.policy_revision);
  if (!offline_.empty()) {
    std::sort(offline_.begin(), offline_.end());
    Arguments args;
    for (const auto& [id, revision] : offline_) args.Add(id).Add(revision);
    offline_generation_ = args.Hash();
  }
  std::erase_if(disks_, [](const auto& d) {
    return d.access != coordinator::DiskAccess::Active || !d.accepts_new_groups || !d.session || !d.remaining_lease_us;
  });
  std::sort(disks_.begin(), disks_.end(), [](const auto& a, const auto& b) {
    return std::tie(a.node_id, a.disk_id) < std::tie(b.node_id, b.disk_id);
  });
  for (size_t i = 0; i < disks_.size(); ++i) {
    if (i + 1 == disks_.size() || disks_[i].node_id != disks_[i + 1].node_id) node_ends_.push_back(i + 1);
  }
}

bool PlacementPolicy::IsOffline(std::string_view disk_id) const {
  return std::ranges::binary_search(offline_, disk_id, {}, &decltype(offline_)::value_type::first);
}

uint64_t PlacementPolicy::Seed(BlobId blob, OperationId operation) noexcept {
  using Rng = kytestore::SplitMix64;
  return Rng::Mix(Rng::Mix(Rng::Mix(Rng::Mix(blob.high) ^ blob.low) ^ operation.high) ^ operation.low);
}

Status PlacementPolicy::Select(size_t width, uint64_t seed, std::vector<coordinator::LiveDisk>& out,
                               std::span<const kytestore::ChunkServerTarget> avoid,
                               std::span<const kytestore::ChunkServerTarget> failed) const {
  out.clear();
  if (!width || width > ReadMapInfo::kMaxSlots)
    return {KYTESTORE_INVALID_ARGUMENT, "group width is outside the supported slot range"};
  if (width > NodeCount())
    return {KYTESTORE_UNAVAILABLE, "placement requires " + std::to_string(width) +
                                       " distinct nodes, available nodes=" + std::to_string(NodeCount()) +
                                       ", eligible disks=" + std::to_string(disks_.size())};

  // Draw a rank among the remaining disks. Map it back to the original index by
  // skipping whole previously selected nodes. Scratch space depends only on group width.
  std::array<std::pair<size_t, size_t>, ReadMapInfo::kMaxSlots> excluded;
  auto last = excluded.begin();
  size_t remaining = disks_.size();
  kytestore::SplitMix64 random(seed);
  out.reserve(width);
  for (size_t slot = 0; slot < width; ++slot) {
    size_t index = random.Below(remaining);
    for (auto it = excluded.begin(); it != last && it->first <= index; ++it) index += it->second;
    const auto node = std::upper_bound(node_ends_.begin(), node_ends_.end(), index);
    const size_t begin = node == node_ends_.begin() ? 0 : node[-1];
    const std::pair interval{begin, *node - begin};
    out.push_back(disks_[index]);
    auto pos = std::lower_bound(excluded.begin(), last, interval);
    std::move_backward(pos, last, last + 1);
    *pos = interval;
    ++last;
    remaining -= interval.second;
  }
  if (!avoid.empty()) PreferAvailable(out, avoid, seed);
  if (!failed.empty()) PreferAvailable(out, failed, seed);
  return {};
}

Status PlacementPolicy::SelectWindow(size_t width, BlobId blob, OperationId operation, std::span<GroupPlacement> plans,
                                     const GrantPlacementOptions& options,
                                     std::span<const kytestore::ChunkServerTarget> avoid,
                                     std::span<const kytestore::ChunkServerTarget> failed) const {
  // Only healthy multi-Group grants share candidates. A retry with failed targets uses the full directory.
  // Keep two nodes per slot available before introducing affinity, even in the widest supported window.
  if (!options.Valid() || !width || width > ReadMapInfo::kMaxSlots)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid placement width or grant preference"};
  constexpr size_t kMinimumNodesPerSlot = 2;
  std::vector<coordinator::LiveDisk> pool;
  const size_t preferred = options.PreferredSlots(width);
  const size_t available = std::min<size_t>(NodeCount(), ReadMapInfo::kMaxSlots);
  if (options.reuse_disks && avoid.empty() && failed.empty() && preferred &&
      width <= available / kMinimumNodesPerSlot) {
    const size_t size = std::min(width * options.candidates_per_slot, available);
    // A short grant cannot amortize sampling the preferred set. Wait for at least one draw per candidate on average.
    if (plans.size() >= (size + preferred - 1) / preferred) {
      auto status = Select(size, ~Seed(blob, operation), pool);
      if (!status.ok()) return status;
    }
  }
  size_t next_preferred = 0;
  for (auto& plan : plans) {
    const uint64_t seed = Seed(blob, operation);
    ++operation.low;
    const size_t global = pool.empty() ? width : width - preferred;
    if (!pool.empty()) plan.disks.reserve(width);
    auto status = Select(global, seed, plan.disks, avoid, failed);
    if (!status.ok()) return status;
    if (!pool.empty()) CompleteFromPool(plan.disks, width, pool, next_preferred, seed);
  }
  return {};
}

void PlacementPolicy::CompleteFromPool(std::vector<coordinator::LiveDisk>& group, size_t width,
                                       std::span<const coordinator::LiveDisk> pool, size_t& next, uint64_t seed) {
  // The grant sampled these distinct nodes in random order. Continue where the last Group stopped so a busy
  // disk does not accumulate extra preferred slots by chance. Even with every global node in the sample,
  // we visit at most width candidates per Group, less than one full cycle.
  const size_t global = group.size();
  while (group.size() < width) {
    const auto& disk = pool[next];
    if (++next == pool.size()) next = 0;
    if (std::ranges::none_of(std::span(group).first(global),
                             [&](const auto& used) { return used.node_id == disk.node_id; }))
      group.push_back(disk);
  }
  // Spread data, parity, redo and replica roles across both sets of targets.
  kytestore::SplitMix64 random(kytestore::SplitMix64::Mix(seed ^ kytestore::SplitMix64::kIncrement));
  for (size_t end = group.size(); end > 1; --end) std::swap(group[end - 1], group[random.Below(end)]);
}

void PlacementPolicy::PreferAvailable(std::vector<coordinator::LiveDisk>& out,
                                      std::span<const kytestore::ChunkServerTarget> avoid, uint64_t seed) const {
  kytestore::SplitMix64 random(seed);
  const size_t width = out.size();
  // This group may have outlived a Coordinator disk lease. Prefer a sibling SSD or a spare
  // node before retrying a target absent from the predecessor's read route.
  auto avoided = [&](const auto& disk) {
    return std::ranges::any_of(avoid,
                               [&](const auto& a) { return a.node_id == disk.node_id && a.disk_id == disk.disk_id; });
  };
  std::vector<std::string_view> occupied;
  occupied.reserve(width + avoid.size());
  for (const auto& d : out) occupied.push_back(d.node_id);
  for (const auto& d : avoid) occupied.push_back(d.node_id);
  for (size_t i = 0; i < out.size(); ++i) {
    if (!avoided(out[i])) continue;
    const auto siblings = std::ranges::equal_range(disks_, out[i].node_id, {}, &coordinator::LiveDisk::node_id);
    const auto sibling = std::ranges::find_if_not(siblings, avoided);
    if (sibling != siblings.end())
      out[i] = *sibling;
    else if (const auto* spare = Spare(occupied, random.Below(UINT64_MAX)))
      out[i] = *spare;
    occupied[i] = out[i].node_id;
  }
}
const coordinator::LiveDisk* PlacementPolicy::Spare(std::span<const std::string_view> occupied, uint64_t seed) const {
  if (disks_.empty()) return nullptr;
  kytestore::SplitMix64 random(seed);
  size_t index = random.Below(disks_.size());
  for (size_t visited = 0; visited < NodeCount(); ++visited) {
    const auto& disk = disks_[index];
    if (std::find(occupied.begin(), occupied.end(), disk.node_id) == occupied.end()) return &disk;
    index = *std::upper_bound(node_ends_.begin(), node_ends_.end(), index);
    if (index == disks_.size()) index = 0;
  }
  return nullptr;
}
}  // namespace kyte::meta
