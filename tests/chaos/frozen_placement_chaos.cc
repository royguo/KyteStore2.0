#include "frozen_placement_chaos.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <set>

#include "common/splitmix64.h"
#include "metaserver/frozen_quorum.h"
#include "metaserver/placement.h"

namespace kytestore::tests::meta_chaos {
using namespace kyte::meta;
void ExerciseFrozenPlacement(uint64_t seed, uint32_t cases) {
  constexpr size_t hosts = 8192, per_host = 16;
  static_assert(hosts * per_host * (UINT64_C(8) << 40) == UINT64_C(1) << 60);
  std::vector<kyte::coordinator::LiveDisk> disks;
  disks.reserve(hosts * per_host);
  for (size_t i = 0; i < hosts * per_host; ++i)
    disks.push_back({std::to_string(i / per_host), std::to_string(i), {"127.0.0.1", 8000}, i + 1});
  const PlacementPolicy policy(std::move(disks));
  assert(policy.NodeCount() == hosts);
  SplitMix64 rng(seed);
  for (uint32_t trial = 0; trial < cases; ++trial) {
    GroupRecord g;
    auto& p = g.chunk.plan;
    const auto kind = trial % 3;
    const size_t k = 2 + rng.Below(7), parity = 1 + rng.Below(std::min<size_t>(k, 4));
    const size_t formal = k + parity;
    const size_t width = kind == 0 ? 1 + rng.Below(64) : formal + (kind == 2 ? parity : 0);
    p.replica_type = kind == 0 ? ReplicaType::Replica : kind == 1 ? ReplicaType::EcAw : ReplicaType::EcUaw;
    p.ec = {uint16_t(k), uint16_t(parity), uint32_t(k * 4096)};
    p.replica_count = kind ? 0 : width;
    p.packet_bytes = 4096;
    p.capacity_bytes = p.unit_capacity_bytes = UINT64_C(128) << 20;
    std::vector<kyte::coordinator::LiveDisk> plan;
    const auto placement_seed = rng.Below(UINT64_MAX);
    if (trial % 4 == 0) {
      // Exercise disk and correlated host losses on the same grant layout that a private writer receives.
      std::array<GroupPlacement, 16> grant;
      assert(policy.SelectWindow(width, {1, trial + 1}, {seed, placement_seed}, grant, {.reuse_disks = true}).ok());
      plan = std::move(grant[(trial / 4) % grant.size()].disks);
    } else {
      assert(policy.Select(width, placement_seed, plan).ok());
    }
    std::set<std::string> nodes;
    const auto failed_host = (plan[rng.Below(width)].session - 1) / per_host;
    const auto failed_region = failed_host / 64;
    std::vector<ChunkServerTarget> avoid;
    unsigned counts[3]{}, enough[3]{};
    uint64_t masks[3]{};
    const unsigned loss = trial % 5 == 0 ? 65 : 8;
    for (size_t i = 0; i < width; ++i) {
      assert(nodes.insert(plan[i].node_id).second);
      const auto uid = plan[i].session;
      auto& slot = p.replicas.emplace_back();
      slot.slot = i;
      slot.unique_id = uid;
      slot.target = {plan[i].node_id, plan[i].disk_id};
      const auto host = (uid - 1) / per_host;
      if (host == failed_host || (trial % 4 == 0 && host / 64 == failed_region) || rng.Below(100) < loss) {
        g.fences.emplace_back();
        avoid.push_back(slot.target);
        continue;
      }
      auto& receipt = g.fences.emplace_back(std::in_place).value();
      const unsigned state = rng.Below(10), generation = state < 7 ? 0 : state < 9 ? 1 : 2;
      receipt.stable.disposition = ChunkStatus::Frozen;
      receipt.stable.unique_id = uid;
      // Equal EOF can still contain a different replica suffix. Formal EC rows
      // can end part way through the next packet after an interrupted submission.
      const unsigned extent = kind ? generation : unsigned(generation == 1);
      receipt.stable.readable_end = receipt.stable.length = (1 + extent) * 4096 + (kind ? rng.Below(4096) : 0);
      receipt.content_digest[0] = generation + 1;
      if (rng.Below(20) == 0) {
        ++receipt.stable.unique_id;
        continue;
      }
      if (rng.Below(20) == 0) {
        g.isolated_slots |= UINT64_C(1) << i;
        continue;
      }
      if (kind && i >= formal) continue;
      ++counts[generation];
      for (unsigned j = 0; j <= extent; ++j) ++enough[j];
      masks[generation] |= UINT64_C(1) << i;
    }
    uint64_t end = 0, eligible = 0;
    if (!kind) {
      Digest winner{};
      const bool actual = FrozenQuorum::Replicas(g, end, eligible, winner);
      const auto i = std::max_element(std::begin(counts), std::end(counts)) - std::begin(counts);
      assert(actual == (counts[i] > width / 2));
      if (actual) assert(end == uint64_t(1 + (i == 1)) * 4096 && winner[0] == i + 1 && eligible == masks[i]);
    } else {
      const bool actual = FrozenQuorum::Stripes(g, end, eligible);
      assert(actual == (enough[0] >= k));
      if (actual) {
        const size_t expected = enough[2] >= k ? 3 : enough[1] >= k ? 2 : 1;
        uint64_t donors = 0;
        for (size_t i = expected - 1; i < 3; ++i) donors |= masks[i];
        assert(end == expected && eligible == donors);
      }
    }
    if (kind == 2) {
      // One independently acknowledged stripe and either an aligned EOF or
      // an unreported partial append. Lost disks never shorten this oracle.
      const uint64_t visible = trial % 4 ? 1 + rng.Below(p.ec.stripe_size_bytes - 1) : 0;
      const uint64_t prefix = p.ec.stripe_size_bytes, acknowledged = prefix + visible;
      const uint64_t cut = visible ? 211 : 0;
      p.redo_capacity_bytes = 1U << 20;
      auto& progress = g.chunk.uaw.emplace();
      progress.units.resize(width);
      size_t available = 0, equations = 0, redos = 0;
      const size_t used = (visible + p.packet_bytes - 1) / p.packet_bytes;
      uint64_t good = 0;
      for (size_t i = 0; i < width; ++i) {
        if (!g.fences[i]) continue;
        auto& f = *g.fences[i];
        const auto offset = i * uint64_t(p.packet_bytes);
        const auto n = i < k && visible > offset ? std::min<uint64_t>(p.packet_bytes, visible - offset) : 0;
        f.stable.length = f.stable.readable_end = i < formal ? p.packet_bytes + n : cut;
        if (i >= formal && visible) {
          f.fence.writer.redo_end = cut;
          f.redo = FrozenRedo{prefix, 1, 0, 0, uint32_t(visible), {17}};
        }
        if (f.stable.unique_id != p.replicas[i].unique_id || (g.isolated_slots & (UINT64_C(1) << i))) continue;
        good |= UINT64_C(1) << i;
        available += i < formal;
        equations += i < used || i >= formal;
        redos += i >= formal;
      }
      auto decision = FrozenQuorum::Uaw(g);
      const bool sufficient = available >= k && (visible ? redos && equations >= used : redos || (good & 1));
      using Step = FrozenTailPlan::Step;
      const auto expected = !sufficient ? Step::Wait : visible ? Step::Verify : Step::Adopt;
      assert(decision.step == expected && !(decision.eligible & ~good));
      if (sufficient) assert(decision.end == acknowledged && (!visible || decision.proof->digest[0] == 17));
      g.confirmed = acknowledged + 1;
      assert(FrozenQuorum::Uaw(g).step == Step::Wait);
    }
    std::vector<kyte::coordinator::LiveDisk> next;
    assert(policy.Select(width, placement_seed, next, avoid).ok());
    nodes.clear();
    for (const auto& d : next) {
      assert(nodes.insert(d.node_id).second);
      assert(std::ranges::none_of(avoid, [&](const auto& a) { return a.disk_id == d.disk_id; }));
    }
  }
}
}  // namespace kytestore::tests::meta_chaos
