#include "service/cpu/placement.h"

#include <algorithm>

namespace kyte::v2::local::cpu {
static bool Contains(const Core& core, unsigned id) { return std::ranges::binary_search(core.allowed, id); }

static const Core* Find(const Topology& topology, unsigned id) {
  for (const auto& core : topology.cores)
    if (Contains(core, id)) return &core;
  return nullptr;
}

static bool Held(const Core& core, const Occupancy& used, Use role) {
  return std::ranges::any_of(core.siblings, [&](auto id) { return used[id] == role; });
}

// Search from the high end. Prefer sharing an existing helper core on the RTC's
// node, then a new core on that node. Only use remote helpers when necessary.
static const Core* Helper(const Topology& topology, const Core& owner, const Occupancy& used) {
  for (bool remote : {false, true}) {
    const Core* available = nullptr;
    for (auto i = topology.cores.rbegin(); i != topology.cores.rend(); ++i) {
      if (&*i == &owner || (i->node != owner.node) != remote || Held(*i, used, Use::Rtc)) continue;
      if (Held(*i, used, Use::Helper)) return &*i;
      if (!available) available = &*i;
    }
    if (available) return available;
  }
  return nullptr;
}

static Result Select(const Topology& topology, const Request& request, const Occupancy& used, Placement& out) {
  const Core* fixed = request.owner < 0 ? nullptr : Find(topology, request.owner);
  if (request.owner >= 0 && !fixed) return {Code::kInvalidArgument, "owner CPU is outside allowed affinity"};
  if (fixed && request.numa >= 0 && request.numa != fixed->node)
    return {Code::kInvalidArgument, "owner CPU does not belong to requested NUMA node"};
  for (auto id : request.helpers) {
    const auto* core = Find(topology, id);
    if (!core || core == fixed)
      return {Code::kInvalidArgument, "helper CPUs must be allowed and exclude owner physical core"};
    if (Held(*core, used, Use::Rtc))
      return {Code::kBusy, "helper CPU " + std::to_string(id) + " conflicts with an active RTC core"};
  }
  const auto preferred = request.numa < 0 ? topology.preferred : request.numa;
  // Exhaust distinct local cores first, then remote cores. SMT is strictly a last resort
  // and requires both owners to opt in. A helper core is never a candidate, even when idle.
  for (bool sibling : {false, true}) {
    if (sibling && !request.smt) break;
    for (bool remote : {false, true}) {
      for (const auto& core : topology.cores) {
        if ((fixed && &core != fixed) || (core.node != preferred) != remote) continue;
        if (Held(core, used, Use::Helper) || Held(core, used, Use::Rtc) != sibling) continue;
        if (std::ranges::any_of(request.helpers, [&](auto id) { return Contains(core, id); })) continue;
        auto it = std::ranges::find_if(
            core.allowed, [&](unsigned id) { return used[id] == Use::Free && (!fixed || int(id) == request.owner); });
        if (it == core.allowed.end()) continue;
        Placement selected{int(*it), core.node, {request.helpers.begin(), request.helpers.end()}, sibling, {}};
        if (selected.helpers.empty()) {
          const Core* shared = Helper(topology, core, used);
          if (!shared) continue;
          selected.helpers = shared->allowed;
        }
        out = std::move(selected);
        return {};
      }
    }
  }
  return {Code::kBusy,
          "no free RTC CPU outside shared helper cores (cpu=" + (fixed ? std::to_string(request.owner) : "auto") +
              ", allowed_cores=" + std::to_string(topology.cores.size()) +
              ", rtc_smt=" + (request.smt ? "true)" : "false)")};
}

Result Placement::Plan(const Topology& topology, const Request& request, const Occupancy& used, Placement& out) {
  if (!request.count || request.count >= CPU_SETSIZE) return {Code::kInvalidArgument, "invalid RTC worker count"};
  auto occupied = used;
  Request next = request;
  Placement group;
  for (unsigned n = 0; n < request.count; ++n) {
    Placement selected;
    auto result = Select(topology, next, occupied, selected);
    if (!result.ok()) {
      // Preserve explicit placement errors. Only the computed count can shrink, after
      // at least one owner and its helper have been placed successfully.
      if (n && request.up_to && result.code == Code::kBusy) break;
      if (request.count > 1)
        result.message +=
            " after selecting " + std::to_string(n) + " of " + std::to_string(request.count) + " RTC workers";
      return result;
    }
    if (!n) {
      group = std::move(selected);
      next.owner = -1;  // --cpu fixes RTC 0 only. All workers on this disk share a helper mask.
      next.numa = group.node;
      next.helpers = group.helpers;
    } else {
      group.sibling_busy |= selected.sibling_busy;
    }
    const auto id = unsigned(n ? selected.owner : group.owner);
    group.workers.push_back(id);
    occupied[id] = Use::Rtc;
  }
  out = std::move(group);
  return {};
}
}  // namespace kyte::v2::local::cpu
