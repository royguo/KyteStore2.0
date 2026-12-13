#include "common/log.h"
#include "metaserver/service.h"

namespace kyte::meta {
Status Service::ReconcileDisk(const Call& call, const DiskSession& disk, bool& more, uint64_t* retry_after_us) try {
  more = false;
  if (retry_after_us) *retry_after_us = 0;
  if (!options_.inventory_interval_seconds) return {};
  if (auto s = ValidateCall(call); !s.ok()) return s;
  if (!disk.session_id || !disk.target.Valid()) return {KYTESTORE_INVALID_ARGUMENT, "invalid inventory target"};
  if (auto s = creation_.Load(store_, call); !s.ok()) return s;
  coordinator::ChunkServerEndpoint route;
  if (auto s = ValidateDiskSession(call, disk, &route); !s.ok()) return s;
  const StoreKey key{Table::Inventory, 0, 0, disk.target.disk_id};
  const uint64_t period = uint64_t(options_.inventory_interval_seconds) * 1'000'000;
  const uint64_t failed_page_retry = std::min<uint64_t>(period, 60'000'000);
  DiskInventoryRecord claim;
  bool acquired = false;
  // One short, fenced claim even when several MS processes discover the same disk. Time comes from PG.
  auto s = store_.Background(call, true, [&](Transaction& tx) -> Status {
    acquired = false;
    const auto* previous = tx.Get<DiskInventoryRecord>(key);
    const auto now = tx.NowMicros();
    claim = previous ? *previous : DiskInventoryRecord{};
    if (claim.session > disk.session_id) return {KYTESTORE_CONFLICT, "inventory registration superseded"};
    // A failed page retains its cursor and has no live lease. When the retry interval shrinks,
    // persist the earlier deadline once. Other MS instances then observe the same due time.
    if (claim.session == disk.session_id && claim.started && !claim.lease_until) {
      const auto retry_by = kytestore::SystemUtil::DeadlineAfter(now, failed_page_retry);
      if (claim.next_due > retry_by) {
        claim.next_due = retry_by;
        tx.Put(key, claim);
      }
    }
    // An idle disk can likewise adopt a shorter period than the one used for its last completed walk.
    const auto due = !claim.started && claim.completed
                         ? std::min(claim.next_due, kytestore::SystemUtil::DeadlineAfter(claim.completed, period))
                         : claim.next_due;
    const auto eligible = std::max(claim.lease_until, due);
    if (claim.session == disk.session_id && eligible > now) {
      if (retry_after_us) *retry_after_us = eligible - now;
      return {};
    }
    if (claim.session != disk.session_id) {
      claim.session = disk.session_id;
      claim.cursor = {};
      claim.started = 0;
    }
    if (claim.generation == UINT64_MAX) return {KYTESTORE_OUT_OF_RANGE, "inventory claim generation exhausted"};
    ++claim.generation;
    if (!claim.started) claim.started = now;
    claim.lease_until = kytestore::SystemUtil::DeadlineAfter(now, 5'000'000);
    tx.Put(key, claim);
    acquired = true;
    return {};
  });
  if (!s.ok() || !acquired) return s;

  ChunkInventoryPage page;
  const v2::local::IoDeadline budget(call.timeout_us);
  Call attempt = call;
  s = ReadInventoryPage(attempt, disk, route, claim.cursor, ChunkInventoryPage::kMaxSlots, page);
  const bool changed = s.code == KYTESTORE_CONFLICT;  // New CS directory incarnation or Coordinator session.
  std::vector<StoreKey> keys;
  std::vector<const InventoryUnit*> candidates;
  if (s.ok()) {
    for (const auto& unit : page.units) {
      const auto group = CreationAuthority::GroupFor(unit);
      if (!group) continue;
      keys.emplace_back(Table::Group, group);
      keys.emplace_back(Table::Physical, unit.id);
      candidates.push_back(&unit);
    }
  }
  std::vector<bool> present;
  // The cluster never reuses an allocated Group or physical unit ID. A disk can receive a managed
  // Create only after its Group commits. One key-only snapshot protects private grants and repair bindings.
  if (s.ok() && !keys.empty())
    s = store_.Background(call, false, [&](Transaction& tx) -> Status {
      present = tx.ExistingKeys(keys);
      if (present.size() != keys.size()) return {KYTESTORE_CORRUPTION, "incomplete inventory lookup"};
      return {};
    });
  std::vector<size_t> reconciled;
  for (size_t i = 0; s.ok() && i < candidates.size(); ++i) {
    const auto& unit = *candidates[i];
    if (present[2 * i] || present[2 * i + 1] || unit.creation_tag != creation_.Tag(cluster_id_, keys[2 * i].owner))
      continue;
    attempt.timeout_us = budget.Remaining();
    if (!attempt.timeout_us) {
      s = {KYTESTORE_DEADLINE_EXCEEDED, "inventory page deadline"};
      break;
    }
    s = chunks_.RemoveInventoryUnit(attempt, disk, unit);
    if (s.ok()) reconciled.push_back(i);
  }
  // An incomplete page never certifies absence. Retry the same page after an interrupted deletion.
  // On an incarnation change start again at slot zero. A stale owner cannot advance a newer walk.
  auto checkpoint = store_.Background(call, true, [&](Transaction& tx) -> Status {
    const auto* previous = tx.Get<DiskInventoryRecord>(key);
    if (!previous || previous->session != disk.session_id || previous->generation != claim.generation)
      return {KYTESTORE_CONFLICT, "superseded disk inventory claim"};
    auto next = claim;
    const auto now = tx.NowMicros();
    next.lease_until = 0;
    next.next_due = 0;
    if (!s.ok()) {
      next.next_due = kytestore::SystemUtil::DeadlineAfter(now, failed_page_retry);
      if (changed) {
        next.cursor = {};
        // Keep the retry delay even if the previous successful walk is old. This timestamp is
        // a conservative lower bound on the next scan of the new directory.
        next.started = now;
      }
    } else if (page.Done()) {
      next.completed = claim.started;
      next.started = 0;
      next.cursor = {};
      next.next_due = kytestore::SystemUtil::DeadlineAfter(now, period);
    } else
      next.cursor = page.cursor;
    if (retry_after_us && next.next_due > now) *retry_after_us = next.next_due - now;
    tx.Put(key, next);
    return {};
  });
  if (!checkpoint.ok()) return checkpoint;
  inventory_orphans_.fetch_add(reconciled.size(), std::memory_order_relaxed);
  for (size_t i : reconciled) {
    const auto& unit = *candidates[i];
    LOG(INFO, (kytestore::logging::Fields{unit.uid, disk.target.node_id, disk.target.disk_id}),
        "event=inventory_orphan_reconciled cluster_id=%llu group=%llu chunk=%llu generation=%llu",
        (unsigned long long)cluster_id_, (unsigned long long)keys[2 * i].owner, (unsigned long long)unit.id,
        (unsigned long long)claim.generation);
  }

  if (s.ok()) {
    ++inventory_pages_;
    inventory_units_ += page.units.size();
    more = !page.Done();
  } else
    ++inventory_failures_;
  return s;
} catch (const StoreFailure& error) {
  return error.status;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, "inventory page allocation failed"};
}
}  // namespace kyte::meta
