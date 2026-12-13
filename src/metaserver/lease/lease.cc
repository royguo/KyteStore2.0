#include <algorithm>
#include <array>
#include <map>

#include "common/log.h"
#include "common/system_util.h"
#include "metaserver/blob_validation.h"
#include "metaserver/service.h"

namespace kyte::meta {
Status Service::ChangeLease(const Mutation& m, uint16_t ns, std::string_view name, uint32_t action, uint64_t owner,
                            uint64_t fence, uint32_t ttl_ms, BlobId head, kytestore_lease_state_t& out) {
  out = {};
  const bool timed = action == KYTESTORE_LEASE_ACQUIRE || action == KYTESTORE_LEASE_RENEW;
  if (!ns || !BlobValidation::ValidName({name.data(), name.size()}) || !owner || action < KYTESTORE_LEASE_ACQUIRE ||
      action > KYTESTORE_LEASE_PUBLISH || (action == KYTESTORE_LEASE_ACQUIRE) != (fence == 0) ||
      timed != (ttl_ms != 0) || ttl_ms > KYTESTORE_LEASE_MAX_TTL_MS ||
      (action == KYTESTORE_LEASE_PUBLISH ? head.high != m.call.cluster_id || !BlobValidation::InNamespace(head, ns)
                                         : head.high || head.low))
    return {KYTESTORE_INVALID_ARGUMENT, "invalid named lease request"};
  if (action == KYTESTORE_LEASE_RENEW) {
    std::vector<kytestore_lease_renewal_result_t> results;
    const kytestore_lease_renewal_t item{{name.data(), name.size()}, owner, fence};
    auto s = BatchRenewLeases(m, ns, std::array{item}, ttl_ms, results);
    if (!s.ok()) return s;
    if (results.front().code) return {results.front().code, "resource lease is stale"};
    out = results.front().state;
    return {};
  }
  const StoreKey key{Table::NamedLease, ns, 0, std::string(name)};
  auto args = Arguments().Add(ns).Add(name).Add(action).Add(owner).Add(fence).Add(ttl_ms).Add(head);
  // The receipt, owner, generation and optional publication commit in one store transaction.
  // Retaining the record after release prevents generation reuse after restart or takeover.
  auto status = Decide(m, MutationMethod::ChangeLease, 0, args, out, [&](Transaction& tx, Change& change) -> Status {
    if (ns != KYTESTORE_DEFAULT_NAMESPACE_ID && !tx.Find({Table::Namespace, ns}))
      return {KYTESTORE_NAMESPACE_NOT_FOUND, "unknown lease namespace"};
    const auto* existing = tx.Get<kytestore_lease_state_t>(key);
    auto state = existing ? *existing : kytestore_lease_state_t{};
    const auto now = tx.NowMicros();
    const bool live = state.owner && state.expires_us > now;
    if (action == KYTESTORE_LEASE_ACQUIRE) {
      if (live) return {KYTESTORE_BUSY, "resource lease is held"};
      if (state.fence == UINT64_MAX) return {KYTESTORE_OUT_OF_RANGE, "lease generation exhausted"};
      ++state.fence;
      state.owner = owner;
    } else if (action == KYTESTORE_LEASE_RELEASE && !state.expires_us && state.owner == owner && state.fence == fence) {
      // An application may retry a successful release with a fresh RPC identity after losing its reply.
      state.owner = 0;
      change.value = state;
      return {};
    } else if (!live || state.owner != owner || state.fence != fence) {
      return {KYTESTORE_CONFLICT, "resource lease is stale"};
    }
    if (action == KYTESTORE_LEASE_ACQUIRE)
      state.expires_us = kytestore::SystemUtil::DeadlineAfter(now, uint64_t{ttl_ms} * 1000);
    if (action == KYTESTORE_LEASE_RELEASE) state.expires_us = 0;
    if (action == KYTESTORE_LEASE_PUBLISH) state.head = head;
    if (existing)
      tx.Put(key, state);
    else if (!tx.InsertIfAbsent(key, state))
      return {KYTESTORE_BUSY, "concurrent resource acquisition"};
    if (action == KYTESTORE_LEASE_RELEASE) state.owner = 0;
    change.value = state;
    return {};
  });
  if (status.ok())
    LOG(INFO, "event=named_lease cluster_id=%llu namespace_id=%u action=%u owner=%llu fence=%llu operation=%llu/%llu",
        (unsigned long long)m.call.cluster_id, ns, action, (unsigned long long)owner, (unsigned long long)out.fence,
        (unsigned long long)m.operation_id.high, (unsigned long long)m.operation_id.low);
  return status;
}

// The heartbeat ID is scoped to each live resource and fence. A replay in a different batch
// still returns the original head and expiry, without adding a catalog operation record.
static Status RenewOne(Transaction& tx, const StoreKey& key, const StoreKey& receipt,
                       const kytestore_lease_renewal_t& request, OperationId id, uint64_t now, uint32_t ttl_ms,
                       StorePage& writes, kytestore_lease_renewal_result_t& result) {
  result = {KYTESTORE_CONFLICT, {}};
  const auto* lease = tx.Get<kytestore_lease_state_t>(key);
  if (!lease || lease->owner != request.owner || lease->fence != request.fence || lease->expires_us <= now) return {};
  const auto* last = tx.Get<LeaseRenewalRecord>(receipt);
  if (last && last->fence > request.fence) return {KYTESTORE_CORRUPTION, "heartbeat exceeds lease generation"};
  if (last && last->fence == request.fence) {
    // Issuers are allocated in ranges. Only the sequence within a single issuer is ordered.
    if (id.high != last->heartbeat.high || id.low < last->heartbeat.low) return {};
    if (id.low == last->heartbeat.low) {
      if (last->ttl_ms == ttl_ms) {
        result = {KYTESTORE_OK, *lease};
        result.state.head = last->head;
      }
      return {};
    }
  }
  result = {KYTESTORE_OK, *lease};
  result.state.expires_us = kytestore::SystemUtil::DeadlineAfter(now, uint64_t{ttl_ms} * 1000);
  writes.emplace_back(key, result.state);
  writes.emplace_back(receipt, LeaseRenewalRecord{request.fence, id, ttl_ms, result.state.head});
  return {};
}

Status Service::BatchRenewLeases(const Mutation& m, uint16_t ns, std::span<const kytestore_lease_renewal_t> requests,
                                 uint32_t ttl_ms, std::vector<kytestore_lease_renewal_result_t>& out) {
  out.clear();
  const auto id = m.operation_id;
  const size_t count = requests.size();
  if (!ns || !id.high || !id.low || !ttl_ms || ttl_ms > KYTESTORE_LEASE_MAX_TTL_MS || !count ||
      count > KYTESTORE_LEASE_RENEW_BATCH_MAX)
    return {KYTESTORE_INVALID_ARGUMENT};
  std::map<std::string, size_t> order;
  for (size_t i = 0; i < count; ++i) {
    const auto& item = requests[i];
    if (!item.owner || !item.fence || !BlobValidation::ValidName(item.resource) ||
        !order.emplace(std::string(item.resource.data, item.resource.size), i).second)
      return {KYTESTORE_INVALID_ARGUMENT, "invalid or duplicate lease renewal"};
  }
  // Match the SQL record key order, including for requests with overlapping resource sets.
  // Lock all parents before their receipts and sample the store clock after those locks.
  std::vector<StoreKey> keys;
  keys.reserve(2 * count);
  for (auto table : {Table::NamedLease, Table::LeaseRenewal})
    for (const auto& entry : order) keys.push_back({table, ns, 0, entry.first});
  std::vector<kytestore_lease_renewal_result_t> results(count);
  auto status = Transact(m.call, Access::Write, [&](Transaction& tx) -> Status {
    tx.PrefetchLeaseRows(keys);
    const auto now = tx.NowMicros();
    StorePage writes;
    writes.reserve(keys.size());
    size_t i = 0;
    for (const auto& [name, index] : order) {
      auto s = RenewOne(tx, keys[i], keys[i + count], requests[index], id, now, ttl_ms, writes, results[index]);
      if (!s.ok()) return s;
      ++i;
    }
    if (!writes.empty()) tx.SaveLeaseRows({}, std::move(writes));
    return {};
  });
  if (status.ok()) {
    out.swap(results);
    if (m.call.reply_hint) m.call.reply_hint->execution = control::Execution::OperationDecided;
  }
  return status;
}

static bool ValidLeaseBatch(std::string_view directory, std::span<const uint64_t> ids) {
  if (!BlobValidation::ValidName({directory.data(), directory.size()}) || ids.empty() ||
      ids.size() > KYTESTORE_LEASE_HEAD_BATCH_MAX)
    return false;
  for (size_t i = 1; i < ids.size(); ++i)
    if (ids[i] <= ids[i - 1]) return false;
  return true;
}

static std::vector<StoreKey> LoadSlots(Transaction& tx, uint16_t ns, std::string_view directory,
                                       std::span<const uint64_t> ids) {
  std::vector<StoreKey> keys;
  keys.reserve(ids.size());
  for (auto id : ids) keys.push_back({Table::LeaseHead, ns, id, std::string(directory)});
  tx.PrefetchLeaseRows(keys);
  return keys;
}

// A pointer survives its publisher. Read all slots in one snapshot, including holes, without
// checking ownership or taking the write path. A committed head does not pin its data files.
Status Service::InspectLeaseHeads(const Call& call, uint16_t ns, std::string_view directory,
                                  std::span<const uint64_t> ids, std::vector<BlobId>& out) {
  out.clear();
  if (!ns || !ValidLeaseBatch(directory, ids)) return {KYTESTORE_INVALID_ARGUMENT};
  std::vector<BlobId> heads;
  auto status = Transact(call, Access::ReadMap, [&](Transaction& tx) -> Status {
    if (ns != KYTESTORE_DEFAULT_NAMESPACE_ID && !tx.Find({Table::Namespace, ns}))
      return {KYTESTORE_NAMESPACE_NOT_FOUND, "unknown lease namespace"};
    heads.clear();
    heads.reserve(ids.size());
    for (const auto& key : LoadSlots(tx, ns, directory, ids)) {
      const auto* row = tx.Get<LeaseHeadRecord>(key);
      const auto head = row ? row->head : BlobId{};
      if ((head.high || head.low) && (head.high != call.cluster_id || !BlobValidation::InNamespace(head, ns)))
        return {KYTESTORE_CORRUPTION, "invalid published lease head"};
      heads.push_back(head);
    }
    return {};
  });
  if (status.ok()) out.swap(heads);
  return status;
}

// The caller's lease is the only clock and fence. Slots have no independent heartbeat.
// Reading the previous parent in the same transaction prevents a transfer racing a renewal.
Status Service::ChangeLeaseHeads(const Mutation& m, uint16_t ns, std::string_view parent, uint64_t owner,
                                 uint64_t fence, std::string_view directory, std::span<const uint64_t> ids, BlobId next,
                                 std::vector<BlobId>& out) {
  out.clear();
  const bool publish = next.high || next.low;
  if (!ns || !owner || !fence || !BlobValidation::ValidName({parent.data(), parent.size()}) ||
      !ValidLeaseBatch(directory, ids) ||
      (publish && (ids.size() != 1 || next.high != m.call.cluster_id || !BlobValidation::InNamespace(next, ns))))
    return {KYTESTORE_INVALID_ARGUMENT};
  auto args = Arguments().Add(ns).Add(parent).Add(owner).Add(fence).Add(directory).Add(next);
  for (auto id : ids) args.Add(id);
  const StoreKey grant{Table::NamedLease, ns, 0, std::string(parent)};
  return Decide(m, MutationMethod::ChangeLeaseHeads, 0, args, out, [&](Transaction& tx, Change& change) -> Status {
    // Pin slots before lease rows. A renewal only touches its parent, never a slot.
    auto keys = LoadSlots(tx, ns, directory, ids);
    // Two writers exchanging slots may each need to lock both parents. Acquire them in the
    // same order even when their slot sets are disjoint. A publication needs only its own parent.
    std::map<std::string, const kytestore_lease_state_t*> parents{{grant.name, nullptr}};
    for (const auto& key : keys) {
      const auto* current = tx.Get<LeaseHeadRecord>(key);
      if (current && !publish) parents.try_emplace(current->parent, nullptr);
    }
    for (auto& [name, lease] : parents) lease = tx.Get<kytestore_lease_state_t>({Table::NamedLease, ns, 0, name});
    const auto* state = parents.at(grant.name);
    const auto now = tx.NowMicros();
    if (!state || state->owner != owner || state->fence != fence || state->expires_us <= now)
      return {KYTESTORE_CONFLICT, "resource lease is stale"};
    std::vector<BlobId> heads;
    heads.reserve(ids.size());
    StorePage fresh, existing;
    for (const auto& key : keys) {
      const auto* current = tx.Get<LeaseHeadRecord>(key);
      const bool bound = current && current->parent == parent && current->fence == fence;
      if (publish && !bound) return {KYTESTORE_CONFLICT, "slot is not bound to this grant"};
      if (!bound && current && current->parent != parent) {
        const auto* prior = parents.at(current->parent);
        if (!prior) return {KYTESTORE_CORRUPTION, "bound slot has no parent"};
        if (prior->expires_us > now && prior->fence == current->fence)
          return {KYTESTORE_BUSY, "slot still belongs to a live grant"};
      }
      const auto head = publish ? next : (current ? current->head : BlobId{});
      heads.push_back(head);
      if (bound && !publish) continue;
      (current ? existing : fresh).emplace_back(key, LeaseHeadRecord{grant.name, fence, head});
    }
    tx.SaveLeaseRows(std::move(fresh), std::move(existing));
    change.value = std::move(heads);
    return {};
  });
}

Status Service::InspectLease(const Call& call, uint16_t ns, std::string_view name, kytestore_lease_state_t& out) {
  out = {};
  if (!ns || !BlobValidation::ValidName({name.data(), name.size()})) return {KYTESTORE_INVALID_ARGUMENT};
  kytestore_lease_state_t snapshot{};
  auto status = Transact(call, Access::ReadMap, [&](Transaction& tx) -> Status {
    auto* row = tx.Get<kytestore_lease_state_t>({Table::NamedLease, ns, 0, std::string(name)});
    if (!row) return {KYTESTORE_NOT_FOUND};
    snapshot = *row;
    if (snapshot.expires_us <= tx.NowMicros()) snapshot.owner = snapshot.expires_us = 0;
    return {};
  });
  if (status.ok()) out = snapshot;
  return status;
}
}  // namespace kyte::meta
