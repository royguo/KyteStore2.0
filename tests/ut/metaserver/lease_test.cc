#include <array>
#include <barrier>
#include <cassert>
#include <numeric>
#include <thread>

#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

void ConcurrentNamedLeaseContract(Fixture& f) {
  std::barrier start(2);
  const auto first = f.Mut(), second = f.Mut();
  kytestore_lease_state_t grants[2]{};
  Status results[2]{};
  const auto acquire = [&](size_t slot) {
    start.arrive_and_wait();
    results[slot] = RetryConcurrentUpdate([&] {
      return (slot ? f.b : f.a)
          ->ChangeLease(slot ? second : first, 1, "competing", KYTESTORE_LEASE_ACQUIRE, 100 + slot, 0, 60000, {},
                        grants[slot]);
    });
  };
  std::thread other([&] { acquire(1); });
  acquire(0);
  other.join();
  assert(results[0].ok() != results[1].ok());
  const auto winner = results[0].ok() ? 0 : 1;
  assert(results[1 - winner].code == KYTESTORE_BUSY && grants[winner].fence == 1);
  kytestore_lease_state_t read{};
  assert(f.b->InspectLease(f.call, 1, "competing", read).ok() && read.owner == grants[winner].owner);

  // Two MS instances race to bind the first renewal issuer to the same live grant.
  const auto grant = grants[winner];
  const auto renew = [&](size_t slot) {
    const Mutation heartbeat{f.call, {10 + slot, 1}};
    start.arrive_and_wait();
    results[slot] = RetryConcurrentUpdate([&] {
      return (slot ? f.b : f.a)
          ->ChangeLease(heartbeat, 1, "competing", KYTESTORE_LEASE_RENEW, grant.owner, grant.fence, 70000, {},
                        grants[slot]);
    });
  };
  std::thread peer([&] { renew(1); });
  renew(0);
  peer.join();
  const auto accepted = results[0].ok() ? 0 : 1;
  assert(results[accepted].ok() && results[1 - accepted].code == KYTESTORE_CONFLICT);
  assert(f.a->InspectLease(f.call, 1, "competing", read).ok() && read.expires_us == grants[accepted].expires_us);

  // Different parents compete on a fresh shared slot. The losing batch must leave no private slot behind.
  const char* names[] = {"left", "right"};
  const auto claims = std::array{f.Mut(), f.Mut()};
  for (size_t i = 0; i < 2; ++i) {
    assert(f.a->ChangeLease(f.Mut(), 1, names[i], KYTESTORE_LEASE_ACQUIRE, 200 + i, 0, 60000, {}, grants[i]).ok());
  }
  std::vector<BlobId> heads[2];
  const auto bind = [&](size_t i) {
    const uint64_t ids[] = {i, 2};
    start.arrive_and_wait();
    results[i] = RetryConcurrentUpdate([&] {
      return (i ? f.b : f.a)
          ->ChangeLeaseHeads(claims[i], 1, names[i], grants[i].owner, grants[i].fence, "overlap", ids, {}, heads[i]);
    });
  };
  std::thread contender([&] { bind(1); });
  bind(0);
  contender.join();
  const auto bound = results[0].ok() ? 0 : 1;
  assert(results[bound].ok() && heads[bound].size() == 2);
  assert(results[1 - bound].code == KYTESTORE_BUSY && heads[1 - bound].empty());
  const uint64_t all[] = {0, 1, 2};
  assert(f.b->ChangeLeaseHeads(f.Mut(), 1, names[bound], grants[bound].owner, grants[bound].fence, "overlap", all, {},
                               heads[bound])
             .ok());
  assert(heads[bound].size() == 3);
  const uint64_t middle[] = {1};
  const BlobId published{f.call.cluster_id, (uint64_t{1} << KYTESTORE_BLOB_SEQUENCE_BITS) | 19};
  assert(f.a->ChangeLeaseHeads(f.Mut(), 1, names[bound], grants[bound].owner, grants[bound].fence, "overlap", middle,
                               published, heads[bound])
             .ok());
  auto& observed = heads[1 - bound];
  assert(f.b->InspectLeaseHeads(f.call, 1, "overlap", all, observed).ok());
  assert(observed.size() == 3 && !observed[0].low && observed[1].high == published.high &&
         observed[1].low == published.low && !observed[2].low);
}

// No Cache or Coordinator dependency. Two distinct leases contend for a set of persistent heads.
static void BoundHeads() {
  Fixture f;
  kytestore_lease_state_t a{}, b{};
  const auto grant = [&](std::string_view name, uint64_t id, auto& token) {
    assert(f.a->ChangeLease(f.Mut(), 1, name, KYTESTORE_LEASE_ACQUIRE, id, 0, 5000, {}, token).ok());
  };
  grant("a", 1, a);
  grant("b", 2, b);
  std::vector<BlobId> heads;
  const auto change = [&](const auto& mutation, std::string_view name, const auto& token, std::vector<uint64_t> ids,
                          BlobId head = {}) {
    return f.b->ChangeLeaseHeads(mutation, 1, name, token.owner, token.fence, "directory", ids, head, heads).code;
  };
  BlobId first{f.call.cluster_id, (uint64_t{1} << 48) | 18}, second{first.high, first.low + 1};
  assert(change(f.Mut(), "a", a, {}) == KYTESTORE_INVALID_ARGUMENT);
  assert(change(f.Mut(), "a", a, {1, 1}) == KYTESTORE_INVALID_ARGUMENT);
  assert(change(f.Mut(), "a", a, {2, 1}) == KYTESTORE_INVALID_ARGUMENT);
  assert(change(f.Mut(), "a", a, {1, 2}, first) == KYTESTORE_INVALID_ARGUMENT);
  assert(change(f.Mut(), "a", a, {1}, {first.high, (uint64_t{2} << 48) | 18}) == KYTESTORE_INVALID_ARGUMENT);
  assert(change(f.Mut(), "a", a, {1}, first) == KYTESTORE_CONFLICT);
  const auto bind = f.Mut();
  assert(change(bind, "a", a, {1, 2}) == KYTESTORE_OK && heads.size() == 2 && !heads[0].low);
  assert(change(f.Mut(), "a", a, {1}, first) == KYTESTORE_OK);
  assert(change(f.Mut(), "a", a, {2}, second) == KYTESTORE_OK);
  assert(change(bind, "a", a, {1, 2}) == KYTESTORE_OK && !heads[0].low);
  assert(change(bind, "a", a, {1}) == KYTESTORE_CONFLICT);
  assert(change(f.Mut(), "b", b, {0, 1}) == KYTESTORE_BUSY && heads.empty());
  // The early slot in the rejected batch must still be available.
  assert(change(f.Mut(), "a", a, {0}) == KYTESTORE_OK);
  assert(change(f.Mut(), "b", b, {1}, second) == KYTESTORE_CONFLICT);
  // A bound but unpublished slot and an unbound slot both read as zero. Neither needs a live parent.
  const auto inspect = [&] {
    const uint64_t ids[] = {0, 1, 2, UINT64_MAX};
    assert(f.a->InspectLeaseHeads(f.call, 1, "directory", ids, heads).ok());
    assert(heads.size() == 4 && !heads[0].high && !heads[0].low && !heads[3].high && !heads[3].low);
    assert(heads[1].high == first.high && heads[1].low == first.low);
    assert(heads[2].high == second.high && heads[2].low == second.low);
  };
  f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
  assert(change(f.Mut(), "a", a, {1}, second) == KYTESTORE_UNAVAILABLE);
  inspect();
  assert(f.a->ChangeLease(f.Mut(), 1, "a", KYTESTORE_LEASE_RELEASE, a.owner, a.fence, 0, {}, a).ok());
  f.Restart();
  inspect();
  assert(change(f.Mut(), "b", b, {0, 1, 2}) == KYTESTORE_OK && !heads[0].low && heads[1].low == first.low &&
         heads[2].low == second.low);
  const auto stale = b;
  f.store.now = b.expires_us;
  inspect();
  assert(change(f.Mut(), "b", b, {1}, second) == KYTESTORE_CONFLICT);
  grant("b", 2, b);
  assert(change(f.Mut(), "b", b, {1}, second) == KYTESTORE_CONFLICT);
  assert(change(f.Mut(), "b", b, {1}) == KYTESTORE_OK && heads[0].low == first.low);
  assert(change(f.Mut(), "b", stale, {1}, second) == KYTESTORE_CONFLICT);
  grant("a", 1, a);
  assert(change(f.Mut(), "a", a, {2}) == KYTESTORE_OK && heads[0].low == second.low);
  assert(change(f.Mut(), "a", a, {1}) == KYTESTORE_BUSY);
}

static void ReadOnlyLeaseHeads() {
  Fixture f;
  std::vector<BlobId> heads;
  const auto reject = [&](uint16_t ns, std::string_view directory, const std::vector<uint64_t>& ids,
                          kytestore_status_t code) {
    heads = {{1, 2}};
    assert(f.a->InspectLeaseHeads(f.call, ns, directory, ids, heads).code == code && heads.empty());
  };
  reject(0, "slots", {0}, KYTESTORE_INVALID_ARGUMENT);
  reject(1, "", {0}, KYTESTORE_INVALID_ARGUMENT);
  reject(1, "slots", {}, KYTESTORE_INVALID_ARGUMENT);
  reject(1, "slots", {1, 1}, KYTESTORE_INVALID_ARGUMENT);
  reject(1, "slots", {2, 1}, KYTESTORE_INVALID_ARGUMENT);
  reject(42, "slots", {0}, KYTESTORE_NAMESPACE_NOT_FOUND);
  f.faults.Once("ms.store.read", KYTESTORE_UNAVAILABLE);
  reject(1, "slots", {0}, KYTESTORE_UNAVAILABLE);

  std::vector<uint64_t> ids(KYTESTORE_LEASE_HEAD_BATCH_MAX + 1);
  std::iota(ids.begin(), ids.end(), uint64_t{0});
  reject(1, "slots", ids, KYTESTORE_INVALID_ARGUMENT);
  ids.pop_back();
  assert(f.b->InspectLeaseHeads(f.call, 1, "slots", ids, heads).ok() && heads.size() == ids.size());
  for (const auto& head : heads) assert(!head.high && !head.low);
  RequireCatalogSuccess(f.store.Run(f.call, false, [](Transaction& tx) -> Status {
    for (auto table : {Table::LeaseHead, Table::NamedLease, Table::Operation})
      assert(tx.Keys({table}, {table, UINT64_MAX}, 1).empty());
    return {};
  }));
  // A foreign pointer late in the batch must also discard the earlier results.
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    const BlobId foreign{f.call.cluster_id, (uint64_t{2} << KYTESTORE_BLOB_SEQUENCE_BITS) | 9};
    tx.Put({Table::LeaseHead, 1, 1, "slots"}, LeaseHeadRecord{"parent", 1, foreign});
    return {};
  }));
  reject(1, "slots", {0, 1}, KYTESTORE_CORRUPTION);
}

static void CheckLeaseRows(Fixture& f, size_t operations, size_t grants, size_t renewals) {
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    const auto keys = [&](Table table, size_t count) {
      auto rows = tx.Keys({table}, {table, UINT64_MAX}, count + 1);
      assert(rows.size() == count);
      return rows;
    };
    keys(Table::Operation, operations);
    keys(Table::NamedLease, grants);
    for (const auto& key : keys(Table::LeaseRenewal, renewals))
      assert(!key.index && tx.Find({Table::NamedLease, key.owner, 0, key.name}));
    return {};
  }));
}

static void BatchRenewalContract() {
  Fixture f;
  kytestore_lease_state_t grant{};
  for (auto name : {"queue/2", "queue/10"})
    assert(f.a->ChangeLease(f.Mut(), 1, name, KYTESTORE_LEASE_ACQUIRE, 5, 0, 10, {}, grant).ok());
  std::vector<kytestore_lease_renewal_result_t> results;
  const kytestore_lease_renewal_t a{{"queue/2", 7}, 5, 1}, b{{"queue/10", 8}, 5, 1}, vacant{{"empty", 5}, 5, 1};
  const auto renew = [&](std::vector<kytestore_lease_renewal_t> requests, uint64_t sn, uint32_t ttl = 40) {
    return f.b->BatchRenewLeases({f.call, {77, sn}}, 1, requests, ttl, results).code;
  };
  assert(renew({}, 1) == KYTESTORE_INVALID_ARGUMENT);
  assert(renew({a, b, a}, 1) == KYTESTORE_INVALID_ARGUMENT);
  assert(renew({a, {}}, 1) == KYTESTORE_INVALID_ARGUMENT);
  assert(renew({a}, 1, 0) == KYTESTORE_INVALID_ARGUMENT);
  assert(renew({a}, 1, KYTESTORE_LEASE_MAX_TTL_MS + 1) == KYTESTORE_INVALID_ARGUMENT);
  assert(renew(std::vector<kytestore_lease_renewal_t>(KYTESTORE_LEASE_RENEW_BATCH_MAX + 1), 1) ==
         KYTESTORE_INVALID_ARGUMENT);
  // Preserve request order even though the SQL lock order puts queue/10 first.
  f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
  assert(renew({a, vacant, b}, 1) == KYTESTORE_UNAVAILABLE && results.empty());
  CheckLeaseRows(f, 2, 2, 0);
  const auto expiry = f.store.now + 40000;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(renew({a, vacant, b}, 1) == KYTESTORE_OUTCOME_UNKNOWN && results.empty());
  f.Restart();
  f.store.now += 1000;
  assert(renew({a, vacant, b}, 1) == KYTESTORE_OK && results.size() == 3);
  assert(!results[0].code && results[0].state.expires_us == expiry);
  assert(results[1].code == KYTESTORE_CONFLICT && !results[1].state.owner);
  assert(!results[2].code && results[2].state.expires_us == expiry);
  // A single renewal can advance one resource past an otherwise valid batch replay.
  assert(f.a->ChangeLease({f.call, {77, 3}}, 1, "queue/2", KYTESTORE_LEASE_RENEW, 5, 1, 50, {}, grant).ok());
  assert(renew({b, a}, 2) == KYTESTORE_OK);
  assert(!results[0].code && results[0].state.expires_us == expiry + 1000);
  assert(results[1].code == KYTESTORE_CONFLICT && !results[1].state.expires_us);
  CheckLeaseRows(f, 2, 2, 2);
  f.store.now = expiry + 1000;
  assert(renew({b, a}, 4) == KYTESTORE_OK);
  assert(results[0].code == KYTESTORE_CONFLICT && !results[1].code);
}

static void NamedRenewalReplay() {
  Fixture f;
  kytestore_lease_state_t state{}, reply{};
  const BlobId first{f.call.cluster_id, (uint64_t{1} << KYTESTORE_BLOB_SEQUENCE_BITS) | 9};
  const BlobId next{first.high, first.low + 1};
  assert(f.a->ChangeLease(f.Mut(), 1, "lease", KYTESTORE_LEASE_ACQUIRE, 10, 0, 10, {}, state).ok());
  assert(f.a->ChangeLease(f.Mut(), 1, "lease", KYTESTORE_LEASE_PUBLISH, 10, 1, 0, first, state).ok());
  const auto renew = [&](Service& ms, OperationId id, uint64_t fence, uint32_t ttl = 30) {
    return ms.ChangeLease({f.call, id}, 1, "lease", KYTESTORE_LEASE_RENEW, 10, fence, ttl, {}, reply).code;
  };
  assert(renew(*f.a, {0, 1}, 1) == KYTESTORE_INVALID_ARGUMENT);
  assert(renew(*f.a, {1, 0}, 1) == KYTESTORE_INVALID_ARGUMENT);
  assert(renew(*f.b, {6, 1}, 2) == KYTESTORE_CONFLICT);
  f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
  assert(renew(*f.a, {6, 1}, 1) == KYTESTORE_UNAVAILABLE);
  CheckLeaseRows(f, 2, 1, 0);
  assert(f.b->InspectLease(f.call, 1, "lease", reply).ok() && reply.expires_us == state.expires_us);

  // Lose the first successful reply. A later publication must survive replay of the old head.
  constexpr OperationId original{7, 5}, latest{7, 8};
  const auto expiry = f.store.now + 30000;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(renew(*f.a, original, 1) == KYTESTORE_OUTCOME_UNKNOWN);
  f.Restart();
  f.store.now += 1000;
  assert(f.a->ChangeLease(f.Mut(), 1, "lease", KYTESTORE_LEASE_PUBLISH, 10, 1, 0, next, state).ok());
  assert(renew(*f.b, original, 1) == KYTESTORE_OK);
  assert(reply.owner == 10 && reply.fence == 1 && reply.expires_us == expiry && reply.head.high == first.high &&
         reply.head.low == first.low);
  assert(renew(*f.a, original, 1, 31) == KYTESTORE_CONFLICT);
  assert(renew(*f.a, {8, 9}, 1) == KYTESTORE_CONFLICT);
  assert(renew(*f.b, {7, 4}, 1) == KYTESTORE_CONFLICT);
  assert(f.b->InspectLease(f.call, 1, "lease", state).ok() && state.head.low == next.low && state.expires_us == expiry);
  assert(renew(*f.a, latest, 1) == KYTESTORE_OK && reply.head.low == next.low);
  const auto deadline = f.store.now + 30000;
  assert(reply.expires_us == deadline);
  f.Restart();
  f.store.now = deadline - 1;
  assert(renew(*f.b, original, 1) == KYTESTORE_CONFLICT);
  assert(renew(*f.b, latest, 1) == KYTESTORE_OK && reply.expires_us == deadline);
  f.store.now = deadline;
  assert(renew(*f.b, latest, 1) == KYTESTORE_CONFLICT);
  assert(f.a->InspectLease(f.call, 1, "lease", state).ok() && !state.owner && !state.expires_us);
  CheckLeaseRows(f, 3, 1, 1);

  // The same owner can start a fresh sequence under a new fence. Old requests cannot renew it.
  assert(f.a->ChangeLease(f.Mut(), 1, "lease", KYTESTORE_LEASE_ACQUIRE, 10, 0, 10, {}, state).ok());
  assert(state.fence == 2 && state.head.low == next.low);
  assert(renew(*f.b, latest, 1) == KYTESTORE_CONFLICT);
  assert(renew(*f.b, {8, 1}, 2) == KYTESTORE_OK && reply.fence == 2);
  CheckLeaseRows(f, 4, 1, 1);
  assert(f.b->ChangeLease(f.Mut(), 1, "lease", KYTESTORE_LEASE_RELEASE, 10, 2, 0, {}, state).ok());
  assert(renew(*f.a, {8, 1}, 2) == KYTESTORE_CONFLICT);
  assert(f.b->InspectLease(f.call, 1, "lease", state).ok() && !state.owner && state.fence == 2);
}

static void NamedRenewalScope() {
  Fixture f;
  assert(f.a->CreateNamespace(f.Mut(), 42, "tenant", {}).ok());
  // Reuse each issuer and sequence on three distinct grants with the same owner and fence.
  const auto exercise = [&](uint16_t ns, std::string_view name, uint32_t ttl) {
    kytestore_lease_state_t state{};
    assert(f.a->ChangeLease(f.Mut(), ns, name, KYTESTORE_LEASE_ACQUIRE, 10, 0, 10, {}, state).ok());
    for (uint64_t seq = 1; seq <= 64; ++seq) {
      ++f.store.now;
      assert(f.b->ChangeLease({f.call, {7, seq}}, ns, name, KYTESTORE_LEASE_RENEW, 10, 1, ttl, {}, state).ok());
      assert(state.expires_us == f.store.now + ttl * 1000);
    }
  };
  exercise(1, "a", 20);
  exercise(1, "b", 30);
  exercise(42, "a", 40);
  CheckLeaseRows(f, 4, 3, 3);
}

void NamedLeaseContract() {
  BatchRenewalContract();
  NamedRenewalReplay();
  NamedRenewalScope();
  ReadOnlyLeaseHeads();
  BoundHeads();
  Fixture f;
  ConcurrentNamedLeaseContract(f);
  kytestore_lease_state_t state{}, replay{}, second{};
  const auto original = f.Mut();
  const auto change = [&](auto& service, const auto& mutation, uint32_t action, uint64_t owner, uint64_t fence,
                          uint32_t ttl, BlobId head, auto& out) {
    return service->ChangeLease(mutation, 1, "manifest", action, owner, fence, ttl, head, out);
  };
  assert(f.a->InspectLease(f.call, 1, "manifest", state).code == KYTESTORE_NOT_FOUND);
  assert(change(f.a, original, KYTESTORE_LEASE_ACQUIRE, 10, 0, 10, {}, state).ok());
  assert(state.fence == 1 && state.expires_us == f.store.now + 10000);
  assert(change(f.b, original, KYTESTORE_LEASE_ACQUIRE, 10, 0, 10, {}, replay).ok());
  assert(replay.fence == state.fence && replay.expires_us == state.expires_us);
  assert(change(f.b, original, KYTESTORE_LEASE_ACQUIRE, 10, 0, 20, {}, replay).code == KYTESTORE_CONFLICT);
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_ACQUIRE, 20, 0, 1, {}, replay).code == KYTESTORE_BUSY);
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_RENEW, 20, 1, 1, {}, replay).code == KYTESTORE_CONFLICT);
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_RENEW, 10, 1, 30, {}, replay).ok());
  BlobId head{f.call.cluster_id, (uint64_t{1} << 48) | 9};
  assert(change(f.a, f.Mut(), KYTESTORE_LEASE_PUBLISH, 10, 1, 0, head, state).ok());
  f.store.now = replay.expires_us;
  assert(f.b->InspectLease(f.call, 1, "manifest", state).ok() && !state.owner && state.head.low == head.low);
  f.Restart();
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_ACQUIRE, 20, 0, 10, {}, second).ok());
  assert(second.fence == 2 && second.head.low == head.low);
  for (auto action : {KYTESTORE_LEASE_RELEASE, KYTESTORE_LEASE_RENEW, KYTESTORE_LEASE_PUBLISH}) {
    assert(change(f.a, f.Mut(), action, 10, 1, action == KYTESTORE_LEASE_RENEW ? 10 : 0,
                  action == KYTESTORE_LEASE_PUBLISH ? head : BlobId{}, replay)
               .code == KYTESTORE_CONFLICT);
  }
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_RELEASE, 20, 2, 0, {}, replay).ok() && !replay.owner);
  assert(change(f.a, f.Mut(), KYTESTORE_LEASE_RELEASE, 20, 2, 0, {}, replay).ok() && !replay.owner);
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_RELEASE, 99, 2, 0, {}, replay).code == KYTESTORE_CONFLICT);
  assert(change(f.a, f.Mut(), KYTESTORE_LEASE_ACQUIRE, 10, 0, 0, {}, replay).code == KYTESTORE_INVALID_ARGUMENT);
  assert(f.a->ChangeLease(f.Mut(), 99, "manifest", KYTESTORE_LEASE_ACQUIRE, 10, 0, 1, {}, replay).code ==
         KYTESTORE_NAMESPACE_NOT_FOUND);
}
}  // namespace kytestore::tests::metaserver_service
