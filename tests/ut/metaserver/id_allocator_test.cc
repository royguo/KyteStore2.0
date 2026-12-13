#include <cassert>
#include <future>

#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

// The gate pauses only the dedicated reservation worker. Ordinary catalog transactions keep running.
class ReservationGate final : public MetadataStore {
 public:
  explicit ReservationGate(MemoryStore& store) : store_(store) {}
  Status ReserveIds(const Call& call, IdKind kind, uint64_t count, IdRange& out) override {
    {
      std::unique_lock lock(mutex_);
      const auto attempt = ++attempts_;
      changed_.notify_all();
      assert(changed_.wait_for(lock, std::chrono::seconds(5), [&] { return allowed_ >= attempt; }));
    }
    return store_.ReserveIds(call, kind, count, out);
  }
  Status Run(const Call& call, bool write, const std::function<Status(Transaction&)>& action) override {
    return store_.Run(call, write, action);
  }
  void WaitForAttempt(unsigned attempt) {
    std::unique_lock lock(mutex_);
    assert(changed_.wait_for(lock, std::chrono::seconds(3), [&] { return attempts_ >= attempt; }));
    assert(attempts_ == attempt);
  }
  void Allow(unsigned attempts) {
    std::lock_guard lock(mutex_);
    allowed_ = attempts;
    changed_.notify_all();
  }
  unsigned Attempts() {
    std::lock_guard lock(mutex_);
    return attempts_;
  }

 private:
  MemoryStore& store_;
  std::mutex mutex_;
  std::condition_variable changed_;
  unsigned attempts_ = 0, allowed_ = 1;
};

static void ExhaustedSessionReplay() {
  Fixture f;
  IdRange padding;
  assert(f.store.ReserveIds(f.call, IdKind::Session, UINT64_MAX - 1, padding).ok());
  const auto create = f.Mut();
  SessionLease lease;
  assert(f.a->CreateSession(create, "writer", lease).ok());
  assert(lease.session_id == UINT64_MAX && f.store.receipt_fetches == 0);
  const auto expires = f.store.now + lease.remaining_lease_us;

  // A failed receipt read supplies no evidence that the original operation was rejected.
  f.faults.Once("ms.store.read", KYTESTORE_UNAVAILABLE);
  assert(f.b->CreateSession(create, "writer", lease).code == KYTESTORE_UNAVAILABLE && !lease.session_id);
  f.store.now = expires - 1;
  assert(f.b->CreateSession(create, "writer", lease).ok());
  assert(lease.session_id == UINT64_MAX && lease.remaining_lease_us == 1);
  f.store.now = expires;
  assert(f.b->CreateSession(create, "writer", lease).ok());
  assert(lease.session_id == UINT64_MAX && !lease.remaining_lease_us);

  // Unrelated transaction failures must not be mistaken for allocator exhaustion.
  const auto reads = f.store.receipt_fetches.load();
  for (const auto code : {KYTESTORE_METADATA_LIMIT_EXCEEDED, KYTESTORE_OUTCOME_UNKNOWN}) {
    f.faults.Once("ms.store.begin", code);
    assert(f.b->CreateSession(create, "writer", lease).code == code && !lease.session_id);
  }
  assert(f.store.receipt_fetches == reads);

  const auto fresh = f.Mut();
  assert(f.b->CreateSession(fresh, "writer", lease).code == KYTESTORE_METADATA_LIMIT_EXCEEDED);
  assert(!lease.session_id && !lease.remaining_lease_us);
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Find(StoreKey::Operation(0, fresh.operation_id)));
    assert(tx.Required<SessionRecord>({Table::Session, UINT64_MAX}).expires == expires);
    assert(tx.Find({Table::SessionExpiry, expires, UINT64_MAX}));
    assert(tx.Keys({Table::Session}, {Table::Session, UINT64_MAX}, 2).size() == 1);
    return {};
  }));
}

static void InvalidSessionReceipts() {
  Fixture f;
  IdRange exhausted;
  assert(f.store.ReserveIds(f.call, IdKind::Session, UINT64_MAX, exhausted).ok());
  const auto create = f.Mut();
  constexpr std::string_view instance = "writer";
  const auto replay = [&](OperationState state) {
    OperationRecord record{MutationMethod::CreateSession, Arguments().Add(instance).Hash(), std::move(state)};
    RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
      tx.Put(StoreKey::Operation(0, create.operation_id), record);
      return {};
    }));
    SessionLease lease;
    const auto status = f.b->CreateSession(create, instance, lease);
    assert(!lease.session_id && !lease.remaining_lease_us);
    return status.code;
  };
  assert(replay(Pending{1}) == KYTESTORE_CORRUPTION);
  assert(replay(CompletedOperation{{}, BlobId{f.call.cluster_id, 1}}) == KYTESTORE_CORRUPTION);
  assert(replay(CompletedOperation{{}, SessionLease{f.call.cluster_id + 1, 1}}) == KYTESTORE_CORRUPTION);
  assert(replay(CompletedOperation{{}, SessionLease{f.call.cluster_id, 0}}) == KYTESTORE_CORRUPTION);
  assert(replay(CompletedOperation{{KYTESTORE_INVALID_ARGUMENT, "rejected"}, {}}) == KYTESTORE_INVALID_ARGUMENT);
}

void IdAllocatorContract() {
  ExhaustedSessionReplay();
  InvalidSessionReceipts();
  using namespace std::chrono_literals;
  Fixture f;
  assert(StoreKey::Operation(0, {7, 9}) < StoreKey::Operation(0, {7, 10}));
  assert(StoreKey::Operation(0, {7, 255}) < StoreKey::Operation(0, {7, 256}));
  assert(StoreKey::Operation(0, {7, UINT64_MAX}).name.size() == sizeof(uint64_t));
  auto options = f.options;
  assert(options.id_batch_size == 1'000'000 && options.id_low_watermark == 100'000);
  {
    Fixture fresh;
    ReservationGate gate(fresh.store);
    IdAllocator allocator(gate, fresh.call.cluster_id, options.id_batch_size, options.id_low_watermark);
    uint64_t id = 0;
    assert(allocator.WaitNext(IdKind::Blob, 1, kyte::v2::local::IoDeadline(1'000'000), id).ok() && id == 1);
    for (uint64_t expected = 2; expected < 900'000; ++expected) assert(allocator.TryNext(IdKind::Blob) == expected);
    assert(gate.Attempts() == 1);
    assert(allocator.TryNext(IdKind::Blob) == 900'000);
    gate.WaitForAttempt(2);
    // A peer may reserve the intervening numbers. Keep serving the old current range before the nonadjacent standby.
    IdRange peer;
    assert(fresh.store.ReserveIds(fresh.call, IdKind::Blob, 17, peer).ok() && peer.last == 1'000'017);
    gate.Allow(2);
    const auto limit = std::chrono::steady_clock::now() + 2s;
    for (;;) {
      kyte::protocol::OpenMetricsCounters metrics;
      allocator.Metrics(metrics);
      if (metrics.Finish().find("ids_available{kind=\"blob\"} 1100000") != std::string::npos) break;
      assert(std::chrono::steady_clock::now() < limit);
      std::this_thread::sleep_for(1ms);
    }
    for (uint64_t expected = 900'001; expected <= 1'000'000; ++expected)
      assert(allocator.TryNext(IdKind::Blob) == expected);
    assert(allocator.TryNext(IdKind::Blob) == 1'000'018 && gate.Attempts() == 2);
  }
  {
    Fixture typed;
    IdRange span;
    for (const auto kind : {IdKind::Blob, IdKind::Chunk, IdKind::Task, IdKind::Session}) {
      assert(typed.store.ReserveIds(typed.call, kind, 4, span).ok() && span.Take(4) == 1);
      auto other = typed.call;
      ++other.cluster_id;
      assert(typed.store.ReserveIds(other, kind, 3, span).ok() && span.Take(3) == 1);
    }
    assert(typed.store.ReserveIds(typed.call, IdKind::Count, 1, span).code == KYTESTORE_INVALID_ARGUMENT);
    IdAllocator a(typed.store, typed.call.cluster_id, 4, 0), b(typed.store, typed.call.cluster_id, 4, 0);
    const auto take = [](IdAllocator& ids, uint64_t width) {
      uint64_t first = 0;
      assert(ids.WaitNext(IdKind::Chunk, width, kyte::v2::local::IoDeadline(3'000'000), first).ok());
      return first;
    };
    assert(take(a, 3) == 5);
    assert(take(b, 3) == 9);
    assert(take(a, 3) == 13);
    // The last unused ID in the first range survives a larger, nonadjacent reservation.
    assert(take(a, 1) == 8);
    std::array<std::future<std::vector<uint64_t>>, 8> callers;
    for (size_t i = 0; i < callers.size(); ++i) {
      callers[i] = std::async(std::launch::async, [&, i] {
        std::vector<uint64_t> issued;
        for (size_t j = 0; j < 48; ++j) {
          const auto width = std::array{1U, 3U, 15U, 65U}[(j + i) % 4];
          const auto first = take(i % 2 ? a : b, width);
          for (unsigned k = 0; k < width; ++k) issued.push_back(first + k);
        }
        return issued;
      });
    }
    std::set<uint64_t> unique{5, 6, 7, 8, 9, 10, 11, 13, 14, 15};
    for (auto& caller : callers)
      for (auto id : caller.get()) assert(unique.insert(id).second);
  }
  {
    // Queue a Session refill before the first Task refill fails. The worker must publish the
    // Session range while retrying the Task range is still blocked at the gate.
    Fixture fresh;
    ReservationGate gate(fresh.store);
    gate.Allow(0);
    IdAllocator ids(gate, fresh.call.cluster_id, 4, 0);
    assert(!ids.TryNext(IdKind::Task));
    gate.WaitForAttempt(1);
    assert(!ids.TryNext(IdKind::Session));
    fresh.faults.Once("ms.ids.before_commit", KYTESTORE_UNAVAILABLE);
    gate.Allow(2);
    uint64_t id = 0;
    const kyte::v2::local::IoDeadline deadline(3'000'000);
    assert(ids.WaitNext(IdKind::Session, 1, deadline, id).ok() && id == 1);
    gate.WaitForAttempt(3);
    assert(!ids.TryNext(IdKind::Task));
    gate.Allow(3);
    assert(ids.WaitNext(IdKind::Task, 1, deadline, id).ok() && id == 1);
  }
  options.id_batch_size = options.id_low_watermark;
  assert(!options.Valid());
  options.id_low_watermark = options.id_batch_size = 0;
  assert(!options.Valid());
  options.id_batch_size = 6;
  assert(options.Valid());
  options.id_low_watermark = 2;
  ReservationGate gate(f.store);
  Service service(f.call.cluster_id, gate, f.coordinator, f.chunks, options);
  const auto create = [&](Service& ms, Mutation m, const std::string& name, BlobId& out) {
    return ms.CreateBlob(m, {4096, ReplicaType::Replica, name, {}, 1}, out);
  };
  BlobId id;
  auto first = f.Mut();
  assert(gate.Attempts() == 0 && create(service, first, "first", id).ok() && (id.low & kMaxBlobSequence) == 1);
  for (unsigned i = 2; i <= 4; ++i) {
    assert(gate.Attempts() == 1);
    assert(create(service, f.Mut(), std::to_string(i), id).ok() && (id.low & kMaxBlobSequence) == i);
  }
  gate.WaitForAttempt(2);
  // The outstanding refill may fail definitively or lose a COMMIT reply. Serve the remaining local IDs meanwhile.
  for (unsigned i = 5; i <= 6; ++i)
    assert(create(service, f.Mut(), std::to_string(i), id).ok() && (id.low & kMaxBlobSequence) == i);
  assert(create(service, first, "first", id).ok() && (id.low & kMaxBlobSequence) == 1);
  assert(create(service, first, "other", id).code == KYTESTORE_CONFLICT);
  auto late = f.Mut();
  auto brief = late;
  brief.call.timeout_us = 20'000;
  assert(create(service, brief, "late", id).code == KYTESTORE_DEADLINE_EXCEEDED && !id.low);
  OperationState record;
  const BlobCreateOptions args{4096, ReplicaType::Replica, "late", {}, 1};
  assert(service
             .QueryOperation(f.call, {late.operation_id, MutationMethod::CreateBlob, {}, Arguments().Add(args).Hash()},
                             record)
             .ok() &&
         std::holds_alternative<OperationNotRecorded>(record));
  auto pending = std::async(std::launch::async, [&] {
    BlobId result;
    assert(create(service, late, "late", result).ok());
    return result.low & kMaxBlobSequence;
  });
  assert(pending.wait_for(20ms) == std::future_status::timeout);
  assert(service.LookupBlobId(f.call, "first", id).ok() && (id.low & kMaxBlobSequence) == 1);
  assert(gate.Attempts() == 2);
  f.faults.Once("ms.ids.before_commit", KYTESTORE_UNAVAILABLE);
  gate.Allow(2);
  gate.WaitForAttempt(3);
  f.faults.Once("ms.ids.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  gate.Allow(3);
  gate.WaitForAttempt(4);
  assert(pending.wait_for(20ms) == std::future_status::timeout);
  gate.Allow(UINT32_MAX);
  assert(pending.get() == 13);
  assert(service.WorkMetricsText().find("id_refills_total{kind=\"blob\",outcome=\"failed\"} 2") != std::string::npos);
  Service peer(f.call.cluster_id, gate, f.coordinator, f.chunks, options);
  assert(create(peer, f.Mut(), "peer", id).ok() && (id.low & kMaxBlobSequence) == 19);
  assert(create(service, f.Mut(), "older-range", id).ok() && (id.low & kMaxBlobSequence) == 14);
  service.StopIdAllocator();
  assert(create(peer, late, "late", id).ok() && (id.low & kMaxBlobSequence) == 13);
  // A cold burst shares one in-flight reservation. Stop wakes every waiter before waiting for the store to return.
  ReservationGate stopped(f.store);
  stopped.Allow(0);
  Service stopping(f.call.cluster_id, stopped, f.coordinator, f.chunks, options);
  std::vector<std::future<Status>> callers;
  for (unsigned i = 0; i < 8; ++i) {
    callers.push_back(std::async(std::launch::async, [&, i, m = f.Mut()] {
      BlobId result;
      return create(stopping, m, "stop-" + std::to_string(i), result);
    }));
  }
  stopped.WaitForAttempt(1);
  auto closed = std::async(std::launch::async, [&] { stopping.StopIdAllocator(); });
  for (auto& caller : callers) assert(caller.get().code == KYTESTORE_UNAVAILABLE);
  assert(stopped.Attempts() == 1);
  stopped.Allow(UINT32_MAX);
  closed.get();
  // A permanently exhausted cluster can still replay earlier decisions, including after a process restart.
  Fixture end;
  auto c = end.call;
  IdRange padding;
  assert(end.store.ReserveIds(c, IdKind::Blob, kMaxBlobSequence - 1, padding).ok());
  Service last(c.cluster_id, end.store, end.coordinator, end.chunks, options);
  first.call = c;
  assert(create(last, first, "last", id).ok() && (id.low & kMaxBlobSequence) == kMaxBlobSequence);
  auto beyond = first;
  ++beyond.operation_id.low;
  assert(create(last, beyond, "beyond", id).code == KYTESTORE_METADATA_LIMIT_EXCEEDED && !id.low);
  assert(create(last, first, "last", id).ok() && (id.low & kMaxBlobSequence) == kMaxBlobSequence);
}
}  // namespace kytestore::tests::metaserver_service
