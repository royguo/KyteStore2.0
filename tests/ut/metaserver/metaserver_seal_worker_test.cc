#include <cassert>
#include <condition_variable>
#include <thread>

#ifdef KYTE_HAS_PHOTON
#include "client/cooperative_condition.h"
#include "client/native_control.h"
#endif
#include "metaserver/background/physical_worker.h"
#include "metaserver/background/work_claim.h"
#include "ut/common/metaserver_fixture.h"
#include "ut/common/stderr_capture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

static void DispatchPlanContract() {
  assert(PhysicalAdmission::TicketLimit(0, false, true) == 0);
  assert(PhysicalAdmission::TicketLimit(16, false, false) == ServiceOptions::kMaxWorkClaim);
  assert(PhysicalAdmission::TicketLimit(16, true, false) == 0);
  assert(PhysicalAdmission::TicketLimit(16, true, true) == 16 * ServiceOptions::kPhysicalPerDisk);

  assert(PhysicalAdmission::TicketLimit(1, true, true) == 2);
  assert(PhysicalAdmission::TicketLimit(128, true, true) == ServiceOptions::kPressureClaimTickets);

  const ChunkServerTarget disk{"node-a", "ssd"}, other{"node-b", "ssd"};
  ReplicaWork seal{};
  seal.target.replica.target = disk;
  seal.target.replica.unique_id = 7;
  seal.action = SealWork{};
  auto sibling = seal;
  sibling.target.replica.target = other;
  WorkClaimWindow window;
  window.free_lanes = 1;
  window.busy = {disk};

  // Joining a previously planned packet consumes no new lane, even across an intervening disk.
  assert(window.Assign(seal) && window.Assign(sibling));
  for (size_t i = 1; i < protocol::kDiskSealBatch; ++i) {
    assert(window.Assign(seal));
    assert(window.assignment.back() == 0);
  }
  assert(window.packets.size() == 2 && window.packets[0].entries == protocol::kDiskSealBatch);
  assert(window.packets[1].disk == other && window.packets[1].entries == 1 && window.assignment[1] == 1);
  const auto count = window.assignment.size();
  assert(!window.Assign(seal) && window.assignment.size() == count);
  window.busy.clear();
  assert(window.Assign(seal) && window.assignment.back() == 2 && window.packets[2].entries == 1);

  // A retry, an unbound or admission Seal, a frozen Seal and a Delete must each start an individual RPC.
  const auto individual = [&](const ReplicaWork& work) {
    WorkClaimWindow page;
    page.free_lanes = 2;
    assert(page.Assign(seal) && page.Assign(work));
    assert(page.packets.size() == 2 && !page.packets[1].batch && page.packets[1].entries == 1);
    assert(!page.Assign(work) && page.assignment.size() == 2);
    assert(page.Assign(seal) && page.assignment.back() == 0);
    auto other_work = work;
    other_work.target.replica.target = other;
    assert(!page.Assign(other_work) && page.assignment.size() == 3);
    assert(page.Assign(sibling) && page.assignment.back() == 2);
  };
  auto single = seal;
  single.ticket.claim_generation = 1;
  individual(single);
  single = seal;
  single.target.replica.unique_id = 0;
  individual(single);
  single = seal;
  std::get<SealWork>(single.action).admit = true;
  individual(single);
  single = seal;
  std::get<SealWork>(single.action).freeze = {8, 1};
  individual(single);
  single.action = DeleteWork{};
  individual(single);
}

// Hold one physical response across a claim takeover and corrupt a sibling's first receipt. The third disk is healthy.
class DelayedSeals final : public ChunkControlClient {
 public:
  Status ApplyWork(const Call&, const ReplicaWork& work, WorkEvidence& evidence) override {
    const auto slot = work.target.replica.slot;
    if (!slot) {
      std::unique_lock lock(mutex);
      entered = true;
      gate.notify_all();
      gate.wait(lock, [&] { return released; });
    }
    auto end = std::get<SealWork>(work.action).seal_length;
    evidence = UnitWorkReceipt{work.target, work.ticket.decision_revision, end + (slot == 1), true};
    return {};
  }
  Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) override { return {KYTESTORE_UNSUPPORTED}; }
  Status ListReplicaInventory(const Call&, const DiskSession&, const kytestore::ChunkServerEndpoint&,
                              const InventoryCursor&, uint32_t, ChunkInventoryPage&) override {
    return {KYTESTORE_UNSUPPORTED};
  }
  Status InspectTail(const Call&, const ChunkPlan&, uint64_t&) override { return {KYTESTORE_UNSUPPORTED}; }
  std::mutex mutex;
#ifdef KYTE_HAS_PHOTON
  kytestore::client::CooperativeCondition gate;
#else
  std::condition_variable gate;
#endif
  bool entered = false, released = false;
};

// Two independent decisions on each disk share a packet. One bit is missing from one disk's first reply.
class PartialSeals final : public ChunkControlClient {
 public:
  explicit PartialSeals(const ChunkClient& chunks) : chunks_(chunks) {}
  Status SealBatch(const Call&, const ReplicaSlot& disk, std::span<const protocol::DiskSeal> items,
                   uint64_t& confirmed) override {
    assert(items.size() == 2);
    ++packets;
    for (size_t i = 0; i < items.size(); ++i) {
      const auto& item = items[i];
      const auto unit = std::ranges::find_if(chunks_.units, [&](const auto& pair) {
        return pair.first.first == item.chunk && pair.second.slot.target == disk.target;
      });
      assert(unit != chunks_.units.end() && unit->second.slot.unique_id == item.uid);
      assert(unit->second.length == item.end && item.revision && item.time && item.task);
      if (item.uid != missing_uid) confirmed |= UINT64_C(1) << i;
    }
    return {};
  }
  Status ApplyWork(const Call&, const ReplicaWork& w, WorkEvidence& evidence) override {
    assert(w.target.replica.unique_id == missing_uid && w.ticket.claim_generation > 1);
    ++retries;
    evidence = UnitWorkReceipt{w.target, w.ticket.decision_revision, std::get<SealWork>(w.action).seal_length, true};
    return {};
  }
  Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) override { return {KYTESTORE_UNSUPPORTED}; }
  Status ListReplicaInventory(const Call&, const DiskSession&, const kytestore::ChunkServerEndpoint&,
                              const InventoryCursor&, uint32_t, ChunkInventoryPage&) override {
    return {KYTESTORE_UNSUPPORTED};
  }
  Status InspectTail(const Call&, const ChunkPlan&, uint64_t&) override { return {KYTESTORE_UNSUPPORTED}; }
  uint64_t missing_uid = 0;
  std::atomic<unsigned> packets{0}, retries{0};

 private:
  const ChunkClient& chunks_;
};

// The metastore clock advances deterministically. Two slow owners may finish the same physical decision, and
// even the same MS incarnation can hold non-consecutive generations. Only the last grant may publish evidence.
static void LinearLeaseContract() {
  Fixture f;
  const auto base = ServiceOptions{}.claim_lease_us;
  assert(base == 30'000'000);
  f.options.claim_lease_us = base;
  f.Restart();
  f.SeedSealedGroup("linear-lease");
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto queued = tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 3);
                    assert(queued.size() == 3);
                    for (const auto& key : queued) {
                      const auto& r = tx.Required<TaskRecord>({Table::Work, key.index});
                      assert(!r.Completed() && r.expires == key.owner && r.claim_owner.empty() &&
                             r.work.ticket.claim_generation == 0);
                    }
                    return {};
                  })
             .ok());
  std::vector<ReplicaWork> tasks;
  auto claim = [&](Service& service, std::string_view owner, size_t expected) {
    assert(service.ClaimWork(f.call, owner, 3, tasks).ok() && tasks.size() == expected);
  };
  claim(*f.a, "A", 3);
  const auto first = tasks.front();
  const auto id = first.ticket.task_id;
  auto facts = [&]() {
    TaskRecord record;
    assert(f.store
               .Run(f.call, false,
                    [&](Transaction& tx) -> Status {
                      record = tx.Required<TaskRecord>({Table::Work, id});
                      return {};
                    })
               .ok());
    return record;
  };
  auto verify = [&](std::string_view owner, uint64_t gen) {
    const auto r = facts();
    assert(r.claim_owner == owner && r.work.ticket.claim_generation == gen && r.expires == f.store.now + base * gen &&
           !r.Completed());
  };
  verify("A", 1);
  WorkClaimWindow future;
  future.free_lanes = 3;
  future.through_us = f.store.now + 2 * base;
  bool advanced = false;
  assert(f.b->ClaimReady(f.call, "early", 3, tasks, advanced, &future).ok() && tasks.empty());
  verify("A", 1);
  StderrCapture log;
  WorkEvidence proof;
  assert(f.chunks.ApplyWork(f.call, first, proof).ok());  // Drop the first successful CS response.
  f.store.now += base - 1;
  claim(*f.b, "B", 0);
  ++f.store.now;
  claim(*f.b, "B", 3);
  const auto second = tasks.front();
  verify("B", 2);
  const auto report = log.Finish();
  assert(report.find("event=work_reclaimed") != std::string::npos &&
         report.find("owner=B generation=2 lease_us=60000000") != std::string::npos);
  assert(f.a->ReportWork(f.call, first.ticket, first.target, {}, proof).code == KYTESTORE_CONFLICT);
  f.store.now += 2 * base - 1;
  claim(*f.a, "A", 0);
  ++f.store.now;
  claim(*f.a, "A", 3);
  const auto third = tasks.front();
  const auto slow = tasks[1];
  verify("A", 3);
  assert(f.a->ReportWork(f.call, first.ticket, first.target, {}, proof).code == KYTESTORE_CONFLICT);
  assert(f.b->ReportWork(f.call, second.ticket, second.target, {KYTESTORE_IO_TIMEOUT}, {}).code == KYTESTORE_CONFLICT);
  WorkEvidence replay;
  assert(f.chunks.ApplyWork(f.call, third, replay).ok());  // A second application leaves the same UID, bytes and EOF.
  assert(std::get<UnitWorkReceipt>(proof).physical_end == std::get<UnitWorkReceipt>(replay).physical_end);
  assert(f.a->ReportWork(f.call, third.ticket, third.target, {}, replay).ok());
  assert(f.b->ReportWork(f.call, third.ticket, third.target, {}, replay).ok() && facts().Completed());
  WorkResult late{first, {}, proof};
  assert(f.b->ReportResults(f.call, {&late, 1}).code == KYTESTORE_CONFLICT);

  const auto retry = tasks.back();
  assert(f.a->ReportWork(f.call, retry.ticket, retry.target, {KYTESTORE_IO_TIMEOUT}, {}).ok());
  WorkEvidence retry_proof;
  assert(f.chunks.ApplyWork(f.call, retry, retry_proof).ok());
  assert(f.a->ReportWork(f.call, retry.ticket, retry.target, {}, retry_proof).code == KYTESTORE_CONFLICT);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& r = tx.Required<TaskRecord>({Table::Work, retry.ticket.task_id});
                    assert(r.claim_owner.empty() && r.work.ticket.claim_generation == 3 && !r.Completed());
                    f.store.now = r.expires;
                    return {};
                  })
             .ok());
  claim(*f.b, "B", 1);
  assert(tasks.front().ticket.task_id == retry.ticket.task_id && tasks.front().ticket.claim_generation == 4);

  // Passing the deadline permits takeover. A slow owner can still finish while its generation is current.
  f.store.now += 3 * base;
  WorkEvidence slow_proof;
  assert(f.chunks.ApplyWork(f.call, slow, slow_proof).ok());
  assert(f.a->ReportWork(f.call, slow.ticket, slow.target, {}, slow_proof).ok());
}

static void MixedReceiptContract() {
  Fixture f;
  f.SeedSealedGroup("one-invalid-receipt");
  std::vector<ReplicaWork> work;
  assert(f.a->ClaimWork(f.call, "reporter", 3, work).ok());
  assert(work.size() == 3);
  std::vector<WorkResult> receipts;
  for (const auto& w : work)
    receipts.push_back(
        {w, {}, UnitWorkReceipt{w.target, w.ticket.decision_revision, std::get<SealWork>(w.action).seal_length, true}});
  ++std::get<UnitWorkReceipt>(receipts[1].evidence).physical_end;
  assert(f.a->ReportResults(f.call, receipts).code == KYTESTORE_CONFLICT);
  const auto snapshot = f.a->PhysicalSnapshot();
  assert(snapshot.claimed == 3 && snapshot.seal_receipts == 2);
  const auto metrics = f.a->WorkMetricsText();
  assert(metrics.find("kytestore_metaserver_batched_seal_receipts_total 2\n") != std::string::npos);
  assert(metrics.find("kytestore_metaserver_physical_claimed_tickets_total 3\n") != std::string::npos);
  const auto& w = work[1];
  assert(f.b->ReportWork(
                f.call, w.ticket, w.target, {},
                UnitWorkReceipt{w.target, w.ticket.decision_revision, std::get<SealWork>(w.action).seal_length, true})
             .ok());
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    assert(tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 1).empty());
                    const auto& g = tx.Required<GroupRecord>({Table::Group, w.target.chunk.chunk_id});
                    assert(std::ranges::all_of(g.durable, [](bool durable) { return durable; }));
                    return {};
                  })
             .ok());
}

void DeleteReceiptContract(Fixture& f, MetadataStore& store, const std::function<void()>& lose_commit) {
  const auto blob = f.SeedSealedGroup("delete-receipts");
  std::vector<ReplicaWork> work;
  assert(f.a->ClaimWork(f.call, "sealer", 3, work).ok() && work.size() == 3);
  for (const auto& w : work) {
    WorkEvidence proof;
    assert(f.chunks.ApplyWork(f.call, w, proof).ok());
    assert(f.a->ReportWork(f.call, w.ticket, w.target, {}, proof).ok());
  }
  Decision<std::monostate> removed;
  assert(f.a->DeleteBlob(f.Mut(), blob, removed).ok());
  assert(f.a->Maintain(f.call, 16).ok());
  assert(f.a->ClaimWork(f.call, "deleter", 3, work).ok() && work.size() == 3);
  auto evidence = [&](unsigned i) {
    const auto& w = work[i];
    assert(w.Operation() == ReplicaWork::Delete && w.target.replica.unique_id);
    return WorkResult{w, {}, UnitWorkReceipt{w.target, w.ticket.decision_revision, 0, true, true}};
  };
  auto wrong_uid = evidence(1);
  ++std::get<UnitWorkReceipt>(wrong_uid.evidence).target.replica.unique_id;
  auto stale = evidence(2);
  ++stale.work.ticket.claim_generation;
  std::vector<WorkResult> mixed{evidence(0), wrong_uid, stale, evidence(0)};
  assert(f.a->ReportResults(f.call, mixed).code == KYTESTORE_CONFLICT);
  auto verify = [&](size_t accepted) {
    assert(store
               .ReadMapSnapshot(
                   f.call,
                   [&](Transaction& tx) -> Status {
                     const auto& group = tx.Required<GroupRecord>({Table::Group, work[0].target.chunk.chunk_id});
                     for (size_t i = 0; i < work.size(); ++i) {
                       const auto& w = work[i];
                       const auto& task = tx.Required<TaskRecord>({Table::Work, w.ticket.task_id});
                       assert(task.Completed() == (i < accepted));
                       assert(group.delete_revisions[w.target.replica.slot] ==
                              (i < accepted ? 0 : w.ticket.decision_revision));
                     }
                     return {};
                   })
               .ok());
  };
  verify(1);
  auto late = evidence(2);
  auto failed = late;
  failed.executed = {KYTESTORE_IO_TIMEOUT};
  assert(f.a->ReportResults(f.call, {&failed, 1}).code == KYTESTORE_IO_TIMEOUT);
  assert(f.b->ReportResults(f.call, {&late, 1}).code == KYTESTORE_CONFLICT);
  // Advance only this retry's due time. A different MS must acquire a fresh generation through the normal claim.
  assert(store
             .Run(f.call, true,
                  [&](Transaction& tx) -> Status {
                    const auto* original = tx.Get<TaskRecord>({Table::Work, late.work.ticket.task_id});
                    assert(original && original->claim_owner.empty() && !original->Completed() &&
                           original->last_error == KYTESTORE_IO_TIMEOUT);
                    auto ready = *original;
                    ready.expires = 1;
                    tx.SaveTask(original, std::move(ready));
                    return {};
                  })
             .ok());
  std::vector<ReplicaWork> again;
  assert(f.b->ClaimWork(f.call, "replacement", 1, again).ok() && again.size() == 1);
  assert(again.front().ticket.task_id == work[2].ticket.task_id &&
         again.front().ticket.claim_generation == work[2].ticket.claim_generation + 1);
  work[2] = again.front();
  assert(f.a->ReportResults(f.call, {&late, 1}).code == KYTESTORE_CONFLICT);
  verify(1);
  std::vector<WorkResult> retry{evidence(1), evidence(2)};
  if (lose_commit) {
    lose_commit();
    assert(f.b->ReportResults(f.call, retry).code == KYTESTORE_OUTCOME_UNKNOWN);
  }
  assert(f.a->ReportResults(f.call, retry).ok());
  assert(f.b->ReportResults(f.call, retry).ok());
  verify(3);
  assert(f.a->PhysicalSnapshot().seal_receipts == 0);
}

static void PartialBatchContract() {
  Fixture f;
  f.options.claim_lease_us = 1000000;
  f.coordinator.disks.resize(3);
  f.Restart();
  std::vector<uint64_t> groups;
  PartialSeals disks(f.chunks);
  for (const auto* name : {"batch-a", "batch-b"}) {
    const auto blob = f.SeedSealedGroup(name);
    ReadView view;
    assert(f.a->GetChunks(f.call, blob, {0, 1}, view).ok());
    const auto& plan = view.chunks.front().plan;
    groups.push_back(plan.key.chunk_id);
    disks.missing_uid = plan.replicas.front().unique_id;
  }
  Service service(f.call.cluster_id, f.store, f.coordinator, disks, f.options);
  const auto run = [&](unsigned expected) {
    // One lane must drain multiple disks from the same bounded page, across a worker restart.
    auto options = f.options;
    options.physical_max_inflight = 1;
    PhysicalWorker worker(service, service.Executor(), f.call, "ms-partial", options);
    std::atomic<bool> stop{};
    std::thread thread([&] { worker.Run(stop); });
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    unsigned count = 0;
    do {
      assert(f.store
                 .Run(f.call, false,
                      [&](Transaction& tx) -> Status {
                        count = 0;
                        for (auto group : groups) {
                          const auto& g = tx.Required<GroupRecord>({Table::Group, group});
                          for (size_t i = 0; i < g.durable.size(); ++i) {
                            if (expected == 5 && g.chunk.plan.replicas[i].unique_id == disks.missing_uid)
                              assert(!g.durable[i]);
                            count += g.durable[i];
                          }
                        }
                        return {};
                      })
                 .ok());
      if (count != expected) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    } while (count != expected && std::chrono::steady_clock::now() < until);
    stop = true;
    thread.join();
    assert(count == expected);
  };
  run(5);
  assert(disks.packets == 3 && disks.retries == 0);
  f.ExpireClaims();
  run(6);
  assert(disks.packets == 3 && disks.retries == 1);
}

#ifdef KYTE_HAS_PHOTON
// Model a slow discovery, many waiting disks and one failed attempt on the same scheduler.
class ParkedDisks final : public PhysicalWorkQueue, public ChunkControlClient {
 public:
  static constexpr unsigned kDepth = ServiceOptions::kMaxPhysicalInflight;
  static constexpr unsigned kTickets = kDepth + 9;
  bool YieldToForeground() override { return false; }
  Status ClaimReady(const Call&, std::string_view, uint32_t limit, std::vector<ReplicaWork>& out, bool& advanced,
                    WorkClaimWindow* window) override {
    out.clear();
    window->assignment.clear();
    window->packets.clear();
    std::lock_guard lock(mutex);
    for (unsigned i = 0; i < kTickets && out.size() < limit; ++i) {
      const uint64_t group = (i + 1) * UINT64_C(2049);
      if (issued[i] || (window->bucket && GroupClaimPolicy::Bucket(group) != *window->bucket)) continue;
      ReplicaWork w{};
      w.ticket.task_id = i + 1;
      w.target.chunk.chunk_id = group;
      w.ticket.claim_generation = 1;
      // The parallel run maps many Groups onto the same slow disk, with healthy disks behind them.
      const auto disk = window->bucket && i < 16 ? 0 : i / 2;
      w.target.replica.target = {"node", std::to_string(disk)};
      w.action = DeleteWork{};
      if (!window->Assign(w)) continue;
      issued[i] = true;
      out.push_back(std::move(w));
    }
    advanced = !out.empty();
    return {};
  }
  Status ApplyWork(const Call&, const ReplicaWork& w, WorkEvidence&) override {
    const auto task = w.ticket.task_id;
    assert(kytestore_io_current() && kytestore_client_exchange_deadline(task) == 0);
    {
      std::lock_guard lock(mutex);
      if (owner == std::thread::id{}) owner = std::this_thread::get_id();
      assert(std::this_thread::get_id() == owner);
      assert(++active <= kDepth);
      assert(++per_disk[w.target.replica.target.disk_id] <= ServiceOptions::kPhysicalPerDisk);
      progress.notify_all();
    }
    if (task == 1) {
      // A blocking transport dependency must leave the Photon owner free to issue packets for healthy disks.
      auto result = kytestore::client::NativeControl::Call([&]() -> Status {
        assert(!kytestore_io_current() && std::this_thread::get_id() != owner);
        std::unique_lock lock(mutex);
        progress.wait(lock, [&] { return released; });
        return {};
      });
      assert(result.ok());
    } else {
      std::unique_lock lock(mutex);
      parked.wait(lock, [&] { return released; });
    }
    assert(kytestore_client_exchange_deadline(0) == task);
    std::lock_guard lock(mutex);
    --active;
    --per_disk[w.target.replica.target.disk_id];
    if (task == 2) throw std::bad_alloc();
    return {};
  }
  Status ReportResults(const Call&, std::span<WorkResult> results) override {
    std::lock_guard lock(mutex);
    for (const auto& r : results) {
      const auto id = r.work.ticket.task_id;
      assert(id && id <= kTickets && !reported[id - 1]);
      assert(r.executed.code == (id == 2 ? KYTESTORE_OUT_OF_MEMORY : KYTESTORE_OK));
      reported[id - 1] = true;
      ++completions;
    }
    progress.notify_all();
    return {};
  }
  Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) override { return {KYTESTORE_UNSUPPORTED}; }
  Status ListReplicaInventory(const Call&, const DiskSession&, const kytestore::ChunkServerEndpoint&,
                              const InventoryCursor&, uint32_t, ChunkInventoryPage&) override {
    return {KYTESTORE_UNSUPPORTED};
  }
  Status InspectTail(const Call&, const ChunkPlan&, uint64_t&) override { return {KYTESTORE_UNSUPPORTED}; }

  std::array<bool, kTickets> issued{};  // One committed grant per fake due row, guarded by mutex.
  unsigned active = 0, completions = 0;
  std::array<bool, kTickets> reported{};
  std::map<std::string, unsigned> per_disk;
  std::thread::id owner;
  std::mutex mutex;
  std::condition_variable progress;
  kytestore::client::CooperativeCondition parked;
  bool released = false;
};

static void InflightContract(unsigned expected_depth, unsigned claim_workers = 1) {
  ParkedDisks disks;
  PhysicalExecutor execute(disks);
  PhysicalWorker worker(
      disks, execute, {1, 1000000}, "depth",
      {.claim_lease_us = 1000000, .physical_max_inflight = expected_depth, .physical_claim_workers = claim_workers});
  std::atomic<bool> stop{};
  std::thread pump([&] { worker.Run(stop); });
  std::unique_lock lock(disks.mutex);
  assert(disks.progress.wait_for(lock, std::chrono::seconds(5), [&] { return disks.active == expected_depth; }));
  assert(!disks.completions && execute.Inflight() == expected_depth);
  disks.released = true;
  disks.parked.notify_all();
  disks.progress.notify_all();
  assert(disks.progress.wait_for(lock, std::chrono::seconds(5), [&] { return disks.completions == disks.kTickets; }));
  stop = true;
  lock.unlock();
  pump.join();
  assert(!execute.Inflight() && execute.PeakInflight() == expected_depth);
}
#endif
// Hold a real receipt before its catalog commit. A new claim must still reach the store, and
// shutdown must join the outstanding receipt. An uncommitted result remains recoverable by lease.
class HeldSealReport final : public PhysicalWorkQueue {
 public:
  HeldSealReport(Service& service, bool fail) : service_(service), fail_(fail) {}
  bool YieldToForeground() override { return false; }
  Status ClaimReady(const Call& c, std::string_view owner, uint32_t limit, std::vector<ReplicaWork>& out,
                    bool& advanced, WorkClaimWindow* window) override {
    if (!first_ticket) {
      auto result = service_.ClaimReady(c, owner, std::min(limit, 1U), out, advanced, window);
      if (result.ok() && !out.empty()) first_ticket = out.front().ticket.task_id;
      return result;
    }
    // Hold back the remaining tickets so a second full receipt page cannot occupy the single handoff.
    out.clear();
    advanced = false;
    std::lock_guard lock(mutex);
    if (entered && !release) {
      overlapped = true;
      progress.notify_all();
    }
    return {};
  }
  Status ReportResults(const Call& call, std::span<WorkResult> page) override {
    {
      std::unique_lock lock(mutex);
      entered = true;
      progress.notify_all();
      progress.wait(lock, [&] { return release; });
    }
    auto status = fail_ ? Status{KYTESTORE_IO_TIMEOUT} : service_.ReportResults(call, page);
    returned = true;
    return status;
  }
  std::mutex mutex;
  std::condition_variable progress;
  bool entered = false, overlapped = false, release = false;
  std::atomic<bool> returned{};
  uint64_t first_ticket = 0;  // First claim, written by the coordinator and read after join.

 private:
  Service& service_;
  const bool fail_;
};

static void SealReceiptOverlap(bool fail) {
  Fixture f;
  f.options.claim_lease_us = 3000000;
  f.Restart();
  f.SeedSealedGroup("receipt-overlap");
  auto& service = *f.a;
  HeldSealReport queue(service, fail);
  PhysicalWorker worker(queue, service.Executor(), f.call, "overlap", f.options);
  std::atomic<bool> stop{};
  std::thread coordinator([&] {
    worker.Run(stop);
    assert(queue.returned.load());
  });
  {
    std::unique_lock lock(queue.mutex);
    assert(queue.progress.wait_for(lock, std::chrono::seconds(5), [&] { return queue.overlapped; }));
    assert(!queue.returned.load());
    stop = true;
    queue.release = true;
    queue.progress.notify_all();
  }
  coordinator.join();
  assert(service.PhysicalSnapshot().seal_receipts == (fail ? 0 : 1));
  if (fail) {
    f.ExpireClaims();
    std::vector<ReplicaWork> retry;
    assert(f.b->ClaimWork(f.call, "next-ms", 3, retry).ok() && retry.size() == 3);
    for (auto& w : retry) {
      assert(w.ticket.claim_generation == (w.ticket.task_id == queue.first_ticket ? 2 : 1));
      WorkEvidence evidence;
      assert(f.chunks.ApplyWork(f.call, w, evidence).ok());
      assert(f.b->ReportWork(f.call, w.ticket, w.target, {}, evidence).ok());
    }
  }
}
static void PhysicalDepthContract() {
  ServiceOptions options;
  assert(options.Valid() && options.physical_max_inflight == 128 && options.ClaimWorkers() == 1);
  options.physical_claim_workers = 0;
  assert(!options.Valid());
  options.physical_claim_workers = GroupClaimPolicy::kBuckets + 1;
  assert(!options.Valid());
  options.physical_claim_workers = GroupClaimPolicy::kBuckets;
  assert(options.Valid() && options.ClaimWorkers() == GroupClaimPolicy::kBuckets);
  options.physical_max_inflight = 1;
  assert(options.Valid() && options.PhysicalDepth() == 1 && options.ClaimWorkers() == 1);
  options.physical_max_inflight = ServiceOptions::kMaxPhysicalInflight;
  assert(options.Valid());
  ++options.physical_max_inflight;
  assert(!options.Valid());
  options.physical_max_inflight = 0;
  assert(!options.Valid());
}
void SealWorkerContract() {
  SealReceiptOverlap(false);
  SealReceiptOverlap(true);
  PhysicalDepthContract();
#ifdef KYTE_HAS_PHOTON
  InflightContract(ServiceOptions::kMaxPhysicalInflight);
  InflightContract(ServiceOptions::kDefaultPhysicalInflight);
  InflightContract(4);
  InflightContract(11, 3);
#endif
  DispatchPlanContract();
  LocalGroupClaimContract();
  LinearLeaseContract();
  MixedReceiptContract();
  Fixture deletion;
  DeleteReceiptContract(deletion, deletion.store, {});
  PartialBatchContract();
  Fixture f;
  f.options.claim_lease_us = 1000000;
  f.Restart();
  auto blob = f.SeedSealedGroup("slow-physical-seal");
  ReadView view;
  assert(f.a->GetChunks(f.call, blob, {0, 1}, view).ok());
  auto id = view.chunks.front().plan.key.chunk_id;
  auto durable = [&] {
    std::vector<bool> mask;
    assert(f.store
               .Run(f.call, false,
                    [&](Transaction& tx) -> Status {
                      mask = tx.Required<GroupRecord>({Table::Group, id}).durable;
                      return {};
                    })
               .ok());
    return mask;
  };
  DelayedSeals disks;
  Service service(f.call.cluster_id, f.store, f.coordinator, disks, f.options);
  auto options = f.options;
  options.physical_max_inflight = 3;
  PhysicalWorker worker(service, service.Executor(), f.call, "slow-ms", options);
  std::atomic<bool> stopping{};
  std::thread pump([&] { worker.Run(stopping); });
  {
    std::unique_lock lock(disks.mutex);
    assert(disks.gate.wait_for(lock, std::chrono::seconds(5), [&] { return disks.entered; }));
  }
  const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!durable()[2] && std::chrono::steady_clock::now() < until)
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  assert(durable() == std::vector<bool>({false, false, true}));
  // Stop new claims on the first MS. Its outstanding RPC may still succeed after a peer owns both missing slots.
  stopping = true;
  f.ExpireClaims();
  std::vector<ReplicaWork> missing;
  assert(f.b->ClaimWork(f.call, "successor", 8, missing).ok() && missing.size() == 2);
  {
    std::lock_guard lock(disks.mutex);
    disks.released = true;
    disks.gate.notify_all();
  }
  pump.join();
  assert(durable() == std::vector<bool>({false, false, true}));
  for (auto& work : missing) {
    assert(work.ticket.claim_generation == 2);
    WorkEvidence proof;
    assert(f.chunks.ApplyWork(f.call, work, proof).ok());
    assert(f.b->ReportWork(f.call, work.ticket, work.target, {}, proof).ok());
    assert(f.b->ReportWork(f.call, work.ticket, work.target, {}, proof).ok());
  }
  assert(durable() == std::vector<bool>({true, true, true}));
}
}  // namespace kytestore::tests::metaserver_service
