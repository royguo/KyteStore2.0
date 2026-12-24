#include <algorithm>
#include <array>
#include <barrier>
#include <cassert>
#include <thread>

#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

// Two MS instances complete different claims for the same Group without losing each other's durable slots.
void ConcurrentWorkerSealContract(Fixture& f, MetadataStore& store) {
  f.options.writer_group_window = 1;
  f.options.claim_lease_us = 5000000;
  f.Restart();
  BlobId id;
  SessionLease owner;
  Decision<WriteView> opened;
  assert(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "concurrent-worker-seals", {}, 8}, id).ok());
  const auto session_op = f.Mut();
  assert(RetryConcurrentUpdate([&] { return f.a->CreateSession(session_op, "sdk", owner); }).ok());
  assert(f.a->OpenWrite(f.Mut(), id, owner.session_id, opened).ok());
  const auto& v = std::get<WriteView>(opened);
  const auto& plan = v.grant->groups.front();
  WriterProgress w{{v.owner, v.view.state.map_version, 0}};
  w.unpublished.emplace().started = 1;
  f.chunks.CreateUnits(plan);
  w.tail = f.chunks.Write(plan.plan, "confirmed");
  WriterCloseReply close;
  assert(f.a->CloseHandle(f.Mut(), w, close).ok());
  // Each real coordinator claims four tickets from this private cluster and commits the ordinary Seal batch.
  std::barrier start(2);
  std::vector<std::thread> reports;
  for (auto* service : {f.a.get(), f.b.get()}) {
    reports.emplace_back([&, service] {
      start.arrive_and_wait();
      uint32_t processed = 0;
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (processed < 4) {
        uint32_t count = 0;
        assert(service->ProcessReplicaWork(f.call, service == f.a.get() ? "ms-a" : "ms-b", 4 - processed, count).ok());
        processed += count;
        // A concurrent receipt may hold the Group exclusively. Production coordinators revisit skipped work.
        if (!count) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        assert(std::chrono::steady_clock::now() < deadline);
      }
    });
  }
  for (auto& t : reports) t.join();
  assert(store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& group = tx.Required<GroupRecord>({Table::Group, plan.plan.key.chunk_id});
                    assert(group.durable.size() == 8 &&
                           std::ranges::all_of(group.durable, [](bool set) { return set; }));
                    assert(group.source_revision == 9);
                    const auto tasks = tx.Range({Table::Work}, {Table::Work, UINT64_MAX}, 9);
                    assert(tasks.size() == 8 && tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 1).empty());
                    for (const auto& [key, row] : tasks) assert(std::get<TaskRecord>(row).Completed());
                    return {};
                  })
             .ok());
}

void GroupDecisionContract(Fixture& f, MetadataStore& store) {
  // One catalog commit may confirm multiple independent groups. Each donor advances its own revision once.
  std::array<uint64_t, 2> batched;
  for (size_t i = 0; i < batched.size(); ++i) {
    auto id = f.SeedSealedGroup("batch-receipts-" + std::to_string(i));
    ReadView view;
    assert(f.a->GetChunks(f.call, id, {0, 1}, view).ok());
    batched[i] = view.chunks.at(0).plan.key.chunk_id;
  }
  uint32_t count = 0;
  assert(f.b->ProcessReplicaWork(f.call, "grouped", 6, count).ok() && count == 6);
  const auto metrics = f.b->WorkMetricsText();
  assert(metrics.find("kytestore_metaserver_healthy_seal_batches_total 1\n") != std::string::npos);
  assert(metrics.find("kytestore_metaserver_batched_seal_receipts_total 6\n") != std::string::npos);
  assert(store
             .ReadMapSnapshot(f.call,
                              [&](Transaction& tx) -> Status {
                                for (auto id : batched) {
                                  const auto& g = tx.Required<GroupRecord>({Table::Group, id});
                                  assert(g.durable == std::vector<bool>({true, true, true}) && g.source_revision == 4);
                                }
                                return {};
                              })
             .ok());
  f.options.unit_capacity = 4U << 20;
  f.Restart();
  const auto first = f.SeedSealedGroup("local-decision-a", 3U << 20);
  const auto second = f.SeedSealedGroup("local-decision-b", 3U << 20);
  const auto group = [&](BlobId id) {
    ReadView view;
    assert(f.a->GetChunks(f.call, id, {0, 1}, view).ok());
    assert(view.chunks.size() == 1);
    return view.chunks.front().plan.key.chunk_id;
  };
  const uint64_t a = group(first), b = group(second);
  RepairView left, right;
  assert(f.a->GetRepairTopology(f.call, a, 0, {}, left).ok());
  assert(f.b->GetRepairTopology(f.call, b, 0, left.revisions, right).ok());
  assert(a != b && left.revisions.seal == 1 && right.revisions.seal == 1 && !right.unchanged);
  const auto& target = left.chunk.plan.replicas.front();
  assert(f.b->WatchInstallation(f.call, target.unit_chunk_id, target.target, target.unique_id, right.revisions).code ==
         KYTESTORE_CONFLICT);
  auto foreign = left.revisions;
  ++foreign.cluster_id;
  assert(f.b->WatchInstallation(f.call, target.unit_chunk_id, target.target, target.unique_id, foreign).code ==
         KYTESTORE_CONFLICT);
  assert(f.a->GetRepairTopology(f.call, a, 0, left.revisions, right).ok() && right.unchanged);

  // A newer Trim and an MS restart leave the outstanding Seal tickets valid for their original group and UID.
  std::vector<ReplicaWork> seals;
  assert(f.a->ClaimWork(f.call, "seal", 6, seals).ok() && seals.size() == 6);
  std::vector<ReplicaWork> own;
  for (const auto& w : seals) {
    assert(w.Operation() == ReplicaWork::Seal && w.ticket.decision_revision == 1);
    if (w.target.chunk.chunk_id == a) own.push_back(w);
  }
  assert(own.size() == 3);
  const auto other = std::ranges::find_if(seals, [&](const auto& w) { return w.target.chunk.chunk_id == b; });
  assert(other != seals.end());
  WorkEvidence wrong;
  assert(f.chunks.ApplyWork(f.call, *other, wrong).ok());
  assert(f.b->ReportWork(f.call, own[0].ticket, other->target, {}, wrong).code == KYTESTORE_CONFLICT);
  assert(f.b->ReportWork(f.call, own[0].ticket, own[0].target, {}, wrong).code == KYTESTORE_CONFLICT);
  const BlobRange range{0, 2U << 20};
  const auto op = f.Mut();
  const auto version = f.Guard(first).map_version;
  Decision<AdoptedEnd> receipt;
  const auto record = [&] { return f.a->DiscardBlob(op, first, version, {&range, 1}, receipt); };
  assert(RetryConcurrentUpdate(record).ok());
  assert(RetryConcurrentUpdate([&] { return f.b->Maintain(f.call, 16); }).ok());
  f.Restart();
  assert(record().ok() && std::get<AdoptedEnd>(receipt).map_version == version + 1);

  // Both services may accept receipts for separate slots. Each newly durable donor advances the same group
  // exactly once, including a replay after a serializable transaction loses its race.
  std::array<WorkEvidence, 2> evidence;
  std::array<Status, 2> results;
  std::barrier start(2);
  for (unsigned i = 0; i < 2; ++i) assert(f.chunks.ApplyWork(f.call, own[i], evidence[i]).ok());
  const auto report = [&](Service& ms, unsigned i) {
    return ms.ReportWork(f.call, own[i].ticket, own[i].target, {}, evidence[i]);
  };
  std::thread peer([&] {
    start.arrive_and_wait();
    results[1] = report(*f.b, 1);
  });
  start.arrive_and_wait();
  results[0] = report(*f.a, 0);
  peer.join();
  for (unsigned i = 0; i < 2; ++i) {
    assert(results[i].ok() || results[i].code == KYTESTORE_BUSY);
    assert(report(*f.a, i).ok());
  }
  assert(store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& g = tx.Required<GroupRecord>({Table::Group, a});
                    assert(g.last_decision_revision == 4 && g.source_revision == 4 && g.chunk.seal_revision == 1 &&
                           g.chunk.trim.revision == 2 && g.durable[own[0].target.replica.slot] &&
                           g.durable[own[1].target.replica.slot]);
                    assert(tx.Required<GroupRecord>({Table::Group, b}).last_decision_revision == 1);
                    return {};
                  })
             .ok());

  // Exhaustion rejects only this group's new decision. Its Seal and the other group's progress survive.
  assert(store
             .Run(f.call, true,
                  [&](Transaction& tx) -> Status {
                    auto g = tx.Required<GroupRecord>({Table::Group, b});
                    g.last_decision_revision = UINT64_MAX;
                    tx.Put({Table::Group, b}, std::move(g));
                    return {};
                  })
             .ok());
  assert(f.b->DiscardBlob(f.Mut(), second, f.Guard(second).map_version, {&range, 1}, receipt).ok());
  assert(f.b->Maintain(f.call, 16).code == KYTESTORE_METADATA_LIMIT_EXCEEDED);
  assert(f.b->GetRepairTopology(f.call, b, 0, {}, right).ok() && right.revisions.seal == 1 && !right.revisions.trim);
  WorkEvidence last;
  assert(f.chunks.ApplyWork(f.call, own[2], last).ok());
  assert(f.b->ReportWork(f.call, own[2].ticket, own[2].target, {}, last).ok());
}
}  // namespace kytestore::tests::metaserver_service
