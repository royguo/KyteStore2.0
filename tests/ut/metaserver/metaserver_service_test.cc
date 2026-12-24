#include <barrier>
#include <cassert>
#include <iostream>
#include <random>
#include <thread>

#include "metaserver/gc/ranges.h"
#include "metaserver/metaserver.h"
#include "metaserver/record_format.h"
#include "protocol/uaw_redo.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

struct Cases {
  static void Host() {
    Fixture f;
    kyte::v2::ControlPlaneOptions config;
    config.backend = "postgres";
    config.database = "metadata";
    config.user = "test";
    kyte::v2::MetaServer server;
    assert(!server.Api());
    assert(server.Initialize(config, f.store, f.coordinator, f.chunks, f.options).ok());
    assert(server.Start().ok() && server.Api());
    BlobId created{}, read{};
    Ok(server.Api()->CreateBlob(f.Mut(), {10, ReplicaType::Replica, "host", {}, 1}, created));
    Ok(f.b->LookupBlobId(f.call, "host", read));
    assert(read.low == created.low && read.high == created.high);
    server.Stop();
    assert(!server.Api());
  }
  static void Ok(const Status& s) {
    if (!s.ok()) std::cerr << "unexpected MS status " << s.code << " " << s.message << '\n';
    assert(s.ok());
  }
  static WriterPosition Position(const WriteView& w) {
    return {w.owner, w.view.state.map_version, w.view.state.sealed_prefix_end};
  }
  static SessionLease Session(Fixture& f) {
    SessionLease s;
    Ok(f.a->CreateSession(f.Mut(), "client", s));
    return s;
  }
  static BlobId Create(Fixture& f, std::string_view name, ReplicaType type = ReplicaType::Replica) {
    BlobId id;
    Ok(f.a->CreateBlob(f.Mut(), {200000, type, name, type == ReplicaType::EcUaw ? EcLayout{6, 3, 6144} : EcLayout{}},
                       id));
    return id;
  }
  static WriteView BindFirst(Fixture& f, WriteView view) {
    if (!view.candidate || view.candidate->plan.replica_type == ReplicaType::EcUaw) return view;
    const auto& c = *view.candidate;
    CommittedChunkGroup committed;
    Ok(f.a->CommitChunkGroup(f.Mut(), {{Position(view), {}}, c.plan.key, c.predecessor, f.chunks.CreateUnits(c)},
                             committed));
    view.view.state.map_version = committed.map_version;
    view.view.state.open_tail = OpenTail{committed.active};
    view.candidate.reset();
    return view;
  }
  static CommittedChunkGroup Rotate(Fixture& f, const WriterProgress& writer, ChunkKey predecessor) {
    PreparedChunkGroup candidate;
    Ok(f.a->PrepareChunkGroup(f.Mut(), {writer.position, predecessor, {}}, candidate));
    CommittedChunkGroup out;
    Ok(f.a->CommitChunkGroup(f.Mut(), {writer, candidate.plan.key, predecessor, f.chunks.CreateUnits(candidate)}, out));
    return out;
  }
  static WriteView Open(Fixture& f, BlobId id, uint64_t session) {
    Decision<WriteView> w;
    Ok(f.a->OpenWrite(f.Mut(), id, session, w));
    return BindFirst(f, std::get<WriteView>(w));
  }
  static void ReplicaUnitCapacity() {
    for (const auto window : {0U, 4U}) {
      Fixture f;
      f.options.writer_group_window = window;
      f.Restart();
      const auto session = Session(f).session_id;
      const uint64_t full = f.options.unit_capacity;
      // Constrain only new replicas. The CS must never need to grow a short
      // unit in order to contain any write the original grant authorized.
      for (uint64_t capacity : {uint64_t{1}, full - 1, full, full + 1}) {
        BlobId id;
        Ok(f.a->CreateBlob(f.Mut(), {capacity, ReplicaType::Replica, std::to_string(capacity), {}, 3}, id));
        Decision<WriteView> choice;
        Ok(f.a->OpenWrite(f.Mut(), id, session, choice));
        const auto& view = std::get<WriteView>(choice);
        assert(view.candidate || (view.grant && !view.grant->groups.empty()));
        const auto& plan = view.candidate ? view.candidate->plan : view.grant->groups.front().plan;
        assert(plan.capacity_bytes == std::min(capacity, full));
        assert(plan.unit_capacity_bytes == plan.capacity_bytes);
        assert(plan.replicas.size() == 3);
        if (view.grant)
          for (const auto& g : view.grant->groups) assert(g.plan.unit_capacity_bytes == g.plan.capacity_bytes);
      }
      BlobId ec;
      Ok(f.a->CreateBlob(f.Mut(), {4096, ReplicaType::EcUaw, "ec-tail", EcLayout{6, 3, 6144}}, ec));
      Decision<WriteView> choice;
      Ok(f.a->OpenWrite(f.Mut(), ec, session, choice));
      const auto& view = std::get<WriteView>(choice);
      assert(view.candidate || (view.grant && !view.grant->groups.empty()));
      const auto& plan = view.candidate ? view.candidate->plan : view.grant->groups.front().plan;
      assert(plan.unit_capacity_bytes == full && plan.redo_capacity_bytes == f.options.redo_capacity);
    }
  }
  static void WriterLeaseDuringPlacement() {
    Fixture f;
    f.options.writer_group_window = ServiceOptions{}.writer_group_window;
    f.Restart();
    const auto id = Create(f, "writer-lease");
    const auto session = Session(f).session_id;
    bool placement = false, publication = false;
    f.store.on_writer_hint = [&](BlobId blob, uint64_t owner, bool write) {
      assert(blob.high == id.high && blob.low == id.low && owner == session);
      if (write) {
        assert(placement);
        publication = true;
      } else {
        // The preflight already owns its clock snapshot. At publication the lease has just expired.
        placement = true;
        f.store.now += f.options.session_lease_us;
      }
    };
    Decision<WriteView> result;
    const auto attempt = f.Mut();
    assert(f.a->OpenWrite(attempt, id, session, result).code == KYTESTORE_CONFLICT);
    assert(placement && publication);
    f.store.on_writer_hint = {};
    Ok(f.b->OpenWrite(f.Mut(), id, Session(f).session_id, result));
    assert(std::get<WriteView>(result).owner.epoch == 1);
    assert(f.b->OpenWrite(attempt, id, session, result).code == KYTESTORE_CONFLICT);
  }
  static void MappingStart() {
    Fixture f;
    const auto id = f.SeedSealedGroup("mapping-start");
    ReadView view;
    const auto before = f.store.mapping_scans.load();
    Ok(f.a->GetChunks(f.call, id, {0, 4096}, view));
    assert(view.chunks.size() == 1 && !view.next && f.store.mapping_scans == before + 1);
    const auto key = view.chunks.front().plan.key.chunk_id;
    Ok(f.b->GetChunks(f.call, id, {4095, 1}, view));
    assert(view.chunks.size() == 1 && view.chunks.front().plan.key.chunk_id == key &&
           f.store.mapping_scans == before + 3);

    // Both an empty range and a later row without the head must fail before resolving Group IDs.
    const auto batches = f.store.group_read_batches.load();
    for (bool gap : {false, true}) {
      Ok(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
        if (gap)
          tx.Put({Table::Mapping, id.low, 1}, key);
        else
          tx.Erase({Table::Mapping, id.low, 0});
        return {};
      }));
      assert(f.b->GetChunks(f.call, id, {0, 4096}, view).code == KYTESTORE_CORRUPTION);
      assert(view.chunks.empty() && !view.next && f.store.group_read_batches == batches);
    }
    const auto owner = Session(f).session_id;
    Decision<WriteView> opened;
    assert(f.a->OpenWrite(f.Mut(), id, owner, opened).code == KYTESTORE_CORRUPTION);
    Ok(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
      tx.Erase({Table::Mapping, id.low, 1});
      tx.Put({Table::Mapping, id.low}, key);
      return {};
    }));
    Ok(f.a->GetChunks(f.call, id, {0, 1}, view));
    assert(view.chunks.size() == 1 && view.chunks.front().plan.key.chunk_id == key);
    // The failed open rolled back its provisional owner and epoch.
    Ok(f.b->OpenWrite(f.Mut(), id, owner, opened));
    assert(std::get<WriteView>(opened).owner.epoch == 2);
  }
  static void PrivateCreation() {
    Fixture f;
    auto id = Create(f, "interrupted");
    Decision<WriteView> decision;
    const auto lease = Session(f);
    const auto open = f.Mut();
    // First open must install the cluster authority even while the database sheds optional GC.
    f.faults.Once("ms.store.gc_admission", KYTESTORE_BUSY);
    Ok(f.a->OpenWrite(open, id, lease.session_id, decision));
    assert(f.store.Background(f.call, false, [](Transaction&) -> Status { return {}; }).code == KYTESTORE_BUSY);
    const auto writer = std::get<WriteView>(decision);
    const auto& private_group = *writer.candidate;
    assert(private_group.creation_tag);
    // A fresh MS can replay the receipt and return the candidate under a new
    // operation ID while the entire placement directory is unavailable.
    const auto calls = f.coordinator.list_calls.load();
    auto directory = std::move(f.coordinator.disks);
    f.coordinator.disks.clear();
    Decision<WriteView> replay;
    Ok(f.b->OpenWrite(open, id, lease.session_id, replay));
    assert(std::get<WriteView>(replay).candidate->creation_tag == private_group.creation_tag);
    PreparedChunkGroup stored;
    Ok(f.b->PrepareChunkGroup(f.Mut(), {Position(writer), {}, {}}, stored));
    assert(stored.plan.key == private_group.plan.key && stored.creation_tag == private_group.creation_tag);
    assert(stored.plan.replicas.size() == private_group.plan.replicas.size());
    for (size_t i = 0; i < stored.plan.replicas.size(); ++i)
      assert(stored.plan.replicas[i].target == private_group.plan.replicas[i].target);
    assert(f.coordinator.list_calls == calls);
    f.coordinator.disks = std::move(directory);
    f.chunks.CreateUnits(private_group);
    PreparedChunkGroup next;
    Ok(f.b->PrepareChunkGroup(f.Mut(), {Position(writer), {}, private_group.plan.key}, next));
    assert(next.creation_tag && next.creation_tag != private_group.creation_tag);
    std::vector<ReplicaWork> work;
    Ok(f.a->ClaimWork(f.call, "probe", 16, work));
    assert(work.size() == private_group.plan.replicas.size());
    for (const auto& w : work) {
      WorkEvidence e;
      assert(!w.target.replica.unique_id && w.Operation() == ReplicaWork::InspectCreation);
      Ok(f.chunks.ApplyWork(f.call, w, e));
      auto wrong = std::get<UnitWorkReceipt>(e);
      wrong.creation_tag = next.creation_tag;
      assert(f.b->ReportWork(f.call, w.ticket, w.target, {}, wrong).code == KYTESTORE_CONFLICT);
      Ok(f.b->ReportWork(f.call, w.ticket, w.target, {}, e));
    }
    f.Restart();
    Ok(f.b->ClaimWork(f.call, "remove", 16, work));
    assert(work.size() == private_group.plan.replicas.size());
    for (const auto& w : work) {
      assert(w.Operation() == ReplicaWork::Delete && w.target.replica.unique_id);
      WorkEvidence e;
      Ok(f.chunks.ApplyWork(f.call, w, e));
      Ok(f.b->ReportWork(f.call, w.ticket, w.target, {}, e));
    }
    assert(f.chunks.units.empty());
  }

  static void NamePrefixPages() {
    Fixture f;
    const std::string top(1, static_cast<char>(0xff));
    const std::string longest(KYTESTORE_BLOB_NAME_MAX_BYTES, static_cast<char>(0xff));
    auto first = Create(f, top);
    auto last = Create(f, longest);
    Create(f, "a");
    Ok(f.a->HardLinkBlob(f.Mut(), first, top + "b"));
    kytestore::BlobListPage page;
    Ok(f.a->ListBlobs(f.call, top, {}, 1, page));
    assert(page.has_more && page.entries.size() == 1 && page.entries.front().id.low == first.low);
    Ok(f.b->ListBlobs(f.call, top, top, 2, page));
    assert(!page.has_more && page.entries.size() == 2 && page.entries.back().name == longest &&
           page.entries.back().id.low == last.low);
    Ok(f.a->ListBlobs(f.call, longest, longest, 1, page));
    assert(!page.has_more && page.entries.empty());
    assert(f.a->ListBlobs(f.call, top, "a", 1, page).code == KYTESTORE_INVALID_ARGUMENT);
    assert(f.a->ListBlobs(f.call, {}, {}, 0, page).code == KYTESTORE_INVALID_ARGUMENT);
    assert(f.a->ListBlobs(f.call, std::string_view("x\0", 2), {}, 1, page).code == KYTESTORE_INVALID_ARGUMENT);
  }
  static void Catalog() {
    Fixture f;
    auto m = f.Mut();
    f.coordinator.disks.clear();
    auto options = BlobCreateOptions{200000, ReplicaType::Replica, "alpha"};
    BlobId id{};
    f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
    assert(f.a->CreateBlob(m, options, id).code == KYTESTORE_UNAVAILABLE && !id.low);
    assert(f.b->LookupBlobId(f.call, "alpha", id).code == KYTESTORE_NOT_FOUND);
    f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
    assert(f.a->CreateBlob(m, options, id).code == KYTESTORE_OUTCOME_UNKNOWN && !id.low);
    f.Restart();
    Ok(f.b->CreateBlob(m, options, id));
    auto replay_options = options;
    BlobId replayed{};
    replay_options.replica_count = KYTESTORE_BLOB_DEFAULT_REPLICA_COUNT;
    Ok(f.b->CreateBlob(m, replay_options, replayed));
    assert(replayed.low == id.low);
    replay_options.replica_count = 4;
    assert(f.b->CreateBlob(m, replay_options, replayed).code == KYTESTORE_CONFLICT && !replayed.low);
    OperationQuery query{m.operation_id, MutationMethod::CreateBlob, std::nullopt, Arguments().Add(options).Hash()};
    OperationState original;
    Ok(f.a->QueryOperation(f.call, query, original));
    assert(std::get<BlobId>(std::get<CompletedOperation>(original).value).low == id.low);
    query.arguments_digest[0] ^= 1;
    assert(f.a->QueryOperation(f.call, query, original).code == KYTESTORE_CONFLICT);
    auto first = f.Mut(), second = f.Mut();
    Status x, y;
    std::thread left([&] { x = f.a->HardLinkBlob(first, id, "same"); });
    std::thread right([&] { y = f.b->HardLinkBlob(second, id, "same"); });
    left.join();
    right.join();
    assert((x.ok() && y.code == KYTESTORE_ALREADY_EXISTS) || (y.ok() && x.code == KYTESTORE_ALREADY_EXISTS));
    Decision<std::monostate> renamed;
    Ok(f.a->RenameBlob(f.Mut(), id, "alpha", "beta", RenameMode::NoReplace, renamed));
    BlobNamePage page;
    Ok(f.a->ListBlobNames(f.call, id, "", 1, page));
    assert(page.has_more && page.names == std::vector<std::string>{"beta"});
    Ok(f.b->ListBlobNames(f.call, id, "beta", 1, page));
    assert(!page.has_more && page.names.front() == "same");
    Decision<std::monostate> removed;
    assert(f.a->DeleteBlob(f.Mut(), id, removed).code == KYTESTORE_CONFLICT);
    Ok(f.a->UnlinkBlob(f.Mut(), id, "same", removed));
    Ok(f.a->DeleteBlob(f.Mut(), id, removed));
    BlobState state;
    assert(f.a->StatBlob(f.call, id, state).code == KYTESTORE_NOT_FOUND);
    auto next = Create(f, "beta");
    assert(next.low != id.low);
    Ok(f.a->CreateBlob(m, options, id));
    assert(id.low != next.low);
    auto session = Session(f);
    SessionLease lease;
    Ok(f.a->RenewSession(f.call, next, session.session_id, 3, lease));
    f.store.now += 20;
    Ok(f.b->RenewSession(f.call, next, session.session_id, 3, lease));
    assert(lease.remaining_lease_us == f.options.session_lease_us - 20);
    assert(f.a->RenewSession(f.call, next, session.session_id, 2, lease).code == KYTESTORE_CONFLICT);
    Decision<WriteView> w;
    assert(f.a->OpenWrite(f.Mut(), next, session.session_id, w).code == KYTESTORE_UNAVAILABLE);
    Ok(f.a->CloseSession(f.Mut(), session.session_id));
    assert(f.b->RenewSession(f.call, next, session.session_id, 4, lease).code == KYTESTORE_NOT_FOUND);
  }
  static void Replicas(Fixture& f) {
    auto s = Session(f);
    auto id = Create(f, "replicated");
    auto w = Open(f, id, s.session_id);
    WriterProgress p{Position(w)};
    auto first = w.view.state.open_tail->plan;
    p.tail = f.chunks.Write(first, std::string(12300, 'a'));
    uint64_t confirmed = 0;
    auto bad = *p.tail;
    bad.receipts[1].append.unique_id = 0;
    assert(f.a->CheckinChunk(f.call, p.position, bad, confirmed).code == KYTESTORE_CONFLICT);
    Ok(f.a->CheckinChunk(f.call, p.position, *p.tail, confirmed));
    assert(confirmed == 12300);
    auto rotation = Rotate(f, p, first.key);
    assert(rotation.old_adopted_end == 12300);
    p.position = {w.owner, rotation.map_version, 12300};
    p.tail = f.chunks.Write(rotation.active, "bb");
    auto sync = f.Mut();
    Decision<PublishedEnd> barrier;
    PublishedEnd repeat{};
    assert(f.a->ConfirmSync(f.call, p.position, rotation.active.key, 12302, repeat).code == KYTESTORE_CONFLICT);
    assert(f.a->SyncWriter(f.Mut(), p, 12303, barrier).code == KYTESTORE_OUT_OF_RANGE);
    Ok(f.a->SyncWriter(sync, p, 12302, barrier));
    assert(std::get<PublishedEnd>(barrier).published_end == 12302);
    // An unavailable historical receipt must never take ownership of the writer.
    Ok(f.a->CheckinChunk(f.call, p.position, *p.tail, confirmed));
    std::vector<ReplicaWork> tasks, claimed;
    Ok(f.b->ClaimWork(f.call, "lost", 1, tasks));
    assert(tasks.size() == 1);
    f.ExpireClaims();
    Ok(f.a->ClaimWork(f.call, "new", 64, claimed));
    assert(claimed.size() == 3);
    assert(f.a->ReportWork(f.call, tasks[0].ticket, tasks[0].target, {}, {}).code == KYTESTORE_CONFLICT);
    for (const auto& task : claimed) {
      WorkEvidence e;
      Ok(f.chunks.ApplyWork(f.call, task, e));
      auto wrong = std::get<UnitWorkReceipt>(e);
      ++wrong.physical_end;
      assert(f.b->ReportWork(f.call, task.ticket, task.target, {}, wrong).code == KYTESTORE_CONFLICT);
      Ok(f.b->ReportWork(f.call, task.ticket, task.target, {}, e));
      Ok(f.a->ReportWork(f.call, task.ticket, task.target, {}, e));
    }
    f.Restart();
    Ok(f.b->SyncWriter(sync, p, 12302, barrier));
    assert(std::get<PublishedEnd>(barrier).published_end == 12302);
    Ok(f.a->ConfirmSync(f.call, p.position, rotation.active.key, 12302, repeat));
    assert(repeat.published_end == 12302 && repeat.map_version == std::get<PublishedEnd>(barrier).map_version);
    assert(f.b->ConfirmSync(f.call, p.position, first.key, 12302, repeat).code == KYTESTORE_CONFLICT);
    assert(f.b->ConfirmSync(f.call, p.position, rotation.active.key, 12303, repeat).code == KYTESTORE_CONFLICT);
    auto old_writer = p.position;
    ++old_writer.owner.epoch;
    assert(f.b->ConfirmSync(f.call, old_writer, rotation.active.key, 12302, repeat).code == KYTESTORE_CONFLICT);
    BlobReadMap map;
    Ok(f.a->OpenRead(f.call, id, map));
    assert(map.Valid(id) && map.blocks.front().groups.size() == 2 && map.info.eof == 12302);
    ReadMapStamp stamp{id, map.info.first, map.info.eof, map.info.map_version};
    BlobReadMap replacement;
    bool same = false;
    Ok(f.b->ReadMapIfChanged(f.call, stamp, replacement, same));
    assert(same && replacement.blocks.empty());
    // Active check-in may advance EOF without changing the routing revision.
    --stamp.eof;
    Ok(f.a->ReadMapIfChanged(f.call, stamp, replacement, same));
    assert(!same && replacement.Valid(id) && replacement.info.eof == map.info.eof);
    stamp.eof = map.info.eof;
    ++stamp.first;
    Ok(f.a->ReadMapIfChanged(f.call, stamp, replacement, same));
    assert(!same && replacement.info.first == map.info.first);
    ReadView view;
    Ok(f.a->GetChunks(f.call, id, {0, UINT64_MAX}, view));
    assert(view.chunks.size() == 1 && view.state.published_end == 12302 &&
           view.state.open_tail->plan.key == rotation.active.key);
    const auto& disk = first.replicas[0].target;
    auto d = f.coordinator.SessionFor(disk);
    Ok(f.a->Heartbeat(f.call, d));
    ChunkInventoryPage inventory;
    Ok(f.a->InspectInventory(f.call, d, {}, 1, inventory));
    const bool also_on_disk = std::any_of(rotation.active.replicas.begin(), rotation.active.replicas.end(),
                                          [&](const auto& slot) { return slot.target == disk; });
    assert(inventory.units.size() == 1 && !inventory.Done() == also_on_disk);
    assert(inventory.units.front().id == first.replicas[0].unit_chunk_id);
    auto o = f.chunks.Observe(first.replicas[0]);
    o.info.disposition.health = ReplicaHealth::BrokenReadOnly;
    o.info.damage_range_count = 1;
    o.info.damage_reasons = KYTESTORE_DAMAGE_PAGE_CRC;
    o.info.damaged_pages[0] = {0, 1};
    const auto check_routes = [&](bool readable) {
      BlobReadMap full;
      ReadView page;
      RepairView donors;
      Ok(f.b->OpenRead(f.call, id, full));
      Ok(f.a->GetChunks(f.call, id, {0, 1}, page));
      Ok(f.b->GetRepairTopology(f.call, first.key.chunk_id, 1, {}, donors));
      const auto mask = full.Locate(0, 1).eligible_slots;
      assert(page.chunks.size() == 1 && mask == page.chunks[0].eligible_slots && mask == donors.chunk.eligible_slots);
      assert(bool(mask & (UINT64_C(1) << o.slot)) == readable && full.info.map_version == page.state.map_version);
      assert(std::any_of(donors.sources.begin(), donors.sources.end(),
                         [&](const auto& source) { return source.replica.slot == o.slot; }) == readable);
      return std::pair{full.info.map_version, donors.revisions.sources};
    };
    const auto before_damage = check_routes(true);
    uint64_t sn = 0;
    auto other_instance = o;
    ++other_instance.info.unique_id;
    const std::array mixed{o, other_instance};
    assert(f.a->ReportReplicaState(f.call, d, 10, mixed, sn).code == KYTESTORE_CONFLICT && sn == 0);
    assert(check_routes(true) == before_damage);
    Ok(f.a->ReportReplicaState(f.call, d, 10, {&o, 1}, sn));
    const auto damaged = check_routes(false);
    assert(damaged.first == before_damage.first + 1 && damaged.second > before_damage.second);
    f.Restart();
    Ok(f.b->ReportReplicaState(f.call, d, 10, {&o, 1}, sn));
    assert(sn == 10 && check_routes(false) == damaged);
    std::vector<ReplicaWork> repairs;
    Ok(f.a->ClaimWork(f.call, "repairer", 1, repairs));
    assert(repairs.size() == 1 && std::get<RepairWork>(repairs[0].action).request.kind == client::RepairKind::Pages);
    WorkEvidence install;
    Ok(f.chunks.ApplyWork(f.call, repairs[0], install));
    auto partial = std::get<ReplicaObservation>(install);
    --partial.info.readable_end;
    assert(f.b->ReportWork(f.call, repairs[0].ticket, repairs[0].target, {}, partial).code == KYTESTORE_CONFLICT);
    auto wrong_instance = std::get<ReplicaObservation>(install);
    ++wrong_instance.info.unique_id;
    assert(f.b->ReportWork(f.call, repairs[0].ticket, repairs[0].target, {}, wrong_instance).code ==
           KYTESTORE_CONFLICT);
    o.info.damage_reasons = 3;
    assert(f.b->ReportReplicaState(f.call, d, 10, {&o, 1}, sn).code == KYTESTORE_CONFLICT);
    Ok(f.b->ReportReplicaState(f.call, d, 11, {&o, 1}, sn));
    assert(check_routes(false) == damaged);
    assert(f.b->ReportWork(f.call, repairs[0].ticket, repairs[0].target, {}, install).code == KYTESTORE_CONFLICT);
    auto stale = d;
    ++stale.session_id;
    assert(f.a->Heartbeat(f.call, stale).code == KYTESTORE_CONFLICT);
    Decision<AdoptedEnd> discarded;
    const BlobRange range{0, 1};
    Ok(f.a->DiscardBlob(f.Mut(), id, f.Guard(id).map_version, {&range, 1}, discarded));
    RepairView repair;
    Ok(f.a->GetRepairTopology(f.call, first.key.chunk_id, 0, {}, repair));
    assert(repair.sources.size() == 2 && repair.chunk.trim.ranges.empty() && repair.chunk.discarded.size() == 1);
    auto revisions = repair.revisions;
    Ok(f.b->GetRepairTopology(f.call, first.key.chunk_id, 0, revisions, repair));
    assert(repair.unchanged);
    Ok(f.Pump());
    Ok(f.b->GetRepairTopology(f.call, first.key.chunk_id, 0, revisions, repair));
    assert(!repair.unchanged && repair.revisions.sources > revisions.sources);
    const auto restored = check_routes(true);
    assert(restored.first > damaged.first && restored.second > damaged.second);
    BlobState info;
    Ok(f.a->StatBlob(f.call, id, info));
    p.position.map_version = info.map_version;
    rotation = Rotate(f, p, rotation.active.key);
    p = {{w.owner, rotation.map_version, 12302}, f.chunks.Write(rotation.active, "third")};
    Decision<AdoptedEnd> end;
    Ok(f.a->CloseWriter(f.Mut(), p, end));
    assert(std::get<AdoptedEnd>(end).adopted_end == 12307);
    Ok(f.b->GetChunks(f.call, id, {0, 12307}, view));
    assert(view.chunks.size() == 2 && view.next);
    auto cursor = view.next;
    Ok(f.a->GetChunks(f.call, id, {0, 12307, 0, cursor}, view));
    assert(view.chunks.size() == 1 && !view.next);
    Decision<RetainedStart> retained;
    Ok(f.a->FTruncateBlob(f.Mut(), id, 12306, retained));
    assert(std::get<RetainedStart>(retained).first_valid_offset == 12300);
    assert(f.a->GetRepairTopology(f.call, first.key.chunk_id, 0, {}, repair).code == KYTESTORE_NOT_FOUND);
    assert(f.b->GetChunks(f.call, id, {0, 5}, view).code == KYTESTORE_OUT_OF_RANGE &&
           view.state.first_valid_offset == 12300);
    assert(f.a->GetChunks(f.call, id, {0, 12307, 0, cursor}, view).code == KYTESTORE_CONFLICT);
    Ok(f.b->TruncateBlob(f.Mut(), id, 12301, f.Guard(id), end));
    assert(std::get<AdoptedEnd>(end).adopted_end == 12301);
    Ok(f.b->OpenRead(f.call, id, map));
    assert(map.info.first == 12300 && map.info.eof == 12301 && !map.Locate(12299, 1).target);
    Ok(f.b->GetChunks(f.call, id, {12300, 1}, view));
    assert(view.chunks.size() == 1 && view.chunks[0].mapped_length == 1 && view.chunks[0].seal_length == 2);
  }
  static void DiscardContract() {
    Fixture f;
    const auto id = Create(f, "sparse");
    auto w = Open(f, id, Session(f).session_id);
    auto current = w.view.state.open_tail->plan;
    WriterProgress p{Position(w)};
    std::vector<uint64_t> ids;
    Decision<AdoptedEnd> result;
    const BlobRange one{0, 1};
    assert(f.b->DiscardBlob(f.Mut(), id, f.Guard(id).map_version, {&one, 1}, result).code == KYTESTORE_BUSY);
    for (unsigned i = 0; i < 18; ++i) {
      ids.push_back(current.key.chunk_id);
      p.tail = f.chunks.Write(current, "abcd");
      if (i == 17) break;
      auto next = Rotate(f, p, current.key);
      p.position = {w.owner, next.map_version, next.old_adopted_end};
      current = next.active;
    }
    Ok(f.a->CloseWriter(f.Mut(), p, result));
    Ok(f.Pump());
    const auto v = f.Guard(id).map_version;
    const BlobRange all{0, 72};
    assert(f.a->DiscardBlob(f.Mut(), id, v, {&all, 1}, result).code == KYTESTORE_REQUEST_TOO_LARGE);
    assert(f.Guard(id).map_version == v);
    BlobReadMap map;
    Ok(f.b->OpenRead(f.call, id, map));
    for (size_t i = 0; i < ids.size(); ++i) assert(map.Locate(i * 4, 1).group_id == ids[i]);
    const BlobRange intervals[] = {{6, 3}, {2, 3}, {3, 4}, {10, 1}};
    auto m = f.Mut();
    f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
    assert(f.a->DiscardBlob(m, id, v, intervals, result).code == KYTESTORE_UNAVAILABLE);
    assert(f.Guard(id).map_version == v);
    f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
    assert(f.b->DiscardBlob(m, id, v, intervals, result).code == KYTESTORE_OUTCOME_UNKNOWN);
    f.Restart();
    Ok(f.a->DiscardBlob(m, id, v, intervals, result));
    assert(f.Guard(id).map_version == v + 1);
    assert(f.a->DiscardBlob(f.Mut(), id, v, {&one, 1}, result).code == KYTESTORE_CONFLICT);
    Ok(f.b->DiscardBlob(f.Mut(), id, v + 1, intervals, result));
    assert(f.Guard(id).map_version == v + 1);
    Ok(f.b->OpenRead(f.call, id, map));
    assert(map.Valid(id) && map.info.eof == 72 && map.info.first == 0);
    assert(map.Locate(4, 1).group_id != ids[1] && !map.Locate(4, 1).target);
    for (size_t at = 0; at < 72; ++at) {
      const auto slice = map.Locate(at, 1);
      assert(slice.Discarded(at, 1) == ((at >= 2 && at < 9) || at == 10));
    }
    auto broken = map;
    broken.blocks[0].discarded.clear();
    assert(!broken.Valid(id));
    RowWriter encoded;
    encoded(map.blocks[0]);
    RowReader decoder(encoded.data);
    ReadMapBlock decoded;
    decoder(decoded);
    assert(decoded.discarded.size() == 4 && decoder.bytes.empty());
    Ok(f.Pump());
    for (size_t i = 0; i < ids.size(); ++i) assert(f.chunks.units.contains({ids[i], 0}) == (i != 1));
    // Cutting the last remaining live byte from a partially discarded Group makes a hole.
    Ok(f.a->TruncateBlob(f.Mut(), id, 9, f.Guard(id), result));
    Ok(f.b->OpenRead(f.call, id, map));
    assert(map.Valid(id) && map.info.eof == 9 && !map.Locate(8, 1).target && map.Locate(0, 1).target);
    Ok(f.a->DiscardBlob(m, id, v, intervals, result));
    Ok(f.Pump());
    assert(f.chunks.units.contains({ids[0], 0}) && !f.chunks.units.contains({ids[2], 0}));
    Ok(f.a->TruncateBlob(f.Mut(), id, 5, f.Guard(id), result));
    Ok(f.b->OpenRead(f.call, id, map));
    assert(map.Valid(id) && map.info.eof == 5 && !map.Locate(4, 1).target);
    const auto ec = Create(f, "ec-discard", ReplicaType::EcUaw);
    assert(f.b->DiscardBlob(f.Mut(), ec, f.Guard(ec).map_version, {&one, 1}, result).code == KYTESTORE_UNSUPPORTED);
  }

  static void IndependentTrimClaims() {
    Fixture f;
    f.options.unit_capacity = 8U << 20;
    f.Restart();
    const auto id = f.SeedSealedGroup("incremental", 6U << 20);
    Ok(f.Pump());
    constexpr uint64_t n = protocol::kReclaimClusterPages;
    constexpr uint64_t page = protocol::kPayloadBytes;
    constexpr uint64_t start = (n - 1) * page, length = n * page;
    auto discard = [&](uint64_t at, uint64_t size) {
      BlobRange range{at, size};
      Decision<AdoptedEnd> receipt;
      Ok(f.b->DiscardBlob(f.Mut(), id, f.Guard(id).map_version, {&range, 1}, receipt));
    };
    auto claim = [&] {
      std::vector<ReplicaWork> work;
      Ok(f.a->ClaimWork(f.call, "gc", 16, work));
      return work;
    };
    auto complete = [&](const ReplicaWork& w) {
      const UnitWorkReceipt receipt{w.target, w.ticket.decision_revision, 0, true};
      return f.b->ReportWork(f.call, w.ticket, w.target, {}, receipt);
    };
    // The first and last byte arrive in different catalog transactions. A partial
    // Cluster cannot trigger even a probe to the disk.
    discard(start + 1, length - 1);
    Ok(f.a->Maintain(f.call, 16));
    assert(claim().empty());
    discard(start, 1);
    assert(claim().empty());
    f.Restart();
    f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
    assert(f.a->Maintain(f.call, 16).code == KYTESTORE_UNAVAILABLE);
    assert(claim().empty());
    Ok(f.a->Maintain(f.call, 16));
    // Simulate a mismatched logical row while both the work row and its
    // materialized projection still agree. No worker may acquire that ticket.
    auto change_mask = [&](bool withdrawn) {
      RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
        const auto group = tx.Required<uint64_t>({Table::Mapping, id.low, 0});
        auto g = tx.Required<GroupRecord>({Table::Group, group});
        assert(g.chunk.discarded.size() == 1);
        g.chunk.discarded.front().length = length - (withdrawn ? 1 : 0);
        tx.Put({Table::Group, group}, g);
        return {};
      }));
    };
    change_mask(true);
    std::vector<ReplicaWork> denied;
    assert(f.b->ClaimWork(f.call, "stale", 16, denied).code == KYTESTORE_CORRUPTION && denied.empty());
    change_mask(false);
    auto original = claim();
    const auto metrics = f.a->WorkMetricsText();
    assert(metrics.find("kytestore_metaserver_reclaim_trim_batches_total 3\n") != metrics.npos);
    assert(metrics.find("kytestore_metaserver_reclaim_trim_bytes_total 3145728\n") != metrics.npos);
    assert(original.size() == 3);
    for (auto& w : original) {
      assert((std::get<TrimDecision>(w.action).ranges == std::vector<DiscardedPages>{{n - 1, n}}));
    }
    Ok(complete(original[1]));
    Ok(complete(original[2]));
    discard(start + length, length);
    discard(start + 3 * length, length);
    Ok(f.a->Maintain(f.call, 16));
    auto fast = claim();
    assert(fast.size() == 2);
    auto incorrect = original[0];
    ++incorrect.target.replica.unique_id;
    assert(complete(incorrect).code == KYTESTORE_CONFLICT);
    for (auto& w : fast) {
      assert(w.target.replica.slot != original[0].target.replica.slot);
      assert((std::get<TrimDecision>(w.action).ranges == std::vector<DiscardedPages>{{2 * n - 1, n}, {4 * n - 1, n}}));
      Ok(complete(w));
    }
    f.Restart();
    f.ExpireClaims();
    auto replay = claim();
    assert(replay.size() == 1 && replay[0].ticket.task_id == original[0].ticket.task_id &&
           replay[0].ticket.claim_generation != original[0].ticket.claim_generation);
    assert(complete(original[0]).code == KYTESTORE_CONFLICT);
    Ok(complete(replay[0]));
    Ok(f.b->Maintain(f.call, 16));
    auto delayed = claim();
    assert(delayed.size() == 1 && delayed[0].target.replica == original[0].target.replica);
    assert(std::get<TrimDecision>(delayed[0].action).ranges == std::get<TrimDecision>(fast[0].action).ranges);
    Ok(complete(delayed[0]));
    // Fill the gap. Advancing a contiguous projection must not repeat either side.
    discard(start + 2 * length, length);
    Ok(f.a->Maintain(f.call, 16));
    auto gap = claim();
    assert(gap.size() == 3);
    for (auto& w : gap)
      assert((std::get<TrimDecision>(w.action).ranges == std::vector<DiscardedPages>{{3 * n - 1, n}}));
    discard(0, 6U << 20);
    Ok(f.b->Maintain(f.call, 16));
    assert(complete(gap[0]).code == KYTESTORE_CONFLICT);
    auto deletes = claim();
    assert(deletes.size() == 3);
    for (const auto& w : deletes) assert(w.Operation() == ReplicaWork::Delete);
    Ok(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
      assert(tx.Keys({Table::TrimProgress}, {Table::TrimProgress, UINT64_MAX, UINT64_MAX}, 1).empty());
      assert(tx.Keys({Table::PendingTrim}, {Table::PendingTrim, UINT64_MAX, UINT64_MAX}, 1).empty());
      return {};
    }));
  }
  static void RandomClusterProjection() {
    // Independent oracle: cover fixed payload segments, then check every
    // physical cluster. Include exact page boundaries and one-byte holes.
    constexpr uint64_t n = 256, page = 4082, size = n * page;
    std::mt19937_64 rng(0x631a);
    for (int run = 0; run != 512; ++run) {
      SealedChunk c;
      const uint64_t limit = (4 + rng() % 9) * size - page;
      c.mapped_length = c.seal_length = c.plan.capacity_bytes = limit + rng() % 3;
      c.plan.replicas.resize(1);
      std::vector<DiscardedPages> previous;
      // Segment lengths deliberately differ across page and cluster boundaries.
      std::vector<uint64_t> points{0};
      for (uint64_t k = size - page; k < limit; k += size) {
        points.push_back(k - 1);
        points.push_back(k);
        points.push_back(k + 1);
        points.push_back(k + page - 1);
        points.push_back(k + size / 2);
      }
      points.push_back(c.seal_length);
      std::vector<bool> released(points.size() - 1);
      for (unsigned step = 0; step < 32; ++step) {
        auto a = rng() % released.size(), b = std::min(released.size(), a + 1 + rng() % 7);
        c.discarded.push_back({points[a], points[b] - points[a]});
        DiscardRanges::Merge(c.discarded);
        std::fill(released.begin() + a, released.begin() + b, true);
        const auto plan = DiscardRanges::Clusters(c);
        assert(DiscardRanges::Covers(plan, previous, c.seal_length));
        const auto delta = DiscardRanges::Difference(plan, previous);
        auto contains = [](const auto& runs, uint64_t k) {
          return std::ranges::any_of(runs, [&](auto r) { return r.first <= k && k < r.first + r.count; });
        };
        for (uint64_t first = n - 1; first * page < c.seal_length; first += n) {
          bool eligible = (first + n) * page < c.seal_length;  // Keep the final data page.
          for (size_t i = 0; eligible && i < released.size(); ++i)
            if (points[i] < (first + n) * page && points[i + 1] > first * page && !released[i]) eligible = false;
          assert(contains(plan, first) == eligible);
          assert(contains(delta, first) == (eligible && !contains(previous, first)));
        }
        previous = plan;
      }
    }
  }
  static void ClusterProjection() {
    using namespace kytestore::protocol;
    constexpr auto n = kReclaimClusterPages, bytes = n * kPayloadBytes;
    const auto first = (n - 1) * kPayloadBytes;
    SealedChunk c;
    c.plan.capacity_bytes = c.mapped_length = c.seal_length = bytes * 5;
    c.plan.replicas.resize(1);
    c.discarded = {{first + 1, bytes - 1}, {0, first}};
    assert(DiscardRanges::Clusters(c).empty());
    c.discarded.push_back({first, 1});
    DiscardRanges::Merge(c.discarded);
    assert((DiscardRanges::Clusters(c) == std::vector<DiscardedPages>{{n - 1, n}}));
    c.discarded = {{first, bytes - 1}};
    c.mapped_length = first + bytes - 1;
    assert((DiscardRanges::Clusters(c) == std::vector<DiscardedPages>{{n - 1, 4 * n}}));
    c.seal_length = first + bytes;
    assert(DiscardRanges::Clusters(c).empty());  // Exact last page must still survive.
    c.seal_length++;
    assert((DiscardRanges::Clusters(c) == std::vector<DiscardedPages>{{n - 1, n}}));
  }
  static void OwnedRangeRelease() {
    Fixture f;
    const auto id = Create(f, "owned-cut");
    const auto writer = Open(f, id, Session(f).session_id);
    auto group = writer.view.state.open_tail->plan;
    WriterProgress p{Position(writer)};
    std::vector<ChunkPlan> groups;
    for (unsigned i = 0; i < 4; ++i) {
      groups.push_back(group);
      p.tail = f.chunks.Write(group, "1234");
      if (i == 3) break;
      auto next = Rotate(f, p, group.key);
      p.position = {writer.owner, next.map_version, next.old_adopted_end};
      group = next.active;
    }
    for (const auto& slot : group.replicas) f.chunks.offline_disks.insert(slot.target.disk_id);
    ResizeReply<RetainedStart> head;
    Ok(f.b->FTruncate(f.Mut(), id, 8, head));
    assert(std::get<RetainedStart>(head.decision).first_valid_offset == 4);
    // SDK exit must not strand GC. Both the marker and the data are still present before the sweep.
    Ok(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
      assert(tx.Required<uint64_t>({Table::Reclaim, id.low}) == 4);
      assert(tx.Required<uint64_t>({Table::Mapping, id.low, 0}) == groups.front().key.chunk_id);
      return {};
    }));
    // Rotation published three groups before any Sync. Front truncation released the first one.
    // The namespace estimate includes the two retained groups and excludes the unconfirmed tail.
    NamespaceUsagePage usage;
    Ok(f.b->ReadNamespaceUsage(f.call, KYTESTORE_DEFAULT_NAMESPACE_ID, 0, usage));
    assert(!usage.next && usage.usage.logical_bytes == 8);
    ResizeReply<AdoptedEnd> tail;
    auto wrong = p;
    ++wrong.position.owner.epoch;
    assert(f.a->Truncate(f.Mut(), id, 9, wrong, tail).code == KYTESTORE_CONFLICT);
    assert(f.a->Truncate(f.Mut(), id, 17, p, tail).code == KYTESTORE_OUT_OF_RANGE);
    const auto cut = f.Mut();
    f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
    assert(f.b->Truncate(cut, id, 9, p, tail).code == KYTESTORE_UNAVAILABLE);
    f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
    assert(f.a->Truncate(cut, id, 9, p, tail).code == KYTESTORE_OUTCOME_UNKNOWN);
    f.Restart();
    Ok(f.b->Truncate(cut, id, 9, p, tail));
    assert(std::get<AdoptedEnd>(tail.decision).adopted_end == 9);
    assert(f.a->Truncate(f.Mut(), id, 8, p, tail).code == KYTESTORE_CONFLICT);
    BlobReadMap map;
    Ok(f.b->OpenRead(f.call, id, map));
    assert(map.info.first == 4 && map.info.eof == 9 && map.Locate(8, 1).target);
    f.chunks.offline_disks.clear();
    for (unsigned i = 0; i < 3; ++i) Ok(f.Pump());
    for (size_t i = 0; i < groups.size(); ++i)
      for (const auto& slot : groups[i].replicas)
        assert(f.chunks.units.contains({slot.unit_chunk_id, slot.slot}) == (i == 1 || i == 2));
  }
  static void RetiredSuffix() {
    Fixture f;
    const auto blob = Create(f, "reused-suffix");
    const auto writer = Open(f, blob, Session(f).session_id);
    auto group = writer.view.state.open_tail->plan;
    WriterProgress progress{Position(writer)};
    std::vector<ChunkPlan> removed;
    for (unsigned i = 0; i < 4; ++i) {
      progress.tail = f.chunks.Write(group, "ab");
      if (i) removed.push_back(group);
      if (i == 3) break;
      auto next = Rotate(f, progress, group.key);
      progress.position = {writer.owner, next.map_version, next.old_adopted_end};
      group = next.active;
    }
    Decision<AdoptedEnd> end;
    Ok(f.a->CloseWriter(f.Mut(), progress, end));
    const auto guard = f.Guard(blob);
    const auto delayed = f.Mut();  // First transmission stalls before either MS enters its transaction.
    const auto truncate = f.Mut();
    f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
    assert(f.a->TruncateBlob(truncate, blob, 1, guard, end).code == KYTESTORE_OUTCOME_UNKNOWN);
    f.Restart();
    Ok(f.b->TruncateBlob(truncate, blob, 1, guard, end));
    assert(std::get<AdoptedEnd>(end).adopted_end == 1);
    Ok(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
      auto jobs = tx.Range({Table::Detached, blob.low}, {Table::Detached, blob.low, UINT64_MAX}, 16);
      assert(jobs.size() == removed.size());
      for (const auto& [key, record] : jobs) assert(key.index == std::get<uint64_t>(record));
      return {};
    }));
    for (const auto& old : removed) {
      RepairView repair;
      assert(f.b->GetRepairTopology(f.call, old.key.chunk_id, 0, {}, repair).code == KYTESTORE_NOT_FOUND);
    }
    // The same revision survives if a successor has obtained its private candidate but has not published it.
    const auto before_grant = f.Guard(blob);
    const auto session = Session(f);
    Decision<WriteView> lease;
    Ok(f.a->OpenWrite(f.Mut(), blob, session.session_id, lease));
    const auto current = f.Guard(blob);
    assert(current.map_version == before_grant.map_version && current.writer_epoch > before_grant.writer_epoch);
    assert(f.b->TruncateBlob(f.Mut(), blob, 1, before_grant, end).code == KYTESTORE_CONFLICT);
    assert(f.b->TruncateBlob(f.Mut(), blob, 1, {}, end).code == KYTESTORE_INVALID_ARGUMENT);
    const auto replacement = BindFirst(f, std::get<WriteView>(lease));
    const auto& fresh = replacement.view.state.open_tail->plan;
    assert(fresh.blob_start == 1);
    Ok(f.a->CloseWriter(f.Mut(), {Position(replacement), f.chunks.Write(fresh, "xy")}, end));
    // The first request arrives after another caller retried the cut and published two new bytes at offset one.
    assert(f.b->TruncateBlob(delayed, blob, 1, guard, end).code == KYTESTORE_CONFLICT);
    for (unsigned i = 0; i < 3; ++i) Ok(f.Pump());
    for (const auto& old : removed)
      for (const auto& slot : old.replicas) assert(!f.chunks.units.contains({slot.unit_chunk_id, slot.slot}));
    for (const auto& slot : fresh.replicas) assert(f.chunks.units.contains({slot.unit_chunk_id, slot.slot}));
    BlobReadMap map;
    Ok(f.b->OpenRead(f.call, blob, map));
    assert(map.info.eof == 3 && map.Locate(1, 1).target);
    // A replay of the successfully committed decision returns its original reply, even at the newer EOF.
    Ok(f.a->TruncateBlob(truncate, blob, 1, guard, end));
    assert(std::get<AdoptedEnd>(end).adopted_end == 1);
    const auto next = Open(f, blob, Session(f).session_id);
    assert(next.append_offset == 3);
  }
  static void DetachedCutDuringLeaseClose() {
    Fixture f;
    const auto blob = Create(f, "cut-during-lease-close");
    const auto lease = Session(f);
    const auto writer = Open(f, blob, lease.session_id);
    const auto& plan = writer.view.state.open_tail->plan;
    WriterProgress progress{Position(writer), f.chunks.Write(plan, "abc")};
    Decision<PublishedEnd> synced;
    Ok(f.a->SyncWriter(f.Mut(), progress, 3, synced));
    f.chunks.Write(plan, "abcdef", 2);
    const auto observed = f.Guard(blob);
    const auto delayed = f.Mut();
    Decision<AdoptedEnd> cut;
    f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
    assert(f.a->TruncateBlob(delayed, blob, 3, observed, cut).code == KYTESTORE_UNAVAILABLE);
    Ok(f.a->CloseSession(f.Mut(), lease.session_id));
    for (unsigned i = 0; i < 8 && f.Guard(blob).published_end != 6; ++i) Ok(f.Pump());
    const auto current = f.Guard(blob);
    assert(current.writer_epoch == observed.writer_epoch && current.published_end == 6);
    assert(f.b->TruncateBlob(delayed, blob, 3, observed, cut).code == KYTESTORE_CONFLICT);
    BlobReadMap map;
    Ok(f.b->OpenRead(f.call, blob, map));
    assert(map.Valid(blob) && map.info.eof == 6 && map.Locate(5, 1).group_id == plan.key.chunk_id);
    for (const auto& slot : plan.replicas) assert(f.chunks.units.at({slot.unit_chunk_id, slot.slot}).data == "abcdef");
    Ok(f.b->TruncateBlob(f.Mut(), blob, 3, current, cut));
    assert(std::get<AdoptedEnd>(cut).adopted_end == 3);
  }

  static void DelayedCutOnActiveGroup() {
    Fixture f;
    const auto id = Create(f, "delayed-active-cut");
    const auto w = Open(f, id, Session(f).session_id);
    const auto& plan = w.view.state.open_tail->plan;
    WriterProgress p{Position(w), f.chunks.Write(plan, "a")};
    Decision<PublishedEnd> published;
    Ok(f.a->SyncWriter(f.Mut(), p, 1, published));
    const auto earlier = f.Guard(id);
    // The simulated disk returns a receipt for the complete contents of the active Group.
    p.tail = f.chunks.Write(plan, "ab", 2);
    Ok(f.a->SyncWriter(f.Mut(), p, 2, published));
    const auto current = f.Guard(id);
    assert(current.map_version == earlier.map_version && current.writer_epoch == earlier.writer_epoch);
    Decision<AdoptedEnd> cut;
    assert(f.b->TruncateBlob(f.Mut(), id, 1, earlier, cut).code == KYTESTORE_CONFLICT);

    // A cut at the live, verified EOF keeps this writer usable. Its unpublished next byte must also survive
    // a second delivery that carries the pre-cut snapshot and another operation ID.
    Ok(f.a->TruncateBlob(f.Mut(), id, 2, current, cut));
    assert(std::holds_alternative<AdoptedEnd>(cut));
    p.tail = f.chunks.Write(plan, "abc", 3);
    assert(f.b->TruncateBlob(f.Mut(), id, 2, current, cut).code == KYTESTORE_CONFLICT);
    Ok(f.a->CloseWriter(f.Mut(), p, cut));
    assert(std::get<AdoptedEnd>(cut).adopted_end == 3);
  }

  static void Recovery() {
    {
      Fixture fresh;
      const auto session = Session(fresh);
      const auto blob = Create(fresh, "unpublished-cut");
      const auto writer = Open(fresh, blob, session.session_id);
      auto tail = fresh.chunks.Write(writer.view.state.open_tail->plan, "unpublished");
      const auto mutation = fresh.Mut();
      const auto guard = fresh.Guard(blob);
      Decision<AdoptedEnd> settled;
      Ok(fresh.a->TruncateBlob(mutation, blob, tail.confirmed_length, guard, settled));
      assert(std::holds_alternative<Pending>(settled));
      fresh.Pump();
      Ok(fresh.b->TruncateBlob(mutation, blob, tail.confirmed_length, guard, settled));
      assert(std::get<AdoptedEnd>(settled).adopted_end == tail.confirmed_length);
    }
    Fixture f;
    auto s = Session(f);
    auto id = Create(f, "late");
    auto w = Open(f, id, s.session_id);
    auto plan = w.view.state.open_tail->plan;
    auto t = f.chunks.Write(plan, "written before checkin");
    Decision<AdoptedEnd> no_change;
    uint64_t checked = 0;
    Ok(f.a->CheckinChunk(f.call, Position(w), t, checked));
    Ok(f.a->TruncateBlob(f.Mut(), id, t.confirmed_length, f.Guard(id), no_change));
    assert(std::get<AdoptedEnd>(no_change).map_version > w.view.state.map_version);
    assert(f.b->TruncateBlob(f.Mut(), id, t.confirmed_length + 1, f.Guard(id), no_change).code ==
           KYTESTORE_OUT_OF_RANGE);
    Decision<RetainedStart> retained;
    Ok(f.a->FTruncateBlob(f.Mut(), id, 3, retained));
    Ok(f.a->CloseSession(f.Mut(), s.session_id));
    auto s2 = Session(f);
    Decision<WriteView> reopened;
    auto open = f.Mut();
    Ok(f.b->OpenWrite(open, id, s2.session_id, reopened));
    assert(std::holds_alternative<Pending>(reopened));
    f.faults.Once("ms.cs.after_fence", KYTESTORE_OUTCOME_UNKNOWN);
    f.Pump();
    f.Restart();
    f.Pump();
    Ok(f.b->OpenWrite(open, id, s2.session_id, reopened));
    auto next = BindFirst(f, std::get<WriteView>(reopened));
    assert(next.append_offset == t.confirmed_length && next.owner.epoch > w.owner.epoch);
    uint64_t end = 0;
    assert(f.a->CheckinChunk(f.call, Position(w), t, end).code == KYTESTORE_CONFLICT);
    f.chunks.Write(next.view.state.open_tail->plan, "more");
    auto cut = f.Mut();
    const auto guard = f.Guard(id);
    Decision<AdoptedEnd> shortened;
    Ok(f.a->TruncateBlob(cut, id, 4, guard, shortened));
    assert(std::holds_alternative<Pending>(shortened));
    f.Pump();
    Ok(f.b->TruncateBlob(cut, id, 4, guard, shortened));
    assert(std::get<AdoptedEnd>(shortened).adopted_end == 4);
    next = Open(f, id, s2.session_id);
    f.chunks.Write(next.view.state.open_tail->plan, "!");
    auto erase = f.Mut();
    Decision<std::monostate> removed;
    Ok(f.a->DeleteBlob(erase, id, removed));
    assert(std::holds_alternative<Pending>(removed));
    f.Pump();
    Ok(f.b->DeleteBlob(erase, id, removed));
    assert(std::holds_alternative<std::monostate>(removed));
  }
  static void UnknownWriterAndMissingEvidence() {
    Fixture f;
    auto lease = Session(f);
    auto id = Create(f, "unknown-outcome");
    auto w = Open(f, id, lease.session_id);
    auto p = w.view.state.open_tail->plan;
    f.chunks.Write(p, "previously acknowledged");
    auto close = f.Mut();
    Decision<AdoptedEnd> end;
    auto stale = Position(w);
    assert(stale.map_version > 1);
    --stale.map_version;
    // A stale view cannot identify the target of an uncertain first Append on its own. The same writer can
    // supply its known active Group with zero confirmed bytes and let the MS adopt the frozen extent.
    assert(f.a->CloseWriter(f.Mut(), {stale, {}, true}, end).code == KYTESTORE_CONFLICT);
    const WriterProgress uncertain{stale, TailProgress{p.key}, true};
    Ok(f.a->CloseWriter(close, uncertain, end));
    assert(std::holds_alternative<Pending>(end));
    f.Pump();
    f.Restart();
    Ok(f.b->CloseWriter(close, uncertain, end));
    assert(std::get<AdoptedEnd>(end).adopted_end == 23);
    w = Open(f, id, lease.session_id);
    p = w.view.state.open_tail->plan;
    f.chunks.Write(p, "new");
    for (auto slot : p.replicas) f.chunks.units.at({slot.unit_chunk_id, slot.slot}).digest[0] = slot.slot;
    close = f.Mut();
    Ok(f.a->CloseWriter(close, {Position(w), {}, true}, end));
    f.Pump();
    f.Restart();
    Ok(f.b->CloseWriter(close, {Position(w), {}, true}, end));
    assert(std::holds_alternative<Pending>(end));
    BlobReadMap view;
    Ok(f.a->OpenRead(f.call, id, view));
    assert(view.Valid(id) && view.info.eof == 23);
    BlobState state;
    Ok(f.a->StatBlob(f.call, id, state));
    assert(state.sealed_prefix_end == 23 && state.open_tail->checkin_length == 0);
  }
  static void ReplaceName() {
    Fixture f;
    const auto a = Create(f, "manifest.tmp"), b = Create(f, "MANIFEST");
    Ok(f.a->HardLinkBlob(f.Mut(), b, "previous"));
    Decision<std::monostate> result;
    const auto op = f.Mut();
    const auto replace = [&](const Mutation& m, RenameMode mode) {
      return f.b->RenameBlob(m, a, "manifest.tmp", "MANIFEST", mode, result);
    };
    assert(replace(f.Mut(), static_cast<RenameMode>(UINT32_MAX)).code == KYTESTORE_INVALID_ARGUMENT);
    assert(replace(f.Mut(), RenameMode::NoReplace).code == KYTESTORE_ALREADY_EXISTS);
    assert(f.a->RenameBlob(f.Mut(), b, "manifest.tmp", "MANIFEST", RenameMode::ReplaceExisting, result).code ==
           KYTESTORE_CONFLICT);
    Ok(f.a->RenameBlob(f.Mut(), b, "previous", "MANIFEST", RenameMode::ReplaceExisting, result));
    BlobNamePage page;
    Ok(f.b->ListBlobNames(f.call, b, {}, 4, page));
    assert((page.names == std::vector<std::string>{"MANIFEST", "previous"}));
    // A rollback preserves both bindings. A lost commit reply must replay even after another publisher wins.
    f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
    assert(replace(op, RenameMode::ReplaceExisting).code == KYTESTORE_UNAVAILABLE);
    BlobId found;
    Ok(f.a->LookupBlobId(f.call, "MANIFEST", found));
    assert(found.low == b.low);
    Ok(f.a->LookupBlobId(f.call, "manifest.tmp", found));
    assert(found.low == a.low);
    f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
    assert(replace(op, RenameMode::ReplaceExisting).code == KYTESTORE_OUTCOME_UNKNOWN);
    f.Restart();
    Ok(f.a->LookupBlobId(f.call, "MANIFEST", found));
    assert(found.low == a.low && f.a->LookupBlobId(f.call, "manifest.tmp", found).code == KYTESTORE_NOT_FOUND);
    BlobState state;
    Ok(f.b->StatBlob(f.call, b, state));
    assert(state.link_count == 1);
    Ok(f.b->ListBlobNames(f.call, b, {}, 4, page));
    assert(page.names == std::vector<std::string>{"previous"});
    Ok(f.a->RenameBlob(f.Mut(), b, "previous", "MANIFEST", RenameMode::ReplaceExisting, result));
    Ok(replace(op, RenameMode::ReplaceExisting));
    assert(std::holds_alternative<std::monostate>(result));
    assert(replace(op, RenameMode::NoReplace).code == KYTESTORE_CONFLICT);
    Ok(f.a->LookupBlobId(f.call, "MANIFEST", found));
    assert(found.low == b.low && f.a->StatBlob(f.call, a, state).code == KYTESTORE_NOT_FOUND);
    Ok(f.a->RenameBlob(f.Mut(), b, "MANIFEST", "new-name", RenameMode::ReplaceExisting, result));
    Ok(f.a->RenameBlob(f.Mut(), b, "new-name", "new-name", RenameMode::ReplaceExisting, result));
    Ok(f.b->LookupBlobId(f.call, "new-name", found));
    assert(found.low == b.low);
  }

  static void ReplaceActiveWriter(bool private_groups) {
    Fixture f;
    if (private_groups) {
      f.options.writer_group_window = 2;
      f.Restart();
    }
    const auto old = Create(f, "MANIFEST"), incoming = Create(f, "tmp");
    const auto lease = Session(f);
    Decision<WriteView> opened;
    Ok(f.a->OpenWrite(f.Mut(), old, lease.session_id, opened));
    auto view = std::get<WriteView>(opened);
    if (private_groups) {
      assert(view.grant && view.grant->groups.size() == 2);
      f.chunks.CreateUnits(view.grant->groups.front());  // The second grant was never used or published.
    } else {
      view = BindFirst(f, std::move(view));
    }
    const auto plan = private_groups ? view.grant->groups.front().plan : view.view.state.open_tail->plan;
    const auto tail = f.chunks.Write(plan, "old contents");
    for (const auto& unit : plan.replicas) f.chunks.offline_disks.insert(unit.target.disk_id);
    const auto op = f.Mut();
    Decision<std::monostate> result;
    const auto replace = [&] {
      return f.b->RenameBlob(op, incoming, "tmp", "MANIFEST", RenameMode::ReplaceExisting, result);
    };
    Ok(replace());
    assert(std::holds_alternative<Pending>(result));
    f.Restart();
    BlobId found;
    Ok(f.a->LookupBlobId(f.call, "MANIFEST", found));
    assert(found.low == incoming.low);
    // Publish a third object and reuse the temporary name while the original writer still needs fencing.
    // A duplicate delivery must observe only its own receipt, including after the incoming Blob was retired.
    const auto third = Create(f, "tmp");
    Ok(f.a->RenameBlob(f.Mut(), third, "tmp", "MANIFEST", RenameMode::ReplaceExisting, result));
    Ok(replace());
    assert(std::holds_alternative<Pending>(result));
    // Private grant inspections become eligible at lease expiry. Published groups can probe immediately.
    const auto offline = f.Pump();
    assert(private_groups ? offline.ok() : offline.code == KYTESTORE_UNAVAILABLE);
    OperationQuery query{op.operation_id, MutationMethod::RenameBlob, incoming,
                         Arguments::Rename(incoming, "tmp", "MANIFEST", RenameMode::ReplaceExisting).Hash()};
    OperationState receipt;
    Ok(f.a->QueryOperation(f.call, query, receipt));
    assert(std::holds_alternative<Pending>(receipt));
    f.chunks.offline_disks.clear();
    f.store.now += f.options.session_lease_us + ServiceOptions::kWorkRetryMaxUs + 1;
    for (int i = 0; i < 3; ++i) {
      const auto cleanup = f.Pump();
      assert(cleanup.ok() ||
             (private_groups && cleanup.code == KYTESTORE_NOT_FOUND));  // The unused grant has no CS unit.
    }
    f.Restart();
    Ok(replace());
    assert(std::holds_alternative<std::monostate>(result));
    Ok(f.a->QueryOperation(f.call, query, receipt));
    assert(std::get<CompletedOperation>(receipt).status.ok());
    uint64_t end = 0;
    assert(f.b->CheckinChunk(f.call, Position(view), tail, end).code == KYTESTORE_NOT_FOUND);
    Ok(f.b->LookupBlobId(f.call, "MANIFEST", found));
    assert(found.low == third.low);
    assert(f.chunks.units.empty());
  }

  static void PartitionedRemoval(ReplicaType type, uint64_t online, bool early, bool unlink) {
    Fixture f;
    BlobId id{};
    const auto session = Session(f);
    const bool ec = type != ReplicaType::Replica;
    const uint16_t copies = ec ? 0 : online ? 3 : 1;
    Ok(f.a->CreateBlob(f.Mut(), {200000, type, "partitioned", ec ? EcLayout{2, 1, 8192} : EcLayout{}, copies}, id));
    const auto plan = type == ReplicaType::EcUaw ? ActiveUaw(f, id, session)
                                                 : Open(f, id, session.session_id).view.state.open_tail->plan;
    const auto old_progress = f.chunks.Write(plan, std::string(8192, 'a'));
    const auto mutation = f.Mut();
    Decision<std::monostate> result;
    if (unlink && type == ReplicaType::Replica && online) {
      BlobId still_live{};
      f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
      assert(f.a->UnlinkBlob(mutation, id, "partitioned", result).code == KYTESTORE_UNAVAILABLE);
      Ok(f.b->LookupBlobId(f.call, "partitioned", still_live));
      assert(still_live.low == id.low);
      f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
      assert(f.a->UnlinkBlob(mutation, id, "partitioned", result).code == KYTESTORE_OUTCOME_UNKNOWN);
      f.Restart();
    }
    if (unlink)
      Ok(f.a->UnlinkBlob(mutation, id, "partitioned", result));
    else
      Ok(f.a->DeleteBlob(mutation, id, result));
    assert(std::holds_alternative<Pending>(result));
    BlobId observed{};
    assert(f.b->LookupBlobId(f.call, "partitioned", observed).code == KYTESTORE_NOT_FOUND);
    auto replacement = Create(f, "partitioned");
    assert(replacement.low != id.low);
    Decision<WriteView> other_writer;
    Ok(f.b->OpenWrite(f.Mut(), replacement, session.session_id, other_writer));
    assert(std::get<WriteView>(other_writer).owner.session_id == session.session_id);

    // One CS may have durably frozen just before the worker loses its response. Its old ticket races retirement.
    std::vector<ReplicaWork> work;
    Ok(f.b->ClaimWork(f.call, "lost worker", 64, work));
    assert(work.size() == plan.replicas.size());
    const auto late = work.back();
    FenceReceipt receipt;
    Ok(f.chunks.FenceTail(f.call, {late.target, std::get<FenceWork>(late.action)}, receipt));
    for (const auto& slot : plan.replicas)
      if (!(online & (UINT64_C(1) << slot.slot))) f.chunks.offline_disks.insert(slot.target.disk_id);

    const auto query = OperationQuery{
        mutation.operation_id, unlink ? MutationMethod::UnlinkBlob : MutationMethod::DeleteBlob, id,
        Arguments::Removal(id, unlink ? std::optional<std::string_view>("partitioned") : std::nullopt).Hash()};
    auto completed = [&] {
      OperationState state;
      Ok(f.b->QueryOperation(f.call, query, state));
      return std::holds_alternative<CompletedOperation>(state) && std::get<CompletedOperation>(state).status.ok();
    };
    f.Restart();
    f.Pump();
    assert(completed() == early);
    uint64_t end = 0;
    assert(f.b->CheckinChunk(f.call, {{id, session.session_id, plan.writer_epoch}, 1, 0}, old_progress, end).code ==
           KYTESTORE_NOT_FOUND);
    SessionLease renewed;
    assert(f.b->RenewSession(f.call, id, session.session_id, 1, renewed).code == KYTESTORE_NOT_FOUND);
    f.store.now += f.options.session_lease_us / 2;
    Ok(f.b->RenewSession(f.call, replacement, session.session_id, 1, renewed));
    f.Pump();
    assert(completed() == early);
    f.store.now += f.options.session_lease_us / 2;
    for (int i = 0; i < 2; ++i) f.Pump();
    assert(completed());
    const auto replay = f.b->ReportWork(f.call, late.ticket, late.target, {}, receipt);
    assert(replay.ok() || replay.code == KYTESTORE_CONFLICT);  // A closed ticket can acknowledge a replay as a no-op.
    for (const auto& slot : plan.replicas)
      assert(f.chunks.units.contains({slot.unit_chunk_id, slot.slot}) ==
             f.chunks.offline_disks.contains(slot.target.disk_id));
    // A replacement local incarnation must survive the delayed cleanup. Other returning old units must disappear.
    const auto& last = plan.replicas.back();
    const bool replace_uid = !unlink && f.chunks.offline_disks.contains(last.target.disk_id);
    if (replace_uid) ++f.chunks.units.at({last.unit_chunk_id, last.slot}).slot.unique_id;
    f.chunks.offline_disks.clear();
    f.Restart();
    f.store.now += ServiceOptions::kWorkRetryMaxUs + 1;
    Ok(f.Pump());
    assert(f.chunks.units.size() == size_t(replace_uid));
    if (replace_uid) assert(f.chunks.units.at({last.unit_chunk_id, last.slot}).slot.unique_id != last.unique_id);
    Ok(f.b->LookupBlobId(f.call, "partitioned", observed));
    assert(observed.low == replacement.low && completed());
    Ok(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
      const auto& group = tx.Required<GroupRecord>({Table::Group, plan.key.chunk_id});
      const auto& blob = tx.Required<BlobRecord>({Table::Blob, id.low});
      assert(blob.deleted && !blob.owner && !blob.pending && !blob.active && !tx.Find({Table::RemovalLease, id.low}));
      assert(group.state == GroupState::Retired &&
             std::ranges::all_of(group.delete_revisions, [](auto r) { return r == 0; }));
      return {};
    }));
  }
  enum class IsolationOutcome { Installed, Trimmed, LostStaging };

  static void ReopenSoleCopy() {
    Fixture f;
    BlobId id;
    Ok(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "sole-copy", {}, 1}, id));
    const auto writer = Open(f, id, Session(f).session_id);
    const auto& plan = writer.view.state.open_tail->plan;
    const auto& slot = plan.replicas.front();
    const std::string bytes = "published before isolation";
    auto proof = f.chunks.Write(plan, bytes);
    Decision<AdoptedEnd> end;
    Ok(f.a->CloseWriter(f.Mut(), {Position(writer), proof}, end));
    Ok(f.Pump());
    BlobReadMap visible;
    Ok(f.b->OpenRead(f.call, id, visible));
    assert(visible.Locate(0, bytes.size()).eligible_slots == 1);
    Ok(f.a->RequestChunkCheck(f.call,
                              {id, plan.key.chunk_id, slot.slot, slot.target, slot.unit_chunk_id, slot.unique_id}));
    for (unsigned i = 0; i < 2; ++i) {
      std::vector<ReplicaWork> claimed;
      Ok(f.a->ClaimWork(f.call, "check-sole-copy", 8, claimed));
      assert(claimed.size() == 1 && claimed.front().Operation() == ReplicaWork::CheckChunk);
      Ok(f.a->ReportWork(f.call, claimed.front().ticket, claimed.front().target, {}, ChunkProbe{}));
      f.ExpireClaims();
    }
    BlobReadMap isolated, recovered;
    Ok(f.b->OpenRead(f.call, id, isolated));
    assert(isolated.info.eof == bytes.size() && !isolated.Locate(0, bytes.size()).eligible_slots);
    assert(isolated.info.map_version > visible.info.map_version);
    // The inspection, original binding and acknowledged EOF must survive loss of the MS that hid the only route.
    f.Restart();
    for (unsigned i = 0; i < 8; ++i) {
      Ok(f.Pump());
      Ok(f.b->OpenRead(f.call, id, recovered));
      if (recovered.Locate(0, bytes.size()).eligible_slots) break;
    }
    const auto route = recovered.Locate(0, bytes.size());
    assert(recovered.info.eof == bytes.size() && recovered.info.map_version > isolated.info.map_version);
    assert(route.eligible_slots == 1 && route.Source(0).uid == slot.unique_id && route.Source(0).target == slot.target);
    assert(f.chunks.units.at({slot.unit_chunk_id, slot.slot}).data == bytes);
  }

  static void Isolation(IsolationOutcome outcome) {
    Fixture f;
    if (outcome != IsolationOutcome::Installed) f.options.missing_chunk_grace_us = 2000;
    const bool trim = outcome == IsolationOutcome::Trimmed;
    if (trim) f.options.unit_capacity = 4U << 20;
    f.Restart();
    BlobId id;
    Ok(f.a->CreateBlob(f.Mut(), {4U << 20, ReplicaType::Replica, "isolated", {}, 3}, id));
    auto w = Open(f, id, Session(f).session_id);
    const auto plan = w.view.state.open_tail->plan;
    auto data = f.chunks.Write(plan, std::string(trim ? 3U << 20 : 16000, 'k'));
    Decision<AdoptedEnd> closed;
    Ok(f.a->CloseWriter(f.Mut(), {Position(w), data}, closed));
    Ok(f.Pump());
    const auto& old = plan.replicas.front();
    const ChunkCheckHint hint{id, plan.key.chunk_id, old.slot, old.target, old.unit_chunk_id, old.unique_id};
    const auto read = [&] {
      BlobReadMap m;
      Ok(f.a->OpenRead(f.call, id, m));
      ReadView page;
      Ok(f.b->GetChunks(f.call, id, {0, 8}, page));
      assert(page.chunks.front().eligible_slots == m.blocks.front().groups.front().eligible_slots);
      RepairView donors;
      Ok(f.b->GetRepairTopology(f.call, plan.key.chunk_id, 1, {}, donors));
      assert(donors.chunk.eligible_slots == page.chunks.front().eligible_slots);
      const bool has =
          std::any_of(donors.sources.begin(), donors.sources.end(), [](const auto& s) { return s.replica.slot == 0; });
      assert(has == bool(page.chunks.front().eligible_slots & 1));
      return m;
    };
    const auto before = read();
    auto claim = [&] {
      std::vector<ReplicaWork> ready;
      Ok(f.b->ClaimWork(f.call, "inspector", 8, ready));
      assert(ready.size() == 1);
      return ready.front();
    };
    auto check = [&](bool present) {
      const auto work = claim();
      assert(work.Operation() == ReplicaWork::CheckChunk);
      WorkEvidence result = ChunkProbe{};
      if (present) Ok(f.chunks.ApplyWork(f.call, work, result));
      std::get<ChunkProbe>(result).consider_spare = std::get<CheckChunkWork>(work.action).consider_spare;
      Ok(f.a->ReportWork(f.call, work.ticket, work.target, {}, result));
      return work.ticket.task_id;
    };
    for (int i = 0; i < 3; ++i) Ok(f.a->RequestChunkCheck(f.call, hint));
    check(true);
    assert(before.info.map_version == read().info.map_version);
    Ok(f.a->RequestChunkCheck(f.call, hint));
    const uint64_t first_failure = f.store.now;
    auto first = check(false);
    assert(before.info.map_version == read().info.map_version);
    f.store.now += 110;
    f.Restart();
    Ok(f.a->RequestChunkCheck(f.call, hint));
    assert(check(false) == first);
    const auto isolated = read();
    assert(isolated.info.map_version == before.info.map_version + 1 &&
           !(isolated.blocks.front().groups.front().eligible_slots & 1));
    f.store.now = first_failure + f.options.missing_chunk_grace_us - 1;
    const auto again = claim();
    assert(!std::get<CheckChunkWork>(again.action).consider_spare);
    WorkEvidence observation;
    Ok(f.chunks.ApplyWork(f.call, again, observation));
    uint64_t sn = 0;
    const auto healthy = *std::get<ChunkProbe>(observation).observation;
    Ok(f.a->ReportReplicaState(f.call, f.coordinator.SessionFor(old.target), 1, {&healthy, 1}, sn));
    assert(read().info.map_version == isolated.info.map_version);
    Ok(f.a->ReportWork(f.call, again.ticket, again.target, {}, observation));
    assert(read().info.map_version == isolated.info.map_version + 1);

    Ok(f.a->RequestChunkCheck(f.call, hint));
    check(false);
    f.store.now += f.options.missing_chunk_grace_us;
    check(false);
    auto staging = claim();
    assert(staging.Operation() == ReplicaWork::Install && staging.target.replica.target != old.target);
    if (outcome == IsolationOutcome::Trimmed) {
      const auto full = staging.target.replica;
      Ok(f.a->ReportWork(f.call, staging.ticket, staging.target, {KYTESTORE_NO_SPACE, "spare is full"},
                         InstallTargetUnavailable{}));
      check(false);
      staging = claim();
      assert(staging.Operation() == ReplicaWork::Install &&
             staging.target.replica.target.node_id != full.target.node_id &&
             staging.target.replica.unit_chunk_id != full.unit_chunk_id);
    }
    const auto& spare = staging.target.replica;
    const auto rev = std::get<InstallWork>(staging.action).authority;
    RepairView plan_copy;
    Ok(f.b->GetDiskRepairTopology(f.call, spare.unit_chunk_id, spare.target, plan_copy));
    assert(plan_copy.install_missing && plan_copy.sources.size() == plan.replicas.size() - 1 &&
           plan_copy.chunk.plan.replicas.front().unit_chunk_id == spare.unit_chunk_id);
    auto installed = healthy;
    installed.info.id = spare.unit_chunk_id;
    installed.info.unique_id = 8741;
    installed.info.recovery_flags = KYTESTORE_REPAIR_INSTALLED;
    assert(f.a->ReportWork(f.call, staging.ticket, staging.target, {}, installed).code == KYTESTORE_CONFLICT);
    auto stale = rev;
    ++stale.sources;
    assert(f.b->AuthorizeInstall(f.call, spare.unit_chunk_id, spare.target, installed.info.unique_id, stale).code ==
           KYTESTORE_CONFLICT);
    stale = rev;
    ++stale.group_id;
    assert(f.b->AuthorizeInstall(f.call, spare.unit_chunk_id, spare.target, installed.info.unique_id, stale).code ==
           KYTESTORE_CONFLICT);
    Ok(f.b->AuthorizeInstall(f.call, spare.unit_chunk_id, spare.target, installed.info.unique_id, rev));
    Ok(f.a->AuthorizeInstall(f.call, spare.unit_chunk_id, spare.target, installed.info.unique_id, rev));
    assert(f.b->AuthorizeInstall(f.call, spare.unit_chunk_id, spare.target, installed.info.unique_id + 1, rev).code ==
           KYTESTORE_CONFLICT);
    if (outcome == IsolationOutcome::LostStaging) {
      f.Restart();
      f.store.now += f.options.claim_lease_us + 1;
      const auto recheck = claim();
      assert(recheck.Operation() == ReplicaWork::Install &&
             recheck.target.replica.unique_id == installed.info.unique_id);
      Ok(f.b->ReportWork(f.call, recheck.ticket, recheck.target, {KYTESTORE_NOT_FOUND, "staged UID is absent"},
                         InstallTargetUnavailable{}));
      assert(f.b->AuthorizeInstall(f.call, spare.unit_chunk_id, spare.target, installed.info.unique_id, rev).code ==
             KYTESTORE_NOT_FOUND);
      std::vector<ReplicaWork> jobs;
      Ok(f.a->ClaimWork(f.call, "after-loss", 8, jobs));
      assert(std::ranges::any_of(jobs, [&](const auto& job) {
        return job.Operation() == ReplicaWork::Cleanup && job.target.replica.unit_chunk_id == spare.unit_chunk_id &&
               job.target.replica.unique_id == installed.info.unique_id;
      }));
      assert(std::ranges::any_of(jobs, [](const auto& job) { return job.Operation() == ReplicaWork::CheckChunk; }));
      return;
    }
    if (outcome == IsolationOutcome::Trimmed) {
      const BlobRange discard{0, 2U << 20};
      Decision<AdoptedEnd> receipt;
      Ok(f.a->DiscardBlob(f.Mut(), id, f.Guard(id).map_version, {&discard, 1}, receipt));
      Ok(f.b->Maintain(f.call, 16));
      assert(f.b->ReportWork(f.call, staging.ticket, staging.target, {}, installed).code == KYTESTORE_CONFLICT);
      assert(f.b->AuthorizeInstall(f.call, spare.unit_chunk_id, spare.target, installed.info.unique_id, rev).code ==
             KYTESTORE_NOT_FOUND);
      auto live = read();
      assert(live.blocks.front().chunk_ids.front() == old.unit_chunk_id &&
             !(live.blocks.front().groups.front().eligible_slots & 1));
      std::vector<ReplicaWork> jobs;
      Ok(f.b->ClaimWork(f.call, "new-decision", 16, jobs));
      auto cleanup = std::find_if(jobs.begin(), jobs.end(),
                                  [](const auto& job) { return job.Operation() == ReplicaWork::Cleanup; });
      assert(cleanup != jobs.end() && cleanup->target.replica.unit_chunk_id == spare.unit_chunk_id &&
             cleanup->target.replica.unique_id == installed.info.unique_id);
      return;
    }
    auto short_copy = installed;
    --short_copy.info.readable_end;
    assert(f.a->ReportWork(f.call, staging.ticket, staging.target, {}, short_copy).code == KYTESTORE_CONFLICT);
    f.Restart();
    Ok(f.a->ReportWork(f.call, staging.ticket, staging.target, {}, installed));
    Ok(f.a->ReportWork(f.call, staging.ticket, staging.target, {}, installed));
    auto published = read();
    assert(published.blocks.front().chunk_ids.front() == spare.unit_chunk_id &&
           published.blocks.front().unique_ids.front() == installed.info.unique_id);
    assert(f.b->RequestChunkCheck(f.call, hint).code == KYTESTORE_CONFLICT);
    assert(f.a->AuthorizeInstall(f.call, spare.unit_chunk_id, spare.target, 8742, rev).code == KYTESTORE_CONFLICT);
    const auto cleanup = claim();
    assert(cleanup.Operation() == ReplicaWork::Cleanup && cleanup.target.replica.unique_id == old.unique_id);
    auto& reused = f.chunks.units.at({old.unit_chunk_id, old.slot});
    ++reused.slot.unique_id;
    WorkEvidence receipt;
    Ok(f.chunks.ApplyWork(f.call, cleanup, receipt));
    assert(std::get<UnitWorkReceipt>(receipt).absent);
    Ok(f.a->ReportWork(f.call, cleanup.ticket, cleanup.target, {}, receipt));
    assert(f.chunks.units.contains({old.unit_chunk_id, old.slot}));
  }

  static void ReplicaWidths(uint16_t count, bool tie) {
    Fixture f;
    f.coordinator.disks.clear();
    for (unsigned i = 0; i < count; ++i) {
      const auto suffix = std::to_string(100 + i);
      f.coordinator.disks.push_back({"node" + suffix, "disk" + suffix, {"127.0.0.1", uint16_t(2000 + i)}, i + 1});
    }
    BlobId id{};
    Ok(f.a->CreateBlob(f.Mut(), {1024, ReplicaType::Replica, "copies", {}, count}, id));
    auto session = Session(f);
    auto last_node = f.coordinator.disks.back().node_id;
    f.coordinator.disks.back().node_id = f.coordinator.disks.front().node_id;
    Decision<WriteView> blocked;
    assert(f.a->OpenWrite(f.Mut(), id, session.session_id, blocked).code == KYTESTORE_UNAVAILABLE);
    assert(f.chunks.units.empty());
    f.coordinator.disks.back().node_id = last_node;
    // A different MS has a cold view of the restored node.
    f.a.swap(f.b);
    auto w = Open(f, id, session.session_id);
    const auto& plan = w.view.state.open_tail->plan;
    assert(plan.replica_count == count && plan.replicas.size() == count);
    auto progress = f.chunks.Write(plan, "suffix");
    progress.receipts.pop_back();
    uint64_t end = 0;
    assert(f.b->CheckinChunk(f.call, Position(w), progress, end).code == KYTESTORE_CONFLICT);

    // An unfinished Append may have reached different EOFs. Include the highest slot in the majority.
    const unsigned short_units = tie ? count / 2 : (count - 1) / 2;
    for (unsigned i = 1; i <= short_units; ++i) f.chunks.units.at({plan.key.chunk_id, uint16_t(i)}).length = 0;
    auto close = f.Mut();
    Decision<AdoptedEnd> closed;
    Ok(f.a->CloseWriter(close, {Position(w), {}, true}, closed));
    assert(std::holds_alternative<Pending>(closed));
    const auto maintained = f.Pump();
    // Processing may reach physical seals after adoption. Short replicas then request repair.
    assert(maintained.ok() || (!tie && maintained.code == KYTESTORE_SEAL_NEEDS_REPAIR));
    f.Restart();
    Ok(f.b->CloseWriter(close, {Position(w), {}, true}, closed));
    BlobReadMap map;
    Ok(f.a->OpenRead(f.call, id, map));
    assert(map.Valid(id) && map.info.Slots() == count);
    if (tie) {
      assert(std::holds_alternative<Pending>(closed) && map.info.eof == 0);
    } else {
      assert(std::get<AdoptedEnd>(closed).adopted_end == 6 && map.info.eof == 6);
      const auto range = map.Locate(0, 6);
      for (unsigned i = 0; i < count; ++i)
        assert(bool(range.eligible_slots & (UINT64_C(1) << i)) == (i == 0 || i > short_units));
      assert(range.Source(count - 1).target == plan.replicas.back().target);
      const auto& short_unit = plan.replicas[1];
      const auto disk = f.coordinator.SessionFor(short_unit.target);
      ChunkInventoryPage inventory;
      Ok(f.b->InspectInventory(f.call, disk, {}, 1, inventory));
      assert(inventory.units.size() == 1 && inventory.units[0].id == short_unit.unit_chunk_id);
      uint64_t accepted = 0;
      const auto report = f.chunks.Observe(short_unit);
      Ok(f.a->ReportReplicaState(f.call, disk, 1, {&report, 1}, accepted));
      BlobReadMap refreshed;
      Ok(f.b->OpenRead(f.call, id, refreshed));
      assert(refreshed.info.map_version == map.info.map_version &&
             refreshed.Locate(0, 6).eligible_slots == range.eligible_slots);
      RepairView repair;
      Ok(f.a->GetRepairTopology(f.call, plan.key.chunk_id, 0, {}, repair));
      assert(std::none_of(repair.sources.begin(), repair.sources.end(),
                          [&](const auto& source) { return source.replica.slot == short_unit.slot; }));
    }
  }
  static void RestoredFrozenVote() {
    Fixture f;
    BlobId id;
    Ok(f.a->CreateBlob(f.Mut(), {1024, ReplicaType::Replica, "returning-voter", {}, 1}, id));
    const auto writer = Open(f, id, Session(f).session_id);
    const auto& plan = writer.view.state.open_tail->plan;
    const auto& slot = plan.replicas.front();
    f.chunks.Write(plan, "acknowledged");
    Ok(f.a->RequestChunkCheck(f.call,
                              {id, plan.key.chunk_id, slot.slot, slot.target, slot.unit_chunk_id, slot.unique_id}));
    std::vector<ReplicaWork> work;
    for (int misses = 0; misses < 2; ++misses) {
      Ok(f.a->ClaimWork(f.call, "inspector", 8, work));
      assert(work.size() == 1 && work.front().Operation() == ReplicaWork::CheckChunk);
      Ok(f.a->ReportWork(f.call, work.front().ticket, work.front().target, {}, ChunkProbe{}));
      f.ExpireClaims();
    }
    f.store.now += f.options.session_lease_us + 1;
    Ok(f.a->Maintain(f.call, 16));
    Ok(f.b->ClaimWork(f.call, "closer", 8, work));
    assert(work.size() == 2);
    const auto fence = std::ranges::find(work, ReplicaWork::Fence, &ReplicaWork::Operation);
    const auto check = std::ranges::find(work, ReplicaWork::CheckChunk, &ReplicaWork::Operation);
    assert(fence != work.end() && check != work.end());
    FenceReceipt receipt;
    Ok(f.chunks.FenceTail(f.call, {fence->target, std::get<FenceWork>(fence->action)}, receipt));
    Ok(f.a->ReportWork(f.call, fence->ticket, fence->target, {}, receipt));
    BlobState state;
    Ok(f.b->StatBlob(f.call, id, state));
    assert(state.open_tail && !state.sealed_prefix_end);
    // A peer clears isolation after the vote was persisted and before its retry is due.
    f.Restart();
    WorkEvidence observation;
    Ok(f.chunks.ApplyWork(f.call, *check, observation));
    Ok(f.b->ReportWork(f.call, check->ticket, check->target, {}, observation));
    Ok(f.a->StatBlob(f.call, id, state));
    assert(!state.open_tail && state.sealed_prefix_end == receipt.stable.length);
  }
  static void DamageBeforeSeal() {
    Fixture f;
    const auto session = Session(f);
    const auto id = Create(f, "active-damage");
    const auto writer = Open(f, id, session.session_id);
    const auto& plan = writer.view.state.open_tail->plan;
    const auto progress = f.chunks.Write(plan, "checked in");
    uint64_t end = 0;
    Ok(f.a->CheckinChunk(f.call, Position(writer), progress, end));
    const auto disk = f.coordinator.SessionFor(plan.replicas[0].target);
    ChunkInventoryPage inventory;
    Ok(f.a->InspectInventory(f.call, disk, {}, 1, inventory));
    assert(inventory.units.at(0).id == plan.replicas[0].unit_chunk_id);
    auto observation = f.chunks.Observe(plan.replicas[0]);
    observation.info.disposition.health = ReplicaHealth::BrokenReadOnly;
    observation.info.damage_reasons = KYTESTORE_DAMAGE_MISSING_SUFFIX;
    uint64_t accepted = 0;
    Ok(f.b->ReportReplicaState(f.call, disk, 1, {&observation, 1}, accepted));
    BlobReadMap map;
    Ok(f.a->OpenRead(f.call, id, map));
    assert(!(map.Locate(0, 1).eligible_slots & 1));
    std::vector<ReplicaWork> work;
    Ok(f.a->ClaimWork(f.call, "worker", 16, work));
    assert(work.empty());

    Decision<AdoptedEnd> closed;
    Ok(f.a->CloseWriter(f.Mut(), {Position(writer), progress}, closed));
    f.Restart();
    Ok(f.b->ClaimWork(f.call, "worker", 16, work));
    assert(work.size() == plan.replicas.size() + 1);
    const auto repair =
        std::find_if(work.begin(), work.end(), [](const auto& w) { return w.Operation() == ReplicaWork::Repair; });
    assert(repair != work.end() && repair->target.replica.slot == observation.slot &&
           std::get<RepairWork>(repair->action).request.kind == client::RepairKind::MissingTail);
  }
  static ChunkPlan ActiveUaw(Fixture& f, BlobId id, const SessionLease& session) {
    auto w = Open(f, id, session.session_id);
    const auto& p = w.candidate->plan;
    auto empty = f.chunks.Write(p, "", 0);
    CommittedChunkGroup committed;
    Ok(f.a->CommitChunkGroup(f.Mut(), {{Position(w), {}}, p.key, {}, *empty.uaw}, committed));
    return committed.active;
  }
  static void LeaseCloser() {
    Fixture f;
    const auto old = Session(f), live = Session(f);
    auto id = Create(f, "lost-uaw", ReplicaType::EcUaw);
    auto empty_id = Create(f, "empty-uaw", ReplicaType::EcUaw);
    auto kept = Create(f, "renewed", ReplicaType::EcUaw);
    auto p = ActiveUaw(f, id, old);
    auto empty = ActiveUaw(f, empty_id, old);
    auto live_plan = ActiveUaw(f, kept, live);
    const std::string ack(p.ec.stripe_size_bytes + 29, 'a');
    f.chunks.Write(p, ack);
    const auto& lagging = p.replicas.back();
    auto& redo = f.chunks.units.at({lagging.unit_chunk_id, lagging.slot});
    const auto previous = redo.length;
    f.chunks.Write(p, ack + "unconfirmed", 2);
    redo.length = previous;

    f.store.now += f.options.session_lease_us - 1;
    SessionLease renewed;
    Ok(f.b->RenewSession(f.call, kept, live.session_id, 1, renewed));
    f.store.now += 2;
    // One owner per transaction, with the cursor surviving a coordinator restart.
    Ok(f.a->Maintain(f.call, 1));
    f.Restart();
    Ok(f.b->Maintain(f.call, 1));
    std::vector<ReplicaWork> tasks;
    Ok(f.a->ClaimWork(f.call, "lost coordinator", 1, tasks));
    assert(tasks.size() == 1);
    const auto stale = tasks.front();
    FenceReceipt physical;
    Ok(f.chunks.FenceTail(f.call, {stale.target, std::get<FenceWork>(stale.action)}, physical));
    f.Restart();  // The frozen CS survived. Its MS never recorded the response.
    f.faults.Once("ms.cs.fence", KYTESTORE_UNAVAILABLE);
    for (int n = 0; n < 5; ++n) f.Pump();
    assert(f.a->ReportWork(f.call, stale.ticket, stale.target, {}, physical).code == KYTESTORE_CONFLICT);
    BlobState state;
    Ok(f.a->StatBlob(f.call, id, state));
    assert(!state.open_tail && state.sealed_prefix_end == ack.size());
    for (const auto& slot : empty.replicas) assert(!f.chunks.units.contains({slot.unit_chunk_id, slot.slot}));
    for (const auto& slot : live_plan.replicas) assert(!f.chunks.units.at({slot.unit_chunk_id, slot.slot}).fenced);
    auto next = Open(f, id, live.session_id);
    assert(next.append_offset == ack.size() && next.candidate->plan.key != p.key);
  }
  static void AlignedRecovery() {
    Fixture f;
    BlobId id;
    const EcLayout ec{3, 2, 3072};
    Ok(f.a->CreateBlob(f.Mut(), {100000, ReplicaType::EcAw, "aligned-recovery", ec}, id));
    auto session = Session(f);
    auto writer = Open(f, id, session.session_id);
    const auto& plan = writer.view.state.open_tail->plan;
    auto receipts = f.chunks.Write(plan, std::string(ec.stripe_size_bytes, 'a'));
    uint64_t end = 0;
    Ok(f.a->CheckinChunk(f.call, Position(writer), receipts, end));
    assert(end == ec.stripe_size_bytes);
    WriterProgress published{Position(writer), receipts};
    Decision<PublishedEnd> barrier;
    Ok(f.a->SyncWriter(f.Mut(), published, end, barrier));
    published.position.map_version = std::get<PublishedEnd>(barrier).map_version;
    // A second stripe completed only on the first two disks when the writer disappeared.
    for (size_t i = 0; i < 2; ++i) {
      const auto& unit = plan.replicas[i];
      f.chunks.units.at({unit.unit_chunk_id, unit.slot}).length += plan.packet_bytes;
    }
    f.store.now += f.options.session_lease_us + 1;
    for (int i = 0; i < 5; ++i) Ok(f.Pump());
    ReadView view;
    Ok(f.b->GetChunks(f.call, id, {0, ec.stripe_size_bytes}, view));
    assert(view.chunks.size() == 1 && view.chunks.front().seal_length == ec.stripe_size_bytes &&
           !view.state.open_tail && view.state.sealed_prefix_end == end);
    // An outage spanning the lease after Sync can fence a delayed Close. The original published extent
    // survives, and a writer on a fresh session resumes there without submitting those bytes again.
    Decision<AdoptedEnd> delayed_close;
    assert(f.b->CloseWriter(f.Mut(), published, delayed_close).code == KYTESTORE_CONFLICT);
    assert(Open(f, id, Session(f).session_id).append_offset == end);
    for (const auto& slot : plan.replicas) {
      const auto& unit = f.chunks.units.at({slot.unit_chunk_id, slot.slot});
      assert(unit.length == plan.packet_bytes && unit.seal_revision == view.chunks.front().seal_revision);
    }
    const auto& unit = plan.replicas.front();
    RepairView repair;
    assert(f.a->GetDiskRepairTopology(f.call, unit.unit_chunk_id, plan.replicas[1].target, repair).code ==
           KYTESTORE_CONFLICT);
    Ok(f.a->GetDiskRepairTopology(f.call, unit.unit_chunk_id, unit.target, repair));
    auto stale = repair.revisions;
    ++stale.trim;
    assert(f.a->WatchInstallation(f.call, unit.unit_chunk_id, unit.target, unit.unique_id, stale).code ==
           KYTESTORE_CONFLICT);
    assert(f.a->WatchInstallation(f.call, unit.unit_chunk_id, unit.target, unit.unique_id + 1, repair.revisions).code ==
           KYTESTORE_CONFLICT);
    Ok(f.a->WatchInstallation(f.call, unit.unit_chunk_id, unit.target, unit.unique_id, repair.revisions));
    Ok(f.b->WatchInstallation(f.call, unit.unit_chunk_id, unit.target, unit.unique_id, repair.revisions));
    std::vector<ReplicaWork> tasks;
    Ok(f.b->ClaimWork(f.call, "observer", 16, tasks));
    assert(tasks.size() == 1 && std::get<RepairWork>(tasks.front().action).observe_installation);
    const auto& work = tasks.front();
    ReplicaObservation receipt{plan.writer_epoch, plan.key.placement_revision, unit.slot};
    receipt.info.id = unit.unit_chunk_id;
    receipt.info.seal_revision = repair.chunk.seal_revision;
    receipt.info.seal_time = repair.chunk.seal_time;
    receipt.info.length = receipt.info.readable_end = plan.packet_bytes;
    receipt.info.disposition = ChunkStatus::Sealed;
    receipt.info.unique_id = unit.unique_id;
    assert(f.a->ReportWork(f.call, work.ticket, work.target, {}, receipt).code == KYTESTORE_CONFLICT);
    ++receipt.info.unique_id;
    assert(f.a->ReportWork(f.call, work.ticket, work.target, {}, receipt).code == KYTESTORE_CONFLICT);
    receipt.info.recovery_flags = KYTESTORE_REPAIR_INSTALLED;
    Ok(f.a->ReportWork(f.call, work.ticket, work.target, {}, receipt));
    Ok(f.b->GetDiskRepairTopology(f.call, unit.unit_chunk_id, unit.target, repair));
    assert(repair.chunk.plan.replicas[unit.slot].unique_id == receipt.info.unique_id);
  }
  static void FrozenTailIntegrity(bool any_valid_equation) {
    Fixture f;
    const auto id = Create(f, "tail-integrity", ReplicaType::EcUaw);
    const auto p = ActiveUaw(f, id, Session(f));
    const std::string ack(p.ec.stripe_size_bytes + 29, 'a');
    f.chunks.Write(p, ack);
    for (const auto& slot : p.replicas) {
      auto& unit = f.chunks.units.at({slot.unit_chunk_id, slot.slot});
      if (slot.slot == 0 || (!any_valid_equation && slot.role == UnitRole::Redo)) unit.data.back() ^= 1;
    }
    f.store.now += f.options.session_lease_us + 1;
    f.Pump();
    f.Restart();
    f.Pump();
    BlobReadMap read;
    Ok(f.b->OpenRead(f.call, id, read));
    if (any_valid_equation) {
      assert(read.info.eof == ack.size() && !(read.Locate(0, ack.size()).eligible_slots & 1));
    } else {
      assert(read.info.eof == 0);
      BlobState state;
      Ok(f.b->StatBlob(f.call, id, state));
      assert(state.open_tail);
    }
  }
  static void MissingWriterUnits(ReplicaType type, uint64_t missing, bool takeover, bool empty = false,
                                 bool return_before_grant = false) {
    Fixture f;
    BlobId id{};
    const EcLayout ec = type == ReplicaType::Replica ? EcLayout{} : EcLayout{4, 2, 4096};
    Ok(f.a->CreateBlob(f.Mut(), {100000, type, "partition", ec, uint16_t(type == ReplicaType::Replica ? 3 : 0)}, id));
    auto lease = Session(f);
    auto w = Open(f, id, lease.session_id);
    ChunkPlan plan;
    if (w.candidate) {
      const auto& c = *w.candidate;
      CommittedChunkGroup active;
      Ok(f.a->CommitChunkGroup(f.Mut(), {{Position(w), {}}, c.plan.key, {}, f.chunks.CreateUnits(c)}, active));
      plan = active.active;
    } else
      plan = w.view.state.open_tail->plan;
    // A single uncertain EC_AW dispatch can contain several complete stripes on surviving disks.
    size_t length = 4096;
    if (type == ReplicaType::EcUaw) length += 1131;
    if (type == ReplicaType::EcAw) length = 3 * plan.ec.stripe_size_bytes;
    std::string ack(empty ? 0 : length, 'v');
    if (type == ReplicaType::EcAw)
      for (size_t i = 0; i < ack.size(); ++i) ack[i] = static_cast<char>((i / plan.packet_bytes + i) % 251);
    f.chunks.Write(plan, ack);
    decltype(f.chunks.units) offline;
    for (const auto& slot : plan.replicas)
      if (missing & (UINT64_C(1) << slot.slot)) offline.insert(f.chunks.units.extract({slot.unit_chunk_id, slot.slot}));
    f.store.now += f.options.session_lease_us + 1;
    for (unsigned turn = 0; turn < 5; ++turn) {
      f.Pump();
      f.Restart();
    }
    BlobState state;
    Ok(f.a->StatBlob(f.call, id, state));
    if (takeover) {
      assert(!state.open_tail && state.sealed_prefix_end == ack.size());
      if (!empty) {
        BlobReadMap read;
        Ok(f.a->OpenRead(f.call, id, read));
        assert(!(read.Locate(0, ack.size()).eligible_slots & missing));
        if (type == ReplicaType::EcAw) {
          for (size_t offset = 0; offset < ack.size(); offset += plan.packet_bytes) {
            const auto route = read.Locate(offset, plan.packet_bytes);
            if (!(route.eligible_slots & (UINT64_C(1) << route.slot))) continue;
            const auto& unit = f.chunks.units.at({route.chunk_id, route.slot});
            assert(route.length == plan.packet_bytes &&
                   unit.data.compare(route.offset, route.length, ack, offset, route.length) == 0);
          }
        }
      }
      if (return_before_grant) {
        f.chunks.units.merge(offline);
        for (unsigned turn = 0; turn < 8; ++turn) {
          f.store.now += 400'000;
          f.Pump();
        }
        BlobReadMap restored;
        Ok(f.b->OpenRead(f.call, id, restored));
        assert((restored.Locate(0, ack.size()).eligible_slots & missing) == missing);
      }
      std::optional<ReplicaWork> late;
      WorkEvidence receipt;
      if (type == ReplicaType::Replica && !empty && !return_before_grant) {
        // The old CS has applied Seal, but the worker's receipt is still in flight at the grant.
        f.store.now += 4'000'000;
        std::vector<ReplicaWork> ready;
        Ok(f.a->ClaimWork(f.call, "delayed-seal", 64, ready));
        for (const auto& work : ready) {
          const auto* seal = std::get_if<SealWork>(&work.action);
          if (seal && seal->admit && (missing & (UINT64_C(1) << work.target.replica.slot))) {
            late = work;
            const auto& unit = work.target.replica;
            const auto key = std::pair{unit.unit_chunk_id, unit.slot};
            f.chunks.units.insert(offline.extract(key));
            Ok(f.chunks.ApplyWork(f.call, work, receipt));
            offline.insert(f.chunks.units.extract(key));
            break;
          }
        }
        assert(late);
      }
      auto next = Open(f, id, Session(f).session_id);
      if (late) assert(f.b->ReportWork(f.call, late->ticket, late->target, {}, receipt).code == KYTESTORE_CONFLICT);
      assert(next.append_offset == ack.size() && next.owner.epoch > plan.writer_epoch);
      const auto& fresh = next.candidate ? next.candidate->plan : next.view.state.open_tail->plan;
      assert(fresh.key != plan.key);
      for (const auto& s : fresh.replicas)
        for (const auto& [key, failed] : offline) assert(s.target != failed.slot.target);
    } else {
      assert(state.open_tail && !state.sealed_prefix_end);
      Decision<WriteView> pending;
      Ok(f.a->OpenWrite(f.Mut(), id, Session(f).session_id, pending));
      assert(std::holds_alternative<Pending>(pending));
    }
    f.chunks.units.merge(offline);
    f.Restart();  // A second MS must honor the same grant and physical cleanup decision.
    for (unsigned turn = 0; turn < 8; ++turn) {
      f.store.now += 4'000'000;
      f.Pump();
    }
    if (!empty) {
      BlobReadMap read;
      Ok(f.a->OpenRead(f.call, id, read));
      if (read.info.eof != ack.size())
        std::cerr << "rejoined layout=" << int(type) << " missing=" << missing << " EOF=" << read.info.eof
                  << " ack=" << ack.size() << '\n';
      assert(read.info.eof == ack.size());
      const auto range = read.Locate(0, ack.size());
      for (const auto& old : plan.replicas) {
        if (!(missing & (UINT64_C(1) << old.slot))) continue;
        const auto bit = UINT64_C(1) << old.slot;
        const bool present = f.chunks.units.contains({old.unit_chunk_id, old.slot});
        if (takeover && !return_before_grant) {
          assert(!present && (!(range.eligible_slots & bit) || range.Source(old.slot).target != old.target));
        } else {
          assert(present && (range.eligible_slots & bit) && range.Source(old.slot).target == old.target);
        }
      }
    }
  }
  static void CheckinFloor() {
    Fixture f;
    auto id = Create(f, "short-frozen-data", ReplicaType::EcUaw);
    auto lease = Session(f);
    auto w = Open(f, id, lease.session_id);
    auto candidate = w.candidate->plan;
    auto initial = f.chunks.Write(candidate, "", 0);
    CommittedChunkGroup committed;
    Ok(f.a->CommitChunkGroup(f.Mut(), {{Position(w), {}}, candidate.key, {}, *initial.uaw}, committed));
    auto pos = Position(w);
    pos.map_version = committed.map_version;
    auto p = committed.active;
    auto tail = f.chunks.Write(p, "published");
    uint64_t checked = 0;
    Ok(f.a->CheckinChunk(f.call, pos, tail, checked));
    auto& data = f.chunks.units.at({p.replicas[0].unit_chunk_id, 0});
    data.length = 0;
    f.store.now += f.options.session_lease_us + 1;
    const auto maintenance = f.Pump();
    assert(maintenance.ok() || maintenance.code == KYTESTORE_SEAL_NEEDS_REPAIR);
    BlobState state;
    Ok(f.b->StatBlob(f.call, id, state));
    assert(!state.open_tail && state.sealed_prefix_end == checked);
    BlobReadMap read;
    Ok(f.b->OpenRead(f.call, id, read));
    assert(!(read.Locate(0, checked).eligible_slots & 1));
  }
  static void Uaw(Fixture& f, const std::function<void()>& lose_reply) {
    auto s = Session(f);
    auto id = Create(f, "ec", ReplicaType::EcUaw);
    auto w = Open(f, id, s.session_id);
    auto pos = Position(w);
    assert(w.candidate && !w.view.state.open_tail);
    auto candidate = w.candidate->plan;
    assert(candidate.replicas.size() == 12 && candidate.replicas[9].role == UnitRole::Redo);
    auto empty = f.chunks.Write(candidate, "", 0);
    CommitChunkGroupRequest initial{{pos, {}}, candidate.key, {}, *empty.uaw};
    CommittedChunkGroup committed;
    Ok(f.a->CommitChunkGroup(f.Mut(), initial, committed));
    const auto old = committed.active;
    auto obsolete = old;
    --obsolete.layout_version;
    assert(!BlobValidation::ValidatePlan(obsolete).ok());
    pos.map_version = committed.map_version;
    std::string data(6144, 'a');
    data += "hello";
    auto tail = f.chunks.Write(old, data);
    uint64_t checked;
    auto oversized = tail;
    const auto limit = kyte::protocol::UawRedo::WindowLimit(old.ec);
    for (auto& unit : oversized.uaw->units)
      if (unit.unit.role == UnitRole::Redo) unit.valid_end = oversized.uaw->redo_window_start + limit + 1;
    assert(f.a->CheckinChunk(f.call, pos, oversized, checked).code == KYTESTORE_CONFLICT);
    Ok(f.a->CheckinChunk(f.call, pos, tail, checked));
    assert(checked == 6149);
    PrepareChunkGroupRequest req{pos, old.key, {}};
    PreparedChunkGroup p;
    auto prepare = f.Mut();
    Ok(f.a->PrepareChunkGroup(prepare, req, p));
    auto abandoned = p.plan;
    req.replace_candidate = p.plan.key;
    Ok(f.a->PrepareChunkGroup(f.Mut(), req, p));
    assert(p.plan.key != abandoned.key);
    BlobReadMap before;
    Ok(f.b->OpenRead(f.call, id, before));
    assert(before.Valid(id) && before.info.eof == 6149 &&
           before.blocks.back().groups.back().group_id == old.key.chunk_id &&
           before.info.map_version == pos.map_version);
    auto& advertised = before.blocks.back().tails.back();
    advertised.redo_end = advertised.redo_start + limit + 1;
    assert(!before.Valid(id));
    auto stage = f.chunks.Write(p.plan, "hello", 1, true);
    CommitChunkGroupRequest move{{pos, tail}, p.plan.key, old.key, *stage.uaw};
    auto forged = move;
    std::get<UawProgress>(forged.staged).units[0].unit.unit_chunk_id = old.replicas[0].unit_chunk_id;
    assert(f.a->CommitChunkGroup(f.Mut(), forged, committed).code == KYTESTORE_CONFLICT);
    forged = move;
    std::get<UawProgress>(forged.staged).units.back().durable = false;
    assert(f.a->CommitChunkGroup(f.Mut(), forged, committed).code == KYTESTORE_CONFLICT);
    forged = move;
    std::get<UawProgress>(forged.staged).tail_digest[0] ^= 1;
    assert(f.a->CommitChunkGroup(f.Mut(), forged, committed).code == KYTESTORE_CONFLICT);
    forged = move;
    forged.candidate = abandoned.key;
    assert(f.a->CommitChunkGroup(f.Mut(), forged, committed).code == KYTESTORE_CONFLICT);
    auto commit = f.Mut();
    lose_reply();
    assert(f.a->CommitChunkGroup(commit, move, committed).code == KYTESTORE_OUTCOME_UNKNOWN);
    f.Restart();
    OperationQuery query{commit.operation_id, MutationMethod::CommitChunkGroup, id, Arguments().Add(move).Hash()};
    OperationState original;
    Ok(f.b->QueryOperation(f.call, query, original));
    const auto& recorded = std::get<CommittedChunkGroup>(std::get<CompletedOperation>(original).value);
    assert(recorded.active.key == p.plan.key && recorded.append_offset == 6149 && recorded.old_adopted_end == 6144);
    Ok(f.b->CommitChunkGroup(commit, move, committed));
    assert(committed.old_adopted_end == 6144 && committed.active.blob_start == 6144 && committed.append_offset == 6149);
    BlobReadMap after;
    Ok(f.a->OpenRead(f.call, id, after));
    assert(after.Valid(id) && after.info.eof == 6149 && after.blocks.front().groups.size() == 2 &&
           after.Locate(6144, 5).chunk_id == committed.active.replicas.front().unit_chunk_id);
    ReadView view;
    Ok(f.a->GetChunks(f.call, id, {0, 6149}, view));
    assert(view.chunks.size() == 1 && view.chunks[0].mapped_length == 6144 && view.chunks[0].seal_length == 6149);
    assert(view.state.open_tail->checkin_length == 5 && view.state.open_tail->plan.key == committed.active.key);
    // The writer dies after another small ACK and before sending Checkin.
    f.chunks.Write(committed.active, "hello world", 2);
    Ok(f.a->CloseSession(f.Mut(), s.session_id));
    for (unsigned i = 0; i < 4; ++i) f.Pump();
    w = Open(f, id, Session(f).session_id);
    assert(w.append_offset == 6155 && w.candidate && !w.view.state.open_tail);
    RepairView repair;
    Ok(f.a->GetRepairTopology(f.call, old.replicas[9].unit_chunk_id, 9, {}, repair));
    assert(repair.chunk.uaw && repair.chunk.uaw->units.size() == 12 && repair.sources.size() == 11);
  }
};
void ReplicaContract(Fixture& fixture) { Cases::Replicas(fixture); }
void UawContract(Fixture& fixture, const std::function<void()>& lose_reply) { Cases::Uaw(fixture, lose_reply); }
void ContentionContract(Fixture& f) {
  // Independent MS instances can replay a database lock or serialization abort under the original operation ID.
  const auto race = [&](auto op) {
    std::array<Status, 2> results;
    std::barrier start(2);
    auto run = [&](size_t i, Service& svc) {
      start.arrive_and_wait();
      for (unsigned attempt = 0; attempt < 10; ++attempt) {
        results[i] = op(i, svc);
        if (results[i].code != KYTESTORE_BUSY ||
            (results[i].cause_code != KYTESTORE_CONFLICT && !results[i].message.starts_with("MySQL")))
          break;
      }
    };
    std::thread first(run, 0, std::ref(*f.a)), second(run, 1, std::ref(*f.b));
    first.join();
    second.join();
    return results;
  };
  const auto identical = f.Mut();
  std::array<BlobId, 2> replayed{};
  const auto matching = race([&](size_t i, Service& ms) {
    return ms.CreateBlob(identical, {8192, ReplicaType::Replica, "same-operation", {}, 1}, replayed[i]);
  });
  Cases::Ok(matching[0]);
  Cases::Ok(matching[1]);
  assert(replayed[0].low && replayed[0].low == replayed[1].low);
  auto mutations = std::array{f.Mut(), f.Mut()};
  std::array<BlobId, 2> ids{};
  const BlobCreateOptions options{200000, ReplicaType::EcUaw, "contended", {6, 3, 6144}};
  auto statuses = race([&](size_t i, Service& svc) { return svc.CreateBlob(mutations[i], options, ids[i]); });
  size_t won = statuses[0].ok() ? 0 : 1;
  Cases::Ok(statuses[won]);
  assert(statuses[1 - won].code == KYTESTORE_ALREADY_EXISTS && !ids[1 - won].low);
  auto id = ids[won];
  Decision<std::monostate> renamed;
  Cases::Ok(f.b->RenameBlob(f.Mut(), id, "contended", "moved", RenameMode::NoReplace, renamed));
  assert(f.a->CreateBlob(mutations[1 - won], options, ids[1 - won]).code == KYTESTORE_ALREADY_EXISTS);
  Cases::Ok(f.b->CreateBlob(mutations[won], options, ids[won]));
  assert(ids[won].low == id.low);
  // A retry can find a receipt for either caller. Only the winner's receipt contains a Blob ID.
  OperationState receipt;
  const auto digest = Arguments().Add(options).Hash();
  Cases::Ok(
      f.b->QueryOperation(f.call, {mutations[1 - won].operation_id, MutationMethod::CreateBlob, {}, digest}, receipt));
  const auto& rejected = std::get<CompletedOperation>(receipt);
  assert(rejected.status.code == KYTESTORE_ALREADY_EXISTS && std::holds_alternative<std::monostate>(rejected.value));
  BlobId binding;
  assert(f.a->LookupBlobId(f.call, options.blob_name, binding).code == KYTESTORE_NOT_FOUND);
  Cases::Ok(f.b->LookupBlobId(f.call, "moved", binding));
  assert(binding.high == id.high && binding.low == id.low);

  auto sessions = std::array{Cases::Session(f), Cases::Session(f)};
  mutations = {f.Mut(), f.Mut()};
  std::array<Decision<WriteView>, 2> writers;
  statuses =
      race([&](size_t i, Service& svc) { return svc.OpenWrite(mutations[i], id, sessions[i].session_id, writers[i]); });
  won = statuses[0].ok() ? 0 : 1;
  Cases::Ok(statuses[won]);
  assert(statuses[1 - won].code == KYTESTORE_BUSY);
  auto writer = std::get<WriteView>(writers[won]);
  assert(writer.owner.session_id == sessions[won].session_id && writer.candidate);

  // Simultaneous replacements of the same staged successor can publish only one new plan.
  mutations = {f.Mut(), f.Mut()};
  PrepareChunkGroupRequest request{Cases::Position(writer), {}, writer.candidate->plan.key};
  std::array<PreparedChunkGroup, 2> candidates;
  statuses = race([&](size_t i, Service& svc) { return svc.PrepareChunkGroup(mutations[i], request, candidates[i]); });
  won = statuses[0].ok() ? 0 : 1;
  Cases::Ok(statuses[won]);
  assert(statuses[1 - won].code == KYTESTORE_CONFLICT);
  request.replace_candidate.reset();
  PreparedChunkGroup active;
  Cases::Ok(f.b->PrepareChunkGroup(f.Mut(), request, active));
  assert(active.plan.key == candidates[won].plan.key && active.plan.key != writer.candidate->plan.key);

  // Independent operation IDs racing to reserve a normal successor must return the same private group.
  CommittedChunkGroup published;
  Cases::Ok(f.a->CommitChunkGroup(f.Mut(), {{request.position, {}}, active.plan.key, {}, f.chunks.CreateUnits(active)},
                                  published));
  mutations = {f.Mut(), f.Mut()};
  request = {{writer.owner, published.map_version, published.active.blob_start}, published.active.key};
  statuses = race([&](size_t i, Service& svc) { return svc.PrepareChunkGroup(mutations[i], request, candidates[i]); });
  for (const auto& status : statuses) Cases::Ok(status);
  assert(candidates[0].plan.key == candidates[1].plan.key && candidates[0].plan.key != published.active.key &&
         candidates[0].creation_tag && candidates[0].creation_tag == candidates[1].creation_tag);
}
void GroupBatchContract(Fixture& f, MetadataStore& store) {
  const auto session = Cases::Session(f);
  const auto replica = Cases::Create(f, "batch-seal");
  const auto writer = Cases::Open(f, replica, session.session_id);
  const auto& old = writer.view.state.open_tail->plan;
  const WriterProgress progress{Cases::Position(writer), f.chunks.Write(old, "adopt")};
  PreparedChunkGroup next;
  Cases::Ok(f.a->PrepareChunkGroup(f.Mut(), {progress.position, old.key, {}}, next));
  const CommitChunkGroupRequest publish{progress, next.plan.key, old.key, f.chunks.CreateUnits(next)};
  const auto commit = f.Mut();
  CommittedChunkGroup result;
  // Two MS instances can receive the same operation after a timeout. Only one may allocate Seal tickets.
  std::barrier ready(2);
  CommittedChunkGroup peer;
  std::thread retry([&] {
    ready.arrive_and_wait();
    Cases::Ok(f.b->CommitChunkGroup(commit, publish, peer));
  });
  ready.arrive_and_wait();
  Cases::Ok(f.a->CommitChunkGroup(commit, publish, result));
  retry.join();
  assert(peer.active.key == result.active.key && peer.map_version == result.map_version);
  assert(result.old_adopted_end == 5 && result.active.key == next.plan.key);
  auto conflicting = publish;
  conflicting.keep_sealed_tail = !publish.keep_sealed_tail;
  assert(f.a->CommitChunkGroup(commit, conflicting, result).code == KYTESTORE_CONFLICT);
  std::vector<ReplicaWork> jobs;
  Cases::Ok(f.b->ClaimWork(f.call, "batch", 16, jobs));
  assert(jobs.size() == old.replicas.size() &&
         jobs.back().ticket.task_id - jobs.front().ticket.task_id == jobs.size() - 1);
  for (size_t i = 0; i < jobs.size(); ++i) {
    assert(jobs[i].target.replica.unique_id == old.replicas[i].unique_id);
    assert(std::get<SealWork>(jobs[i].action).seal_length == 5);
  }

  // Leave a known suffix of an ID space after discarding every process's unused reservations.
  const auto leave = [&](IdKind kind, uint64_t remaining) {
    IdRange marker, padding;
    Cases::Ok(store.ReserveIds(f.call, kind, 1, marker));
    Cases::Ok(store.ReserveIds(f.call, kind, UINT64_MAX - remaining - marker.last, padding));
    assert(padding.last == UINT64_MAX - remaining);
  };
  const auto limited = Cases::Create(f, "batch-task-limit");
  const auto second = Cases::Open(f, limited, session.session_id);
  const auto& active = second.view.state.open_tail->plan;
  const WriterProgress tail{Cases::Position(second), f.chunks.Write(active, "limited")};
  PreparedChunkGroup staged;
  Cases::Ok(f.a->PrepareChunkGroup(f.Mut(), {tail.position, active.key, {}}, staged));
  const CommitChunkGroupRequest shortage{tail, staged.plan.key, active.key, f.chunks.CreateUnits(staged)};
  f.Restart();
  leave(IdKind::Task, active.replicas.size() - 1);
  assert(f.a->CommitChunkGroup(f.Mut(), shortage, result).code == KYTESTORE_METADATA_LIMIT_EXCEEDED);
  Cases::Ok(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    const auto& b = tx.Required<BlobRecord>({Table::Blob, limited.low});
    assert(b.active == active.key.chunk_id && b.prepared == staged.plan.key.chunk_id && !b.state.sealed_prefix_end);
    assert(tx.Required<GroupRecord>({Table::Group, active.key.chunk_id}).state == GroupState::Active);
    assert(tx.Range({Table::Work}, {Table::Work, UINT64_MAX}, 16).size() == jobs.size());
    return {};
  }));

  const auto blob = Cases::Create(f, "batch-ec", ReplicaType::EcUaw);
  const auto open = f.Mut();
  constexpr uint64_t slots = 6 + 3 + 3, width = 1 + slots;
  f.options.id_batch_size = width;
  f.options.id_low_watermark = 0;
  f.Restart();
  leave(IdKind::Chunk, 2 * width);
  const uint64_t first = UINT64_MAX - 2 * width + 1;
  const StoreKey collision{Table::Physical, first + slots};
  Cases::Ok(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Put(collision, uint64_t{987});
    return {};
  }));
  Decision<WriteView> view;
  // A reverse-key collision burns the failed span, but no partial group, mapping or writer becomes visible.
  assert(f.a->OpenWrite(open, blob, session.session_id, view).code == KYTESTORE_CORRUPTION);
  Cases::Ok(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    assert(tx.Required<uint64_t>(collision) == 987);
    assert(!tx.Find({Table::Group, first}) && !tx.Find({Table::Physical, first + 1}));
    assert(!tx.Required<BlobRecord>({Table::Blob, blob.low}).owner);
    tx.Erase(collision);
    return {};
  }));
  Cases::Ok(f.a->OpenWrite(open, blob, session.session_id, view));
  Cases::Ok(f.b->OpenWrite(open, blob, session.session_id, view));
  const auto& plan = std::get<WriteView>(view).candidate->plan;
  assert(plan.key.chunk_id == UINT64_MAX - slots && plan.replicas.size() == slots);
  Cases::Ok(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    for (const auto& slot : plan.replicas) {
      assert(slot.unit_chunk_id == plan.key.chunk_id + 1 + slot.slot);
      assert(tx.Required<uint64_t>({Table::Physical, slot.unit_chunk_id}) == plan.key.chunk_id);
    }
    return {};
  }));
  const auto exhausted = Cases::Create(f, "batch-no-chunks", ReplicaType::EcUaw);
  assert(f.b->OpenWrite(f.Mut(), exhausted, session.session_id, view).code == KYTESTORE_METADATA_LIMIT_EXCEEDED);
}
int Entry(int, char**) {
  Cases::ReopenSoleCopy();
  IdAllocatorContract();
  Fixture catalog_sdk;
  SdkCreateReceiptContract(catalog_sdk);
  Fixture namespaces;
  NamespaceContract(namespaces);
  NamespaceFaultContract();
  NamedLeaseContract();
  Fixture decisions;
  GroupDecisionContract(decisions, decisions.store);
  SealWorkerContract();
  Fixture batch;
  GroupBatchContract(batch, batch.store);
  Fixture gc;
  MetadataGcContract(gc, gc.store);
  Fixture replay;
  CatalogReplayContract(replay, &replay.store);
  MetadataGcRecoveryAndFaults();
  BlobInspectionContract();
  Fixture probe;
  CreationProbeHandoff(probe, probe.store);
  Cases::Host();
  Cases::ReplicaUnitCapacity();
  Cases::Catalog();
  Cases::ReplaceName();
  Cases::ReplaceActiveWriter(false);
  Cases::ReplaceActiveWriter(true);
  Cases::NamePrefixPages();
  Cases::WriterLeaseDuringPlacement();
  Cases::MappingStart();
  Cases::PrivateCreation();
  PrivateGroupContract();
  Fixture replicated;
  ReplicaContract(replicated);
  Cases::IndependentTrimClaims();
  Cases::RandomClusterProjection();
  Cases::ClusterProjection();
  Cases::DiscardContract();
  Cases::OwnedRangeRelease();
  Cases::RetiredSuffix();
  Cases::DelayedCutOnActiveGroup();
  Cases::DetachedCutDuringLeaseClose();
  Cases::Recovery();
  Cases::PartitionedRemoval(ReplicaType::Replica, 3, true, true);
  Cases::PartitionedRemoval(ReplicaType::EcAw, 2, true, false);
  Cases::PartitionedRemoval(ReplicaType::EcUaw, 3, true, false);   // Both data units.
  Cases::PartitionedRemoval(ReplicaType::EcUaw, 12, true, true);   // One parity and one redo.
  Cases::PartitionedRemoval(ReplicaType::EcUaw, 4, false, true);   // Only full stripes are blocked.
  Cases::PartitionedRemoval(ReplicaType::EcUaw, 8, false, false);  // Only partial stripes are blocked.
  Cases::PartitionedRemoval(ReplicaType::Replica, 0, false, true);
  Cases::RestoredFrozenVote();
  Cases::DamageBeforeSeal();
  Cases::Isolation(Cases::IsolationOutcome::Installed);
  Cases::Isolation(Cases::IsolationOutcome::Trimmed);
  Cases::Isolation(Cases::IsolationOutcome::LostStaging);
  Cases::LeaseCloser();
  Cases::CheckinFloor();
  Cases::FrozenTailIntegrity(true);
  Cases::FrozenTailIntegrity(false);
  Cases::MissingWriterUnits(ReplicaType::Replica, 1, true);
  Cases::MissingWriterUnits(ReplicaType::Replica, 1, true, false, true);
  Cases::MissingWriterUnits(ReplicaType::Replica, 1, true, true);
  Cases::MissingWriterUnits(ReplicaType::Replica, 3, false);
  Cases::MissingWriterUnits(ReplicaType::EcAw, 3, true);
  Cases::MissingWriterUnits(ReplicaType::EcAw, 3, true, false, true);
  Cases::MissingWriterUnits(ReplicaType::EcAw, 7, false);
  Cases::MissingWriterUnits(ReplicaType::EcUaw, 1 | (1 << 6), true);
  Cases::MissingWriterUnits(ReplicaType::EcUaw, 1 | (1 << 6), true, false, true);
  Cases::MissingWriterUnits(ReplicaType::EcUaw, 3 << 6, false);
  Cases::MissingWriterUnits(ReplicaType::EcUaw, 3 << 6, true, true);
  Cases::AlignedRecovery();
  Cases::UnknownWriterAndMissingEvidence();
  Cases::ReplicaWidths(2, true);
  Cases::ReplicaWidths(4, true);
  Cases::ReplicaWidths(5, false);
  Cases::ReplicaWidths(ReadMapInfo::kMaxSlots, false);
  Fixture uaw;
  UawContract(uaw, [&] { uaw.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN); });
  Fixture contention;
  ContentionContract(contention);
  return 0;
}
}  // namespace kytestore::tests::metaserver_service
