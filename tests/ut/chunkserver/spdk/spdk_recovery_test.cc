#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <spdk/blob.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <iostream>

#include "chunkserver/chunk_recovery.h"
#include "chunkserver/file_chunk_fs.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "chunkserver/spdk_chunk.h"
#include "common/fault_injection.h"
#include "common/system_util.h"
#include "protocol/spdk_mapping.h"
#include "service/maintenance_scheduler.h"
#include "spdk_benchmark_access.h"
#include "ut/common/chunk_instance.h"
namespace kytestore::tests::spdk_recovery {
using namespace kyte::v2::local;
void Check(const Result& r) {
  if (!r.ok()) {
    std::cerr << r.message << '\n';
    std::abort();
  }
}
void SetMapping(PhotonSpdkChunkFS& fs, uint64_t id, const SpdkMappingFormat::Record& record) {
  Check(fs.Create(id, {4096, false}));
  detail::SpdkBenchAccess::Pin pin;
  Check(detail::SpdkBenchAccess::PinBlob(fs, id, pin));
  assert(spdk_blob_set_xattr(pin.get(), SpdkMappingFormat::kRecordAttr, record.data(), record.size()) == 0);
  int status = -EINPROGRESS;
  spdk_blob_sync_md(
      pin.get(), [](void* arg, int rc) { *static_cast<int*>(arg) = rc; }, &status);
  while (status == -EINPROGRESS) photon::thread_usleep(100);
  assert(!status);
  Check(fs.SyncCreated(id));
}
void AuditMaintenance(LocalChunkStore& store, PhotonSpdkChunkFS& fs, MemoryLocalKV& kv, PhotonChunkJournal& journal,
                      const std::string& path, const std::string& disk_id) {
  const auto owner = kytestore::SystemUtil::ThreadId();
  auto* const caller = photon::CURRENT;
  PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path, disk_id);
  chunk_meta_checkpoint.BindJournal(journal, kv);
  Check(store.Create(100));
  MaintenanceScheduler scheduler;
  const auto& cp = scheduler.Stats().tasks[size_t(MaintenanceTask::ChunkMetaCheckpoint)];
  const auto& recovery = scheduler.Stats().tasks[size_t(MaintenanceTask::Recovery)];
  photon::thread* recovery_fiber = nullptr;
  Check(scheduler.Start({{MaintenanceTask::ChunkMetaCheckpoint, 1000,
                          [&](const std::atomic<bool>&) {
                            assert(kytestore::SystemUtil::ThreadId() == owner && photon::CURRENT != caller &&
                                   photon::CURRENT != recovery_fiber);
                            return chunk_meta_checkpoint.Dump(kv, 2);
                          }},
                         {MaintenanceTask::Recovery, 1000, [&](const std::atomic<bool>& stopping) {
                            recovery_fiber = photon::CURRENT;
                            assert(kytestore::SystemUtil::ThreadId() == owner && recovery_fiber != caller);
                            while (!stopping.load()) photon::thread_usleep(1000);
                            assert(photon::CURRENT == recovery_fiber && kytestore::SystemUtil::ThreadId() == owner);
                            return Result{};
                          }}}));
  const auto limit = kytestore::SystemUtil::MonotonicMicros() + 3000000;
  while (!recovery.started || !cp.completed) {
    assert(kytestore::SystemUtil::MonotonicMicros() < limit);
    photon::thread_usleep(100);
  }
  const auto& io_events = fs.CaptureRtcEvents();
  const auto switches = photon::get_vcpu()->switch_count;
  const std::string data(2 * kPayloadBytes, 'q');
  std::string output;
  for (size_t i = 0; i < 32; ++i) {
    Check(store.Append(100, kytestore::tests::ObservedUid(store, 100), i * data.size(), data));
    assert(photon::CURRENT == caller && kytestore::SystemUtil::ThreadId() == owner);
    Check(store.Read(100, i * data.size(), data.size(), output));
    assert(output == data && photon::CURRENT == caller && kytestore::SystemUtil::ThreadId() == owner);
  }
  while (cp.completed < 2) {
    assert(kytestore::SystemUtil::MonotonicMicros() < limit);
    photon::thread_usleep(100);
  }
  assert(recovery.started == 1 && recovery.completed == 0 && !scheduler.SystemError());
  size_t submitted = 0, completed = 0;
  for (const auto& event : io_events) {
    assert(event.tid == owner);
    if (event.stage == "spdk_read_submit" || event.stage == "spdk_write_submit") ++submitted;
    if (event.stage == "spdk_read_callback" || event.stage == "spdk_write_callback") ++completed;
  }
  assert(submitted >= 64 && submitted == completed);
  scheduler.Stop();
  assert(recovery.completed == 1);
  Check(scheduler.LastResult(MaintenanceTask::ChunkMetaCheckpoint));
  std::cout << "maintenance_owner_audit tid=" << owner << " appends=32 reads=32 submitted=" << submitted
            << " callbacks=" << completed
            << " same_request_fiber_returns=64 owner_switches=" << photon::get_vcpu()->switch_count - switches
            << " chunk_meta_checkpoint_passes=" << cp.completed << std::endl;
}
#ifdef KYTE_ENABLE_FAULT_INJECTION
// Phase zero exits the process immediately after a partially applied batch. The
// next owner can see any durable prefix. Phase two replays a lost success reply.
void TrimAcrossRestart(LocalChunkStore& store, PhotonSpdkChunkFS& fs, int phase) {
  constexpr uint64_t id = 73, n = protocol::kReclaimClusterPages;
  const DiscardedPages batch[] = {{n - 1, n}, {3 * n - 1, n}};
  constexpr auto length = 4 * n * kPayloadBytes;
  if (!phase) {
    uint64_t uid = 0;
    Check(store.Create(id, {length, false}, &uid));
    Check(store.Append(id, uid, 0, std::string(length, 'b')));
    Check(store.Seal(id, uid, 73));
    fault::Configure(id, {{"spdk.cluster_unmap", 1000000, 1, 1, Code::kBusy}});
    const auto rejected = store.TrimClusters(id, uid, batch);
    assert(rejected.code == Code::kOutcomeUnknown && rejected.cause == Code::kBusy);
    assert(fs.GetIoResources().unmapped_bytes == RuntimeDefaults::kSpdkClusterBytes);
    return;
  }

  ChunkState state;
  Check(store.Stat(id, state));
  assert(state.status == ChunkStatus::Sealed && state.length == length);
  const auto verify_kept = [&] {
    for (const auto index : {n - 2, 2 * n - 1, 3 * n - 2, 4 * n - 1}) {
      std::string data;
      Check(store.Read(id, index * kPayloadBytes, kPayloadBytes, data));
      assert(data == std::string(kPayloadBytes, 'b'));
    }
  };
  verify_kept();
  fault::Configure(id, {{"spdk.flush"}});
  Check(store.TrimClusters(id, state.unique_id, batch));
  assert(fault::Snapshot().front().calls == 1);
  fault::Reset();
  if (phase == 2) assert(fs.GetIoResources().unmapped_bytes == 0);
  for (const auto index : {n - 1, 2 * n - 2, 3 * n - 1, 4 * n - 2}) {
    Page data{};
    Check(fs.ReadPage(state.Object(id), index, data));
    assert(data == Page{});
  }
  verify_kept();
}
#endif
void Run(const std::string& image, const std::string& path, int phase) {
  PhotonFileChunkFS meta(path);
  Check(meta.Ready());
  PhotonChunkJournal journal(path, meta.disk_id());
  Check(journal.Ready());
  SpdkChunkOptions options;
  options.device = SpdkChunkOptions::Device::Aio;
  options.chunk_bytes = 8ULL << 20;     // The fixture overwrites the final page of this physical reservation.
  options.aio_interrupts = phase == 1;  // Reopen and append using completion events between polling runs.
  options.handles.max_open_handles = 2;
  options.address = image;
  options.disk_id = meta.disk_id();
  options.node_id = meta.node_id();
  options.format = phase == 0;
  MetadataBudget budget({phase == 3 ? 1UL : MetadataOptions::kMaxRecords, 64ULL << 20});
  PhotonSpdkChunkFS fs(&budget);
  if (phase == 4) {
    options.node_id.front() = options.node_id.front() == '0' ? '1' : '0';
    auto result = fs.Initialize(options);
    assert(result.code == Code::kConflict && result.message.find("disk owner mismatch") != std::string::npos);
    Check(fs.Close());
    return;
  }
  if (phase == 3) {
    assert(fs.Initialize(options).code == Code::kMetadataLimitExceeded);
    assert(budget.Snapshot().bytes == 0 && budget.Snapshot().locators == 0);
    Check(fs.Close());
    return;
  }
  Check(fs.Initialize(options));
  MemoryLocalKV kv(0, &budget);
  RecoveryStats stats;
  uint64_t generation = 0;
  Check(RecoverChunks(path, meta.disk_id(), fs, journal, kv, stats, generation));
  LocalChunkStore store(kv, fs, fs.LogicalCapacity());
  store.SetLifecycle(&journal);
  store.SetCooperativeYield([] { photon::thread_usleep(1); });
  Page page{};
  ChunkState state;
  std::string out;
  constexpr ChunkFreezeToken freeze{9, 117};
  ChunkInfo observation;
  const ChunkCreateProfile checkpoint_profile{fs.LogicalCapacity(), false, ReplicaType::EcAw, 5, 0xbad71};
  const ChunkCreateProfile journal_profile{fs.LogicalCapacity(), false, ReplicaType::EcUaw, 6, 0xbad72};
  if (phase == 0) {
    // A zero first page is insufficient proof. Exercise both allocation modes on SPDK AIO.
    for (bool thick : {false, true}) {
      const uint64_t candidate = 800 + thick;
      Check(fs.Create(candidate, {8 * kPayloadBytes, thick}, candidate + 17));
      Check(fs.VerifyGarbage(candidate, true));
      Page hidden{};
      hidden.back() = std::byte{83};
      Check(fs.WritePage(candidate, 4, hidden));
      assert(fs.VerifyGarbage(candidate, true).code == Code::kConflict);
      Check(fs.ReadPage(candidate, 4, page));
      assert(page == hidden);
      Check(fs.WritePage(candidate, 4, Page{}));
      // Reproduce the persisted mapping with a missing header seen after a real disk process exit.
      // A torn header or any nonzero payload still protects the object from collection.
      {
        detail::SpdkBenchAccess::Pin pin;
        Check(detail::SpdkBenchAccess::PinBlob(fs, candidate, pin));
        PageBuffer header;
        Check(fs.AcquirePages(1, header));
        header.data->fill(std::byte{});
        header.data->back() = std::byte{1};
        Check(detail::SpdkBenchAccess::Transfer(fs, pin, 0, header.pages(), true));
        assert(fs.VerifyGarbage(candidate, true).code == Code::kConflict);
        header.data->back() = std::byte{};
        Check(detail::SpdkBenchAccess::Transfer(fs, pin, 0, header.pages(), true));
      }
      Check(fs.WritePage(candidate, 4, hidden));
      assert(fs.VerifyGarbage(candidate, true).code == Code::kConflict);
      Check(fs.ReadPage(candidate, 4, page));
      assert(page == hidden);
      Check(fs.WritePage(candidate, 4, Page{}));
      Check(fs.DiscoverRepairObject(kv, candidate));
      Check(store.ReclaimRepairObjects());
      assert(fs.ReadPage(candidate, 0, page).code == Code::kNotFound);
    }
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(2 * kPayloadBytes + 91, 'a')));
    Check(store.Create(14, checkpoint_profile));
    Check(store.FreezeChunk(14, ObservedUid(store, 14), freeze, observation));
    assert(!observation.length && !observation.seal_revision);
    PhotonChunkMetaCheckpoint cp(path, meta.disk_id());
    Check(cp.Dump(kv, 1));
    Check(store.Create(15, journal_profile));
    const auto frozen_uid = ObservedUid(store, 15);
    Check(store.Append(15, frozen_uid, 0, "journal-only"));
    Check(store.FreezeChunk(15, frozen_uid, freeze, observation));
    Check(fs.ReadPage(1, 2, page));
    page[10] ^= std::byte{1};
    Check(fs.WritePage(1, 2, page));
    Check(store.Create(2));
    Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, "bad footer"));
    Check(store.Seal(2, kytestore::tests::ObservedUid(store, 2), 10));
    const auto footer_index = options.chunk_bytes / kPageBytes - 1;
    {
      detail::SpdkBenchAccess::Pin pin;
      Check(detail::SpdkBenchAccess::PinBlob(fs, 2, pin));
      PageBuffer raw;
      Check(fs.AcquirePages(1, raw));
      Check(detail::SpdkBenchAccess::Transfer(fs, pin, footer_index, raw.pages(), false));
      raw.data->at(80) ^= std::byte{1};
      Check(detail::SpdkBenchAccess::Transfer(fs, pin, footer_index, raw.pages(), true));
    }
    Check(store.Create(3));
    Check(store.Append(3, kytestore::tests::ObservedUid(store, 3), 0, "pending delete"));
    Check(kv.Get(3, state));
    state.status = ChunkStatus::LogicalDeleted;
    Check(journal.Persist(3, state));
    Check(fs.Create(4));
    Check(fs.SyncCreated(4));  // Physical orphan, no journal Create.
    Check(store.Create(5));
    Check(store.Append(5, kytestore::tests::ObservedUid(store, 5), 0, std::string(2 * kPayloadBytes + 10, 'b')));
    Check(fs.ReadPage(5, 0, page));
    page[10] ^= std::byte{1};
    Check(fs.WritePage(5, 0, page));
    Check(store.Create(6));
    Check(store.Create(7));
    Check(store.Append(7, kytestore::tests::ObservedUid(store, 7), 0, "sealed"));
    Check(store.Seal(7, kytestore::tests::ObservedUid(store, 7), 11));
    Check(store.Create(8));
    Check(store.Append(8, kytestore::tests::ObservedUid(store, 8), 0, "pending seal"));
    Check(store.Stat(8, state));
    Check(fs.Seal(8, 12, 12, state.unique_id));
    Check(store.Create(10));
    Check(store.Append(10, kytestore::tests::ObservedUid(store, 10), 0, std::string(4 * kPayloadBytes + 11, 't')));
    Check(fs.WritePage(10, 1, Page{}));  // Physical hole followed by CRC-valid old pages.
#ifdef KYTE_ENABLE_FAULT_INJECTION
    Check(store.Create(11));
    kytestore::fault::Configure(11, {{"spdk.write", 1000000, 0, 1, Code::kIoTimeout}});
    assert(fs.WritePage(11, 0, page).code == Code::kIoTimeout);
    kytestore::fault::Reset();  // No data was submitted; the first data slot remains zero.
    Check(store.Create(12));
    kytestore::fault::Configure(12, {{"spdk.flush", 1000000, 0, 1, Code::kIoTimeout}});
    Check(store.Delete(12, ObservedUid(store, 12)));
    assert(store.ReclaimDeleted(12).code == Code::kIoTimeout);
    kytestore::fault::Reset();
    Check(store.ReclaimDeleted(12));  // Retry the persistence barrier even after physical deletion.
    assert(fs.ReadPage(12, 0, page).code == Code::kNotFound);
#endif
    Check(store.Create(13, {4096, false}));
    Check(fs.WritePage(13, 0, Page{}));  // Thin cluster allocated before the first data reached disk.
    Check(store.Create(9));
    Check(fs.Delete(9));  // Missing referenced mapping.
    Check(fs.Create(41, {4096, false}));
    SetMapping(fs, 42, SpdkMappingFormat::Encode(41, 123));
    SetMapping(fs, 43, {});  // Durable but undecodable physical xattr.
#ifdef KYTE_ENABLE_FAULT_INJECTION
    TrimAcrossRestart(store, fs, phase);
#endif
    ::_exit(0);  // Abrupt process exit: no Blobstore unload, chunk_meta_checkpoint or journal destructor.

  } else {
#ifdef KYTE_ENABLE_FAULT_INJECTION
    TrimAcrossRestart(store, fs, phase);
#endif
    // After an abrupt exit, inventory must still identify both a checkpointed EC unit and
    // a journal-only unit. A replicated default here leaves a managed orphan on disk indefinitely.
    protocol::ChunkInventoryPage inventory;
    Check(store.Inventory({}, inventory.kMaxSlots, inventory));
    assert(inventory.Done());
    const auto verify_unit = [&](uint64_t id, const ChunkCreateProfile& expected) {
      const auto entry = std::find_if(inventory.units.begin(), inventory.units.end(),
                                      [id](const auto& unit) { return unit.id == id; });
      assert(entry != inventory.units.end() && entry->profile == expected.Flags() &&
             entry->creation_tag == expected.creation_tag && entry->uid == ObservedUid(store, id));
    };
    verify_unit(14, checkpoint_profile);
    verify_unit(15, journal_profile);
    Check(kv.Get(14, state));
    Check(store.FreezeChunk(14, state.unique_id, freeze, observation));
    assert(observation.disposition == ChunkStatus::Frozen && observation.freeze == freeze && !observation.length);
    assert(store.Append(14, state.unique_id, 0, "late").code == Code::kChunkFrozen);
    Check(kv.Get(15, state));
    uint64_t actual = UINT64_MAX;
    if (phase == 1) {
      Check(store.FreezeChunk(15, state.unique_id, freeze, observation));
      assert(observation.length == 12);
      Check(store.Read(15, 0, 12, out));
      assert(out == "journal-only");
#ifdef KYTE_ENABLE_FAULT_INJECTION
      kytestore::fault::Configure(15, {{"seal.after_decision", 1000000, 0, 1, Code::kIoError}});
      assert(store.FinalizeSeal(15, state.unique_id, {19, 7, 222}, actual, freeze).code == Code::kOutcomeUnknown);
      kytestore::fault::Reset();
#else
      Check(store.FinalizeSeal(15, state.unique_id, {19, 7, 222}, actual, freeze));
#endif
    } else {
      Check(store.RetryRecovery(15));
      Check(store.FinalizeSeal(15, state.unique_id, {19, 7, 222}, actual, freeze));
      assert(actual == 7);
      Check(store.GetInfo(15, observation));
      assert(observation.freeze == freeze && observation.disposition == ChunkStatus::Sealed);
      Check(store.Read(15, 0, 7, out));
      assert(out == "journal");
      assert(store.Read(15, 7, 1, out).code == Code::kReadPastEnd);
    }
    Check(kv.Get(13, state));
    assert(state.status == ChunkStatus::Writable && !state.length);
    assert(generation == 1);
#ifdef KYTE_ENABLE_FAULT_INJECTION
    assert(stats.empty_fast_paths == 3);
#else
    assert(stats.empty_fast_paths == 2);
#endif
#ifdef KYTE_ENABLE_FAULT_INJECTION
    Check(kv.Get(11, state));
    assert(state.status == ChunkStatus::Writable && state.length == 0);
#endif
    assert(fs.GetIoResources().handles.peak <= 2);

    Check(kv.Get(1, state));
    assert(state.status == ChunkStatus::BrokenReadOnly);
    Check(store.Read(1, 0, 1, out));
    assert(out == "a");
    assert(store.Read(1, 2 * kPayloadBytes, 1, out).code == Code::kCrcFailed && out.empty());
    assert(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "new").code == Code::kChunkBroken);
    Check(kv.Get(2, state));
    assert(state.status == ChunkStatus::BrokenReadOnly);
    if (phase == 1) {
      Check(kv.Get(3, state));
      assert(state.NeedsReclaim() && kv.Metadata().reclaim_pending == 1);
      assert(store.Create(3).code == Code::kBusy && store.Read(3, 0, 1, out).code == Code::kChunkDeleted);
      const auto sn = journal.LastChunkJournalSn();
      Check(store.RetryRecovery(3));
      assert(journal.LastChunkJournalSn() == sn + 1);
    }
    assert(kv.Get(3, state).code == Code::kNotFound && !kv.Metadata().reclaim_pending);
    assert(fs.ReadPage(3, 0, page).code == Code::kNotFound);
    assert(kv.Get(4, state).code == Code::kNotFound);  // Blob enumeration never invents a Chunk.
    assert(store.Create(4).code == Code::kBusy);       // Startup queued the absent canonical object for verification.
    BlobAuditStats audit;
    const auto before = fs.stats();
    Check(fs.AuditMappings(kv, std::atomic<bool>{true}, audit));
    assert(!audit.passes);
    Check(fs.AuditMappings(kv, std::atomic<bool>{false}, audit));
    assert(audit.passes == 1 && audit.orphans == 2 && audit.missing == 1 && audit.duplicates == 1 &&
           audit.invalid == 1);
    assert(fs.Delete(41).code == Code::kCorruption);  // Both physical Blobs remain for repair.
    assert(fs.stats().submissions == before.submissions && audit.records == kv.Metadata().records);
    Check(store.ReclaimRepairObjects());
    assert(store.Create(4).code == Code::kAlreadyExists);  // Ambiguous inventory retains physical evidence.
    Check(kv.Get(6, state));
    assert(state.status == ChunkStatus::Writable && state.length == 0);
    Check(kv.Get(7, state));
    assert(state.status == ChunkStatus::Sealed && state.length == 6);
    Check(store.Read(7, 0, 6, out));
    assert(out == "sealed");
    Check(kv.Get(8, state));
    assert(state.status == ChunkStatus::Sealed && state.length == 12 && state.seal_time == 12);
    Check(store.Read(8, 0, 12, out));
    assert(out == "pending seal");
    assert(store.Append(8, kytestore::tests::ObservedUid(store, 8), 12, "late").code == Code::kChunkSealed);
    assert(stats.recovered_seals == (phase == 1 ? 1u : 0u));
    Check(kv.Get(9, state));
    assert(state.status == ChunkStatus::BrokenNotAvailable);
    Check(kv.Get(10, state));
    assert(state.status == ChunkStatus::Writable && state.length == kPayloadBytes + (phase == 2 ? 6 : 0));
    Check(store.Read(10, 0, kPayloadBytes, out));
    assert(out == std::string(kPayloadBytes, 't'));
    assert(store.Read(10, state.length, 1, out).code == Code::kReadPastEnd);
    Check(kv.Get(5, state));
    assert(state.status == ChunkStatus::BrokenReadOnly);
    if (phase == 1) {
      assert(stats.damaged_files >= 4);
      Check(store.Append(10, kytestore::tests::ObservedUid(store, 10), kPayloadBytes, "resume"));
    } else {
      assert(stats.damaged_files == 0);
      Check(store.Read(10, kPayloadBytes, 6, out));
      assert(out == "resume");
      AuditMaintenance(store, fs, kv, journal, path, meta.disk_id());
    }
  }
  Check(fs.Close());
}
int Entry(int argc, char** argv) {
  assert(argc == 4);
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  Run(argv[1], argv[2], std::stoi(argv[3]));
  photon::fini();
  std::cout << "PASS SPDK recovery phase " << argv[3] << '\n';
  return 0;
}
}  // namespace kytestore::tests::spdk_recovery
