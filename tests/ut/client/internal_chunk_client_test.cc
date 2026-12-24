#include "client/internal_chunk_client.h"

#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>

#include <cassert>
#include <filesystem>
#include <iostream>
#include <map>
#include <vector>

#include "chunkserver/chunk_journal.h"
#include "chunkserver/file_chunk_fs.h"
#include "protocol/chunk_format.h"
#include "protocol/chunk_rpc.h"
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"
namespace kytestore::tests::internal_chunk_client {

using namespace kyte::v2::local;
void Check(const Result& result) {
  if (!result.ok()) {
    std::cerr << result.message << '\n';
    std::abort();
  }
}
class GateFS final : public ChunkFS {
 public:
  bool blocked = false;
  uint64_t blocked_id = 0;
  bool entered = false;
  bool hold_read = false;
  bool reading = false;
  uint64_t writes = 0;
  Result Create(ChunkObjectKey, ChunkCreateProfile, uint64_t) override { return {}; }
  Result SyncCreated(ChunkObjectKey) override { return {}; }
  Result ReadPage(ChunkObjectKey object, uint64_t page, Page& out, IoTrace* = nullptr) override {
    reading = true;
    while (hold_read) photon::thread_usleep(100);
    const auto id = object.id;
    out = pages.at({id, page});
    return {};
  }
  Result WritePage(ChunkObjectKey object, uint64_t page, const Page& data, IoTrace* = nullptr) override {
    const auto id = object.id;
    ++writes;
    entered = true;
    while (blocked && (!blocked_id || blocked_id == id)) photon::thread_usleep(100);
    pages[{id, page}] = data;
    return {};
  }

 private:
  std::map<std::pair<uint64_t, uint64_t>, Page> pages;
};
template <typename Client>
struct Writer {
  Client& client;   // Client submitting the write.
  uint64_t uid;     // Expected physical incarnation.
  uint64_t offset;  // Expected byte offset.
  Result result;    // Final status from the write.
  void Run() { result = client.Append(1, uid, offset, "test"); }
};
struct RecoveryAttempt {
  uint16_t port;  // RPC port used for the recovery attempt.
  uint64_t uid;   // Physical incarnation being checked.
  Result result;  // Result of the recovery attempt.
  void Run() {
    InternalChunkClient client;
    Check(client.Connect("127.0.0.1", port));
    result = client.Append(1, uid, 4, std::string(65536, 'x'));
    client.Close();
  }
};
void WaitEntered(GateFS& fs) {
  for (unsigned i = 0; !fs.entered && i < 10000; ++i) photon::thread_usleep(100);
  assert(fs.entered);
}
void SharedGate() {
  GateFS fs;
  LocalChunkStore store(fs);
  PhotonChunkServer server(store);
  auto config = server.GetAdmissionConfig();
  config.max_inflight = 1;
  Check(server.UpdateAdmissionConfig(config));
  Check(server.Start());
  PhotonChunkClient sdk;
  InternalChunkClient internal;
  Check(sdk.Connect("127.0.0.1", server.port()));
  Check(internal.Connect("127.0.0.1", server.port()));
  Check(sdk.Create(1));
  const auto uid = ObservedUid(store, 1);

  // Ordinary internal reads and writes use foreground admission.
  fs.blocked = true;
  Writer<InternalChunkClient> recovery{internal, uid, 0, {}};
  auto* join = photon::thread_enable_join(photon::thread_create11(&Writer<InternalChunkClient>::Run, &recovery));
  WaitEntered(fs);
  assert(sdk.Append(1, uid, 0, "rejected").code == Code::kBusy);
  assert(fs.writes == 1);
  assert(server.GetAdmissionSnapshot().inflight == 1);
  fs.blocked = false;
  photon::thread_join(join);
  Check(recovery.result);
  assert(server.GetAdmissionSnapshot().inflight == 0);

  // A held SDK write also blocks ordinary internal writes.
  fs.entered = false;
  fs.blocked = true;
  Writer<PhotonChunkClient> foreground{sdk, uid, 4, {}};
  join = photon::thread_enable_join(photon::thread_create11(&Writer<PhotonChunkClient>::Run, &foreground));
  WaitEntered(fs);
  kytestore::client::ReplicaDescriptor source;
  assert(internal.OpenReplica(1, source).code == Code::kConflict);
  assert(!store.RepairMutationBlocked(1));
  Check(internal.GetReplicaInfo(1, source));
  for (unsigned i = 0; i < 16; ++i) assert(internal.Append(1, uid, 4, "rejected").code == Code::kBusy);
  std::vector<RecoveryAttempt> attempts(16, RecoveryAttempt{server.port(), uid, {}});
  std::vector<photon::join_handle*> workers;
  for (auto& attempt : attempts)
    workers.push_back(photon::thread_enable_join(photon::thread_create11(&RecoveryAttempt::Run, &attempt)));
  for (auto* worker : workers) photon::thread_join(worker);
  for (const auto& attempt : attempts) assert(attempt.result.code == Code::kBusy);
  assert(fs.writes == 2);
  assert(server.GetAdmissionSnapshot().inflight == 1);
  fs.blocked = false;
  photon::thread_join(join);
  Check(foreground.result);
  std::string output;
  Check(internal.Read(1, 0, 8, output));
  assert(output == "testtest");
  Check(sdk.Read(1, 0, 8, output));
  assert(output == "testtest");

  // Both clients share a dynamic memory gate as well, not just request count.
  config.max_inflight_bytes = 1;
  Check(server.UpdateAdmissionConfig(config));
  assert(internal.Create(2).code == Code::kRequestTooLarge);
  assert(sdk.Create(2).code == Code::kRequestTooLarge);
  config.max_inflight_bytes = 64ULL << 20;
  Check(server.UpdateAdmissionConfig(config));
  Check(internal.Create(2));
  const auto stats = server.GetRpcAdmissionStats();
  assert(stats.sdk_requests > 0 && stats.internal_requests >= 20);
  internal.Close();
  sdk.Close();
  server.Stop();
  std::cout << "PASS internal/SDK bidirectional shared admission, BUSY/no writes, reused connection\n";
}
void RepairReadBudget() {
  GateFS fs;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  constexpr uint64_t id = 11;
  ChunkState state(kPayloadBytes, ChunkStatus::Sealed, 412);
  state.options.capacity = kPayloadBytes;
  state.unique_id = 221;
  state.target = {1, state.length, state.seal_time};
  Check(kv.Put(id, state));
  Page page{};
  ChunkFormat::EncodePage(id, state.unique_id, 0, kPayloadBytes, 1, page);
  Check(fs.WritePage(state.Object(id), 0, page));
  PhotonChunkServer server(store);
  Check(server.Start());
  InternalChunkClient first, second;
  kytestore::client::ReplicaDescriptor view;
  for (auto* client : {&first, &second}) {
    Check(client->Connect("127.0.0.1", server.port()));
    Check(client->OpenReplica(id, view));
  }
  fs.hold_read = true;
  std::string small, large;
  Result held;
  auto* runner = photon::thread_enable_join(photon::thread_create11([&] { held = first.Read(id, 0, 1, small); }));
  for (unsigned n = 0; !fs.reading && n < 10000; ++n) photon::thread_usleep(100);
  assert(fs.reading && server.GetMetricsSnapshot().repair_rpc.bytes == 1);
  assert(second.Read(id, 0, ChunkRepairOptions::kMaxInflightSourceBytes, large).code == Code::kBusy);
  assert(server.GetAdmissionSnapshot().inflight == 0);
  fs.hold_read = false;
  photon::thread_join(runner);
  Check(held);
  assert(small == std::string(1, '\0'));
  assert(second.Read(id, 0, ChunkRepairOptions::kMaxInflightSourceBytes, large).code == Code::kReadPastEnd);
  const auto metrics = server.GetMetricsSnapshot();
  assert(metrics.repair_read_budget_rejections == 1 && !metrics.repair_rpc.depth && !metrics.repair_rpc.bytes);
  first.Close();
  second.Close();
  server.Stop();
}

void FreezeDrainsOnlyTheExecutingWriter(const std::string& directory) {
  GateFS fs;
  MemoryLocalKV kv;
  PhotonChunkJournal journal(directory, std::string(32, 'd'));
  Check(journal.Ready());
  LocalChunkStore store(kv, fs);
  store.SetLifecycle(&journal);
  PhotonChunkServerOptions options;
  options.node_id = "freeze-node";
  options.disk_id = "freeze-disk";
  PhotonChunkServer server(store, options);
  Check(server.Start());
  const ChunkServerTarget target{options.node_id, options.disk_id};
  PhotonChunkClient writer, queued, independent;
  InternalChunkClient controller;
  for (auto* c : {&writer, &queued, &independent}) Check(c->Connect("127.0.0.1", server.port()));
  Check(controller.Connect("127.0.0.1", server.port(), 2000000, target));
  Check(writer.Create(31));
  Check(writer.Create(32));
  const auto uid = ObservedUid(store, 31), other = ObservedUid(store, 32);
  Check(writer.Append(31, uid, 0, "base"));
  Check(independent.Append(32, other, 0, "other"));
  fs.entered = false;
  fs.blocked_id = 31;
  fs.blocked = true;
  Result first, second, frozen;
  ChunkInfo observation;
  const ChunkFreezeToken token{3, 77};
  auto* active = photon::thread_enable_join(photon::thread_create11([&] { first = writer.Append(31, uid, 4, "A"); }));
  WaitEntered(fs);
  auto* pending = photon::thread_enable_join(photon::thread_create11([&] { second = queued.Append(31, uid, 5, "B"); }));
  const auto wait_depth = [&](size_t count) {
    for (unsigned i = 0; i < 10000 && server.GetMetricsSnapshot().writer_wait.depth < count; ++i)
      photon::thread_usleep(100);
    assert(server.GetMetricsSnapshot().writer_wait.depth == count);
  };
  wait_depth(1);
  assert(controller.FreezeChunk(31, uid + 1, token, observation).code == Code::kConflict);
  auto* barrier = photon::thread_enable_join(
      photon::thread_create11([&] { frozen = controller.FreezeChunk(31, uid, token, observation); }));
  wait_depth(2);
  std::string data;
  Check(independent.Read(31, 0, 4, data));
  assert(data == "base");
  Check(independent.Read(32, 0, 5, data));
  assert(data == "other");
  Check(independent.Append(32, other, 5, "!"));
  assert(independent.Append(31, uid, 5, "C").code == Code::kBusy);
  fs.blocked = false;
  photon::thread_join(active);
  photon::thread_join(pending);
  photon::thread_join(barrier);
  Check(first);
  assert(second.code == Code::kBusy);
  Check(frozen);
  assert(observation.freeze == token && observation.length == 5 && observation.readable_end == 5 &&
         observation.disposition == ChunkStatus::Frozen && !observation.seal_revision && observation.chunk_journal_sn);
  assert(queued.Append(31, uid, 5, "B").code == Code::kChunkFrozen);
  Check(writer.Read(31, 0, 5, data));
  assert(data == "baseA");
  const auto frozen_sn = observation.chunk_journal_sn;
  Check(controller.FreezeChunk(31, uid, token, observation));
  assert(observation.chunk_journal_sn == frozen_sn && frozen_sn == journal.LastChunkJournalSn());
  assert(controller.FreezeChunk(31, uid, {4, 77}, observation).code == Code::kConflict);
  assert(controller.FreezeChunk(31, uid, {3, 78}, observation).code == Code::kConflict);
  kytestore::client::ReplicaDescriptor source;
  assert(controller.OpenReplica(31, source).code == Code::kConflict);
  assert(writer.Trim(31, uid, 0, kPayloadBytes).code == Code::kConflict);
  assert(writer.Delete(31, uid).code == Code::kChunkFrozen);
  controller.Close();
  independent.Close();
  queued.Close();
  writer.Close();
  server.Stop();
}
void FileChain(const std::string& directory) {
  PhotonFileChunkFS fs(directory);
  Check(fs.Ready());
  PhotonChunkJournal journal(directory, fs.disk_id());
  Check(journal.Ready());
  LocalChunkStore store(fs);
  store.SetLifecycle(&journal);
  PhotonChunkServerOptions rpc;
  rpc.node_id = "seal-node";
  rpc.disk_id = "seal-disk";
  PhotonChunkServer server(store, rpc);
  Check(server.Start());
  PhotonChunkClient sdk;
  InternalChunkClient internal;
  Check(sdk.Connect("127.0.0.1", server.port()));
  Check(internal.Connect("127.0.0.1", server.port(), 2'000'000, {rpc.node_id, rpc.disk_id}));
  Check(internal.Create(42));
  ChunkInfo target;
  Check(internal.GetInfo(42, target));
  std::string data(10000, 'r');
  Check(internal.Append(42, kytestore::tests::ObservedUid(internal, 42), 0, data));
  kytestore::client::ReplicaDescriptor source;
  assert(internal.OpenReplica(42, source).code == Code::kConflict);
  std::string output;
  Check(sdk.Read(42, 0, data.size(), output));
  assert(output == data);
  Check(sdk.Append(42, kytestore::tests::ObservedUid(sdk, 42), data.size(), "tail"));
  data += "tail";
  Check(internal.Read(42, 0, data.size(), output));
  assert(output == data);
  assert(internal.Trim(42, target.unique_id, 0, kPayloadBytes).code == Code::kConflict);
  assert(internal.Append(42, kytestore::tests::ObservedUid(internal, 42), 0, "r").code == Code::kOffsetMismatch);
  Check(internal.Read(42, 0, data.size(), output));
  assert(output == data);
  kytestore_seal_info_t seal{data.size(), 1, 123456, UINT64_MAX, target.unique_id};
  Check(internal.Seal(42, seal));
  assert(seal.server_replied && seal.observed_eof == data.size());
  Check(internal.Seal(42, seal));
  // A target-bound batch can confirm a replay and an empty unit despite a stale UID in the same frame.
  Check(internal.Create(43));
  kytestore::protocol::ChunkInventoryPage page;
  Check(internal.Inventory({}, 1, page));
  assert(!page.Done() && page.units.size() == 1 && page.units[0].id == 42 && page.units[0].uid == target.unique_id);
  const auto cursor = page.cursor;
  PhotonChunkClient user;
  Check(user.Connect("127.0.0.1", server.port(), 2'000'000, {rpc.node_id, rpc.disk_id}));
  kytestore::protocol::ChunkInventoryPage forbidden;
  assert(user.Inventory({}, 1, forbidden).code == Code::kInvalidArgument);
  Check(internal.Create(44));  // Outside the captured high water.
  Check(internal.Inventory(cursor, 1, page));
  assert(page.Done() && page.units.size() == 1 && page.units[0].id == 43);
  auto stale = cursor;
  stale.incarnation ^= 1;
  assert(internal.Inventory(stale, 1, page).code == Code::kConflict);
  Check(internal.Inventory({}, 3, page));
  assert(page.Done() && page.units.size() == 3 && page.units.back().id == 44);
  ChunkInfo empty;
  Check(internal.GetInfo(43, empty));
  PhotonChunkClient bound;
  Check(bound.Connect("127.0.0.1", server.port(), 2000000, {rpc.node_id, rpc.disk_id}));
  const protocol::DiskSeal batch[] = {{1, 42, target.unique_id, 1, 123456, data.size()},
                                      {2, 43, empty.unique_id + 1, 2, 123457, 0},
                                      {3, 43, empty.unique_id, 2, 123457, 0}};
  std::array<protocol::DiskSeal, protocol::kDiskSealBatch + 1> oversized{};
  assert(wire::FrameCodec::EncodeSealBatch({}).empty() && wire::FrameCodec::EncodeSealBatch(oversized).empty());
  const auto body = wire::FrameCodec::EncodeSealBatch(batch);
  // The next request on exactly this stream must receive its own reply, even when one notification item fails.
  Check(bound.SealBatch(42, 7, body, nullptr));
  Check(bound.GetInfo(43, empty));
  assert(empty.disposition.phase == ChunkPhase::Sealed && empty.seal_revision == 2);
  uint64_t mask = 0;
  Check(bound.SealBatch(42, 7, body, &mask));
  assert(mask == 5);
  const auto sequence = journal.LastChunkJournalSn();
  Check(bound.SealBatch(42, 7, body, &mask));
  assert(mask == 5 && sequence == journal.LastChunkJournalSn());
  Check(internal.GetInfo(43, empty));
  assert(empty.disposition.phase == ChunkPhase::Sealed && empty.length == 0 && empty.seal_revision == 2);
  InternalChunkClient donor;
  Check(donor.Connect("127.0.0.1", server.port()));
  const auto foreground_config = server.GetAdmissionConfig();
  auto limited = foreground_config;
  limited.max_inflight_bytes = 1;
  Check(server.UpdateAdmissionConfig(limited));
  assert(internal.Read(42, 0, 1, output).code == Code::kRequestTooLarge);
  Check(donor.OpenReplica(42, source));
  assert(source.seal_revision == 1 && source.unique_id == target.unique_id);
  char start[4]{};
  const iovec buffer{start, sizeof(start)};
  Check(donor.ReadIntoV(42, 0, {&buffer, 1}));
  assert(std::string_view(start, sizeof(start)) == data.substr(0, sizeof(start)));
  assert(server.GetMetricsSnapshot().repair_rpc.entered >= 3);
  donor.Close();
  Check(server.UpdateAdmissionConfig(foreground_config));
  for (unsigned n = 0; store.RepairMutationBlocked(42) && n < 10000; ++n) photon::thread_usleep(100);
  Check(internal.Trim(42, target.unique_id, 0, kPayloadBytes));
  assert(sdk.Read(42, 0, data.size(), output).code == Code::kCrcFailed && output.empty());
  Check(sdk.Read(42, kPayloadBytes, data.size() - kPayloadBytes, output));
  assert(output == data.substr(kPayloadBytes));
  assert(internal.Trim(42, target.unique_id, 1, kPayloadBytes).code == Code::kInvalidArgument);
  assert(internal.Append(42, kytestore::tests::ObservedUid(internal, 42), data.size(), "no").code ==
         Code::kChunkSealed);
  Check(internal.Delete(42, target.unique_id));
  assert(sdk.Read(42, 0, 1, output).code == Code::kChunkDeleted);
  Check(store.ReclaimDeleted(42));
  Check(internal.Create(42));
  const auto new_uid = kytestore::tests::ObservedUid(internal, 42);
  Check(internal.Append(42, new_uid, 0, data));
  assert(internal.Seal(42, seal).code == Code::kConflict && seal.server_replied && seal.observed_eof == UINT64_MAX);
  assert(bound.Delete(42, target.unique_id).code == Code::kConflict);
  ChunkInfo current;
  Check(bound.GetInfo(42, current));
  assert(current.unique_id == new_uid && current.disposition.phase == ChunkPhase::Unsealed);
  Check(internal.Append(42, new_uid, data.size(), "!"));
  Check(bound.Delete(42, new_uid));
  Check(bound.GetInfo(42, current));
  assert(current.unique_id == new_uid && current.disposition.phase == ChunkPhase::LogicalDeleted);
  internal.Close();
  sdk.Close();
  server.Stop();
  std::cout << "PASS internal RPC -> local filesystem create/append/read/trim/seal/delete\n";
}
int Entry(int argc, char** argv) {
  if (argc != 2) return 2;
  assert(photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  SharedGate();
  RepairReadBudget();
  FileChain(argv[1]);
  const auto journal_dir = std::string(argv[1]) + "/freeze";
  std::filesystem::create_directory(journal_dir);
  FreezeDrainsOnlyTheExecutingWriter(journal_dir);
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::internal_chunk_client
