#include <atomic>
#include <cassert>
#include <mutex>

#include "client/coordinator_call.h"
#include "metaserver/chunk_control.h"
#include "protocol/chunk_rpc.h"
#include "protocol/control_listener.h"
#include "protocol/control_socket.h"
#include "protocol/trim_ranges.h"

namespace kytestore::tests::physical_receipt_fault {
using namespace kyte::meta;
using kyte::protocol::ControlSocket;
using kyte::v2::local::IoDeadline;
static const ChunkServerTarget target{std::string(32, 'b'), std::string(32, 'a')};

static kyte::coordinator::Result Resolve(const ChunkServerEndpoint& endpoint,
                                         kyte::coordinator::CoordinatorCall& call) {
  call.submitted = true;
  call.reply.cluster_id = 7;
  if (call.request.op == kyte::coordinator::CoordinatorWire::Request::Discover) return {};
  assert(call.request.op == kyte::coordinator::CoordinatorWire::Request::Resolve);
  if (call.request.report.disk_ids.front() != target.disk_id) {
    call.reply.heartbeat.status = {client::Code::kNotFound, "disk absent from directory"};
  } else {
    call.reply.endpoint = endpoint;
    call.reply.heartbeat.session = 8;
  }
  return {};
}

class Disk {
 public:
  Disk() {
    assert(listener_.Start("127.0.0.1", 0, 2, [this](int fd, unsigned) { Serve(fd); }).ok());
  }
  ChunkServerEndpoint Address() const { return {"127.0.0.1", listener_.port()}; }
  std::atomic<unsigned> lookups{0}, deletes{0};
  void SetInfo(client::ChunkInfo info) {
    std::lock_guard lock(mutex_);
    info_ = info;
  }
  std::atomic<bool> change_after_read{false};
  std::atomic<unsigned> reads{0}, freezes{0}, trims{0};

 private:
  void Serve(int fd) {
    using C = wire::FrameCodec;
    using S = wire::HeaderSlot;
    IoDeadline deadline(5'000'000);
    for (;;) {
      wire::Header h;
      if (!ControlSocket::Transfer(fd, {reinterpret_cast<char*>(h.data()), h.size()}, false, deadline)) return;
      auto reply = C::ResponseHeader(h);
      const auto op = C::GetOperation(C::Decode(h, S::OperationOrStatus));
      const auto id = C::Decode(h, S::ChunkId);
      std::string body;
      if (op == wire::Operation::BindTarget) {
        body.resize(C::Decode(h, S::Length));
        assert(ControlSocket::Transfer(fd, body, false, deadline));
        assert(body.empty() || body == C::EncodeTarget(target));
        body = C::EncodeTarget(target);
      } else if (op == wire::Operation::Info) {
        ++lookups;
        if (id == 99) {
          C::Encode(reply, S::OperationOrStatus, KYTESTORE_NOT_FOUND);
        } else {
          client::ChunkInfo info;
          if (id == 3) {
            std::lock_guard lock(mutex_);
            info = info_;
          } else {
            info.unique_id = 31;
            info.capacity = 4096;
            info.readable_end = info.length = 50;
            if (id == 2) info.recovery_flags = KYTESTORE_WRITE_RECOVERY_REQUIRED;
          }
          auto fields = C::EncodeInfo(info);
          body.assign(reinterpret_cast<const char*>(fields.data()), fields.size());
        }
      } else if (op == wire::Operation::Seal) {
        assert(id == 3 && C::Decode(h, S::SealMode) == unsigned(wire::SealMode::FreezeAtLocalEnd));
        wire::SealFields token{};
        assert(ControlSocket::Transfer(fd, {reinterpret_cast<char*>(token.data()), token.size()}, false, deadline));
        std::lock_guard lock(mutex_);
        assert(C::Decode(token, wire::SealSlot::UniqueId) == info_.unique_id);
        assert(C::Decode(token, wire::SealSlot::WriterEpoch) == info_.freeze.writer_epoch);
        assert(C::Decode(token, wire::SealSlot::FreezeOperationId) == info_.freeze.freeze_operation_id);
        auto fields = C::EncodeInfo(info_);
        body.assign(reinterpret_cast<const char*>(fields.data()), fields.size());
        C::Encode(reply, S::Offset, info_.length);
        ++freezes;
      } else if (op == wire::Operation::Read) {
        assert(id == 3 && C::Decode(h, S::UniqueId) == 31 && C::Decode(h, S::Offset) == 3 &&
               C::Decode(h, S::Length) == 3);
        body = "abc";
        ++reads;
        std::lock_guard lock(mutex_);
        if (change_after_read.exchange(false)) ++info_.chunk_journal_sn;
      } else if (op == wire::Operation::TrimRanges) {
        // A single request binds the UID and both disjoint runs, even on replay.
        const uint64_t n = protocol::kReclaimClusterPages;
        std::array<wire::TrimFrame::Pair, 2> ranges;
        assert(id == 3 && C::Decode(h, S::Offset) == 2 && C::Decode(h, S::Length) == sizeof(ranges));
        assert(ControlSocket::Transfer(fd, {reinterpret_cast<char*>(ranges.data()), sizeof(ranges)}, false, deadline));
        assert(
            (wire::TrimFrame::Decode(ranges) == std::vector<protocol::DiscardedPages>{{n - 1, n}, {3 * n - 1, 2 * n}}));
        const auto uid = C::Decode(h, S::UniqueId);
        if (uid == 31)
          C::Encode(reply, S::OperationOrStatus, KYTESTORE_CONFLICT);
        else {
          assert(uid == 32);
          if (++trims == 1) C::Encode(reply, S::OperationOrStatus, KYTESTORE_NO_SPACE);
        }
      } else {
        wire::InstanceFields instance{};
        assert(
            ControlSocket::Transfer(fd, {reinterpret_cast<char*>(instance.data()), instance.size()}, false, deadline));
        assert(op == wire::Operation::Delete && id == 1);
        assert(C::Decode(instance, wire::InstanceSlot::UniqueId) == 31);
        ++deletes;
      }
      C::Encode(reply, S::Length, body.size());
      C::Encode(reply, S::Crc, kyte::v2::local::ExtendCrc32c(C::HeaderCrc(reply), body));
      if (!ControlSocket::Transfer(fd, {reinterpret_cast<char*>(reply.data()), reply.size()}, true, deadline) ||
          !ControlSocket::Transfer(fd, body, true, deadline))
        return;
    }
  }
  std::mutex mutex_;        // Serializes changes to the simulated disk image with peer observations.
  client::ChunkInfo info_;  // Current on-disk state for physical Chunk 3.
  kyte::protocol::ControlListener listener_;
};

static void RepairAndTrim(Disk& disk, ChunkControl& control, const Call& call, ReplicaWork work) {
  work.target.replica.unit_chunk_id = 3;
  work.action = RepairWork{{}, 17, true};
  WorkEvidence evidence;
  client::ChunkInfo info;
  info.unique_id = 31;
  info.disposition = ChunkStatus::Sealed;
  info.readable_end = info.length = info.final_size = 73;
  info.capacity = 4096;
  info.seal_revision = 9;
  info.seal_time = info.target_seal_time = 66;
  disk.SetInfo(info);
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_BUSY);
  info.unique_id = 32;
  disk.SetInfo(info);
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_BUSY);
  info.recovery_flags = KYTESTORE_REPAIR_INSTALLED;
  info.disposition.health = ReplicaHealth::BrokenReadOnly;
  --info.readable_end;
  disk.SetInfo(info);
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_BUSY &&
         std::holds_alternative<std::monostate>(evidence));
  info.disposition.health = ReplicaHealth::Healthy;
  ++info.readable_end;
  disk.SetInfo(info);
  assert(control.ApplyWork(call, work, evidence).ok());
  const auto& installed = std::get<ReplicaObservation>(evidence);
  assert(installed.creation_epoch == 17 && installed.placement_revision == 9 && installed.info.unique_id == 32 &&
         installed.info.readable_end == 73 && installed.info.seal_revision == 9 && installed.info.seal_time == 66);

  // A partial trim cannot acknowledge the decision. Replay reissues the exact same UID and physical ranges.
  evidence = {};
  work.action = TrimDecision{8, {{1, 1}, {7, 2}}};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_CONFLICT && !disk.trims);
  work.action = TrimDecision{9, {{UINT64_MAX, 1}}};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_OUT_OF_RANGE && !disk.trims);
  work.action = TrimDecision{9, {{1, 1}, {7, 2}}};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_CONFLICT && !disk.trims);
  constexpr uint64_t n = protocol::kReclaimClusterPages;
  work.target.replica.unique_id = 31;
  work.action = TrimDecision{9, {{n - 1, n}, {3 * n - 1, 2 * n}}};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_CONFLICT && !disk.trims);
  work.target.replica.unique_id = 32;
  info.capacity = info.length = info.final_size = info.readable_end = 6 * n * protocol::kPayloadBytes;
  disk.SetInfo(info);
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_NO_SPACE && disk.trims == 1);
  assert(std::holds_alternative<std::monostate>(evidence));
  assert(control.ApplyWork(call, work, evidence).ok() && disk.trims == 2);
  const auto& receipt = std::get<UnitWorkReceipt>(evidence);
  assert(receipt.durable && receipt.decision_revision == 9 && receipt.target.replica.unique_id == 32);
}

static void FreezeAcrossRead(Disk& disk, ChunkControl& control, const Call& call, ReplicaWorkTarget unit) {
  unit.replica.unit_chunk_id = 3;
  FenceRequest request{unit, {4, 17}};
  request.writer.digest_from = 3;
  client::ChunkInfo info;
  info.unique_id = 31;
  info.length = info.readable_end = 6;
  info.capacity = 4096;
  info.disposition = ChunkStatus::Frozen;
  info.chunk_journal_sn = 18;
  info.freeze = {4, 17};
  disk.SetInfo(info);
  disk.change_after_read = true;
  FenceReceipt receipt;
  receipt.fence_revision = 99;
  assert(control.FenceTail(call, request, receipt).code == KYTESTORE_CONFLICT);
  assert(receipt.fence_revision == 99 && disk.reads == 1 && disk.freezes == 2);
  assert(control.FenceTail(call, request, receipt).ok() && disk.reads == 2 && disk.freezes == 4);
  // SHA-256 of the three suffix bytes "abc", independent of the digest implementation under test.
  const Digest expected{0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22, 0x23,
                        0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00, 0x15, 0xad};
  assert(receipt.fence_revision == 19 && receipt.stable.unique_id == 31 && receipt.stable.readable_end == 6 &&
         receipt.content_digest == expected);
}

int Entry(int, char**) {
  Disk peer;
  kyte::coordinator::CoordinatorClient coordinators({peer.Address()}, Resolve);
  ChunkControl control(coordinators, "", 2);
  const Call call{7, 2'000'000};
  ReplicaWork work;
  work.target = {{21, 0, 9}, {0, target, 31, UnitRole::Replica, 0, 1}};
  work.ticket = {5, 2, 9};
  work.action = CheckChunkWork{6};
  WorkEvidence evidence;
  assert(control.ApplyWork(call, work, evidence).ok());
  const auto& observed = std::get<ChunkProbe>(evidence).observation;
  assert(observed && observed->creation_epoch == 6 && observed->placement_revision == 9);
  assert(observed->info.unique_id == 31 && observed->info.readable_end == 50);
  work.target.replica.target.disk_id.assign(32, 'f');
  const auto lookups = peer.lookups.load();
  assert(control.ApplyWork(call, work, evidence).ok() && !std::get<ChunkProbe>(evidence).observation);
  assert(peer.lookups == lookups);
  work.target.replica.target = target;
  work.target.replica.unit_chunk_id = 99;
  assert(control.ApplyWork(call, work, evidence).ok() && !std::get<ChunkProbe>(evidence).observation);
  work.action = InstallWork{};
  evidence = {};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_NOT_FOUND);
  assert(std::holds_alternative<InstallTargetUnavailable>(evidence));
  work.target.replica.unit_chunk_id = 1;
  evidence = {};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_CONFLICT);
  assert(std::holds_alternative<std::monostate>(evidence));

  // An inventory cursor can outlive a registration or the local object. Only matching evidence may issue Delete.
  const auto before = peer.lookups.load();
  InventoryUnit orphan{1, 31, 123};
  assert(control.RemoveInventoryUnit(call, {target, 7}, orphan).code == KYTESTORE_CONFLICT && peer.lookups == before);
  assert(control.RemoveInventoryUnit(call, {target, 8}, {1, 31, 0}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(control.RemoveInventoryUnit(call, {target, 8}, {1, 30, 123}).ok() && !peer.deletes);
  assert(control.RemoveInventoryUnit(call, {target, 8}, {99, 31, 123}).ok() && !peer.deletes);
  assert(control.RemoveInventoryUnit(call, {target, 8}, orphan).ok() && peer.deletes == 1);

  // Recovery uses the observed size only for the exact writable incarnation and a stable local append.
  ChunkPlan plan;
  plan.capacity_bytes = plan.unit_capacity_bytes = 4096;
  plan.replicas = {work.target.replica};
  uint64_t bound = 125;
  assert(control.InspectTail(call, plan, bound).ok() && bound == 50);
  plan.replicas[0].unique_id = 30;
  assert(control.InspectTail(call, plan, bound).code == KYTESTORE_BUSY && !bound);
  plan.replicas[0].unique_id = 31;
  plan.replicas[0].unit_chunk_id = 2;
  assert(control.InspectTail(call, plan, bound).code == KYTESTORE_BUSY && !bound);
  plan.replicas.clear();
  assert(control.InspectTail(call, plan, bound).code == KYTESTORE_CORRUPTION && !bound);
  RepairAndTrim(peer, control, call, work);
  FreezeAcrossRead(peer, control, call, work.target);
  return 0;
}
}  // namespace kytestore::tests::physical_receipt_fault
