#include "chunk_control.h"

#include <openssl/evp.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>

#include "../client/native_control.h"
#include "client/internal_chunk_client.h"
#include "metaserver/blob_validation.h"
#include "metaserver/tail_verification.h"
#include "protocol/uaw_tail.h"

namespace kyte::meta {
class DiskControlRuntime {
 public:
  DiskControlRuntime()
      : owned_(!photon::CURRENT),
        ready_(!owned_ || photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0) {}
  ~DiskControlRuntime() {
    if (owned_ && ready_) photon::fini();
  }
  bool Ready() const { return ready_; }

 private:
  bool owned_, ready_;
};
class PhysicalAttempt {
 public:
  explicit PhysicalAttempt(uint64_t timeout)
      : limit(timeout), previous_(kytestore_client_exchange_deadline(limit.ExpiresUs())) {}
  ~PhysicalAttempt() { kytestore_client_exchange_deadline(previous_); }
  const v2::local::IoDeadline limit;

 private:
  uint64_t previous_;
};
Status ChunkControl::SealBatch(const Call& call, const ReplicaSlot& slot,
                               std::span<const kytestore::protocol::DiskSeal> decisions, uint64_t& confirmed) {
  confirmed = 0;
  PhysicalAttempt attempt(call.timeout_us);
  std::shared_ptr<kytestore::ChunkSdk> disk;
  auto status = disks_.Get(call, slot, attempt.limit, disk);
  if (!status.ok()) return status;
  return disk->SealBatch(call.cluster_id, decisions, confirmed);
}

Status ChunkControl::ApplyWork(const Call& call, const ReplicaWork& work, WorkEvidence& evidence) {
  if (const auto* verify = std::get_if<VerifyTailWork>(&work.action)) {
    return VerifyTail(call, work, *verify, evidence);
  }
  if (work.Operation() == ReplicaWork::CheckChunk || work.Operation() == ReplicaWork::Install ||
      work.Operation() == ReplicaWork::Cleanup) {
    const v2::local::IoDeadline limit(call.timeout_us);
    return kytestore::client::NativeControl::Call([&] { return InspectBinding(call, work, limit, evidence); });
  }
  const auto& slot = work.target.replica;
  auto* seal = std::get_if<SealWork>(&work.action);
  const auto* remove = std::get_if<DeleteWork>(&work.action);
  const auto* repair = std::get_if<RepairWork>(&work.action);
  const auto* trim = std::get_if<TrimDecision>(&work.action);
  if (trim && (slot.role != UnitRole::Replica || !trim->revision || trim->revision != work.ticket.decision_revision ||
               trim->ranges.empty()))
    return {KYTESTORE_CONFLICT, "invalid replica Trim decision"};
  if (!seal && !remove && !repair && !trim)
    return {KYTESTORE_UNSUPPORTED, "physical maintenance operation unavailable"};
  if (!slot.unique_id && !(remove && remove->creation_tag) && !(seal && seal->admit && seal->creation_tag))
    return {KYTESTORE_CONFLICT, "unbound unit requires a private creation tag"};
  PhysicalAttempt attempt(call.timeout_us);
  std::shared_ptr<kytestore::ChunkSdk> disk;
  auto s = disks_.Get(call, slot, attempt.limit, disk);
  if (!s.ok()) return s;
  if (repair) {
    kytestore::ChunkInfo info{};
    s = disk->GetChunkInfo(slot.unit_chunk_id, info);
    if (!s.ok()) return s;
    if (info.id != slot.unit_chunk_id || !info.unique_id || info.phase != KYTESTORE_PHASE_SEALED ||
        info.health != KYTESTORE_HEALTH_HEALTHY || info.readable_end != info.observed_size ||
        (repair->observe_installation && info.unique_id == slot.unique_id) ||
        (info.unique_id != slot.unique_id && !(info.recovery_flags & KYTESTORE_REPAIR_INSTALLED)))
      return {KYTESTORE_BUSY, "waiting for a verified local repair installation"};
    ReplicaObservation o{repair->writer_epoch, work.target.chunk.placement_revision, slot.slot};
    o.info.id = info.id;
    o.info.unique_id = info.unique_id;
    o.info.recovery_flags = info.recovery_flags;
    o.info.length = info.observed_size;
    o.info.readable_end = info.readable_end;
    o.info.seal_revision = info.seal_revision;
    o.info.seal_time = info.seal_time;
    o.info.disposition = kytestore::ChunkStatus::Sealed;
    evidence = std::move(o);
    return {};
  }
  UnitWorkReceipt receipt{work.target, work.ticket.decision_revision, 0, true};
  if (trim) {
    std::vector<kytestore_page_range_t> ranges;
    ranges.reserve(trim->ranges.size());
    uint64_t previous = 0;
    for (const auto& r : trim->ranges) {
      constexpr auto n = kytestore::protocol::kReclaimClusterPages;
      constexpr uint64_t limit = UINT64_MAX / kytestore::protocol::kPayloadBytes;
      if (r.first > limit || r.count > limit - r.first)
        return {KYTESTORE_OUT_OF_RANGE, "trim range exceeds addressable payload"};
      if (!r.count || r.first < previous || (r.first + 1) % n || r.count % n)
        return {KYTESTORE_CONFLICT, "partial cluster in MS trim ticket"};
      ranges.push_back({r.first, r.count});
      previous = r.first + r.count;
    }
    s = disk->TrimClusters(slot.unit_chunk_id, slot.unique_id, ranges);
    if (!s.ok()) return s;
  } else if (remove && remove->creation_tag) {
    if (slot.unique_id) return {KYTESTORE_CONFLICT, "creation probe target already bound"};
    kytestore::ChunkInfo info{};
    s = disk->InspectCreation(slot.unit_chunk_id, remove->creation_tag, info);
    if (!s.ok()) return s;
    if (info.id != slot.unit_chunk_id || !info.unique_id)
      return {KYTESTORE_CONFLICT, "invalid private creation receipt"};
    receipt.target.replica.unique_id = info.unique_id;
    receipt.creation_tag = remove->creation_tag;
  } else if (remove) {
    s = disk->DeleteChunk(slot.unit_chunk_id, slot.unique_id);
    receipt.absent = s.code == KYTESTORE_NOT_FOUND;
    if (!s.ok() && !receipt.absent) return s;
  } else {
    uint64_t uid = slot.unique_id;
    if (!uid) {
      kytestore::ChunkInfo instance{};
      s = disk->InspectCreation(slot.unit_chunk_id, seal->creation_tag, instance);
      if (!s.ok()) return s;
      if (instance.id != slot.unit_chunk_id || !instance.unique_id)
        return {KYTESTORE_CONFLICT, "unbound Seal found another instance"};
      receipt.target.replica.unique_id = uid = instance.unique_id;
      receipt.creation_tag = seal->creation_tag;
    }
    if (seal->admit || (seal->seal_length == 0 && !seal->freeze.Empty())) {
      kytestore::ChunkInfo info{};
      s = disk->GetChunkInfo(slot.unit_chunk_id, info);
      if (!s.ok()) return s;
      if (info.unique_id != uid) return {KYTESTORE_CONFLICT, "returning seal target changed"};
      if (info.phase != KYTESTORE_PHASE_SEALED) {
        s = disk->FreezeChunk(slot.unit_chunk_id, uid, seal->freeze, info);
        if (!s.ok()) return s;
      }
      if (seal->admit && info.health != KYTESTORE_HEALTH_HEALTHY)
        return {KYTESTORE_SEAL_NEEDS_REPAIR, "returning frozen source is unhealthy"};
      if (seal->admit && info.observed_size >= seal->seal_length && info.readable_end < seal->seal_length)
        return {KYTESTORE_SEAL_NEEDS_REPAIR, "returning source has an unreadable sealed extent"};
      if (seal->proof && info.readable_end >= seal->seal_length) {
        Digest observed{};
        if (seal->redo) {
          if (seal->proof->begin != seal->redo->redo_start || seal->seal_length != seal->redo->redo_end ||
              !protocol::UawRedo::ValidWindow(seal->layout, seal->proof->begin, seal->seal_length))
            return {KYTESTORE_CORRUPTION, "invalid returning redo window"};
          std::string window(seal->seal_length - seal->proof->begin, 0), equation;
          uint64_t got = 0;
          s = disk->ReadUnitInto(slot.unit_chunk_id, uid, seal->proof->begin, window.data(), window.size(), got);
          if (!s.ok()) return s;
          if (got == window.size() && protocol::UawTail::Parity(window, *seal->redo, work.target.chunk.chunk_id,
                                                                seal->layout, slot.ordinal, equation))
            observed = TailVerification::Hash(equation);
        } else {
          s = ReplicaDigest(*disk, slot.unit_chunk_id, uid, seal->proof->begin, seal->seal_length, observed);
          if (!s.ok()) return s;
        }
        if (observed != seal->proof->digest)
          return {KYTESTORE_CRC_FAILED, "returning source differs from adopted bytes"};
      }
    }
    auto result = disk->SealChunk(
        slot.unit_chunk_id, {seal->seal_length, work.ticket.decision_revision, seal->seal_time, uid, seal->freeze});
    if (!result.ok()) return result;
    receipt.physical_end = result.info.observed_eof;
  }
  evidence = std::move(receipt);
  return {};
}
bool ChunkControl::EndpointUnavailable(const kytestore::client::Result& r) {
  using kytestore::client::Code;
  if (!r.transport_failure) return r.code == Code::kUnavailable;
  switch (r.transport_errno) {
    case ECONNREFUSED:
    case ECONNRESET:
    case ECONNABORTED:
    case ETIMEDOUT:
    case EPIPE:
    case EHOSTDOWN:
    case EHOSTUNREACH:
    case ENETDOWN:
    case ENETUNREACH:
    case ENETRESET:
    case ESHUTDOWN:
    case ENOTCONN:
      return true;
    default:
      return r.code == Code::kIoTimeout || r.code == Code::kDeadlineExceeded;
  }
}
Status ChunkControl::VerifyTail(const Call& call, const ReplicaWork& work, const VerifyTailWork& verify,
                                WorkEvidence& evidence) {
  PhysicalAttempt attempt(call.timeout_us);
  VerifiedTail proof;
  auto read = [&](const ReplicaSlot& unit, uint64_t offset, size_t length, std::string& bytes) -> Status {
    PhysicalAttempt per_disk(
        std::max<uint64_t>(1, std::min(attempt.limit.Remaining(),
                                       call.timeout_us / (verify.plan.ec.data_units + verify.plan.ec.parity_units))));
    std::shared_ptr<kytestore::ChunkSdk> disk;
    auto s = disks_.Get(call, unit, per_disk.limit, disk);
    if (!s.ok()) return s;
    bytes.resize(length);
    uint64_t got = 0;
    s = disk->ReadUnitInto(unit.unit_chunk_id, unit.unique_id, offset, bytes.data(), length, got);
    if (!s.ok()) return s;
    if (got != length) return {KYTESTORE_CORRUPTION, "short frozen tail source"};
    if (unit.role == UnitRole::Redo)
      return kytestore::client::NativeControl::Call([&]() -> Status {
        std::string equation;
        if (!protocol::UawTail::Parity(bytes, verify.cut, work.target.chunk.chunk_id, verify.plan.ec, unit.ordinal,
                                       equation))
          return {KYTESTORE_CRC_FAILED, "frozen redo differs from the selected tail"};
        bytes.swap(equation);
        return {};
      });
    return {};
  };
  auto s = TailVerification::Verify(verify, attempt.limit, read, proof, [](const std::function<Status()>& compute) {
    return kytestore::client::NativeControl::Call(compute);
  });
  if (s.ok()) evidence = std::move(proof);
  return s;
}
Status ChunkControl::InspectBinding(const Call& call, const ReplicaWork& work, const v2::local::IoDeadline& limit,
                                    WorkEvidence& evidence) {
  using kytestore::client::Code;
  const auto& slot = work.target.replica;
  const auto kind = work.Operation();
  if (limit.Expired()) {
    if (call.reply_hint) call.reply_hint->scope = control::FailureScope::Dependency;
    return {KYTESTORE_DEADLINE_EXCEEDED, "inspection deadline before Coordinator lookup"};
  }
  auto status = [](const kytestore::client::Result& r) -> Status {
    return {static_cast<kytestore_status_t>(r.code), r.message, static_cast<kytestore_status_t>(r.cause)};
  };
  coordinator::ChunkServerEndpoint endpoint;
  auto r = coordinators_.Resolve(slot.target.node_id, slot.target.disk_id, endpoint, limit.Remaining());
  if (!r.ok()) {
    if (r.control_hint.scope == control::FailureScope::Request && !r.transport_failure &&
        (r.code == Code::kNotFound || r.code == Code::kUnavailable)) {
      if (kind == ReplicaWork::CheckChunk) {
        evidence = ChunkProbe{};
        return {};
      }
      if (kind == ReplicaWork::Install) evidence = InstallTargetUnavailable{};
    }
    return status(r);
  }
  // The native control worker owns this runtime and the short-lived identity-checked inspection connection.
  DiskControlRuntime runtime;
  if (!runtime.Ready()) return {KYTESTORE_INTERNAL, "cannot start physical inspection runtime"};
  v2::local::InternalChunkClient disk;
  if (limit.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "inspection deadline before CS connect"};
  kytestore::ChunkServerTarget observed;
  r = disk.Connect(endpoint, kytestore::TransportProtocol::kTCP, limit.Remaining(), slot.target, &observed);
  if (r.code == Code::kConflict && observed.Valid() && observed != slot.target) {
    if (kind == ReplicaWork::CheckChunk) {
      evidence = ChunkProbe{};
      return {};
    }
    if (kind == ReplicaWork::Install) evidence = InstallTargetUnavailable{};
    return status(r);
  }
  kytestore::client::ChunkInfo info;
  if (r.ok()) {
    if (limit.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "inspection deadline before CS lookup"};
    r = disk.SetTimeout(limit.Remaining());
    if (!r.ok()) return status(r);
    const auto* cleanup = std::get_if<CleanupWork>(&work.action);
    r = disk.GetInfo(slot.unit_chunk_id, info, cleanup ? cleanup->creation_tag : 0);
  }
  if (kind == ReplicaWork::Install && !r.ok() && EndpointUnavailable(r)) evidence = InstallTargetUnavailable{};
  if (kind == ReplicaWork::CheckChunk) {
    if (!r.ok()) {
      if (!EndpointUnavailable(r) && r.code != Code::kNotFound && r.code != Code::kChunkDeleted) return status(r);
      evidence = ChunkProbe{};
    } else {
      if (info.id != slot.unit_chunk_id || !info.disposition.Valid() || !info.unique_id)
        return {KYTESTORE_PROTOCOL_ERROR, "invalid CS inspection observation"};
      evidence = ChunkProbe{ReplicaObservation{std::get<CheckChunkWork>(work.action).writer_epoch,
                                               work.target.chunk.placement_revision, slot.slot, std::move(info)}};
    }
    return {};
  }
  if (kind == ReplicaWork::Cleanup) {
    const auto& cleanup = std::get<CleanupWork>(work.action);
    if (!r.ok() && r.code != Code::kNotFound && r.code != Code::kChunkDeleted &&
        !(cleanup.creation_tag && r.code == Code::kConflict))
      return status(r);
    const auto uid = cleanup.creation_tag && r.ok() ? info.unique_id : slot.unique_id;
    const bool absent =
        !r.ok() || !uid || info.unique_id != uid || info.disposition == kytestore::ChunkStatus::LogicalDeleted;
    if (!absent) {
      if (info.disposition.phase == kytestore::ChunkPhase::Frozen) {
        if (!cleanup.final_seal || cleanup.final_seal->freeze != info.freeze)
          return {KYTESTORE_CONFLICT, "detached frozen instance has another token"};
        kytestore_seal_info_t decision{};
        decision.unique_id = uid;
        decision.revision = cleanup.seal_revision;
        decision.seal_time = cleanup.final_seal->seal_time;
        decision.final_size = cleanup.final_seal->seal_length;
        r = disk.Seal(slot.unit_chunk_id, decision, info.freeze);
        if (!r.ok() && r.code != Code::kSealNeedsRepair) return status(r);
      }
      r = disk.Delete(slot.unit_chunk_id, uid);
      if (!r.ok() && r.code != Code::kNotFound && r.code != Code::kChunkDeleted) return status(r);
    }
    evidence = UnitWorkReceipt{work.target, work.ticket.decision_revision, 0, true, absent};
    return {};
  }
  if (slot.unique_id && (r.code == Code::kNotFound || r.code == Code::kChunkDeleted)) {
    evidence = InstallTargetUnavailable{};
    return {KYTESTORE_NOT_FOUND, "authorized private installation is absent"};
  }
  if (r.code == Code::kNotFound) {
    r = disk.ScheduleInstall(slot.unit_chunk_id);
    if (EndpointUnavailable(r) || r.code == Code::kNoSpace) evidence = InstallTargetUnavailable{};
    return r.ok() ? Status{KYTESTORE_BUSY, "sealed installation scheduled"} : status(r);
  }
  if (!r.ok()) return status(r);
  if (!(info.recovery_flags & KYTESTORE_REPAIR_INSTALLED))
    return {KYTESTORE_CONFLICT, "reserved unit occupied by an unrelated instance"};
  evidence = ReplicaObservation{std::get<InstallWork>(work.action).writer_epoch, work.target.chunk.placement_revision,
                                slot.slot, std::move(info)};
  return {};
}
Status ChunkControl::InspectTail(const Call& call, const ChunkPlan& plan, uint64_t& upper_bound) {
  // A successful logical append requires all its data. These observations can
  // rule out a requested EOF, but cannot promote an unacknowledged append.
  upper_bound = 0;
  PhysicalAttempt attempt(call.timeout_us);
  const size_t count = plan.replica_type == ReplicaType::EcUaw ? plan.ec.data_units : 1;
  if (!count || count > plan.replicas.size()) return {KYTESTORE_CORRUPTION, "invalid tail placement"};
  uint64_t observed = 0;
  for (size_t i = 0; i < count; ++i) {
    const auto& unit = plan.replicas[i];
    std::shared_ptr<kytestore::ChunkSdk> disk;
    auto s = disks_.Get(call, unit, attempt.limit, disk);
    if (!s.ok()) return s;
    kytestore::ChunkInfo info{};
    s = disk->GetChunkInfo(unit.unit_chunk_id, info);
    if (!s.ok()) return s;
    if (info.id != unit.unit_chunk_id || info.unique_id != unit.unique_id || info.phase != KYTESTORE_PHASE_UNSEALED ||
        info.health != KYTESTORE_HEALTH_HEALTHY ||
        (info.recovery_flags &
         (KYTESTORE_WRITE_RECOVERY_REQUIRED | KYTESTORE_RECOVERY_RETRY_PENDING | KYTESTORE_TAIL_ROLLED_BACK)) ||
        info.observed_size > plan.unit_capacity_bytes)
      return {KYTESTORE_BUSY, "tail instance has no stable length observation"};
    observed += info.observed_size;
  }
  if (plan.replica_type == ReplicaType::EcAw) observed *= plan.ec.data_units;
  upper_bound = std::min(plan.capacity_bytes, observed);
  return {};
}
Status ChunkControl::ReplicaDigest(kytestore::ChunkSdk& disk, uint64_t id, uint64_t uid, uint64_t begin, uint64_t end,
                                   Digest& digest) {
  std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> hash(EVP_MD_CTX_new(), EVP_MD_CTX_free);
  if (!hash || !EVP_DigestInit_ex(hash.get(), EVP_sha256(), nullptr))
    return {KYTESTORE_INTERNAL, "cannot start replica digest"};
  constexpr size_t block = 1U << 20;
  std::string bytes(std::min<uint64_t>(end - begin, block), '\0');
  for (uint64_t at = begin; at < end;) {
    auto n = std::min<uint64_t>(end - at, block);
    uint64_t read = 0;
    auto s = disk.ReadUnitInto(id, uid, at, bytes.data(), n, read);
    if (!s.ok()) return s;
    if (read != n || !EVP_DigestUpdate(hash.get(), bytes.data(), n))
      return {KYTESTORE_CORRUPTION, "incomplete frozen replica"};
    at += n;
  }
  if (!EVP_DigestFinal_ex(hash.get(), digest.data(), nullptr))
    return {KYTESTORE_INTERNAL, "cannot finish replica digest"};
  return {};
}

Status ChunkControl::FenceTail(const Call& call, const FenceRequest& request, FenceReceipt& out) {
  const auto& slot = request.target.replica;
  if (!slot.unique_id && !request.writer.creation_tag) return {KYTESTORE_CONFLICT, "missing private creation tag"};
  PhysicalAttempt attempt(call.timeout_us);
  std::shared_ptr<kytestore::ChunkSdk> disk;
  auto s = disks_.Get(call, slot, attempt.limit, disk);
  if (!s.ok()) return s;
  kytestore::ChunkInfo info{};
  uint64_t uid = slot.unique_id;
  if (!uid) {
    s = disk->InspectCreation(slot.unit_chunk_id, request.writer.creation_tag, info);
    if (s.code == KYTESTORE_NOT_FOUND && !request.writer.redo_end) {
      out = {};
      out.fence = request;
      out.absent = true;
      return {};
    }
    if (!s.ok()) return s;
    if (info.id != slot.unit_chunk_id || !info.unique_id) return {KYTESTORE_CONFLICT, "wrong private instance"};
    uid = info.unique_id;
  }
  s = disk->FreezeChunk(slot.unit_chunk_id, uid, {request.writer.writer_epoch, request.writer.freeze_operation_id},
                        info);
  if (!s.ok()) return s;
  if (info.id != slot.unit_chunk_id || info.unique_id != uid || info.phase != KYTESTORE_PHASE_FROZEN ||
      info.writer_epoch != request.writer.writer_epoch ||
      info.freeze_operation_id != request.writer.freeze_operation_id || !info.lifecycle_chunk_journal_sn ||
      info.readable_end > info.observed_size || info.health > KYTESTORE_HEALTH_BROKEN_NOT_AVAILABLE)
    return {KYTESTORE_CONFLICT, "unexpected frozen instance or writer identity"};
  FenceReceipt receipt;
  receipt.fence = request;
  receipt.fence_revision = info.lifecycle_chunk_journal_sn;
  receipt.stable.unique_id = info.unique_id;
  receipt.stable.length = info.observed_size;
  receipt.stable.readable_end = info.readable_end;
  receipt.stable.disposition.phase = kytestore::ChunkPhase::Frozen;
  receipt.stable.disposition.health = static_cast<kytestore::ReplicaHealth>(info.health);
  if (const auto cut = request.writer.redo_end) {
    const auto layout = request.writer.layout;
    if (slot.role != UnitRole::Redo || !BlobValidation::ValidEc(layout) || cut > info.readable_end)
      return {KYTESTORE_CONFLICT, "invalid frozen redo cut"};
    // The encoder starts a new window at a snapshot once this bound is reached.
    const uint64_t window = protocol::UawRedo::WindowLimit(layout);
    const auto n = std::min(cut, window);
    std::string bytes;
    s = disk->ReadChunk(slot.unit_chunk_id, cut - n, n, bytes);
    if (!s.ok()) return s;
    protocol::UawRedo redo;
    if (bytes.size() != n || !protocol::UawRedo::DecodeWindow(bytes, cut, request.target.chunk,
                                                              request.writer.writer_epoch, layout, slot.ordinal, redo))
      return {KYTESTORE_CORRUPTION, "invalid frozen redo record or predecessor chain"};
    receipt.redo =
        FrozenRedo{redo.stripe_begin, redo.version, redo.window_start, redo.previous_end, redo.visible, redo.digest};
  } else if (request.writer.digest_from && info.health == KYTESTORE_HEALTH_HEALTHY &&
             info.observed_size > *request.writer.digest_from) {
    s = ReplicaDigest(*disk, slot.unit_chunk_id, uid, *request.writer.digest_from, info.observed_size,
                      receipt.content_digest);
    if (!s.ok()) return s;
  }
  if (receipt.redo || receipt.content_digest != Digest{}) {
    // Ordinary reads address a logical Chunk ID. Bind those bytes to the same frozen physical instance.
    kytestore::ChunkInfo after{};
    s = disk->FreezeChunk(slot.unit_chunk_id, uid, {info.writer_epoch, info.freeze_operation_id}, after);
    if (!s.ok()) return s;
    if (after.id != info.id || after.unique_id != info.unique_id ||
        after.lifecycle_chunk_journal_sn != info.lifecycle_chunk_journal_sn ||
        after.writer_epoch != info.writer_epoch || after.freeze_operation_id != info.freeze_operation_id ||
        after.phase != info.phase || after.health != info.health || after.readable_end != info.readable_end ||
        after.observed_size != info.observed_size)
      return {KYTESTORE_CONFLICT, "physical instance changed during frozen read"};
  }
  out = std::move(receipt);
  return {};
}
// Discovery and disk binding take place on the control thread. Only a reply from the named disk can
// retire an observed incarnation. A missing Coordinator route or a dropped reply leaves the page unacknowledged.
template <class Action>
static Status OnInventoryDisk(const v2::local::IoDeadline& budget, const kytestore::ChunkServerTarget& target,
                              const coordinator::ChunkServerEndpoint& endpoint, Action action) {
  return kytestore::client::NativeControl::Call([&]() -> Status {
    DiskControlRuntime runtime;
    if (!runtime.Ready()) return {KYTESTORE_INTERNAL, "cannot start inventory runtime"};
    if (budget.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "inventory discovery expired"};
    v2::local::InternalChunkClient disk;
    auto r = disk.Connect(endpoint, kytestore::TransportProtocol::kTCP, budget.Remaining(), target);
    if (r.ok() && !budget.Expired())
      r = action(disk, budget);
    else if (r.ok())
      return {KYTESTORE_DEADLINE_EXCEEDED, "inventory connect expired"};
    return {static_cast<kytestore_status_t>(r.code), r.message, static_cast<kytestore_status_t>(r.cause)};
  });
}
Status ChunkControl::ListReplicaInventory(const Call& call, const DiskSession& target,
                                          const coordinator::ChunkServerEndpoint& route, const InventoryCursor& cursor,
                                          uint32_t limit, ChunkInventoryPage& page) {
  return OnInventoryDisk(v2::local::IoDeadline(call.timeout_us), target.target, route,
                         [&](auto& disk, const auto& budget) {
                           auto s = disk.SetTimeout(budget.Remaining());
                           return s.ok() ? disk.Inventory(cursor, limit, page) : s;
                         });
}
Status ChunkControl::RemoveInventoryUnit(const Call& call, const DiskSession& target, const InventoryUnit& unit) {
  using namespace kytestore::client;
  if (!unit.id || !unit.uid || !unit.creation_tag) return {KYTESTORE_INVALID_ARGUMENT, "unbound inventory deletion"};
  v2::local::IoDeadline deadline(call.timeout_us);
  coordinator::ChunkServerEndpoint endpoint;
  uint64_t session = 0;
  auto route =
      coordinators_.Resolve(target.target.node_id, target.target.disk_id, endpoint, deadline.Remaining(), &session);
  if (!route.ok()) return {static_cast<kytestore_status_t>(route.code), route.message};
  if (session != target.session_id) return {KYTESTORE_CONFLICT, "inventory delete disk registration changed"};
  return OnInventoryDisk(deadline, target.target, endpoint, [&](auto& disk, const auto& budget) -> Result {
    ChunkInfo info;
    auto s = disk.SetTimeout(budget.Remaining());
    if (s.ok()) s = disk.GetInfo(unit.id, info, unit.creation_tag);
    if (s.code == Code::kNotFound || s.code == Code::kConflict || s.code == Code::kChunkDeleted) return {};
    if (!s.ok() || info.unique_id != unit.uid) return s;
    if (info.disposition.phase == kytestore::ChunkPhase::Frozen) {
      // Registration, cluster, catalog absence, tag and UID already identify this retired instance.
      // Consume its local freeze token before Delete. Replay an existing Seal verbatim after a lost reply.
      kytestore_seal_info_t seal{};
      seal.unique_id = unit.uid;
      seal.revision = info.seal_revision ? info.seal_revision : 1;
      seal.seal_time = info.seal_revision ? info.target_seal_time : kytestore::SystemUtil::UnixMicros();
      seal.final_size = info.seal_revision ? info.final_size : 0;
      if (budget.Expired()) return {Code::kDeadlineExceeded, "inventory Seal deadline"};
      s = disk.SetTimeout(budget.Remaining());
      if (s.ok()) s = disk.Seal(unit.id, seal, info.freeze);
      if (s.code == Code::kNotFound || s.code == Code::kChunkDeleted) return {};
      if (!s.ok() && s.code != Code::kSealNeedsRepair) return s;
    }
    if (budget.Expired()) return {Code::kDeadlineExceeded, "inventory Delete deadline"};
    s = disk.SetTimeout(budget.Remaining());
    if (s.ok()) s = disk.Delete(unit.id, unit.uid);
    return s.code == Code::kNotFound || s.code == Code::kChunkDeleted ? Result{} : s;
  });
}
}  // namespace kyte::meta
