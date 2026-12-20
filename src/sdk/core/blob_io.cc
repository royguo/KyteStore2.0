#include "blob_io.h"

#include <sys/uio.h>

#include <algorithm>
#include <array>
#include <cstring>

#include "blob_backoff.h"
#include "blob_write_planner.h"
#include "common/append_dispatch_probe.h"
#include "common/log.h"
#include "metaserver/blob_validation.h"
#include "protocol/chunk_pages.h"
#include "protocol/uaw_redo.h"

namespace kytestore::blob {
using namespace kyte::meta;

#ifdef KYTE_BLOB_DATA_CLIENT
Status BlobIo::CheckLease() const {
  if (BlobDeadline::Current().Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "blob request deadline expired"};
  return SystemUtil::MonotonicMicros() < lease_->expires.load() ? Status{}
                                                                : Status{KYTESTORE_CONFLICT, "writer lease expired"};
}
void BlobIo::LogControlFailure(const char* operation, const Status& s, uint64_t group) const {
  LOG_EVERY_N_SECONDS(
      WARNING, 5,
      "blob writer control failed operation=%s cluster_id=%llu blob=%llu group=%llu code=%s cause=%s detail=%s",
      operation, (unsigned long long)id_.high, (unsigned long long)id_.low, (unsigned long long)group,
      kytestore_status_label(s.code), kytestore_status_label(s.cause_code), s.message.c_str());
}
// Readers need a published map. A writer first obtains a renewable session and exclusive epoch, then binds
// the private candidate. Its initial position comes from MS, including any prefix adopted from an expired writer.
Status BlobIo::Open(std::weak_ptr<BlobHandleState> handle) {
  if (!writer_) return runtime_->read_maps.Open(id_, read_map_);
  auto s = sessions_.Start(id_, lease_);
  if (!s.ok()) {
    LogControlFailure("session", s);
    return s;
  }
  BlobWriterLease::Updating update(*lease_);
  Decision<WriteView> decision;
  s = dir_.RequestRetained(view_charge_, Op::OpenWrite, id_, decision, id_, lease_->lease.session_id);
  if (!s.ok()) LogControlFailure("open_write", s);
  if (s.ok() && std::holds_alternative<Pending>(decision)) s = {KYTESTORE_BUSY, "writer takeover pending"};
  if (s.ok()) {
    auto& w = std::get<WriteView>(decision);
    view_ = std::move(w.view);
    acknowledged_ = end_ = w.append_offset;
    progress_.position = {w.owner, view_.state.map_version, view_.state.sealed_prefix_end};
    if (w.grant) {
      grant_ = std::move(*w.grant);
      progress_.unpublished.emplace();
      if (!grant_.groups.empty()) last_grant_ = grant_.groups.back().plan.key;
    } else if (w.candidate)
      s = InstallOrReplace(std::move(*w.candidate), true);
    else if (view_.state.open_tail)
      s = {KYTESTORE_PROTOCOL_ERROR, "writer received an active group without a prepared candidate"};
    if (s.ok()) s = CheckLease();
  }
  if (s.ok()) {
    lease_->ready = true;
    sessions_.Attach(*lease_, std::move(handle));
  } else {
    std::monostate unused;
    dir_.Request(Op::EndSession, id_, unused, lease_->lease.session_id);
  }
  return s;
}

// Stat reads the Blob record and its active group, including an empty unpublished tail. Preserve the
// private receipt prefix and writer epoch. A changed placement can be used only after opening a new writer.
void BlobIo::RefreshAfterWriteFailure() noexcept {
  if (!writer_) return;
  const bool terminal = progress_.outcome_unknown || write_route_stale_;
  const auto now = SystemUtil::MonotonicMicros();
  if (now < next_failure_refresh_us_ && (!terminal || refreshed_terminal_)) {
    runtime_->metrics.SkipWriteRefresh();
    return;
  }
  next_failure_refresh_us_ = now + kFailureRefreshIntervalUs;
  refreshed_terminal_ = terminal;
  try {
    BlobDeadline scope(BlobDeadline::Deadline(std::min(dir_.TimeoutUs(), uint64_t(runtime_->write_timeout_ms) * 1000)),
                       0);
    runtime_->metrics.WriteRefresh();
    BlobState state;
    auto status = dir_.Request(Op::Stat, id_, state, id_);
    if (!status.ok()) {
      LogControlFailure("refresh_after_append", status);
      if (status.code == KYTESTORE_NOT_FOUND) write_route_stale_ = true;
      return;
    }
    if (state.blob.high != id_.high || state.blob.low != id_.low || state.map_version < view_.state.map_version) return;
    if (terminal) next_failure_refresh_us_ = UINT64_MAX;
    view_.state.first_valid_offset = std::max(view_.state.first_valid_offset, state.first_valid_offset);
    if (!plan_.key.chunk_id || activation_ || progress_.unpublished) return;
    const auto& tail = state.open_tail;
    if (!tail || tail->plan.key != plan_.key || tail->plan.writer_epoch != plan_.writer_epoch ||
        tail->plan.replicas.size() != active_.size()) {
      write_route_stale_ = true;
      return;
    }
    const uint64_t mask = kyte::protocol::ReadSources::Mask(active_.size());
    for (size_t i = 0; i < active_.size(); ++i) {
      const auto& found = tail->plan.replicas[i];
      const auto& bound = plan_.replicas[i];
      if (found.unique_id != bound.unique_id || found.target != bound.target ||
          found.unit_chunk_id != bound.unit_chunk_id)
        write_route_stale_ = true;
    }
    writer_read_slots_ = tail->eligible_slots;
    write_route_stale_ |= (writer_read_slots_ & mask) != mask;
  } catch (...) {
    LOG_EVERY_N_SECONDS(WARNING, 10, "Blob writer map refresh unavailable blob=%llu", (unsigned long long)id_.low);
  }
}

// A private candidate has no published payload. Both initial placement and group rotation may ask MS
// for one replacement before sending data. Once CommitChunkGroup is submitted, resolve that same decision.
Status BlobIo::InstallOrReplace(PreparedChunkGroup candidate, bool opening_writer) {
  const auto prior = candidate.predecessor;
  auto status = Install(std::move(candidate), opening_writer);
  if (status.ok() || activation_ || !failed_create_slots_ || !CheckLease().ok()) return status;
  PreparedChunkGroup replacement;
  status =
      dir_.RequestWithId(prepare_id_, Op::PrepareChunkGroup, id_, replacement,
                         PrepareChunkGroupRequest{progress_.position, prior, replace_candidate_, failed_create_slots_});
  if (!status.ok()) {
    LogControlFailure("prepare_replacement_chunk_group", status);
    return status;
  }
  prepare_id_ = {};
  return Install(std::move(replacement));
}

Status BlobIo::Install(PreparedChunkGroup candidate, bool reserve_retry) {
  failed_create_slots_ = 0;
  auto& p = candidate.plan;
  if (p.writer_epoch != progress_.position.owner.epoch)
    return {KYTESTORE_PROTOCOL_ERROR, "placement belongs to another writer epoch"};
  auto s = BlobValidation::ValidatePlan(p, view_.state);
  if (!s.ok()) return s;
  if (!writer_charge_.Size()) {
    // Active/staged plans, receipts, the writer's coding table and one retained UAW stripe.
    const uint64_t retained = (p.replica_type == ReplicaType::EcUaw ? p.ec.stripe_size_bytes : 0) +
                              StripeEncoder::TableBytes(p.ec) + p.replicas.size() * 4096 + 4096;
    if (!writer_charge_.TryGrow(retained)) return {KYTESTORE_OUT_OF_MEMORY, "writer reservation exhausted"};
  }
  if (!candidate.creation_tag) return {KYTESTORE_PROTOCOL_ERROR, "placement lacks a creation tag"};
  for (const auto& r : p.replicas)
    if (r.unique_id) return {KYTESTORE_CONFLICT, "new placement already bound"};
  // A failed physical fanout can be replaced using this exact candidate on the next attempt.
  replace_candidate_ = p.key;
  if (disks_.HasCoolingDisks()) {
    Status first;
    for (const auto& unit : p.replicas) {
      auto status = disks_.CheckDisk(id_, ReadSlice::Unit::From(unit, p.key.chunk_id));
      if (!status.ok()) {
        if (status.code == KYTESTORE_UNAVAILABLE || status.code == KYTESTORE_IO_TIMEOUT)
          failed_create_slots_ |= UINT64_C(1) << unit.slot;
        if (first.ok()) first = std::move(status);
      }
    }
    if (!first.ok()) return first;
  }
  if (progress_.unpublished) progress_.unpublished->started = static_cast<uint32_t>(next_grant_ + 1);
  std::vector<std::shared_ptr<ChunkSdk>> disks(p.replicas.size());
  std::atomic<uint64_t> failed{};
  s = BlobExecutor::Parallel(runtime_, disks.size(), [&](size_t i) -> Status {
    const auto remaining = BlobDeadline::Current().Capped(dir_.TimeoutUs()).Remaining();
    BlobDeadline attempt(
        BlobDeadline::Current().Capped(reserve_retry ? std::max<uint64_t>(1, remaining / 2) : remaining));
    auto& slot = p.replicas[i];
    bool dialed = false;
    auto result = disks_.Get(slot.target, slot.endpoint, id_, disks[i], &dialed);
    if (dialed && (result.code == KYTESTORE_UNAVAILABLE || result.code == KYTESTORE_IO_TIMEOUT))
      disks_.ObserveDiskFailure(id_, ReadSlice::Unit::From(slot, p.key.chunk_id), result.code);
    if (result.ok()) {
      const auto capacity = slot.role == UnitRole::Redo ? p.redo_capacity_bytes : p.unit_capacity_bytes;
      const uint16_t shard = BlobValidation::IsEc(p.replica_type) ? slot.slot : KYTESTORE_NO_EC_SHARD;
      result = disks[i]->CreateUnit(slot.unit_chunk_id, capacity, p.replica_type, shard, slot.unique_id,
                                    candidate.creation_tag);
    }
    if (progress_.unpublished && result.code == KYTESTORE_ALREADY_EXISTS) {
      ChunkInfo existing{};
      result = disks[i]->InspectCreation(slot.unit_chunk_id, candidate.creation_tag, existing);
      if (result.ok() && (existing.id != slot.unit_chunk_id || !existing.unique_id || existing.observed_size ||
                          existing.phase != KYTESTORE_PHASE_UNSEALED || existing.health != KYTESTORE_HEALTH_HEALTHY))
        result = {KYTESTORE_CONFLICT, "private Create retry found a changed unit"};
      if (result.ok()) slot.unique_id = existing.unique_id;
    }
    if (!result.ok()) {
      LOG_EVERY_N_SECONDS(
          WARNING, 5, (logging::Fields{slot.unique_id, slot.target.node_id, slot.target.disk_id}),
          "blob unit creation failed cluster_id=%llu blob=%llu group=%llu chunk=%llu slot=%zu code=%s cause=%s",
          (unsigned long long)id_.high, (unsigned long long)id_.low, (unsigned long long)p.key.chunk_id,
          (unsigned long long)slot.unit_chunk_id, i, kytestore_status_label(result.code),
          kytestore_status_label(result.cause_code));
    }
    if (result.code == KYTESTORE_OUTCOME_UNKNOWN || result.code == KYTESTORE_UNAVAILABLE ||
        result.code == KYTESTORE_IO_TIMEOUT || result.code == KYTESTORE_DEADLINE_EXCEEDED ||
        result.code == KYTESTORE_NO_SPACE)
      failed.fetch_or(UINT64_C(1) << i, std::memory_order_relaxed);
    return result;
  });
  failed_create_slots_ = failed.load(std::memory_order_relaxed);
  // MS owns cleanup after retirement, including when this caller loses a Create reply.
  if (!s.ok()) return s;
  TailProgress next{p.key, 0};
  if (progress_.unpublished) {
    if (p.replica_type == ReplicaType::EcUaw) {
      next.uaw.emplace();
      for (const auto& slot : p.replicas) next.uaw->units.push_back({p.key, slot, p.writer_epoch});
      tail_.reserve(p.ec.stripe_size_bytes);
    }
    plan_ = std::move(p);
    progress_.tail = std::move(next);
    active_ = std::move(disks);
    replace_candidate_.reset();
    writer_read_slots_ = UINT64_MAX;
    tail_.clear();
    window_ = 0;
    return {};
  }
  CommitChunkGroupRequest request{progress_, p.key, candidate.predecessor, {}, true};
  if (p.replica_type == ReplicaType::EcUaw) {
    auto& proof = next.uaw.emplace();
    for (const auto& slot : p.replicas) proof.units.push_back({p.key, slot, p.writer_epoch});
    request.staged = proof;
  } else {
    auto& uids = std::get<std::vector<uint64_t>>(request.staged);
    for (const auto& slot : p.replicas) uids.push_back(slot.unique_id);
  }
  activation_.emplace(Activation{std::move(p), std::move(request), std::move(next), std::move(disks)});
  return Activate();
}

Status BlobIo::Activate() {
  auto& pending = *activation_;
  CommittedChunkGroup committed;
  auto s = dir_.RequestWithId(pending.id, Op::CommitChunkGroup, id_, committed, pending.request);
  if (!s.ok()) {
    LogControlFailure("commit_chunk_group", s, pending.request.candidate.chunk_id);
    return s;
  }
  s = BlobValidation::ValidatePlan(committed.active, view_.state);
  if (!s.ok()) return s;
  if (committed.active.key != pending.request.candidate || committed.append_offset != end_ ||
      committed.old_adopted_end != end_ || committed.active.blob_start != end_ ||
      committed.active.replicas.size() != pending.disks.size())
    return {KYTESTORE_PROTOCOL_ERROR, "unexpected installed group boundary"};
  for (size_t i = 0; i < pending.disks.size(); ++i) {
    const auto& unit = committed.active.replicas[i];
    const auto& expected = pending.placement.replicas[i];
    if (unit.unique_id != expected.unique_id || unit.target != expected.target ||
        unit.unit_chunk_id != expected.unit_chunk_id)
      return {KYTESTORE_PROTOCOL_ERROR, "activated placement differs from Create receipts"};
  }
  if (pending.tail.uaw) tail_.reserve(committed.active.ec.stripe_size_bytes);
  RememberGroup();
  view_.state.map_version = progress_.position.map_version = committed.map_version;
  progress_.position.sealed_prefix_end = end_;
  plan_ = std::move(committed.active);
  active_ = std::move(pending.disks);
  writer_read_slots_ = UINT64_MAX;
  progress_.tail = std::move(pending.tail);
  activation_.reset();
  replace_candidate_.reset();
  tail_.clear();
  window_ = 0;
  return s;
}
void BlobIo::RememberGroup() {
  if (!progress_.tail || !progress_.tail->confirmed_length) return;
  if (view_.chunks.size() >= 64 || (!view_.chunks.empty() && view_.chunks.back().plan.blob_start >= plan_.blob_start)) {
    std::vector<SealedChunk>().swap(view_.chunks);
    history_charge_.Reset();
  }
  // Historical writer mappings can be fetched again from MS.
  if (!history_charge_.TryGrow(1024 + plan_.replicas.size() * 1024)) return;
  SealedChunk chunk;
  chunk.plan = plan_;
  chunk.mapped_length = chunk.seal_length = progress_.tail->confirmed_length;
  chunk.uaw = progress_.tail->uaw;
  view_.chunks.push_back(std::move(chunk));
}
Status BlobIo::Rotate() {
  if (progress_.unpublished) return RotatePrivate();
  Status s;
  if (activation_) {
    s = Activate();
  } else {
    PreparedChunkGroup candidate;
    std::optional<ChunkKey> predecessor;
    if (plan_.key.chunk_id)
      predecessor = plan_.key;
    else if (end_) {
      // A writer opened at full capacity has no candidate; front truncation
      // may have since made room. Fetch only its immediate predecessor.
      ReadView last;
      s = dir_.Request(Op::GetChunks, id_, last, id_, ChunkRange{end_ - 1, 1});
      if (!s.ok()) return s;
      if (last.chunks.size() != 1) return {KYTESTORE_CONFLICT, "writer predecessor changed"};
      predecessor = last.chunks.front().plan.key;
    }
    s = dir_.RequestWithId(
        prepare_id_, Op::PrepareChunkGroup, id_, candidate,
        PrepareChunkGroupRequest{progress_.position, predecessor, replace_candidate_, failed_create_slots_});
    if (s.ok()) {
      prepare_id_ = {};
      s = InstallOrReplace(std::move(candidate), false);
    }
  }
  if (!s.ok())
    LOG_EVERY_N_SECONDS(
        WARNING, 5, "blob group rotation cluster_id=%llu blob=%llu predecessor=%llu epoch=%llu code=%s detail=%s",
        (unsigned long long)id_.high, (unsigned long long)id_.low, (unsigned long long)plan_.key.chunk_id,
        (unsigned long long)progress_.position.owner.epoch, kytestore_status_label(s.code), s.message.c_str());
  // A lost control reply does not imply that this Append submitted user data.
  if (s.code == KYTESTORE_OUTCOME_UNKNOWN)
    return {KYTESTORE_UNAVAILABLE, "group activation pending", s.cause_code ? s.cause_code : s.code};
  return s;
}
Status BlobIo::Fail(Status s) {
  LOG_EVERY_N_SECONDS(
      WARNING, 2, "blob append unresolved blob=%llu group=%llu epoch=%llu confirmed=%llu cause=%s detail=%s",
      static_cast<unsigned long long>(id_.low), static_cast<unsigned long long>(plan_.key.chunk_id),
      static_cast<unsigned long long>(plan_.writer_epoch), static_cast<unsigned long long>(acknowledged_),
      kytestore_status_label(s.cause_code ? s.cause_code : s.code), s.message.c_str());
  progress_.outcome_unknown = true;
  failure_ = {KYTESTORE_OUTCOME_UNKNOWN, std::move(s.message), s.cause_code ? s.cause_code : s.code};
  return failure_;
}
ChunkAppendResult BlobIo::AppendColumn(size_t slot, uint64_t offset, std::string_view first,
                                       std::span<const StripeStep> following) {
  const auto& target = plan_.replicas[slot];
  if (following.empty()) return active_[slot]->AppendChunk(target.unit_chunk_id, target.unique_id, offset, first);
  // The packets are adjacent in the Chunk. Their source buffers and parity stay live until every column joins.
  std::array<iovec, ChunkSdkOptions::kMaxAppendBatch> parts;
  parts[0] = {const_cast<char*>(first.data()), first.size()};
  for (size_t i = 0; i < following.size(); ++i) {
    const auto part = following[i].payloads[slot];
    parts[i + 1] = {const_cast<char*>(part.data()), part.size()};
  }
  return active_[slot]->AppendChunkV(target.unit_chunk_id, target.unique_id, offset, parts.data(),
                                     following.size() + 1);
}
Status BlobIo::WritePart(std::string_view& bytes, unsigned stripes, bool& redo_full) {
  const bool ec = BlobValidation::IsEc(plan_.replica_type);
  auto& t = *progress_.tail;
  BlobDirectory::Lease scratch(runtime_->memory);
  const uint64_t protection =
      ec ? plan_.ec.parity_units * (2ULL * std::min<uint64_t>(plan_.packet_bytes, tail_.size() + bytes.size()) + 512)
         : 0;
  const auto base = protection + active_.size() * (sizeof(SlotReceipt) + 256);
  // Reserve the complete wave before any RPC. On budget pressure, retry a smaller plan on the original input.
  if (stripes > 1) {
    const auto per_stripe = uint64_t{plan_.ec.parity_units} * (plan_.packet_bytes + 128ULL) +
                            active_.size() * (sizeof(std::string_view) + 32) + sizeof(StripeStep);
    while (stripes > 1 && !scratch.TryGrow(base + (stripes - 1) * per_stripe)) stripes /= 2;
    bytes = bytes.substr(0, uint64_t{stripes} * plan_.ec.stripe_size_bytes);
  }
  if (stripes == 1 && !scratch.TryGrow(base)) return {KYTESTORE_OUT_OF_MEMORY, "write workspace reservation exhausted"};
  KYTE_APPEND_PROBE(ec, Encode, plan_.key.chunk_id, t.confirmed_length, 0, 0, 0, 0);
  std::vector<StripeStep> subsequent;
  StripeStep step;
  if (ec) {
    const auto* proof = t.uaw ? &*t.uaw : nullptr;
    step = encoder_.Encode(plan_, proof, tail_, bytes.substr(0, plan_.ec.stripe_size_bytes), window_);
    if (stripes > 1) {
      subsequent.reserve(stripes - 1);
      for (unsigned j = 1; j < stripes; ++j)
        subsequent.emplace_back(
            encoder_.Encode(plan_, proof, {},
                            bytes.substr(size_t{j} * plan_.ec.stripe_size_bytes, plan_.ec.stripe_size_bytes), window_));
    }
    if (!step.full) {
      const size_t first_redo = plan_.ec.data_units + plan_.ec.parity_units;
      for (size_t i = first_redo; i < step.payloads.size(); ++i)
        if (step.payloads[i].size() > plan_.redo_capacity_bytes - t.uaw->units[i].valid_end) {
          redo_full = true;
          return {KYTESTORE_NO_SPACE, "redo group is full"};
        }
    }
  } else
    step.payloads.assign(active_.size(), bytes);
  const auto& data = step.payloads;
  std::vector<size_t> touched;
  for (size_t i = 0; i < data.size(); ++i)
    if (!data[i].empty()) touched.push_back(i);
  if (disks_.HasCoolingDisks()) {
    for (const auto i : touched) {
      auto status = disks_.CheckDisk(id_, ReadSlice::Unit::From(plan_.replicas[i], plan_.key.chunk_id), active_[i]);
      if (!status.ok()) return status;
    }
  }
  // Replica and EC_AW publish full receipts. UAW keeps the verified per-unit ends in its tail proof.
  std::vector<SlotReceipt> receipts(t.uaw ? 0 : touched.size());
  std::vector<uint8_t> may_have_written(touched.size());
  const auto sn = request_sn_ += stripes;
  auto s = CheckLease();
  if (!s.ok()) return s;
  // From this point an exception or lost reply cannot prove that no bytes were written.
  progress_.outcome_unknown = true;
  KYTE_APPEND_PROBE(ec, Fanout, plan_.key.chunk_id, t.confirmed_length, 0, 0, 0, 0);
  s = BlobExecutor::Parallel(runtime_, touched.size(), [&](size_t j) -> Status {
    const auto i = touched[j];
    const auto& slot = plan_.replicas[i];
    const uint64_t offset = t.uaw ? t.uaw->units[i].valid_end : BlobValidation::FormalEnd(plan_, t.confirmed_length);
    may_have_written[j] = 1;
    const auto physical_length = data[i].size() * stripes;
    KYTE_APPEND_PROBE(ec, Issue, slot.unit_chunk_id, offset, plan_.key.chunk_id, t.confirmed_length, i,
                      physical_length);
    auto r = AppendColumn(i, offset, data[i], subsequent);
    // A single CS can refuse admission while the other replicas already have their receipts.
    // Retry only that unit at its original offset, before the wave can become ambiguous.
    for (unsigned attempt = 0; r.code == KYTESTORE_BUSY; ++attempt) {
      auto delay = BlobWritePlanner::AdmissionBackoffUs(r.code, r.info, attempt);
      if (!WaitForBlobRetry(delay) || !CheckLease().ok()) break;
      r = AppendColumn(i, offset, data[i], subsequent);
    }
    KYTE_APPEND_PROBE(ec, Returned, slot.unit_chunk_id, offset, r.code, 0, 0, 0);
    if (!r.ok()) {
      // A local deadline, explicit server refusal or media error cannot establish a transport outage.
      if (!r.info.server_replied &&
          (r.code == KYTESTORE_UNAVAILABLE || r.code == KYTESTORE_IO_TIMEOUT || r.code == KYTESTORE_OUTCOME_UNKNOWN))
        disks_.ObserveDiskFailure(id_, ReadSlice::Unit::From(slot, plan_.key.chunk_id),
                                  r.code == KYTESTORE_OUTCOME_UNKNOWN ? r.cause_code : r.code);
      if (r.code != KYTESTORE_OUTCOME_UNKNOWN) may_have_written[j] = 0;
      return r;
    }
    auto& a = r.info;
    if (!a.server_replied || a.cause_code || a.chunk_id != slot.unit_chunk_id || a.unique_id != slot.unique_id ||
        a.expect_offset != offset || a.assigned_offset != offset || a.request_length != physical_length ||
        a.observed_eof != offset + physical_length || a.node_id != slot.target.node_id ||
        a.disk_id != slot.target.disk_id)
      return {KYTESTORE_PROTOCOL_ERROR, "ChunkServer append receipt does not match the issued unit write"};
    if (!receipts.empty()) receipts[j] = {a, plan_.writer_epoch, plan_.key.placement_revision, sn, slot.slot};
    return {};
  });
  KYTE_APPEND_PROBE(ec, Joined, plan_.key.chunk_id, t.confirmed_length, s.code, touched.size(), 0, 0);
  // Receipt collection can finish after the send deadline. An expired lease still invalidates this writer.
  if (s.ok() && SystemUtil::MonotonicMicros() >= lease_->expires.load())
    s = {KYTESTORE_CONFLICT, "writer lease expired"};
  if (!s.ok()) {
    if (std::none_of(may_have_written.begin(), may_have_written.end(), [](uint8_t value) { return value != 0; })) {
      progress_.outcome_unknown = false;
      return s;
    }
    return Fail(std::move(s));
  }
  if (t.uaw) {
    encoder_.Acknowledge(step);
    auto& proof = *t.uaw;
    proof.version += stripes;
    for (const auto i : touched) {
      auto& u = proof.units[i];
      // Each reply above matched this exact start plus length. Advance only after every touched unit succeeds.
      u.valid_end += data[i].size() * stripes;
      u.version = proof.version;
      if (u.unit.role == UnitRole::Redo) u.tail_digest = step.digest;
    }
    if (step.full)
      tail_.clear();
    else
      tail_.append(bytes);
    proof.protected_length += bytes.size();
    proof.parity_prefix = proof.protected_length - tail_.size();
    proof.tail_digest = step.digest;
    proof.redo_window_start = step.window_start;
    window_ = step.window_start;
  } else
    t.receipts = std::move(receipts);
  t.confirmed_length += bytes.size();
  end_ += bytes.size();
  progress_.outcome_unknown = false;
  return {};
}
bool BlobIo::CoversRead(uint64_t offset, size_t bytes) const {
  const auto [first, eof] = ReadableRange(Snapshot());
  return offset >= first && offset <= eof && bytes <= eof - offset;
}
bool BlobIo::CanBatchAppends(size_t prefix, size_t total) const {
  if (!writer_ || !progress_.tail || activation_ || replace_candidate_ || prepare_id_.high || prepare_id_.low ||
      progress_.outcome_unknown || end_ > view_.state.CapacityEnd() || total > view_.state.CapacityEnd() - end_ ||
      total > plan_.capacity_bytes - progress_.tail->confirmed_length)
    return false;
  if (plan_.replica_type == ReplicaType::Replica) return total <= KYTESTORE_CHUNK_IO_LIMIT;
  const auto stripe = plan_.ec.stripe_size_bytes;
  if (plan_.replica_type == ReplicaType::EcAw && (prefix % stripe || (total - prefix) % stripe)) return false;
  if (total > stripe - tail_.size()) return false;
  if (total + tail_.size() == stripe) return true;
  const auto& proof = progress_.tail->uaw;
  return proof && plan_.redo_capacity_bytes - proof->units.back().valid_end >=
                      std::min<size_t>(plan_.packet_bytes, total + tail_.size()) + kyte::protocol::UawRedo::kBytes;
}

Status BlobIo::Append(std::string_view bytes, kytestore_blob_append_result_t& result) {
  if (closed_) return {KYTESTORE_CLOSED, {}};
  if (!writer_) return {KYTESTORE_CONFLICT, "append requires a write handle"};
  if (lease_->closed) return {KYTESTORE_CLOSED, "writer is closing"};
  BlobWriterLease::Updating update(*lease_);
  if (progress_.outcome_unknown) return failure_.ok() ? Status{KYTESTORE_OUTCOME_UNKNOWN, {}} : failure_;
  if (write_route_stale_) return {KYTESTORE_CONFLICT, "writer group changed on MS; reopen the writer"};
  if (auto s = CheckLease(); !s.ok()) return s;
  if (bytes.size() > UINT64_MAX - end_) return {KYTESTORE_OFFSET_OVERFLOW, "absolute Blob offset overflow"};
  if (bytes.size() > view_.state.capacity_bytes) return {KYTESTORE_OUT_OF_RANGE, "Append exceeds total Blob capacity"};
  if (end_ + bytes.size() > view_.state.CapacityEnd()) {
    BlobState state;
    auto s = dir_.Request(Op::Stat, id_, state, id_);
    if (!s.ok()) return s;
    if (end_ + bytes.size() > state.CapacityEnd()) return {KYTESTORE_OUT_OF_RANGE, "retained Blob capacity exceeded"};
    view_.state.first_valid_offset = state.first_valid_offset;
    view_.state.map_version = progress_.position.map_version = state.map_version;
  }
  if (!bytes.empty() && view_.state.replica_type == ReplicaType::EcAw &&
      (end_ % view_.state.ec.stripe_size_bytes || bytes.size() % view_.state.ec.stripe_size_bytes))
    return {KYTESTORE_INVALID_ARGUMENT, "aligned EC append requires a full-stripe offset and length"};
  // Sync only publishes a monotonic watermark. A lost reply can be retried at
  // the same EOF before an Append changes the receipt snapshot.
  if (!bytes.empty()) {
    if (sync_id_.high || sync_id_.low) {
      uint64_t confirmed = 0;
      auto s = Publish(confirmed);
      if (!s.ok()) return s;
    }
    sync_id_ = {};
    published_here_ = false;
  }
  // A public Append can cross both stripe and group boundaries. Retain its start until every step has receipts.
  // Once any step has advanced the writer, a later failure leaves the application with an uncertain outcome.
  const auto start = end_;
  const auto length = bytes.size();
  try {
    while (!bytes.empty()) {
      auto s = CheckLease();
      if (!s.ok()) return end_ != start ? Fail(std::move(s)) : s;
      if (activation_ || replace_candidate_ || prepare_id_.high || prepare_id_.low || !plan_.capacity_bytes ||
          progress_.tail->confirmed_length == plan_.capacity_bytes) {
        s = Rotate();
        if (!s.ok()) return end_ != start ? Fail(std::move(s)) : s;
      }
      auto n = std::min<uint64_t>(bytes.size(), plan_.capacity_bytes - progress_.tail->confirmed_length);
      unsigned stripes = 1;
      if (BlobValidation::IsEc(plan_.replica_type)) {
        stripes = BlobWritePlanner::Stripes(n, plan_.ec.stripe_size_bytes, plan_.packet_bytes,
                                            runtime_->max_ec_append_batch_bytes, tail_.size(),
                                            progress_.tail->confirmed_length);
        n = std::min<uint64_t>(n, uint64_t{stripes} * plan_.ec.stripe_size_bytes - tail_.size());
      }
      if (plan_.replica_type == ReplicaType::Replica) n = std::min<uint64_t>(n, KYTESTORE_CHUNK_IO_LIMIT);
      auto part = bytes.substr(0, n);
      bool redo_full = false;
      s = WritePart(part, stripes, redo_full);
      if (redo_full) {
        s = Rotate();
        if (s.ok()) continue;
      }
      if (!s.ok()) return end_ != start && !progress_.outcome_unknown ? Fail(std::move(s)) : s;
      bytes.remove_prefix(part.size());
    }
  } catch (const std::bad_alloc&) {
    Status oom{KYTESTORE_OUT_OF_MEMORY, {}};
    return progress_.outcome_unknown || end_ != start ? Fail(std::move(oom)) : oom;
  } catch (...) {
    Status error{KYTESTORE_INTERNAL, {}};
    return progress_.outcome_unknown || end_ != start ? Fail(std::move(error)) : error;
  }
  if (length) {
    next_failure_refresh_us_ = 0;
    refreshed_terminal_ = false;
  }
  acknowledged_ = end_;
  result = {start, length};
  return {};
}
// Publish only the acknowledged prefix after preceding handle operations have drained. A retry must submit
// the identical snapshot until MS confirms it. The tail remains writable and the physical Seal worker is independent.
Status BlobIo::SyncBlobMeta(uint64_t& published_end) {
  if (closed_) return {KYTESTORE_CLOSED, {}};
  if (!writer_) return {KYTESTORE_INVALID_ARGUMENT, "SyncBlobMeta requires an append handle"};
  BlobWriterLease::Updating update(*lease_);
  return Publish(published_end);
}
Status BlobIo::Publish(uint64_t& published_end) {
  if (progress_.outcome_unknown) return failure_.ok() ? Status{KYTESTORE_OUTCOME_UNKNOWN, {}} : failure_;
  if (auto s = CheckLease(); !s.ok()) return s;
  if (activation_) {
    auto s = Activate();
    if (!s.ok()) return s;
  }
  if (published_here_) {
    // The same handle has kept this EOF since it last published. MS still checks the live owner.
    PublishedEnd confirmed;
    const auto key = progress_.tail ? std::optional{progress_.tail->key} : std::nullopt;
    auto s = dir_.Request(Op::ConfirmSync, id_, confirmed, progress_.position, key, end_);
    if (!s.ok()) return s;
    if (confirmed.published_end != end_ || confirmed.map_version < progress_.position.map_version)
      return {KYTESTORE_PROTOCOL_ERROR, "invalid repeated Sync confirmation"};
    view_.state.map_version = progress_.position.map_version = confirmed.map_version;
    published_end = end_;
    return {};
  }
  if (progress_.unpublished) {
    if (replacement_id_.high || replacement_id_.low) {
      auto s = ReplacePrivate();
      if (!s.ok()) return s;
    }
    if (prepare_id_.high || prepare_id_.low) {
      auto s = RefillPrivate();
      if (!s.ok()) return s;
    }
  }
  PublishedEnd result;
  auto s = dir_.Sync(progress_, end_, sync_id_, result);
  if (!s.ok()) {
    if (s.code != KYTESTORE_OUTCOME_UNKNOWN) sync_id_ = {};
    return s;
  }
  if (result.published_end != end_ || result.map_version < progress_.position.map_version)
    return {KYTESTORE_OUTCOME_UNKNOWN, "invalid Sync publication", KYTESTORE_PROTOCOL_ERROR};
  if (progress_.unpublished) AcceptPrivateSync();
  view_.state.map_version = progress_.position.map_version = result.map_version;
  view_.state.published_end = published_end = end_;
  sync_id_ = {};
  published_here_ = true;
  return {};
}
// The handle FIFO has drained. A writer must resolve any pending activation, stop renewal and obtain the
// adopted EOF from MS. Release the local view only after the decision agrees with this writer.
Status BlobIo::Close() {
  if (pending_cut_) {
    // Close cannot acknowledge a lost resize reply until MS confirms the original decision.
    BlobWriterLease::Updating update(*lease_);
    return ApplyCut();
  }
  if (closed_) return {};
  if (writer_) {
    BlobWriterLease::Updating update(*lease_);
    if (activation_) {
      auto s = Activate();
      if (!s.ok()) return s;
    }
    if (progress_.unpublished && (replacement_id_.high || replacement_id_.low)) {
      auto s = ReplacePrivate();
      if (!s.ok()) return s;
    }
    if (progress_.unpublished && (prepare_id_.high || prepare_id_.low)) {
      auto s = RefillPrivate();
      if (!s.ok()) return s;
    }
    if (sync_id_.high || sync_id_.low) {
      uint64_t confirmed = 0;
      auto s = Publish(confirmed);
      if (!s.ok()) return s;
    }
    lease_->closed = true;
    WriterCloseReply reply;
    BlobDirectory::Lease charge(runtime_->memory);
    auto s = dir_.DecodeWhenReady(close_id_, Op::CloseHandle, id_, &charge, reply, progress_);
    const auto& decision = reply.decision;
    if (!s.ok()) return s;
    if (std::holds_alternative<Pending>(decision))
      return {KYTESTORE_OUTCOME_UNKNOWN, "writer close awaits fencing", failure_.cause_code};
    if (std::get<AdoptedEnd>(decision).adopted_end != end_) return {KYTESTORE_OUTCOME_UNKNOWN, "adopted end changed"};
    DispatchSeals(std::move(reply.seals), std::move(charge));
  }
  closed_ = true;
  read_map_ = {};
  active_.clear();
  tail_.clear();
  return {};
}
#else
Status BlobIo::Truncate(uint64_t) { return {KYTESTORE_UNSUPPORTED, {}}; }
Status BlobIo::PublishForFrontCut(uint64_t) { return {KYTESTORE_UNSUPPORTED, {}}; }
void BlobIo::RefreshAfterWriteFailure() noexcept {}
Status BlobIo::SyncBlobMeta(uint64_t&) { return {KYTESTORE_UNSUPPORTED, {}}; }
bool BlobIo::CoversRead(uint64_t, size_t) const { return false; }
bool BlobIo::CanBatchAppends(size_t, size_t) const { return false; }
Status BlobIo::Open(std::weak_ptr<BlobHandleState> handle) {
  return {KYTESTORE_UNSUPPORTED, "ChunkServer transport is disabled in this build"};
}
Status BlobIo::Append(std::string_view, kytestore_blob_append_result_t&) { return {KYTESTORE_UNSUPPORTED, {}}; }
Status BlobIo::Read(uint64_t, char*, size_t, size_t&, bool) { return {KYTESTORE_UNSUPPORTED, {}}; }
Status BlobIo::Close() { return {}; }
#endif
}  // namespace kytestore::blob
