#include "metaserver/service.h"

#include <algorithm>
#include <stdexcept>

#include "client/operation_receipt.h"
#include "metaserver/record_format.h"
#include "protocol/uaw_redo.h"

namespace kyte::meta {
unsigned ServiceOptions::PhysicalDepth() const noexcept {
#ifdef KYTE_META_PHOTON
  return physical_max_inflight;
#else
  return std::min(physical_max_inflight, 32U);
#endif
}
bool ServiceOptions::Valid() const {
  return grant_placement.Valid() && writer_group_window <= GroupGrant::kMaxWindow && physical_max_inflight &&
         physical_max_inflight <= kMaxPhysicalInflight && physical_claim_workers &&
         physical_claim_workers <= GroupClaimPolicy::kBuckets && session_lease_us && claim_lease_us && unit_capacity &&
         unit_capacity <= UINT64_MAX / ReadMapInfo::kMaxSlots &&
         (!enable_uaw || redo_capacity > protocol::UawRedo::kBytes) && missing_chunk_grace_us && page_size &&
         page_size <= 256 && id_batch_size && id_low_watermark < id_batch_size && placement_refresh_us &&
         placement_refresh_us <= kMaxPlacementRefreshUs && creation_probe_max_attempts;
}
Service::Service(uint64_t cluster_id, MetadataStore& store, coordinator::Membership& coordinators,
                 ChunkControlClient& chunks, ServiceOptions options)
    : store_(store),
      gc_(store),
      coordinators_(coordinators),
      chunks_(chunks),
      executor_(chunks),
      cluster_id_(cluster_id),
      options_(options),
      placement_(coordinators, options.placement_refresh_us),
      ids_(store, cluster_id, options.id_batch_size, options.id_low_watermark),
      read_maps_(options.read_map_cache_bytes) {}

Status Service::ValidateCall(const Call& call) const {
  if (!cluster_id_ || !options_.Valid()) return {KYTESTORE_INVALID_ARGUMENT, "invalid service options"};
  if (call.cluster_id != cluster_id_)
    return {KYTESTORE_CLUSTER_MISMATCH, "metadata request belongs to another cluster"};
  if (!call.timeout_us) return {KYTESTORE_DEADLINE_EXCEEDED, "expired call budget"};
  return {};
}
Status Service::StoreResult(const Call& call, Status status) {
  if (call.reply_hint && (status.code == KYTESTORE_BUSY || status.code == KYTESTORE_UNAVAILABLE ||
                          status.code == KYTESTORE_OUTCOME_UNKNOWN))
    call.reply_hint->scope = control::FailureScope::Dependency;
  return status;
}
Status Service::Transact(const Call& call, Access access, const std::function<Status(Transaction&)>& fn) {
  if (auto invalid = ValidateCall(call); !invalid.ok()) return invalid;
  try {
    Status status;
    if (access == Access::WriterPublication)
      status = store_.RunWriterPublication(call, fn);
    else if (access == Access::UnitReceipts)
      status = store_.RunUnitReceipts(call, fn);
    else if (access == Access::CatalogMaintenance)
      status = store_.RunCatalogMaintenance(call, fn);
    else if (access == Access::WorkResult)
      status = store_.RunWorkResult(call, fn);
    else if (access == Access::ClaimWork)
      status = store_.RunWorkClaim(call, fn);
    else if (access == Access::ReadMap)
      status = store_.ReadMapSnapshot(call, fn);
    else
      status = store_.Run(call, access == Access::Write, fn);
    return StoreResult(call, std::move(status));
  } catch (const StoreFailure& error) {
    return error.status;
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, "metadata transaction allocation failed"};
  } catch (const std::overflow_error& e) {
    return {KYTESTORE_METADATA_LIMIT_EXCEEDED, e.what()};
  }
}
Status Service::AcquireOperationIssuer(const Call& call, uint64_t& issuer) {
  issuer = 0;
  if (auto status = ValidateCall(call); !status.ok()) return status;
  return StoreResult(call, ids_.WaitNext(IdKind::OperationIssuer, 1, v2::local::IoDeadline(call.timeout_us), issuer));
}
StoreKey StoreKey::Operation(uint64_t scope, OperationId id) {
  StoreKey key{Table::Operation, scope, id.high};
  RecordFormat::Ordered(key.name, id.low);
  return key;
}
// Fresh calls insert the final receipt once. A collision rolls back speculative catalog writes before
// reading the winning decision. Pending state machines resume under serializable isolation.
Status Service::ChangeState(const Mutation& m, MutationMethod method, uint64_t scope, const Arguments& args,
                            Change& out, const Action& action, const Before& before, const ReadInputs& inputs,
                            WriterGuard guard) {
  if (!m.operation_id.high && !m.operation_id.low) return {KYTESTORE_INVALID_ARGUMENT, "missing operation ID"};
  const auto key = StoreKey::Operation(scope, m.operation_id);
  const auto digest = args.Hash();
  bool replayed = false;
  Status decision;
  auto replay = [&](Transaction& tx) -> Status {
    const auto* record = tx.Get<OperationRecord>(key);
    if (!record) return {};
    if (auto check = record->CheckReplay(method, digest); !check.ok()) return check;
    const auto* result = std::get_if<CompletedOperation>(&record->state);
    if (method == MutationMethod::CreateSession) {
      if (!result) return {KYTESTORE_CORRUPTION, "unfinished CreateSession receipt"};
      if (result->status.ok()) {
        const auto* lease = std::get_if<SessionLease>(&result->value);
        if (!lease || lease->cluster_id != cluster_id_ || !lease->session_id)
          return {KYTESTORE_CORRUPTION, "invalid lease in CreateSession receipt"};
      }
    }
    if (result) {
      replayed = true;
      decision = result->status;
      out.value = result->value;
      if (auto* lease = std::get_if<SessionLease>(&out.value)) {
        const auto* session = tx.Get<SessionRecord>({Table::Session, lease->session_id});
        lease->remaining_lease_us =
            session && !session->closed && session->expires > tx.NowMicros() ? session->expires - tx.NowMicros() : 0;
      }
    } else if (method == MutationMethod::RenameBlob && std::holds_alternative<Pending>(record->state)) {
      // Both names already moved at commit. A later publication may even have reused the source.
      // Only the displaced writer's fence can finish this receipt.
      replayed = true;
      decision = {};
      out.pending = true;
    }
    return {};
  };
  const auto eligible = [&](Transaction& tx) {
    const auto* blob = tx.Get<BlobRecord>({Table::Blob, scope});
    return blob && guard(tx, *blob);
  };
  const v2::local::IoDeadline deadline(m.call.timeout_us);
  // Once the failed attempt has released its transaction, resolve only a committed
  // decision. A miss preserves the original failure without retrying the action.
  const auto replay_after_failure = [&](Status failure) {
    auto lookup = m.call;
    lookup.timeout_us = deadline.Remaining();
    replayed = false;
    out = {};
    auto checked = Transact(lookup, Access::Read, replay);
    if (!checked.ok()) return checked;
    if (!replayed) return failure;
    if (lookup.reply_hint) *lookup.reply_hint = {control::FailureScope::Request, control::Execution::OperationDecided};
    return decision;
  };
  auto call = m.call;
  if (before) {
    // Placement is advisory. A dependency failure must not hide a previously committed result.
    auto s = Transact(call, guard ? Access::ReadMap : Access::Read, [&](Transaction& tx) {
      auto result = inputs ? inputs(tx) : Status{};
      if (!result.ok() || (guard && !eligible(tx))) {
        guard = nullptr;
        auto previous = replay(tx);
        if (!previous.ok() || replayed) return previous;
      }
      return result;
    });
    if (s.ok() && replayed) {
      if (m.call.reply_hint) m.call.reply_hint->execution = control::Execution::OperationDecided;
      return decision;
    }
    if (s.ok()) s = before();
    if (!s.ok()) return replay_after_failure(std::move(s));
  }
  const bool publication = guard || method == MutationMethod::CreateSession || method == MutationMethod::CloseSession;
  bool fallback = false;
  bool deferred = false;
  call.timeout_us = deadline.Remaining();
  call.reply_hint = nullptr;
  auto fast = Transact(call, publication ? Access::WriterPublication : Access::Write, [&](Transaction& tx) -> Status {
    out = {};
    fallback = false;
    deferred = false;
    replayed = false;
    tx.PrepareDecision(key);
    if (!guard || eligible(tx)) {
      decision = action(tx, out);
      if (decision.code == KYTESTORE_CANCELLED) {
        // Placement or an ID refill runs outside this transaction. On a delayed retry, return the
        // existing decision before calling an unavailable dependency. Abort all tentative effects.
        auto previous = replay(tx);
        if (!previous.ok()) return previous;
        deferred = true;
        return {KYTESTORE_CANCELLED, "deferred catalog work"};
      }
      if (decision.ok() && !out.pending &&
          tx.InsertDecision(key, OperationRecord{method, digest, CompletedOperation{decision, out.value}}))
        return {};
    }
    // No business effect is visible on this return. A stale guard, pending job, or rejection can be
    // the result of replaying an already successful mutation. Resolve it on the original key.
    fallback = true;
    return {KYTESTORE_BUSY, "resolve existing or pending catalog decision"};
  });
  if (deferred && fast.code == KYTESTORE_CANCELLED) {
    if (replayed && m.call.reply_hint) m.call.reply_hint->execution = control::Execution::OperationDecided;
    return decision;
  }
  if (!fallback || fast.code != KYTESTORE_BUSY) {
    if (fast.ok() && m.call.reply_hint) m.call.reply_hint->execution = control::Execution::OperationDecided;
    return StoreResult(m.call, std::move(fast));
  }
  // Only an exhausted Session allocation returned by the action takes this path.
  // A storage failure or uncertain commit has already escaped above.
  if (method == MutationMethod::CreateSession && decision.code == KYTESTORE_METADATA_LIMIT_EXCEEDED)
    return replay_after_failure(std::move(decision));
  auto apply = [&](Transaction& tx) -> Status {
    out = {};  // Discard unpublished outputs, including Close hints, on a transaction retry.
    replayed = false;
    OperationRecord record{method, digest, Pending{1000}};
    auto checked = replay(tx);
    if (!checked.ok() || replayed) return checked;
    decision = action(tx, out);
    if (!decision.ok()) {
      // A definitive business rejection can be replayed even after names or mappings change.
      if (!control::CanRecordRejection(decision.code)) return decision;
      tx.DiscardWrites();
      out = {};
    }
    if (!out.pending) record.state = CompletedOperation{decision, out.value};
    tx.Put(key, std::move(record));
    if (out.pending && scope) {
      auto* current = tx.Get<BlobRecord>({Table::Blob, out.fence_blob ? out.fence_blob : scope});
      if (current && current->pending == key) {
        auto b = *current;
        FinishPending(tx, b);
        if (!b.pending) {
          out.pending = false;
          return replay(tx);
        }
      }
    }
    return {};
  };
  call = m.call;
  call.timeout_us = deadline.Remaining();
  auto s = Transact(call, Access::Write, apply);
  if (s.ok() && !out.pending && m.call.reply_hint) m.call.reply_hint->execution = control::Execution::OperationDecided;
  return s.ok() ? decision : s;
}
Status Service::QueryOperation(const Call& c, const OperationQuery& q, OperationState& out) {
  out = OperationNotRecorded{};
  if ((!q.operation_id.high && !q.operation_id.low) || q.method == MutationMethod::Unknown ||
      (q.blob && (q.blob->high != cluster_id_ || !q.blob->low)))
    return {KYTESTORE_INVALID_ARGUMENT, "invalid operation query"};
  OperationState result;
  auto s = Transact(c, Access::Read, [&](Transaction& tx) -> Status {
    const auto* record = tx.Get<OperationRecord>(StoreKey::Operation(q.blob ? q.blob->low : 0, q.operation_id));
    if (!record) return {};
    if (auto check = record->CheckReplay(q.method, q.arguments_digest); !check.ok()) return check;
    result = record->state;
    return {};
  });
  if (s.ok()) out = std::move(result);
  return s;
}
Status Service::CheckBlobId(BlobId id) const {
  if (id.high != cluster_id_ || !id.low) return {KYTESTORE_INVALID_ARGUMENT, "invalid BlobId"};
  return {};
}

static Status CheckBlobRow(BlobId id, const BlobRecord* row) {
  if (!row || row->deleted) return {KYTESTORE_NOT_FOUND, "blob does not exist"};
  if (row->state.blob.high != id.high || row->state.blob.low != id.low)
    return {KYTESTORE_CORRUPTION, "Blob record belongs to a different identity"};
  return {};
}

Status Service::Load(Transaction& tx, BlobId id, BlobRecord& b) const {
  if (auto s = CheckBlobId(id); !s.ok()) return s;
  auto* row = tx.Get<BlobRecord>({Table::Blob, id.low});
  if (auto s = CheckBlobRow(id, row); !s.ok()) return s;
  b = *row;
  return {};
}

// A guarded point read can answer only questions settled by the Blob alone. On an active tail the
// caller discards this snapshot and reads both Blob and Group again in one transaction.
std::optional<Status> Service::TryReadBlob(const Call& c, BlobId id, BlobRecord& blob) const try {
  if (!store_.PreferPointReads() ||
      active_tails_[id.low % active_tails_.size()].load(std::memory_order_relaxed) == id.low)
    return std::nullopt;
  if (auto s = ValidateCall(c); !s.ok()) return s;
  if (auto s = CheckBlobId(id); !s.ok()) return s;
  std::optional<StoreRow> row;
  auto s = store_.ReadOne(c, {Table::Blob, id.low}, row);
  if (!s.ok()) return StoreResult(c, std::move(s));
  auto* record = row ? std::get_if<BlobRecord>(&*row) : nullptr;
  if (row && !record) return Status{KYTESTORE_CORRUPTION, "unexpected Blob record type"};
  if (auto check = CheckBlobRow(id, record); !check.ok()) return check;
  if (record->active) return std::nullopt;
  blob = std::move(*record);
  return Status{};
} catch (const StoreFailure& failure) {
  return StoreResult(c, failure.status);
} catch (const std::bad_alloc&) {
  return Status{KYTESTORE_OUT_OF_MEMORY, "metadata point read allocation failed"};
}

void Service::RememberTail(BlobId id, bool active) {
  if (!store_.PreferPointReads()) return;
  auto& slot = active_tails_[id.low % active_tails_.size()];
  if (active)
    slot.store(id.low, std::memory_order_relaxed);
  else if (slot.load(std::memory_order_relaxed) == id.low)
    slot.compare_exchange_strong(id.low, 0, std::memory_order_relaxed);
}
void Service::Save(Transaction& tx, const BlobRecord& b) { tx.Put({Table::Blob, b.state.blob.low}, b); }
void Service::Save(Transaction& tx, const GroupRecord& g) { tx.Put({Table::Group, g.chunk.plan.key.chunk_id}, g); }
GroupRecord Service::Group(Transaction& tx, uint64_t id) { return tx.Required<GroupRecord>({Table::Group, id}); }
bool Service::Live(Transaction& tx, uint64_t id) {
  auto* s = tx.Get<SessionRecord>({Table::Session, id});
  return s && !s->closed && s->expires > tx.NowMicros();
}
Status Service::CreateSession(const Mutation& m, std::string_view instance, SessionLease& out) {
  return Decide(m, MutationMethod::CreateSession, 0, Arguments().Add(instance), out,
                [&](Transaction& tx, Change& change) -> Status {
                  if (instance.empty()) return {KYTESTORE_INVALID_ARGUMENT, "empty client instance"};
                  uint64_t session;
                  try {
                    session = ids_.TakeInTransaction(tx, IdKind::Session);
                  } catch (const StoreFailure& failure) {
                    // A peer may have committed this operation with the final Session ID.
                    if (failure.status.code != KYTESTORE_METADATA_LIMIT_EXCEEDED) throw;
                    return failure.status;
                  }
                  if (options_.session_lease_us > UINT64_MAX - tx.NowMicros())
                    return {KYTESTORE_INVALID_ARGUMENT, "lease overflow"};
                  const auto expires = tx.NowMicros() + options_.session_lease_us;
                  tx.Put({Table::Session, session}, SessionRecord{expires});
                  tx.Put({Table::SessionExpiry, expires, session}, uint64_t{0});
                  change.value = SessionLease{cluster_id_, session, 0, options_.session_lease_us};
                  return {};
                });
}
Status Service::RenewSession(const Call& c, BlobId blob, uint64_t id, uint64_t sn, SessionLease& out) {
  out = {};
  SessionLease lease;
  auto s = Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    if (!sn) return {KYTESTORE_INVALID_ARGUMENT, "zero renewal sequence"};
    // Serialize the grant with final name removal. Another Blob can continue using the same session.
    if (blob.high != cluster_id_ || !blob.low) return {KYTESTORE_INVALID_ARGUMENT, "invalid BlobId"};
    const auto* owner = tx.Get<BlobRecord>({Table::Blob, blob.low});
    if (!owner || owner->deleted) return {KYTESTORE_NOT_FOUND, "blob does not exist"};
    if (owner->private_writer && owner->owner == id && (owner->pending || owner->recovering))
      return {KYTESTORE_CONFLICT, "private writer is being fenced"};
    if (!Live(tx, id)) return {KYTESTORE_NOT_FOUND, "inactive session"};
    auto record = tx.Required<SessionRecord>({Table::Session, id});
    if (sn < record.renew_sn) return {KYTESTORE_CONFLICT, "stale renewal sequence"};
    if (sn > record.renew_sn) {
      if (options_.session_lease_us > UINT64_MAX - tx.NowMicros())
        return {KYTESTORE_INVALID_ARGUMENT, "lease overflow"};
      const StoreKey previous{Table::SessionExpiry, record.expires, id};
      record.renew_sn = sn;
      record.expires = tx.NowMicros() + options_.session_lease_us;
      tx.Put({Table::Session, id}, record);
      tx.RescheduleCatalog(previous, {Table::SessionExpiry, record.expires, id}, 0);
    }
    lease = {cluster_id_, id, sn, record.expires - tx.NowMicros()};
    return {};
  });
  if (s.ok()) out = lease;
  return s;
}
void Service::EndSession(Transaction& tx, uint64_t id, const SessionRecord& session) {
  if (session.closed || tx.CloseIdleSession(id, session)) return;
  auto closed = session;
  closed.closed = true;
  tx.Put({Table::Session, id}, closed);
  tx.RescheduleCatalog({Table::SessionExpiry, closed.expires, id}, {Table::SessionExpiry, tx.NowMicros(), id}, 0);
}
Status Service::CloseSession(const Mutation& m, uint64_t id) {
  std::monostate ignored;
  return Decide(m, MutationMethod::CloseSession, 0, Arguments().Add(id), ignored,
                [&](Transaction& tx, Change&) -> Status {
                  const auto* session = tx.Get<SessionRecord>({Table::Session, id});
                  if (!session) return {KYTESTORE_NOT_FOUND, "unknown session"};
                  EndSession(tx, id, *session);
                  return {};
                });
}
}  // namespace kyte::meta
