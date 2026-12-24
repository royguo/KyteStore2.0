#include "blob_io.h"

namespace kytestore::blob {
using namespace kyte::meta;

Status BlobRuntime::Truncate(BlobId id, uint64_t end) {
  ResizeReply<AdoptedEnd> reply;
  BlobDirectory::Lease charge(memory);
  BlobDirectory::TruncateAttempt operation;
  return directory.Truncate(id, end, nullptr, operation, reply, charge);
}

Status BlobRuntime::FTruncate(BlobId id, uint64_t before, uint64_t& first) {
  return directory.FTruncate(id, before, first);
}

#ifdef KYTE_BLOB_DATA_CLIENT
Status BlobIo::PublishForFrontCut(uint64_t before) {
  // MS rejected a boundary beyond its visible EOF. Publish only if this writer actually holds the missing prefix.
  if (closed_ || lease_->closed) return {KYTESTORE_CLOSED, {}};
  if (before > end_ || before <= view_.state.published_end)
    return {KYTESTORE_OUT_OF_RANGE, "front truncation beyond published EOF"};
  uint64_t published = 0;
  return SyncBlobMeta(published);
}

Status BlobIo::Truncate(uint64_t end) {
  // The handle FIFO has drained earlier Appends. While this call owns it no later request can use our receipts.
  BlobWriterLease::Updating update(*lease_);
  if (pending_cut_)
    return end == pending_cut_->end ? ApplyCut() : Status{KYTESTORE_BUSY, "another tail cut awaits its decision"};
  if (closed_ || lease_->closed) return {KYTESTORE_CLOSED, {}};
  const bool clean = !progress_.outcome_unknown && !activation_ && !write_route_stale_ && !prepare_id_.high &&
                     !prepare_id_.low && !replacement_id_.high && !replacement_id_.low && CheckLease().ok();
  if (!clean) {
    // Losing ownership or an ambiguous data request requires MS to decide against the physical writer.
    pending_cut_ = TailCut{end, false};
    return ApplyCut();
  }
  if (view_.state.replica_type == ReplicaType::EcAw && end % view_.state.ec.stripe_size_bytes)
    return {KYTESTORE_INVALID_ARGUMENT, "aligned EC truncation requires a stripe boundary"};
  if (end < view_.state.first_valid_offset || end > end_) return {KYTESTORE_OUT_OF_RANGE, "outside writer extent"};
  if (end == end_) {
    uint64_t published = 0;
    return Publish(published);
  }
  if (sync_id_.high || sync_id_.low) {
    uint64_t published = 0;
    if (auto s = Publish(published); !s.ok()) return s;
  }
  pending_cut_ = TailCut{end, true};
  return ApplyCut();
}

Status BlobIo::ApplyCut() {
  auto& cut = *pending_cut_;
  const auto end = cut.end;
  ResizeReply<AdoptedEnd> reply;
  BlobDirectory::Lease charge(runtime_->memory);
  auto s = dir_.Truncate(id_, end, cut.surrender ? &progress_ : nullptr, cut.attempt, reply, charge);
  if (!s.ok()) {
    // The cut may have committed. No subsequent Append may succeed on the old physical instances.
    if (s.code == KYTESTORE_OUTCOME_UNKNOWN) lease_->closed = closed_ = true;
    if (!closed_) pending_cut_.reset();  // A definite initial rejection leaves this writer usable.
    return s;
  }
  pending_cut_.reset();
  lease_->closed = closed_ = true;
  auto seals = charge.Sibling();
  if (seals.TryGrow(reply.seals.capacity() * sizeof(GroupSealNotice)))
    DispatchSeals(std::move(reply.seals), std::move(seals), end);
  return {};
}

#endif
}  // namespace kytestore::blob
