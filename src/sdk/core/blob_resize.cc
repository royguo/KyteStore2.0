#include "blob_io.h"
#include "common/log.h"

namespace kytestore::blob {
using namespace kyte::meta;

Status BlobRuntime::Truncate(BlobId id, uint64_t end) {
  ResizeReply<AdoptedEnd> reply;
  BlobDirectory::Lease charge(memory);
  BlobDirectory::TruncateAttempt operation;
  auto s = directory.Truncate(id, end, nullptr, operation, reply, charge);
  if (s.ok()) DeliverReleased(id, std::move(reply.release), std::move(charge));
  return s;
}

Status BlobRuntime::FTruncate(BlobId id, uint64_t before, uint64_t& first) {
  RangeRelease release;
  BlobDirectory::Lease charge(memory);
  auto s = directory.FTruncate(id, before, first, release, charge);
  if (s.ok()) DeliverReleased(id, std::move(release), std::move(charge));
  return s;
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
  runtime_->DeliverReleased(id_, std::move(reply.release), std::move(charge));
  return {};
}

void BlobRuntime::DeliverReleased(BlobId id, RangeRelease release, BlobDirectory::Lease charge) noexcept {
  if (release.units.empty()) return;
  // Move the bounded, already charged MS reply off the public call. Missing hints or a lost packet leave
  // the same durable MS cleanup in place. Never manufacture a physical delete from a cached Blob offset.
  try {
    auto runtime = shared_from_this();
    BlobExecutor::Requests().Post(
        runtime, [runtime, id, release = std::move(release), charge = std::move(charge)](bool started) mutable {
          if (!started) return;
          try {
            BlobDeadline deadline(BlobDeadline::Deadline(runtime->directory.TimeoutUs()));
            std::atomic<size_t> next{0};
            BlobExecutor::Parallel(
                runtime, std::min<size_t>(BlobExecutor::kUnitWorkers, release.units.size()), [&](size_t) -> Status {
                  for (size_t i; (i = next.fetch_add(1, std::memory_order_relaxed)) < release.units.size() &&
                                 !BlobDeadline::Current().Expired();) {
                    const auto& unit = release.units[i];
                    const auto s = runtime->disks.NotifyDelete(id, unit);
                    if (!s.ok())
                      LOG_EVERY_N_SECONDS(
                          WARNING, 30, (logging::Fields{unit.uid, unit.target.node_id, unit.target.disk_id}),
                          "range_delete_deferred blob=%llu chunk=%llu code=%s", (unsigned long long)id.low,
                          (unsigned long long)unit.chunk, kytestore_status_label(s.code));
                  }
                  return {};
                });
          } catch (...) {
            LOG_EVERY_N_SECONDS(WARNING, 30, "range_delete_deferred blob=%llu", (unsigned long long)id.low);
          }
        });
  } catch (...) {
    // Publication already succeeded and MS retains the original bindings for retry.
  }
}
#else
void BlobRuntime::DeliverReleased(BlobId, RangeRelease, BlobDirectory::Lease) noexcept {}
#endif
}  // namespace kytestore::blob
