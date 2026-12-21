#include "blob_io.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include <bit>

#include "metaserver/blob_validation.h"
#include "protocol/read_sources.h"

namespace kytestore::blob {
using namespace kyte::meta;
using kyte::protocol::ReadSources;

bool BlobIo::ReadAttempt::ReserveFaults() {
  if (faults.capacity()) return true;
  auto reservation = charge.Sibling();
  constexpr size_t per_fault = sizeof(Fault) + KYTESTORE_NODE_ID_MAX + KYTESTORE_DISK_ID_MAX + 64;
  if (!reservation.TryGrow(ReadMapInfo::kMaxSlots * per_fault)) return false;
  faults.reserve(ReadMapInfo::kMaxSlots);
  charge = std::move(reservation);
  return true;
}
void BlobIo::ReadAttempt::Fork(const ReadAttempt& parent) {
  view = parent.view;
  charge = parent.charge.Sibling();
  slots = parent.slots;
  refreshed = parent.refreshed;
  if (!parent.faults.empty() && ReserveFaults()) {
    faults.assign(parent.faults.begin(), parent.faults.end());
    inherited = faults.size();
  }
}
void BlobIo::ReadAttempt::Merge(ReadAttempt& child) {
  if (child.refresh_reason && (!refresh_reason || child.refresh_reason == BlobMetrics::StaleSource))
    refresh_reason = child.refresh_reason;
  if (child.faults.size() == child.inherited || !ReserveFaults()) return;
  const auto count = std::min<size_t>(ReadMapInfo::kMaxSlots - faults.size(), child.faults.size() - child.inherited);
  auto start = child.faults.begin() + child.inherited;
  faults.insert(faults.end(), std::make_move_iterator(start), std::make_move_iterator(start + count));
}

uint64_t BlobIo::ReadAttempt::Eligible(const ReadSlice& slice, unsigned count, EcLayout ec,
                                       ReplicaReadErrors* errors) const {
  auto mask = slice.eligible_slots & ReadSources::Mask(count);
  if (faults.empty()) return mask;
  for (auto bits = mask; bits; bits &= bits - 1) {
    const auto slot = std::countr_zero(bits);
    const auto source = slice.Source(slot);
    const bool redo = slice.tail && slot >= ec.data_units + ec.parity_units;
    const auto start = redo ? slice.tail->redo_start : slice.offset;
    const auto end = redo ? slice.tail->redo_end : start + slice.length;
    for (const auto& f : faults) {
      if (f.disk != source.target) continue;
      const bool same_unit = f.chunk == source.id && f.uid == source.uid;
      const bool overlaps = start < f.offset + f.length && f.offset < end;
      const auto scope = ReadSources::Scope(f.code);
      if (scope == ReadSources::FaultScope::Disk
              ? (!refreshed || same_unit)
              : same_unit && (scope == ReadSources::FaultScope::Instance || overlaps)) {
        // Include a failed direct MultiPRead or earlier probe only while it excludes this copy.
        // A new physical binding after a refresh must get an independent decision.
        if (errors) errors->Observe(f.code);
        mask &= ~ReadSources::Bit(slot);
        break;
      }
    }
  }
  return mask;
}

void BlobIo::ReadAttempt::Observe(const ReadSlice::Unit& unit, uint64_t offset, uint64_t length, const Status& s,
                                  bool cooling) {
  if (!ReadSources::SourceFailure(s.code) || s.cause_code == KYTESTORE_BUSY) {
    // The SDK could not try this route, so a different map cannot explain the failure.
    refresh_reason.reset();
    return;
  }
  if (refresh_reason && ReadSources::Stale(s.code)) refresh_reason = BlobMetrics::StaleSource;
  if (cooling) {
    skipped = true;
    return;
  }
  if (faults.size() < ReadMapInfo::kMaxSlots && ReserveFaults())
    faults.push_back({unit.target, unit.id, unit.uid, offset, length, s.code});
}

Status BlobIo::ReadSliceData(ReadAttempt& request, const ReadSlice& slice, ReplicaType type, EcLayout ec, size_t count,
                             uint64_t local, char* out, const VerifiedRead* verified) {
  const auto deadline = BlobDeadline::Current();
  ReplicaReadErrors errors;
  const bool replica = type == ReplicaType::Replica;
  const uint64_t eligible_slots = request.Eligible(slice, count, ec, replica ? &errors : nullptr);
  if (!eligible_slots) return errors.Finish({KYTESTORE_UNAVAILABLE, "no eligible source for the requested extent"});
  unsigned primary = slice.slot;
  if (!BlobValidation::IsEc(type)) {
    const bool spread = replica && !writer_ && slice.length >= BlobReadPlanner::kBulkReadBytes &&
                        !std::has_single_bit(eligible_slots) && !disks_.HasCoolingDisks();
    primary = spread ? BlobReadPlanner::BulkReplica(eligible_slots, disks_.ReadAffinity(), slice.group_id, slice.offset)
                     : disks_.Prefer(slice, eligible_slots);
  }
  const uint64_t alternatives = eligible_slots & ~ReadSources::Bit(primary);
  Status first;
  const bool tried_primary = eligible_slots & ReadSources::Bit(primary);
  if (tried_primary) {
    const auto direct = BlobReadPlanner::SourceBudget(deadline.Remaining(), alternatives != 0, request.refreshed);
    BlobDeadline attempt(deadline.Capped(direct));
    bool cooling = false;
    const auto source = slice.Source(primary);
    first = disks_.Read(id_, source, slice.offset, out, slice.length, request.probe, cooling, request.slots.get(),
                        CacheRevision(request.view, slice, slice.offset, slice.length));
    if (first.ok()) {
      runtime_->metrics.Served(BlobMetrics::Direct);
      return {};
    }
    request.Observe(source, slice.offset, slice.length, first, cooling);
    if (replica) errors.Observe(first.code, cooling);
    if (!alternatives || deadline.Expired()) {
      if (!replica) return first;
      if (alternatives) errors.Observe(KYTESTORE_DEADLINE_EXCEEDED);
      return errors.Finish(std::move(first));
    }
  } else if (deadline.Expired()) {
    return {KYTESTORE_UNAVAILABLE, "primary does not cover the adopted extent"};
  }
  auto result = RunRecoveryRead(request, slice, type, ec, local, alternatives, out, verified, errors);
  if (replica && !result.ok()) return errors.Finish(std::move(result));
  // An exhausted source set adds no diagnostic information to a real primary error.
  if (result.code == KYTESTORE_UNAVAILABLE && tried_primary) return first;
  return result;
}
}  // namespace kytestore::blob
#endif
