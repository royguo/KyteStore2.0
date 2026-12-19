#include "blob_io.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include <bit>
#include <cstring>

#include "blob_read_batch.h"
#include "protocol/uaw_tail.h"

namespace kytestore::blob {
using kyte::meta::ReadMapInfo;
using kyte::meta::ReadSlice;
using kyte::protocol::ReadSources;

Status BlobIo::RunRecoveryRead(ReadAttempt& request, const ReadSlice& slice, ReplicaType type, EcLayout ec,
                               uint64_t local, uint64_t alternatives, char* out, const VerifiedRead* verified,
                               ReplicaReadErrors& errors) {
  using Planner = BlobRecoveryReadPlanner;
  std::array<const char*, ReadMapInfo::kMaxSlots> borrowed{};
  uint64_t verified_rows = 0;
  // Only a matching byte range from this adopted formal stripe can be borrowed from caller buffers.
  if (verified && Planner::Classify(type, slice, local) == Planner::Mode::FormalEc) {
    auto possible = ReadSources::Mask(ec.data_units) & slice.eligible_slots & ~ReadSources::Bit(slice.slot);
    for (; possible; possible &= possible - 1) {
      const auto row = std::countr_zero(possible);
      if ((borrowed[row] = verified->Row(ec, row, slice.offset, slice.length))) verified_rows |= ReadSources::Bit(row);
    }
  }
  Planner::Plan plan;
  auto status = Planner::Build(type, ec, slice, local, alternatives, verified_rows, plan);
  if (!status.ok()) {
    if (status.code == KYTESTORE_CORRUPTION) request.refresh_reason.reset();
    return status;
  }
  const auto deadline = BlobDeadline::Current();
  if (plan.mode == Planner::Mode::Replica) {
    // Try equivalent copies serially in current connection-affinity order. Reserve time for a map refresh.
    Status failure;
    Planner::Progress progress{plan.candidates};
    for (;;) {
      const auto next = Planner::Next(plan, progress, 1, false, deadline.Expired());
      if (next.action != Planner::Action::Issue) {
        if (progress.unissued) {
          errors.Observe(KYTESTORE_DEADLINE_EXCEEDED);
          return {KYTESTORE_DEADLINE_EXCEEDED, "replica read deadline before all attempts"};
        }
        return failure;
      }
      const auto slot = disks_.Prefer(slice, next.choices);
      const auto remaining = deadline.Remaining();
      BlobDeadline attempt(deadline.Capped((remaining - remaining / 8) / std::popcount(progress.unissued)));
      progress.unissued &= ~ReadSources::Bit(slot);
      bool cooling = false;
      const auto range = plan.Range(slot);
      const auto source = slice.Source(slot);
      auto s = disks_.Read(id_, source, range.offset, out, range.length, request.probe, cooling, request.slots.get(),
                           CacheRevision(request.view, slice, range.offset, range.length));
      if (s.ok()) {
        runtime_->metrics.Served(BlobMetrics::Alternate);
        return {};
      }
      request.Observe(source, range.offset, range.length, s, cooling);
      errors.Observe(s.code, cooling);
      failure = std::move(s);
    }
  }
  const auto remaining = deadline.Remaining();
  BlobDeadline recovery(request.refreshed ? deadline : deadline.Capped(remaining - remaining / 4));
  status = ReadEcSources(request, slice, plan, local, out, borrowed);
  if (status.ok()) runtime_->metrics.Served(plan.tail ? BlobMetrics::EcTail : BlobMetrics::EcFull);
  return status;
}

Status BlobIo::ReadEcSources(ReadAttempt& request, const ReadSlice& slice, const BlobRecoveryReadPlanner::Plan& plan,
                             uint64_t local, char* out, std::span<const char* const> borrowed) {
  using Planner = BlobRecoveryReadPlanner;
  const auto ec = plan.ec;
  const size_t k = ec.data_units, p = ec.parity_units, packet = ec.stripe_size_bytes / k;
  const auto used = plan.tail ? plan.tail->protected_end - plan.tail->parity_prefix : 0;
  const auto zero_rows = plan.tail ? std::popcount(plan.local_rows) : 0;
  memory::InstanceBudget::Lease charge(runtime_->memory);
  if (!charge.TryGrow(sizeof(BlobReadBatch) + (k + p) * 1280 + used + zero_rows * packet + 4096))
    return {KYTESTORE_OUT_OF_MEMORY, "EC read workspace reservation exhausted"};
  if (!request.TryLimitRpcs(std::min(disks_.RpcLimit(), BlobReadPlanner::kDefaults.parallelism)))
    return {KYTESTORE_OUT_OF_MEMORY, "EC donor window reservation exhausted"};
  auto batch = std::make_shared<BlobReadBatch>(runtime_, id_, slice, ec, plan.tail != nullptr, request.probe,
                                               std::move(charge), request.slots);
  std::vector<std::string> pieces(k + p);
  std::vector<uint16_t> rows;
  rows.reserve(k + p);
  for (auto bits = plan.local_rows; bits; bits &= bits - 1) {
    const auto row = std::countr_zero(bits);
    rows.push_back(row);
    if (plan.tail) pieces[row].resize(packet, 0);
  }
  // Freeze the affinity order and copy source identities before launching any worker. Late replies own only
  // batch storage and RPC credits. The caller buffers and adopted map stay on the coordinator.
  for (auto sources = plan.candidates; sources;) {
    const auto slot = disks_.Prefer(slice, sources);
    sources &= ~ReadSources::Bit(slot);
    batch->Add(slice, plan.Range(slot));
  }
  const auto deadline = BlobDeadline::Current();
  Planner::Progress progress{plan.candidates, 0, rows.size()};
  Status failure{KYTESTORE_UNAVAILABLE, "insufficient verified decoding sources"};
  bool spare_due = false;
  for (;;) {
    const auto [action, choices] = Planner::Next(plan, progress, request.slots->Limit(), spare_due, deadline.Expired());
    if (action == Planner::Action::Issue) {
      progress.unissued &= ~ReadSources::Bit(batch->SubmitPreferred(choices));
      ++progress.pending;
      spare_due = false;
      continue;
    }
    if (action == Planner::Action::Wait || action == Planner::Action::WaitForSpare) {
      BlobReadBatch::Reply reply;
      const bool hedge = action == Planner::Action::WaitForSpare;
      if (!batch->Next(reply, hedge ? Planner::kSpareDelayUs : UINT64_MAX)) {
        spare_due = hedge;
        continue;
      }
      --progress.pending;
      const auto& input = batch->Source(reply.index);
      if (reply.status.ok()) {
        rows.push_back(input.row);
        pieces[input.row] = std::move(reply.bytes);
        progress.verified = rows.size();
      } else {
        request.Observe(slice.Source(input.slot), input.offset, input.length, reply.status, reply.cooling);
        if (failure.code == KYTESTORE_UNAVAILABLE || ReadSources::Stale(reply.status.code) ||
            ReadSources::IntegrityError(reply.status.code))
          failure = std::move(reply.status);
      }
      continue;
    }
    if (action != Planner::Action::UseVerified) {
      batch->Finish();
      if (progress.rejected_at)
        failure = {KYTESTORE_CRC_FAILED, "no UAW source combination matched the adopted digest"};
      return action == Planner::Action::Expired ? Status{KYTESTORE_DEADLINE_EXCEEDED, {}, failure.code} : failure;
    }
    if (!plan.tail) break;
    // Only a match against the adopted digest publishes tail bytes. A mismatch rejects the combination and
    // another independent row can prove a different combination against the same decision.
    std::string restored;
    auto s = kyte::protocol::UawTail::RestoreWithNewest(*plan.tail, ec, pieces, rows, zero_rows, deadline, restored);
    if (s.code == KYTESTORE_CRC_FAILED) {
      runtime_->metrics.DigestMismatch();
      progress.rejected_at = rows.size();
      continue;
    }
    batch->Finish();
    if (s.ok())
      std::memcpy(out, restored.data() + (local - plan.tail->parity_prefix), slice.length);
    else if (progress.rejected_at && s.code == KYTESTORE_DEADLINE_EXCEEDED && !s.cause_code)
      s.cause_code = KYTESTORE_CRC_FAILED;
    return {s.code, std::move(s.message), s.cause_code};
  }
  batch->Finish();
  kyte::protocol::RsDecoder codec;
  if (!codec.Prepare(k, p, rows, slice.slot)) return request.InvalidMapping("invalid decoding rows");
  std::memset(out, 0, slice.length);
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto row = rows[i];
    const auto* input = plan.local_rows & ReadSources::Bit(row) ? borrowed[row] : pieces[row].data();
    codec.Accumulate(i, reinterpret_cast<const uint8_t*>(input), reinterpret_cast<uint8_t*>(out), slice.length);
  }
  return {};
}
}  // namespace kytestore::blob
#endif
