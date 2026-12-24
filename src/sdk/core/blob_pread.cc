#include "blob_io.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include "common/log.h"
#include "metaserver/blob_validation.h"

namespace kytestore::blob {
using namespace kyte::meta;

Status BlobIo::WriterSlice(uint64_t at, uint64_t length, ReadSlice& slice, bool fetch) {
  const ChunkPlan* plan = nullptr;
  uint64_t mapped = 0;
  const UawProgress* tail_proof = nullptr;
  auto find = [&](const ChunkPlan& p, uint64_t n, const std::optional<UawProgress>& proof, uint64_t mask) {
    if (at >= p.blob_start && at - p.blob_start < n) {
      plan = &p;
      mapped = n;
      tail_proof = proof ? &*proof : nullptr;
      slice.eligible_slots = mask;
    }
  };
  if (progress_.tail) {
    const auto& tail = view_.state.open_tail;
    const auto mask = tail && tail->plan.key == plan_.key ? tail->eligible_slots : UINT64_MAX;
    find(plan_, progress_.tail->confirmed_length, progress_.tail->uaw, mask & writer_read_slots_);
  }
  if (!plan && !private_history_.empty()) {
    auto it =
        std::upper_bound(private_history_.begin(), private_history_.end(), at,
                         [](uint64_t pos, const PrivateExtent& extent) { return pos < extent.group.plan.blob_start; });
    if (it != private_history_.begin()) {
      const auto& c = std::prev(it)->group;
      find(c.plan, c.mapped_length, c.uaw, c.eligible_slots);
      if (plan) slice.discarded = c.discarded;
    }
  }
  if (!plan) {
    for (const auto& c : view_.chunks) {
      find(c.plan, c.mapped_length, c.uaw, c.eligible_slots);
      if (plan) slice.discarded = c.discarded;
      if (plan) break;
    }
    if (!plan) {
      if (!fetch) return {KYTESTORE_NOT_FOUND, {}};
      ReadView page;
      BlobDirectory::Lease page_charge(runtime_->memory);
      auto s = dir_.RequestRetained(page_charge, Op::GetChunks, id_, page, id_,
                                    ChunkRange{at, length, view_.state.map_version});
      if (!s.ok()) return s;
      if (page.state.map_version != view_.state.map_version || page.chunks.empty())
        return {KYTESTORE_CONFLICT, "writer read mapping changed"};
      view_.chunks = std::move(page.chunks);
      history_charge_ = std::move(page_charge);
      const auto& c = view_.chunks.front();
      find(c.plan, c.mapped_length, c.uaw, c.eligible_slots);
      if (plan) slice.discarded = c.discarded;
      if (!plan) return {KYTESTORE_CORRUPTION, "missing readable extent"};
    }
  }
  slice.group_start = plan->blob_start;
  slice.group_end = plan->blob_start + mapped;
  if (!slice.discarded.empty() && slice.Discarded(at, length))
    return {KYTESTORE_RANGE_DISCARDED, "discarded Blob range"};
  // Activate validates the entire bound plan before publishing it to this handle.
  // Historical plans can arrive in a separate GetChunks reply.
  if (plan != &plan_) {
    auto s = BlobValidation::ValidatePlan(*plan, view_.state);
    if (!s.ok()) return s;
  }
  const auto local = at - plan->blob_start;
  slice.plan = plan;
  slice.group_id = plan->key.chunk_id;
  slice.slot = slice.Position(plan->ec, local, std::min(length, mapped - local));
  if (tail_proof && tail_proof->protected_length > tail_proof->parity_prefix && !tail_proof->units.empty())
    slice.tail = ReadTail::From(0, *plan, *tail_proof);
  const auto& slot = plan->replicas[slice.slot];
  slice.chunk_id = slot.unit_chunk_id;
  slice.target = &slot.target;
  slice.endpoint = &slot.endpoint;
  return {};
}
std::pair<uint64_t, uint64_t> BlobIo::ReadableRange(const BlobReadMaps::View& view) const noexcept {
  const uint64_t first = view ? view->map.info.first : 0;
  if (writer_) return {std::max(view_.state.first_valid_offset, first), acknowledged_};
  return {first, view->map.info.eof};
}

Status BlobIo::RefreshMap(BlobReadMaps::View& view, BlobMetrics::Refresh reason, bool empty_suffix) {
  auto observed = view;
  auto status = runtime_->read_maps.Refresh(id_, reason, view, empty_suffix);
  if (!status.ok() || view == observed) return status;
  // An earlier request can finish its MS lookup last. Only replace the original snapshot or
  // advance the published version. Never compare EOF alone because Truncate can shorten a Blob.
  while (!std::atomic_compare_exchange_strong(&read_map_, &observed, view)) {
    if (observed && observed->map.info.map_version >= view->map.info.map_version) break;
  }
  return status;
}

// Try the cached route and its replica or EC alternatives within one admission deadline. EOF discovery and
// exhaustion of stale sources share a single map refresh. Only a successful read publishes a byte count.
Status BlobIo::Read(uint64_t offset, char* data, size_t length, size_t& read, bool speculative) {
  if (closed_) return {KYTESTORE_CLOSED, {}};
  read = 0;
  ReadAttempt attempt(runtime_->memory, Snapshot());
  // A failed speculative batch leaves each original call its own refresh allowance.
  attempt.refreshed = speculative;
  Status s;
  // Public admission has checked the exclusive end for overflow. A discarded prefix stays out of range.
  if (!speculative && !writer_ && offset + length > attempt.view->map.info.eof &&
      offset >= attempt.view->map.info.first) {
    attempt.refreshed = true;
    s = RefreshMap(attempt.view, BlobMetrics::EndOfFile, offset >= attempt.view->map.info.eof);
  }
  if (s.ok()) s = ReadMapped(attempt, offset, data, length, read);
  if (attempt.refresh_reason && kyte::protocol::ReadSources::SourceFailure(s.code) && !attempt.refreshed &&
      !BlobDeadline::Current().Expired()) {
    const auto reason = *attempt.refresh_reason;
    const auto previous = attempt.view ? attempt.view->map.info : ReadMapInfo{};
    attempt.refreshed = true;
    auto refresh = RefreshMap(attempt.view, reason);
    if (!refresh.ok()) {
      s.cause_code = previous.replica_type == ReplicaType::Replica
                         ? ReplicaReadErrors::RefreshCause(s.code, s.cause_code, refresh.code)
                         : refresh.code;
    } else if (BlobReadMaps::RetryAfterRefresh(reason, previous, attempt.view)) {
      // A writer still owns its local active tail. Identical exhausted routes cannot add a source.
      auto retried = ReadMapped(attempt, offset, data, length, read);
      // Replica failures have already been reduced over the new placement. An old CRC error
      // cannot establish anything about a newly assigned copy that did not answer.
      if (previous.replica_type != ReplicaType::Replica && retried.code == KYTESTORE_UNAVAILABLE && !retried.cause_code)
        retried.cause_code = s.code;
      s = std::move(retried);
    }
  }
  if (s.ok() && BlobDeadline::Current().Expired()) {
    read = 0;
    s = {KYTESTORE_DEADLINE_EXCEEDED, "read verification exceeded the request deadline"};
  }
  if (!s.ok() && !speculative) {
    runtime_->metrics.Failed();
    if (!attempt.faults.empty()) {
      const auto& last = attempt.faults.back();
      LOG_EVERY_N_SECONDS(
          WARNING, 10, (logging::Fields{last.uid, last.disk.node_id, last.disk.disk_id}),
          "blob read failed cluster_id=%llu blob=%llu chunk=%llu offset=%llu length=%zu code=%s cause=%s",
          (unsigned long long)id_.high, (unsigned long long)id_.low, (unsigned long long)last.chunk,
          (unsigned long long)offset, length, kytestore_status_label(s.code), kytestore_status_label(s.cause_code));
    }
  }
  return s;
}
Status BlobIo::ReadMapped(ReadAttempt& attempt, uint64_t offset, char* data, size_t length, size_t& read) {
  const auto [first, visible] = ReadableRange(attempt.view);
  if (offset < first || offset > visible) return {KYTESTORE_OUT_OF_RANGE, "read offset outside published Blob range"};
  const size_t wanted = std::min<uint64_t>(length, visible - offset);
  auto policy = BlobReadPlanner::kDefaults;
  policy.parallelism = std::min(policy.parallelism, disks_.RpcLimit());
  size_t done = 0;
  while (done < wanted) {
    const auto at = offset + done;
    const auto left = wanted - done;
    ReadSlice first_slice;
    auto status = LocateSlice(attempt.view, at, left, first_slice, true);
    if (!status.ok()) {
      if (status.code == KYTESTORE_CONFLICT) attempt.refresh_reason = BlobMetrics::StaleSource;
      return status;
    }
    const auto first_length = std::min<uint64_t>(left, first_slice.group_end - at);
    if (first_length == left) {
      auto result = ReadRange(attempt, at, data + done, left, first_slice, policy);
      if (!result.ok()) return result;
      done += left;
      break;
    }
    std::array<ReadSlice, BlobExecutor::kGroupsPerRead> slices;
    std::array<size_t, BlobExecutor::kGroupsPerRead + 1> boundaries{};
    slices[0] = first_slice;
    boundaries[1] = first_length;
    size_t groups = 1;
    // A writer may fetch a missing historical mapping only after every worker
    // borrowing the previous page has joined. Known groups are immutable here.
    while (groups < std::min(slices.size(), policy.parallelism) && boundaries[groups] < left) {
      const auto pos = at + boundaries[groups];
      auto& next = slices[groups];
      status = LocateSlice(attempt.view, pos, left - boundaries[groups], next, false);
      if (status.code == KYTESTORE_NOT_FOUND) break;
      if (!status.ok()) return status;
      boundaries[++groups] = std::min<uint64_t>(left, next.group_end - at);
    }
    if (groups == 1 || !attempt.TryLimitRpcs(policy.parallelism)) {
      auto share = policy;
      if (groups > 1) share.parallelism = 1;
      status = ReadRange(attempt, at, data + done, first_length, first_slice, share);
      if (!status.ok()) return status;
      done += first_length;
      continue;
    }
    std::array<ReadAttempt, BlobExecutor::kGroupsPerRead> attempts;
    for (size_t i = 0; i < groups; ++i) attempts[i].Fork(attempt);
    runtime_->metrics.ReadGroups(groups);
    status = BlobExecutor::Parallel(runtime_, groups, [&](size_t i) {
      const BlobReadPlanner::Policy share{policy.unit_bytes,
                                          policy.parallelism / groups + (i < policy.parallelism % groups),
                                          policy.parallel_bytes / groups};
      return ReadRange(attempts[i], at + boundaries[i], data + done + boundaries[i], boundaries[i + 1] - boundaries[i],
                       slices[i], share);
    });
    for (size_t i = 0; i < groups; ++i) attempt.Merge(attempts[i]);
    if (!status.ok()) return status;
    done += boundaries[groups];
  }
  read = done;
  return {};
}

Status BlobIo::LocateSlice(const BlobReadMaps::View& view, uint64_t at, size_t length, ReadSlice& slice, bool fetch) {
  if (writer_ && (at >= plan_.blob_start || !view || at >= view->map.info.eof)) {
    auto status = WriterSlice(at, length, slice, fetch);
    if (!status.ok()) return status;
  } else {
    slice = view->map.Locate(at, length);
    if (!slice.discarded.empty() && slice.Discarded(at, length))
      return {KYTESTORE_RANGE_DISCARDED, "discarded Blob range"};
  }
  if (!slice.length || slice.group_end <= at) return {KYTESTORE_CORRUPTION, "invalid Blob group boundary"};
  return {};
}

Status BlobIo::ReadRange(ReadAttempt& attempt, uint64_t offset, char* data, size_t wanted, ReadSlice slice,
                         BlobReadPlanner::Policy policy) {
  const auto type = writer_ ? view_.state.replica_type : attempt.view->map.info.replica_type;
  const auto geometry = writer_ ? view_.state.ec : attempt.view->map.info.ec;
  const size_t slots = slice.plan ? slice.plan->replicas.size() : attempt.view->map.info.Slots();
  // The mapper already proved this interval contiguous. Keep one-packet reads on the caller's stack.
  if (wanted == slice.length && wanted <= KYTESTORE_CHUNK_IO_LIMIT)
    return ReadExtent(attempt, slice, type, geometry, slots, offset - slice.group_start, data);
  BlobReadActivity::Scan scan(runtime_->read_activity, slice.group_id, type != ReplicaType::Replica);
  size_t done = 0;
  while (done < wanted) {
    if (BlobDeadline::Current().Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "expired during blob read"};
    const auto local = offset + done - slice.group_start;
    auto window =
        BlobReadPlanner::Next(type, geometry, local, wanted - done, slice.tail ? slice.tail->parity_prefix : UINT64_MAX,
                              slice.eligible_slots, policy, scan.Count());
    Status status;
    if (window.columns == 1) {
      slice.slot = slice.Position(geometry, local, window.length);
      status = ReadExtent(attempt, slice, type, geometry, slots, local, data + done);
    } else {
      // Scheduling is optional under memory pressure. Inline reads still use the exact coalesced ranges.
      if (window.workers > 1 && !attempt.TryLimitRpcs(policy.parallelism)) window.workers = 1;
      status = ReadColumns(attempt, slice, window, type, geometry, slots, data + done);
    }
    if (!status.ok()) return status;
    done += window.length;
  }
  return {};
}

Status BlobIo::ReadExtent(ReadAttempt& attempt, const ReadSlice& slice, ReplicaType type, EcLayout ec, size_t slots,
                          uint64_t local, char* out, const VerifiedRead* verified) {
  attempt.skipped = false;
  attempt.refresh_reason = BlobMetrics::SourcesExhausted;
  auto status = ReadSliceData(attempt, slice, type, ec, slots, local, out, verified);
  if (!status.ok() && attempt.skipped && !BlobDeadline::Current().Expired()) {
    // An advisory cooldown must not mask the last surviving readable quorum.
    attempt.probe = true;
    status = ReadSliceData(attempt, slice, type, ec, slots, local, out, verified);
    attempt.probe = false;
  }
  if (status.ok()) attempt.refresh_reason.reset();
  return status;
}
}  // namespace kytestore::blob
#endif
