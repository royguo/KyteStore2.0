#include <cstring>

#include "blob_io.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include "protocol/multi_read_chunk.h"
#endif

namespace kytestore::blob {
#ifdef KYTE_BLOB_DATA_CLIENT
using kyte::meta::ReadMapInfo;
using kyte::meta::ReadSlice;
using kyte::protocol::ReadSources;

// Each batch pins a single routing snapshot for its whole read pass. Workers only write disjoint destinations and their
// own RPC result. Keep a bounded physical window even if the Blob has tiny packets and the caller requests 64 MiB.
class BlobIo::MultiReadPass {
 public:
  static Status Execute(BlobIo& io, std::span<kytestore_blob_read_range_t> ranges, bool speculative) {
    auto view = io.Snapshot();
    const auto ec = io.writer_ ? io.view_.state.ec : view->map.info.ec;
    const size_t packet = ec.data_units ? ec.stripe_size_bytes / ec.data_units : 0;
    size_t fragments = 0;
    for (const auto& r : ranges) {
      if (r.length) fragments += packet ? 1 + (r.length + packet - 2) / packet : 1;
    }
    // Small scatter reads use the submitting thread's or the already charged coroutine's stack. Bound the
    // worst-case number of packets including an unaligned first byte before selecting this workspace.
    if (fragments <= kInlineFragments) {
      Window<kInlineFragments> window;
      return MultiReadPass(io, std::move(view), ranges, window.parts, window.jobs, window.groups).Run(speculative);
    }
    memory::InstanceBudget::Lease charge(io.runtime_->memory);
    if (!charge.TryGrow(sizeof(Window<kFragments>) + 128)) {
      FailReadRanges(ranges, KYTESTORE_OUT_OF_MEMORY);
      return {KYTESTORE_OUT_OF_MEMORY, {}};
    }
    auto window = std::make_unique<Window<kFragments>>();
    return MultiReadPass(io, std::move(view), ranges, window->parts, window->jobs, window->groups).Run(speculative);
  }

 private:
  using Fragment = BlobReadPlanner::Fragment;
  struct Rpc;
  struct Group;
  MultiReadPass(BlobIo& io, BlobReadMaps::View view, std::span<kytestore_blob_read_range_t> ranges,
                std::span<Fragment> parts, std::span<Rpc> jobs, std::span<Group> groups)
      : io_(io),
        ranges_(ranges),
        attempt_(io.runtime_->memory, std::move(view)),
        parts_(parts),
        jobs_(jobs),
        groups_(groups) {
    policy_.parallelism = std::min(policy_.parallelism, io_.disks_.RpcLimit());
  }

  Status Run(bool speculative) {
    // A speculative FIFO batch leaves each original PRead its own deadline and map-refresh allowance.
    attempt_.refreshed = speculative;
    // A reader pins one immutable map. Plan several waves of sparse replica RPCs
    // together so a free worker can take the next group without waiting for the
    // slowest RPC in each wave. Keep the old window for mutable and coded maps.
    if (io_.writer_ || attempt_.view->map.info.replica_type != ReplicaType::Replica || io_.disks_.HasCoolingDisks())
      groups_ = groups_.first(BlobExecutor::kGroupsPerRead);
    // The FIFO already bounds the combined bytes. Preserve a contiguous replica read as one physical RPC
    // even when its caller destinations are scattered. EC keeps its packet and parallel-work limits.
    if (speculative &&
        (io_.writer_ ? io_.view_.state.replica_type : attempt_.view->map.info.replica_type) == ReplicaType::Replica)
      policy_.unit_bytes = KYTESTORE_APPEND_BATCH_TARGET;
    const auto [first, end] = io_.ReadableRange(attempt_.view);
    Status eof_status;
    if (!speculative && !io_.writer_ && std::any_of(ranges_.begin(), ranges_.end(), [&](const auto& r) {
          return r.offset >= first && r.offset + r.length > end;
        })) {
      attempt_.refreshed = true;
      // Retain time for ranges already covered by the cached map when MS is unreachable.
      const bool cached = std::any_of(ranges_.begin(), ranges_.end(), [&](const auto& r) {
        return r.length && r.offset >= first && r.offset + r.length <= end;
      });
      const auto deadline = BlobDeadline::Current();
      BlobDeadline lookup(cached ? deadline.Capped(deadline.Remaining() / 2) : deadline);
      const bool empty_suffix =
          std::all_of(ranges_.begin(), ranges_.end(), [&](const auto& r) { return r.offset >= end; });
      eof_status = io_.RefreshMap(attempt_.view, BlobMetrics::EndOfFile, empty_suffix);
    }
    ReadView(eof_status);
    // EOF discovery and source exhaustion spend the same refresh allowance. All physical borrowers have joined.
    // If a replacement map changes what is readable, execute every range against that same replacement.
    auto reason = RefreshReason();
    if (reason && !attempt_.refreshed && !BlobDeadline::Current().Expired()) {
      const auto old = attempt_.view ? attempt_.view->map.info : ReadMapInfo{};
      attempt_.refreshed = true;
      const auto refresh = io_.RefreshMap(attempt_.view, *reason);
      if (!refresh.ok()) {
        for (size_t i = 0; i < ranges_.size(); ++i) {
          if (!cursors_[i].reason) continue;
          auto& s = ranges_[i].status;
          s.cause_code = type_ == ReplicaType::Replica
                             ? ReplicaReadErrors::RefreshCause(s.code, s.cause_code, refresh.code)
                             : refresh.code;
        }
      } else if (BlobReadMaps::RetryAfterRefresh(*reason, old, attempt_.view)) {
        ReadView({});
      }
    }
    for (const auto& r : ranges_)
      if (r.status.code) {
        if (!speculative) io_.runtime_->metrics.Failed();
        return {r.status.code, {}, r.status.cause_code};
      }
    return {};
  }

  struct Cursor {
    size_t wanted = 0;                           // Bytes inside the adopted visible interval.
    size_t scheduled = 0;                        // Bytes assigned from the start of the caller's range.
    std::optional<BlobMetrics::Refresh> reason;  // Refresh candidate only for the final failed source search.
  };
  struct Group {
    ReadSlice slice;                             // Borrowed view, stable until all work in this window joins.
    std::optional<BlobReadActivity::Scan> scan;  // One competition signal for this group across the entire window.
    size_t slots = 0;                            // Number of physical units in this placement.
    size_t preferred = 0;                        // Sticky eligible primary for replicated data in this window.
  };
  struct Rpc {
    size_t first;                      // First constituent in the physically ordered fragment array.
    size_t count;                      // Number of adjacent fragments in this unit RPC.
    size_t bytes;                      // Unique source bytes received directly into caller buffers.
    bool overlaps;                     // At least two destinations request some of the same source bytes.
    size_t batch = 1;                  // Number of contiguous runs sharing this wire frame, set only on its first job.
    kytestore_blob_status_t result{};  // Verified completion or a failure to narrow before publishing results.
    bool tried = false;                // A direct source was eligible for this exact interval.
    bool cooling = false;              // An existing health entry suppressed the direct RPC.
    bool stalled = false;              // A sparse replica read can retry this run after the workers join.
    bool finished = false;             // Worker ran through completion; admission can fail before it starts.
  };
  // This bounds planning space, not network parallelism. Workers and physical
  // RPC reservations still obey the same per-read and SDK-wide limits.
  static constexpr size_t kSparseGroups = 32;
  static constexpr size_t kInlineFragments = 16;
  static constexpr size_t kFragments = 2 * KYTESTORE_BLOB_MAX_READ_RANGES;
  template <size_t N>
  struct Window {
    std::array<Fragment, N> parts;                           // Requested packet fragments ordered for scatter reads.
    std::array<Group, std::min(N, kSparseGroups)> groups{};  // Charged with the window above the inline limit.
    std::array<Rpc, N> jobs;  // One physical RPC per contiguous run, indexed in dispatch order.
  };

  void Fail(size_t index, kytestore_blob_status_t s, std::optional<BlobMetrics::Refresh> reason = {}) {
    auto& range = ranges_[index];
    if (range.status.code) return;
    range.status = s;
    range.bytes_read = 0;
    cursors_[index].reason = reason;
  }
  std::optional<BlobMetrics::Refresh> RefreshReason() const {
    std::optional<BlobMetrics::Refresh> reason;
    for (size_t i = 0; i < ranges_.size(); ++i) {
      if (cursors_[i].reason == BlobMetrics::StaleSource) return BlobMetrics::StaleSource;
      if (cursors_[i].reason) reason = cursors_[i].reason;
    }
    return reason;
  }
  void ReadView(const Status& eof_status) {
    const auto [first, end] = io_.ReadableRange(attempt_.view);
    type_ = io_.writer_ ? io_.view_.state.replica_type : attempt_.view->map.info.replica_type;
    ec_ = io_.writer_ ? io_.view_.state.ec : attempt_.view->map.info.ec;
    for (size_t i = 0; i < ranges_.size(); ++i) {
      auto& r = ranges_[i];
      r.bytes_read = 0;
      r.status = {};
      cursors_[i] = {};
      if (!eof_status.ok() && r.offset >= first && r.offset + r.length > end)
        Fail(i, {eof_status.code, eof_status.cause_code});
      else if (r.offset < first || r.offset > end)
        Fail(i, {KYTESTORE_OUT_OF_RANGE, 0});
      else
        cursors_[i].wanted = std::min<uint64_t>(r.length, end - r.offset);
    }
    while (Collect()) {
      ExecuteWindow();
      for (size_t g = 0; g < group_count_; ++g) groups_[g].scan.reset();
    }
    // Publish only an entirely covered prefix. A failed worker or an unresolved mapping cannot produce bytes.
    for (size_t i = 0; i < ranges_.size(); ++i) {
      if (ranges_[i].status.code) continue;
      if (cursors_[i].scheduled != cursors_[i].wanted)
        Fail(i, {KYTESTORE_INTERNAL, 0});
      else
        ranges_[i].bytes_read = cursors_[i].scheduled;
    }
  }

  // Only the first group lookup of a window can replace a writer's history page. An uncached group is picked
  // up in a later window after all pointers into the previous one have been released.
  Group* Locate(size_t index, uint64_t at, size_t left) {
    for (size_t i = 0; i < group_count_; ++i) {
      auto& g = groups_[i];
      if (at >= g.slice.group_start && at < g.slice.group_end) {
        // A previous item in this Group may have been entirely live.
        if (!g.slice.discarded.empty() && g.slice.Discarded(at, left)) {
          Fail(index, {KYTESTORE_RANGE_DISCARDED, KYTESTORE_OK}, std::nullopt);
          return nullptr;
        }
        return &g;
      }
    }
    if (group_count_ == groups_.size()) return nullptr;
    auto& g = groups_[group_count_];
    g.slice = {};
    const auto status = io_.LocateSlice(attempt_.view, at, left, g.slice, group_count_ == 0);
    if (!status.ok()) {
      if (status.code != KYTESTORE_NOT_FOUND || !group_count_)
        Fail(index, {status.code, status.cause_code},
             status.code == KYTESTORE_CONFLICT ? std::optional{BlobMetrics::StaleSource} : std::nullopt);
      return nullptr;
    }
    g.slots = g.slice.plan ? g.slice.plan->replicas.size() : attempt_.view->map.info.Slots();
    g.scan.emplace(io_.runtime_->read_activity, g.slice.group_id, type_ != ReplicaType::Replica);
    ++group_count_;
    return &g;
  }

  bool Collect() {
    group_count_ = part_count_ = 0;
    size_t pending = 0;
    for (size_t i = 0; i < ranges_.size(); ++i)
      pending += !ranges_[i].status.code && cursors_[i].scheduled < cursors_[i].wanted;
    for (size_t i = 0; i < ranges_.size() && part_count_ < parts_.size(); ++i) {
      auto& c = cursors_[i];
      const auto& r = ranges_[i];
      if (r.status.code || c.scheduled == c.wanted) continue;
      const size_t share = (parts_.size() - part_count_) / pending--;
      if (BlobDeadline::Current().Expired()) {
        Fail(i, {KYTESTORE_DEADLINE_EXCEEDED, 0});
        continue;
      }
      const auto at = r.offset + c.scheduled;
      const auto left = c.wanted - c.scheduled;
      auto* g = Locate(i, at, left);
      if (!g) continue;
      const auto local = at - g->slice.group_start;
      const auto prefix = g->slice.tail ? g->slice.tail->parity_prefix : UINT64_MAX;
      const auto window = BlobReadPlanner::Next(type_, ec_, local, std::min<uint64_t>(left, g->slice.group_end - at),
                                                prefix, g->slice.eligible_slots, policy_, g->scan->Count());
      ReadSlice slice = g->slice;
      size_t consumed = 0;
      for (size_t j = 0; j < share && consumed < window.length; ++j) {
        auto slot = slice.Position(ec_, local + consumed, window.length - consumed);
        parts_[part_count_++] = {size_t(g - groups_.data()), slot, slice.offset, size_t(slice.length), i, c.scheduled,
                                 local + consumed >= prefix};
        c.scheduled += slice.length;
        consumed += slice.length;
      }
    }
    return part_count_ != 0;
  }

  char* Destination(const Fragment& part) const { return static_cast<char*>(ranges_[part.range].buffer) + part.output; }

  // Sorted starts ensure the preceding fragment with the farthest end contains the entire shared prefix. Its
  // own prefix has already been filled. Public MultiPRead validation guarantees disjoint output buffers.
  void ScatterVerified(std::span<const Fragment> parts) {
    const Fragment* covering = &parts.front();
    for (const auto& part : parts.subspan(1)) {
      const size_t start = part.offset - covering->offset;
      const size_t shared = std::min(part.length, covering->length - start);
      if (shared) std::memcpy(Destination(part), Destination(*covering) + start, shared);
      if (part.length > shared) covering = &part;
    }
  }

  // Emit one destination for each previously uncovered source suffix. The same construction serves
  // a consecutive read and each run of a sparse read. Repeated bytes are copied only after verification.
  size_t Destinations(const Rpc& rpc, iovec* buffers) const {
    const auto parts = parts_.subspan(rpc.first, rpc.count);
    size_t vectors = 0;
    if (!rpc.overlaps) {
      for (const auto& part : parts) buffers[vectors++] = {Destination(part), part.length};
      return vectors;
    }
    size_t received = 0;
    for (const auto& part : parts) {
      const auto shared = std::min<size_t>(part.length, received - (part.offset - parts.front().offset));
      if (shared < part.length) {
        buffers[vectors++] = {Destination(part) + shared, part.length - shared};
        received += part.length - shared;
      }
    }
    return vectors;
  }

  void Complete(Rpc& rpc, kytestore_blob_status_t status, bool expired,
                BlobMetrics::Route route = BlobMetrics::Direct) {
    rpc.result = status;
    if (!status.code && expired) rpc.result = {KYTESTORE_DEADLINE_EXCEEDED, 0};
    if (!rpc.result.code) {
      const auto parts = parts_.subspan(rpc.first, rpc.count);
      if (rpc.overlaps) ScatterVerified(parts);
      io_.runtime_->metrics.Served(route);
      for (auto& p : parts) p.verified = true;
    }
    rpc.finished = true;
  }

  uint64_t EligibleSlots(const Rpc& rpc) const {
    const auto& first = parts_[rpc.first];
    const auto& group = groups_[first.group];
    auto route = group.slice;
    route.offset = first.offset;
    route.length = rpc.bytes;
    return attempt_.Eligible(route, group.slots, ec_);
  }

  // A single replica has no alternate disk to reserve half the RPC budget for.
  // Match scalar reads so a TCP retransmission can complete within the user's
  // deadline. EC recovery and replicated failover keep their previous reserve.
  bool NeedsFailover(size_t group) const { return type_ != ReplicaType::Replica || groups_[group].slots != 1; }

  void Direct(Rpc& rpc) {
    if (!(EligibleSlots(rpc) & ReadSources::Bit(parts_[rpc.first].slot))) {
      Complete(rpc, {KYTESTORE_UNAVAILABLE, 0}, false);
      return;
    }
    const auto& first = parts_[rpc.first];
    const auto& route = groups_[first.group].slice;
    std::array<iovec, BlobReadPlanner::kMaxSegments> buffers;
    const auto vectors = Destinations(rpc, buffers.data());
    const auto deadline = BlobDeadline::Current();
    BlobDeadline direct(deadline.Capped(
        BlobReadPlanner::SourceBudget(deadline.Remaining(), NeedsFailover(first.group), attempt_.refreshed)));
    rpc.tried = true;
    const auto status = io_.disks_.Read(io_.id_, route.Source(first.slot), first.offset, {buffers.data(), vectors},
                                        rpc.bytes, false, rpc.cooling, attempt_.slots.get(), rpc.count > 1,
                                        io_.CacheRevision(attempt_.view, route, first.offset, rpc.bytes));
    Complete(rpc, {status.code, status.cause_code}, deadline.Expired());
  }

  struct SparseFrame {
    std::array<Rpc*, wire::MultiReadFrame::kMaxRanges> runs;  // Original jobs in ascending physical order.
    size_t count = 0;                                         // Number of jobs selected for this frame.
    uint64_t candidates = UINT64_MAX;                         // Slots eligible for every selected run.

    void Add(Rpc& rpc, uint64_t eligible) {
      runs[count++] = &rpc;
      candidates &= eligible;
    }
  };

  bool Sparse(std::span<Rpc> runs) {
    SparseFrame frame;
    const auto primary = parts_[runs.front().first].slot;
    for (auto& rpc : runs) {
      frame.Add(rpc, EligibleSlots(rpc));
      if (!(frame.candidates & ReadSources::Bit(primary))) return false;
    }
    return SendSparse(frame, primary, BlobMetrics::Direct);
  }

  bool SendSparse(const SparseFrame& frame, size_t slot, BlobMetrics::Route route) {
    std::array<kytestore_chunk_read_range_t, wire::MultiReadFrame::kMaxRanges> ranges;
    std::array<iovec, wire::MultiReadFrame::kMaxRanges> buffers;
    const auto& first = parts_[frame.runs.front()->first];
    const auto& slice = groups_[first.group].slice;
    auto candidates = frame.candidates;
    size_t used = 0;
    for (size_t i = 0; i < frame.count; ++i) {
      auto& rpc = *frame.runs[i];
      const auto n = Destinations(rpc, buffers.data() + used);
      ranges[i] = {parts_[rpc.first].offset, rpc.bytes, buffers.data() + used, n, KYTESTORE_INTERNAL};
      used += n;
    }
    const auto deadline = BlobDeadline::Current();
    // Reserve for range-specific failover on the initial frame. A retry only
    // needs that reserve while another common disk is still available.
    const bool alternatives =
        (route == BlobMetrics::Direct && NeedsFailover(first.group)) || (candidates & ~ReadSources::Bit(slot));
    BlobDeadline direct(
        deadline.Capped(BlobReadPlanner::SourceBudget(deadline.Remaining(), alternatives, attempt_.refreshed)));
    Status status;
    bool skipped = false;
    for (;;) {
      status = io_.disks_.MultiReadChunk(io_.id_, slice.Source(slot), {ranges.data(), frame.count}, skipped,
                                         attempt_.slots.get());
      // A cooling disk did not receive this RPC. Keep the batch together if another replica can
      // serve every run. Never switch EC columns or hide range-specific failures behind a batch retry.
      if (!skipped || type_ != ReplicaType::Replica || !ReadSources::Stalled(status.code)) break;
      candidates &= ~ReadSources::Bit(slot);
      if (!candidates) return false;
      slot = io_.disks_.Prefer(slice, candidates);
    }
    // A frame fault identifies no damaged storage interval. Re-read each run using its original deadline
    // and health checks. A valid frame with failed items retries only those items after all workers join.
    if (skipped || status.code == KYTESTORE_OUT_OF_MEMORY || status.code == KYTESTORE_REQUEST_TOO_LARGE ||
        status.code == KYTESTORE_UNSUPPORTED || ReadSources::IntegrityError(status.code))
      return false;
    const bool expired = deadline.Expired();
    for (size_t i = 0; i < frame.count; ++i) {
      auto& rpc = *frame.runs[i];
      // Attribute any failed runs to the actual source when retrying after the worker barrier.
      if (slot != parts_[rpc.first].slot)
        for (auto& part : parts_.subspan(rpc.first, rpc.count)) part.slot = slot;
      rpc.tried = true;
      Complete(rpc, {status.ok() ? ranges[i].status : status.code, status.cause_code}, expired, route);
      rpc.stalled = type_ == ReplicaType::Replica && ReadSources::Stalled(rpc.result.code) &&
                    rpc.result.cause_code != KYTESTORE_BUSY && !expired;
    }
    return true;
  }

  // Only the owner of the read attempt mutates the fault list, after every worker has released its buffers.
  // Each round excludes the failed disks before selecting replacements. A subset of the original frame
  // preserves its physical order, proof boundary, vector limit and byte budget.
  void RetryStalled(std::span<Rpc> runs) {
    const auto& group = groups_[parts_[runs.front().first].group];
    const auto deadline = BlobDeadline::Current();
    while (!deadline.Expired() && std::count_if(runs.begin(), runs.end(), [](const Rpc& r) { return r.stalled; }) > 1) {
      SparseFrame frame;
      auto flush = [&] {
        if (frame.count > 1 && !deadline.Expired())
          SendSparse(frame, io_.disks_.Prefer(group.slice, frame.candidates), BlobMetrics::Alternate);
        frame.count = 0;
        frame.candidates = UINT64_MAX;
      };
      for (auto& rpc : runs) {
        if (!rpc.stalled) continue;
        const auto& first = parts_[rpc.first];
        // A single timeout excludes this disk for the whole placement. Do not exhaust the bounded
        // fault list with one identical observation per range. If it cannot grow, use ordinary recovery.
        auto eligible = EligibleSlots(rpc);
        if (eligible & ReadSources::Bit(first.slot)) {
          attempt_.Observe(group.slice.Source(first.slot), first.offset, rpc.bytes,
                           {rpc.result.code, {}, rpc.result.cause_code}, false);
          eligible = EligibleSlots(rpc);
          if (eligible & ReadSources::Bit(first.slot)) return;
        }
        rpc.tried = rpc.stalled = false;
        if (!eligible) continue;
        if (!(eligible & frame.candidates)) flush();
        frame.Add(rpc, eligible);
      }
      flush();
    }
  }

  void Retry(const Rpc& rpc) {
    const auto& first = parts_[rpc.first];
    const auto& group = groups_[first.group];
    const Status direct{rpc.result.code, {}, rpc.result.cause_code};
    const bool source_fault = ReadSources::SourceFailure(direct.code) && direct.cause_code != KYTESTORE_BUSY;
    // BUSY applies only to this call. A copy on another disk can still serve a replicated range.
    const bool busy = type_ == ReplicaType::Replica && direct.code == KYTESTORE_BUSY &&
                      (group.slice.eligible_slots & ReadSources::Mask(group.slots) & ~ReadSources::Bit(first.slot));
    // A merged CRC/short read identifies no individual bad fragment. Retry the narrow reads independently so
    // healthy neighbors remain readable. Disk and incarnation failures apply to all fragments in the RPC.
    if (rpc.tried && source_fault &&
        (rpc.count == 1 || ReadSources::Scope(direct.code) != ReadSources::FaultScope::Range))
      attempt_.Observe(group.slice.Source(first.slot), first.offset, rpc.bytes, direct, rpc.cooling);
    VerifiedRead verified{nullptr, 0, 0, 0, parts_.first(part_count_), ranges_, first.group};
    for (auto& p : parts_.subspan(rpc.first, rpc.count)) {
      if (ranges_[p.range].status.code) continue;
      if ((!source_fault && !busy) || BlobDeadline::Current().Expired()) {
        Fail(p.range,
             BlobDeadline::Current().Expired() ? kytestore_blob_status_t{KYTESTORE_DEADLINE_EXCEEDED, 0} : rpc.result);
        continue;
      }
      auto slice = group.slice;
      const uint64_t local = ranges_[p.range].offset + p.output - slice.group_start;
      slice.slot = slice.Position(ec_, local, p.length);
      if (busy) slice.eligible_slots &= ~ReadSources::Bit(first.slot);
      auto status = io_.ReadExtent(attempt_, slice, type_, ec_, group.slots, local,
                                   static_cast<char*>(ranges_[p.range].buffer) + p.output, &verified);
      if (status.ok() && BlobDeadline::Current().Expired()) status = {KYTESTORE_DEADLINE_EXCEEDED, {}};
      if (status.ok()) {
        p.verified = true;
      } else {
        if (busy) {
          // Preserve an already aggregated UNAVAILABLE and its underlying timeout.
          if (ReplicaReadErrors::Damaged(status.code)) {
            ReplicaReadErrors errors;
            errors.Observe(KYTESTORE_BUSY);
            errors.Observe(status.code);
            status = errors.Finish(std::move(status));
          }
          attempt_.refresh_reason.reset();
        } else if (type_ != ReplicaType::Replica && status.code == KYTESTORE_UNAVAILABLE && !status.cause_code &&
                   rpc.tried) {
          if (rpc.count == 1 && !rpc.cooling)
            status = direct;
          else
            status.cause_code = direct.code;
        }
        auto reason = attempt_.refresh_reason;
        if (reason && ReadSources::Stale(direct.code)) reason = BlobMetrics::StaleSource;
        Fail(p.range, {status.code, status.cause_code}, reason);
      }
    }
  }

  // Keep one source per group so that sparse ranges can share one frame.
  // Choosing a healthy replica is independent of widening the RPC fan-out.
  // Large ranges still obey the byte budget even when all replicas are hot.
  void RouteReplicas(std::span<Fragment> parts, BlobReadPlanner::Policy& policy) {
    const bool healthy = !io_.writer_ && io_.disks_.CanMultiReadChunk() && !io_.disks_.HasCoolingDisks();
    const bool small = healthy && group_count_ > 1 && parts.size() > BlobExecutor::kGroupsPerRead &&
                       std::all_of(parts.begin(), parts.end(), [&](const auto& part) {
                         return part.length <= policy_.parallel_bytes / BlobExecutor::kMaxParallelUnits;
                       });
    if (small) policy.parallelism = std::min(BlobExecutor::kMaxParallelUnits, io_.disks_.RpcLimit());
    for (size_t i = 0; i < group_count_; ++i) {
      auto& g = groups_[i];
      const auto eligible = g.slice.eligible_slots & ReadSources::Mask(g.slots);
      if (!eligible)
        g.preferred = 0;
      else if (small)
        g.preferred = ReadSources::Select(eligible, i);
      else if (healthy && BlobReadPlanner::SpreadReplica(group_count_, g.slice.length))
        g.preferred =
            BlobReadPlanner::BulkReplica(eligible, io_.disks_.ReadAffinity(), g.slice.group_id, g.slice.offset);
      else
        g.preferred = io_.disks_.Prefer(g.slice, eligible);
    }
    for (auto& part : parts) part.slot = groups_[part.group].preferred;
  }

  void ExecuteWindow() {
    auto parts = parts_.first(part_count_);
    auto policy = policy_;
    if (type_ == ReplicaType::Replica) RouteReplicas(parts, policy);
    BlobReadPlanner::Order(parts);
    size_t jobs = 0, lanes = 0, largest = 0;
    std::array<size_t, kFragments + 1> lane_starts;
    std::array<bool, kSparseGroups> shared{};
    for (size_t g = 0; g < group_count_; ++g) shared[g] = groups_[g].scan->Count() > 1;
    size_t head = 0, segments = 0, payload = 0;
    for (size_t i = 0; i < parts.size();) {
      const bool competing = shared[parts[i].group];
      const size_t packet = ec_.data_units ? ec_.stripe_size_bytes / ec_.data_units : 0;
      const size_t target = competing ? parts[i].length : std::max(packet, policy_.unit_bytes);
      size_t bytes = 0;
      bool overlaps = false;
      const auto count = BlobReadPlanner::Contiguous(parts.subspan(i), target, bytes, overlaps);
      // First preserve contiguous and overlapping unions. Pack only separated runs with the same
      // placement, slot and proof. No envelope read spans a gap, a group boundary or the UAW cut.
      const bool join = jobs && io_.disks_.CanMultiReadChunk() &&
                        BlobReadPlanner::CanGather(parts[jobs_[jobs - 1].first], jobs_[jobs - 1].bytes, parts[i],
                                                   segments + count, payload + bytes, wire::MultiReadFrame::kMaxRanges,
                                                   std::min(policy_.unit_bytes, wire::MultiReadFrame::kMaxBytes));
      if (join)
        ++jobs_[head].batch;
      else {
        if (!i || parts[i].group != parts[i - 1].group || !competing) lane_starts[lanes++] = jobs;
        head = jobs;
        segments = payload = 0;
      }
      jobs_[jobs++] = {i, count, bytes, overlaps};
      segments += count;
      payload += bytes;
      largest = std::max(largest, payload);
      i += count;
    }
    lane_starts[lanes] = jobs;
    // A single physical slot budget also covers retries, EC donors and donors completing after a decode.
    size_t workers = BlobReadPlanner::Workers(lanes, largest, policy);
    if (workers > 1 && !attempt_.TryLimitRpcs(policy.parallelism)) workers = 1;
    if (workers > 1 && group_count_ > 1) io_.runtime_->metrics.ReadGroups(group_count_);
    // Independent sparse reads can enter the same disk queue concurrently. Competing scans keep one planner
    // worker per group, sharing the physical RPC cap with other handles.
    std::atomic<size_t> next{workers};
    const auto status = BlobExecutor::Parallel(io_.runtime_, workers, [&](size_t worker) -> Status {
      for (size_t lane = worker; lane < lanes; lane = next.fetch_add(1, std::memory_order_relaxed)) {
        for (size_t j = lane_starts[lane]; j < lane_starts[lane + 1]; j += jobs_[j].batch) {
          if (BlobDeadline::Current().Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, {}};
          auto runs = jobs_.subspan(j, jobs_[j].batch);
          if (runs.size() == 1 || !Sparse(runs))
            for (auto& rpc : runs) Direct(rpc);
        }
      }
      return {};
    });
    // No destination is borrowed by a direct worker at this point. Only successful pieces of this group
    // may provide formal EC inputs. UAW recovery still verifies the complete adopted tail digest.
    for (size_t j = 0; j < jobs; j += jobs_[j].batch) {
      auto runs = jobs_.subspan(j, jobs_[j].batch);
      bool checked = false;
      for (auto& job : runs) {
        if (job.stalled && !checked) {
          RetryStalled(runs);
          checked = true;
        }
        if (!job.finished) job.result = {status.ok() ? KYTESTORE_INTERNAL : status.code, status.cause_code};
        if (job.result.code) Retry(job);
      }
    }
  }

  BlobIo& io_;
  std::span<kytestore_blob_read_range_t> ranges_;
  ReadAttempt attempt_;
  BlobReadPlanner::Policy policy_ = BlobReadPlanner::kDefaults;
  ReplicaType type_{};
  EcLayout ec_{};
  std::array<Cursor, KYTESTORE_BLOB_MAX_READ_RANGES> cursors_{};
  std::span<Fragment> parts_;
  std::span<Rpc> jobs_;
  std::span<Group> groups_;  // Borrowed from the same window as parts and jobs until all workers join.
  size_t group_count_ = 0, part_count_ = 0;
};
#endif

Status BlobIo::MultiRead(std::span<kytestore_blob_read_range_t> ranges, bool speculative) {
  // A tail cut retires the writer before the application releases its handle. Reject the entire batch
  // before either the scatter planner or a speculative FIFO batch can read the pre-cut mapping.
  if (closed_) {
    FailReadRanges(ranges, KYTESTORE_CLOSED);
    return {KYTESTORE_CLOSED, {}};
  }
  if (ranges.empty()) return {};
  if (ranges.size() == 1) {
    auto& r = ranges.front();
    r.bytes_read = 0;
    auto status = Read(r.offset, static_cast<char*>(r.buffer), r.length, r.bytes_read, speculative);
    r.status = {status.code, status.cause_code};
    return status;
  }
#ifdef KYTE_BLOB_DATA_CLIENT
  return MultiReadPass::Execute(*this, ranges, speculative);
#else
  FailReadRanges(ranges, KYTESTORE_UNSUPPORTED);
  return {KYTESTORE_UNSUPPORTED, {}};
#endif
}
}  // namespace kytestore::blob
