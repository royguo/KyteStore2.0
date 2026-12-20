#include "blob_connections.h"

#include "blob_control_executor.h"
#include "blob_executor.h"
#include "common/log.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include <algorithm>
#include <bit>
#include <climits>

#include "blob_cached_read.h"
#include "client/pooled_chunk_client.h"

namespace kytestore::blob {
using kyte::meta::ReadSlice;

struct BlobDiskConnection : client::PooledChunkClient {
  memory::InstanceBudget::Lease charge;         // SDK memory reservation retained with this disk connection.
  std::shared_ptr<std::atomic<uint32_t>> warm;  // The pool may retire its binding before this client drains.
  kytestore_resolver_config_t resolver{};       // Coordinator resolver configuration used on reconnect.
  BlobRpcSlots notification_sends{1,
                                  {}};  // Serialize one-way packets to this disk within the SDK's bounded job budget.
  ~BlobDiskConnection() { Close(); }
};
bool BlobConnections::Entry::Idle() const {
  return std::all_of(workers.begin(), workers.end(),
                     [](const auto& slot) { return !slot || (!slot->connecting && slot->client.use_count() == 1); });
}

uint32_t BlobConnections::Entry::Select(uint64_t blob, bool read, uint32_t lanes, uint32_t depth) const {
  const uint32_t count = workers.size();
  if (count == 1) return 0;
  // Keep every mutation and notification for a Blob on its original queue.
  // A read can borrow any verified dispatcher. Reference counts only hint at
  // load and have no role in admission, lifetime or write ordering.
  const uint32_t home = blob % count;
  if (!read) return home;
  uint32_t best = home, cold = count, pending = count;
  long load = LONG_MAX;
  for (uint32_t i = 0; i < count; ++i) {
    const auto& slot = workers[i];
    if (!slot) {
      if (cold == count) cold = i;
    } else if (slot->connecting) {
      pending = i;
    } else {
      // Fill a warm event loop before waking another. Consecutive reads can
      // still coalesce on its queue. Overflow goes to the least loaded loop.
      const long active = slot->client.use_count() - 1;
      const auto capacity = BlobIoPlan::Lanes(lanes, count, i) - unsigned(!i && lanes == depth);
      if (active < capacity) return i;
      if (active < load) {
        best = i;
        load = active;
      }
    }
  }
  // Share the first bind. Grow only when every warm dispatcher is busy,
  // with at most one speculative expansion at a time.
  if (!bound) return pending < count ? pending : home;
  return pending == count && cold < count ? cold : best;
}

std::shared_ptr<BlobConnections::Entry> BlobConnections::RetireIdle() {
  auto idle = std::find_if(clients_.begin(), clients_.end(),
                           [](const auto& item) { return item.second.use_count() == 1 && item.second->Idle(); });
  if (idle == clients_.end()) return {};
  auto retired = std::move(idle->second);
  clients_.erase(idle);
  return retired;
}

Status BlobConnections::Get(const ChunkServerTarget& target, const ChunkServerEndpoint& hint, BlobId blob,
                            std::shared_ptr<ChunkSdk>& out, bool* dialed, bool read) {
  out.reset();
  std::shared_ptr<Entry> entry, retired;
  std::shared_ptr<Binding> binding;
  uint32_t index;
  for (;;) {
    std::unique_lock lock(mutex_);
    auto it = clients_.find(target.disk_id);
    if (it != clients_.end() && it->second->node_id != target.node_id) {
      for (const auto& slot : it->second->workers)
        if (slot && slot->connecting) return {KYTESTORE_CONFLICT, "disk binding changed during connection"};
      retired = std::move(it->second);
      clients_.erase(it);
      lock.unlock();
      retired.reset();
      continue;
    }
    if (it != clients_.end()) {
      entry = it->second;
    } else {
      memory::InstanceBudget::Lease charge(memory_);
      if (!charge.TryGrow(Entry::Reservation(target, WorkersPerDisk()))) {
        // Dispatcher destruction joins its event loop and must run outside the directory lock.
        retired = RetireIdle();
        if (!retired) return {KYTESTORE_OUT_OF_MEMORY, "disk cache entry budget exhausted"};
        lock.unlock();
        retired.reset();
        continue;
      }
      entry = std::make_shared<Entry>(target.node_id, kyte::protocol::ReadSources::Rank(affinity_, target.disk_id),
                                      std::move(charge), WorkersPerDisk());
    }
    index = entry->Select(blob.low, read, lanes_, depth_);
    binding = entry->workers[index];
    if (binding) {
      if (binding->connecting &&
          !binding->ready.wait_for(lock, std::chrono::microseconds(BlobDeadline::Current().Remaining()),
                                   [&] { return !binding->connecting; }))
        return {KYTESTORE_DEADLINE_EXCEEDED, "waiting for a shared disk connection"};
      out = binding->client;
      return binding->status;
    }
    entry->workers[index] = binding = std::make_shared<Binding>();
    if (it == clients_.end()) clients_.emplace(target.disk_id, entry);
    break;
  }
  Status status;
  try {
    status = Connect(target, hint, blob, *entry, index, out, dialed);
  } catch (const std::bad_alloc&) {
    status.code = KYTESTORE_OUT_OF_MEMORY;
  } catch (...) {
    status.code = KYTESTORE_INTERNAL;
  }
  {
    std::lock_guard lock(mutex_);
    binding->status = std::move(status);
    binding->client = out;
    binding->connecting = false;
    if (binding->status.ok()) {
      metrics_.OpenedDispatcher(++entry->bound);
    } else {
      // Waiters retain this failed attempt. A new call may retry just its slot.
      entry->workers[index].reset();
      auto current = clients_.find(target.disk_id);
      if (current != clients_.end() && current->second == entry &&
          std::none_of(entry->workers.begin(), entry->workers.end(), [](const auto& slot) { return bool(slot); }))
        clients_.erase(current);
      if (read && entry->bound && binding->status.code == KYTESTORE_OUT_OF_MEMORY) {
        for (const auto& slot : entry->workers) {
          if (slot && slot->client) {
            out = slot->client;
            break;
          }
        }
      }
    }
  }
  binding->ready.notify_all();
  return out ? Status{} : binding->status;
}

Status BlobConnections::NotifySeals(BlobId blob, const ChunkServerTarget& target, const ChunkServerEndpoint& endpoint,
                                    std::span<const protocol::DiskSeal> seals) {
  std::shared_ptr<ChunkSdk> client;
  auto s = Get(target, endpoint, blob, client);
  if (!s.ok()) return s;
  auto& disk = static_cast<BlobDiskConnection&>(*client);
  BlobRpcSlots::Permit permit(&disk.notification_sends);
  if (permit.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "Seal notification deadline"};
  return disk.NotifySeals(blob.high, seals);
}

Status BlobConnections::NotifyDelete(BlobId blob, const kyte::meta::DetachedUnit& unit) {
  std::shared_ptr<ChunkSdk> client;
  auto status = Get(unit.target, unit.endpoint, blob, client);
  if (!status.ok()) return status;
  auto& disk = static_cast<BlobDiskConnection&>(*client);
  BlobRpcSlots::Permit permit(&disk.notification_sends);
  if (permit.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "Delete notification deadline"};
  return disk.NotifyDelete(unit.chunk, unit.uid);
}

unsigned BlobConnections::Prefer(const ReadSlice& slice, uint64_t candidates) {
  if (std::has_single_bit(candidates)) return std::countr_zero(candidates);
  unsigned winner = 64;
  bool warm = false;
  uint64_t highest = 0;
  std::lock_guard lock(mutex_);
  for (; candidates; candidates &= candidates - 1) {
    const auto slot = std::countr_zero(candidates);
    const auto& target = slice.Source(slot).target;
    const auto it = clients_.find(target.disk_id);
    const bool cached = it != clients_.end() && it->second->node_id == target.node_id;
    if (warm && !cached) continue;
    const auto score = cached ? it->second->rank : kyte::protocol::ReadSources::Rank(affinity_, target.disk_id);
    if (winner == 64 || (cached != warm ? cached : score > highest)) {
      winner = slot;
      warm = cached;
      highest = score;
    }
  }
  return winner;
}

Status BlobConnections::EnsurePool() {
  std::lock_guard lock(pool_mutex_);
  if (pool_) return {};
  auto charge = pool_charge_.Sibling();
  const auto bytes = BlobIoPlan::ThreadBytes(SystemUtil::NativeThreadStackBytes());
  if (bytes > UINT64_MAX / threads_ || !charge.TryGrow(threads_ * bytes))
    return {KYTESTORE_OUT_OF_MEMORY, "network thread budget exhausted"};
  kytestore_io_pool* pool = nullptr;
  const auto code = kytestore_io_pool_create_elastic(threads_, depth_, kIdleStreamUs, &pool);
  if (code) return {code, "network thread startup failed"};
  pool_.reset(pool);
  pool_charge_ = std::move(charge);
  return {};
}

Status BlobConnections::Connect(const ChunkServerTarget& target, ChunkServerEndpoint address, BlobId blob,
                                const Entry& entry, uint32_t index, std::shared_ptr<ChunkSdk>& out, bool* dialed,
                                kytestore_rdma_qp_info_t* applied) {
  if (!address.HasPort()) {
    auto status = BlobControlExecutor::Call([&] { return directory_.Resolve(target, address); });
    if (!status.ok()) return status;
  }
  ChunkSdkOptions opts;
  opts.target = target;
  opts.host = address.ip;
  opts.port = address.port;
  opts.rdma_port = address.rdma_port;
  opts.transport_protocol = transport_protocol_;
  opts.rdma_params = rdma_;
  opts.max_connections = BlobIoPlan::Lanes(lanes_, WorkersPerDisk(), index);
  opts.max_inflight_requests = std::max(opts.max_inflight_requests, lanes_);
  opts.timeout_us = std::min(directory_.TimeoutUs(), ChunkSdkOptions::kMaxTimeoutUs);
  auto started = EnsurePool();
  if (!started.ok()) return started;
  auto client = std::make_shared<BlobDiskConnection>();
  client->charge = memory::InstanceBudget::Lease(memory_);
  client->resolver = {directory_.CoordinatorSeeds(), blob.high};
  opts.resolve_context = &client->resolver;
  opts.resolve_target = kytestore_client_resolve_disk;
  // Disk routing state and its dispatcher live in the SDK cache. Data stream stacks are reported separately.
  constexpr uint64_t cache_bytes = BlobIoPlan::kDispatcherBytes;
  while (!client->charge.TryGrow(cache_bytes)) {
    if (applied) return {KYTESTORE_OUT_OF_MEMORY, "insufficient budget for a probe alongside existing connections"};
    std::shared_ptr<Entry> idle;
    {
      std::lock_guard lock(mutex_);
      idle = RetireIdle();
    }
    if (!idle) return {KYTESTORE_OUT_OF_MEMORY, "no idle disk connection to reclaim"};
  }
  if (dialed) *dialed = true;
  client->warm = entry.warm;
  // The first partition owns any remainder. Only it yields one lane when
  // the disk could exhaust the entire SDK and a second disk is warm.
  const bool yield = !index && lanes_ == depth_ && depth_ > 1;
  const kytestore_io_placement placement{static_cast<uint32_t>((entry.rank % threads_ + index) % threads_),
                                         opts.max_connections - unsigned(yield), client->warm.get()};
  auto status = client->OpenBound(opts, pool_.get(), applied, workers_per_disk_ > 1 ? &placement : nullptr);
  if (!status.ok()) return status;
  out = std::move(client);
  return {};
}

#ifdef KYTE_ENABLE_RDMA
Status BlobConnections::ProbeDisk(const kyte::coordinator::LiveDisk& disk, kytestore_rdma_qp_info_t& qp) {
  const ChunkServerTarget target{disk.node_id, disk.disk_id};
  memory::InstanceBudget::Lease charge(memory_);
  if (!charge.TryGrow(Entry::Reservation(target, WorkersPerDisk())))
    return {KYTESTORE_OUT_OF_MEMORY, "disk probe cache budget exhausted"};
  auto replacement = std::make_shared<Entry>(disk.node_id, kyte::protocol::ReadSources::Rank(affinity_, disk.disk_id),
                                             std::move(charge), WorkersPerDisk());
  std::shared_ptr<Entry> previous;
  {
    std::lock_guard lock(mutex_);
    if (auto it = clients_.find(disk.disk_id); it != clients_.end()) previous = it->second;
  }
  // The initial bind borrows this deadline. Subsequent I/O on the retained client uses its normal timeout.
  BlobDeadline attempt(BlobDeadline::Current().Capped(timeout_us_));
  auto& slot = replacement->workers.front();
  slot = std::make_shared<Binding>();
  auto result = Connect(target, disk.endpoint, {directory_.Coordinators().cluster_id(), 0}, *replacement, 0,
                        slot->client, nullptr, &qp);
  if (!result.ok()) return result;
  slot->connecting = false;
  metrics_.OpenedDispatcher(++replacement->bound);
  {
    // Publish only a verified CS binding. In-flight callers retain their old client across the swap.
    std::lock_guard lock(mutex_);
    auto& current = clients_[disk.disk_id];
    if (current && current != previous && current->node_id != disk.node_id)
      return {KYTESTORE_CONFLICT, "disk owner changed during RDMA probe"};
    current.swap(replacement);
  }
  return {};
}

Status BlobConnections::ProbeAndSetParams(kytestore_rdma_qp_info_t* applied) {
  if (transport_protocol_ != TransportProtocol::kRDMA) return {KYTESTORE_INVALID_ARGUMENT, "RDMA probe requires RDMA"};
  const auto deadline = BlobDeadline::Current().Capped(directory_.TimeoutUs());
  BlobDeadline scope(deadline);
  const auto& coordinators = directory_.Coordinators();
  kyte::coordinator::DiskPage page;
  Status last{KYTESTORE_UNAVAILABLE, "no reachable live RDMA disk"};
  for (;;) {
    if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "RDMA probe deadline"};
    std::vector<kyte::coordinator::LiveDisk> disks;
    auto listed = BlobControlExecutor::Call([&] { return coordinators.ListDisks(page, disks, deadline.Remaining()); });
    if (!listed.ok())
      return {static_cast<kytestore_status_t>(listed.code), std::move(listed.message),
              static_cast<kytestore_status_t>(listed.cause)};
    for (const auto& disk : disks) {
      if (disk.disk_id <= page.after_disk_id) return {KYTESTORE_PROTOCOL_ERROR, "invalid RDMA disk directory cursor"};
      page.after_disk_id = disk.disk_id;
      if (!disk.endpoint.rdma_port || !disk.session || !disk.remaining_lease_us ||
          disk.access == kyte::coordinator::DiskAccess::Offline)
        continue;
      if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "RDMA probe deadline"};
      kytestore_rdma_qp_info_t qp{};
      last = ProbeDisk(disk, qp);
      if (last.ok()) {
        if (applied) *applied = qp;
        return {};
      }
      if (last.code == KYTESTORE_OUT_OF_MEMORY) return last;
    }
    if (disks.size() < page.limit) return last;
  }
}
#endif
// Inspect reachability without sending user data. A whole-step preflight prevents a known-offline
// required disk from turning an otherwise unissued Append into a partial distributed write.
Status BlobConnections::CheckDisk(BlobId blob, const Unit& unit, const std::shared_ptr<ChunkSdk>& bound,
                                  bool last_read_source) {
  if (!disk_health_.Cooling()) return {};
  const auto admission = disk_health_.Begin(unit.target, SystemUtil::MonotonicMicros(), last_read_source);
  if (admission == BlobDiskHealth::Admission::Allow) return {};
  if (admission == BlobDiskHealth::Admission::Cooling) {
    metrics_.Disk(BlobMetrics::Skip);
    return {KYTESTORE_UNAVAILABLE, "ChunkServer disk is cooling"};
  }
  metrics_.Disk(BlobMetrics::ProbeStarted);
  bool reachable = false;
  Status result;
  try {
    std::shared_ptr<ChunkSdk> disk = bound;
    if (!disk) result = Get(unit.target, unit.endpoint, blob, disk);
    if (result.ok()) {
      ChunkInfo info{};
      result = disk->GetChunkInfo(unit.id, info);
      // Private candidates normally have no instance yet. A bound CS returning NotFound proves reachability.
      reachable = result.ok() || result.code == KYTESTORE_NOT_FOUND || result.code == KYTESTORE_CHUNK_DELETED;
      if (result.ok() && unit.uid && info.unique_id != unit.uid)
        result = {KYTESTORE_CONFLICT, "disk probe found a replaced Chunk instance"};
      if (!unit.uid && result.code == KYTESTORE_NOT_FOUND) result = {};
    }
  } catch (...) {
    disk_health_.FinishProbe(unit.target, false, SystemUtil::MonotonicMicros());
    throw;
  }
  disk_health_.FinishProbe(unit.target, reachable, SystemUtil::MonotonicMicros());
  if (reachable) metrics_.Disk(BlobMetrics::Recovered);
  if (result.code == KYTESTORE_OUTCOME_UNKNOWN)
    return {KYTESTORE_UNAVAILABLE, "disk reachability probe lost its reply", result.cause_code};
  return result;
}

void BlobConnections::ObserveDiskFailure(BlobId blob, const Unit& unit, kytestore_status_t cause) noexcept {
  if (cause != KYTESTORE_UNAVAILABLE && cause != KYTESTORE_IO_TIMEOUT && cause != KYTESTORE_IO_ERROR &&
      cause != KYTESTORE_DEADLINE_EXCEEDED)
    return;
  try {
    if (!disk_health_.Failed(unit.target, SystemUtil::MonotonicMicros())) return;
    metrics_.Disk(BlobMetrics::Open);
    LOG_EVERY_N_SECONDS(WARNING, 5, (logging::Fields{unit.uid, unit.target.node_id, unit.target.disk_id}),
                        "SDK disk cooldown opened cluster_id=%llu blob=%llu group=%llu chunk=%llu cause=%s",
                        (unsigned long long)blob.high, (unsigned long long)blob.low, (unsigned long long)unit.group_id,
                        (unsigned long long)unit.id, kytestore_status_label(cause));
    RequestCheck(blob, unit, 0);
  } catch (...) {
    metrics_.Disk(BlobMetrics::CheckFailed);
  }
}

void BlobConnections::RequestCheck(BlobId blob, const Unit& unit, uint64_t read_end) noexcept {
  if (!unit.uid || !unit.group_id) return;
  try {
    auto runtime = owner_.shared_from_this();
    kyte::meta::ChunkCheckHint hint{blob, unit.group_id, unit.slot, unit.target, unit.id, unit.uid, read_end};
    // One best-effort hint per outage. MS verifies the bound identity and owns every isolation decision.
    const auto rejected = BlobExecutor::Requests().Post(runtime, [runtime, hint = std::move(hint)](bool started) {
      kytestore_status_t status = KYTESTORE_OUT_OF_MEMORY;
      if (started) {
        try {
          BlobDeadline scope(BlobDeadline::Deadline(
                                 std::min(runtime->directory.TimeoutUs(), uint64_t(runtime->write_timeout_ms) * 1000)),
                             0);
          std::monostate reply;
          status = runtime->directory.Request(BlobDirectory::Wire::Op::RequestChunkCheck, hint.blob, reply, hint).code;
        } catch (...) {
          status = KYTESTORE_INTERNAL;
        }
      }
      runtime->metrics.Disk(status ? BlobMetrics::CheckFailed : BlobMetrics::CheckSent);
      if (status)
        LOG_EVERY_N_SECONDS(
            WARNING, 30, (logging::Fields{hint.unique_id, hint.target.node_id, hint.target.disk_id}),
            "SDK disk inspection request failed cluster_id=%llu blob=%llu group=%llu chunk=%llu code=%s",
            (unsigned long long)hint.blob.high, (unsigned long long)hint.blob.low, (unsigned long long)hint.group_id,
            (unsigned long long)hint.unit_id, kytestore_status_label(status));
    });
    if (rejected) metrics_.Disk(BlobMetrics::CheckFailed);
  } catch (...) {
    metrics_.Disk(BlobMetrics::CheckFailed);
  }
}

Status BlobConnections::Read(BlobId blob, const ReadSlice::Unit& source, uint64_t offset, char* output, size_t length,
                             bool last_resort, bool& skipped, BlobRpcSlots* slots, uint64_t revision) {
  const iovec segment{output, length};
  return Read(blob, source, offset, {&segment, 1}, length, last_resort, skipped, slots, false, revision);
}
Status BlobConnections::Read(BlobId blob, const ReadSlice::Unit& source, uint64_t offset, std::span<const iovec> output,
                             size_t length, bool last_resort, bool& skipped, BlobRpcSlots* slots,
                             bool localize_range_fault, uint64_t revision) {
  if (!cache_ || !revision || !source.uid || !length)
    return ReadRemote(blob, source, offset, output, length, last_resort, skipped, slots, localize_range_fault);
  skipped = false;
  const client::CacheSource key{
      blob.high, blob.low, source.id, source.uid, revision, source.target.node_id, source.target.disk_id};
  return BlobCachedRead::Read(
      *cache_, key, offset, output, length, [&](uint64_t at, std::span<const iovec> buffers, size_t bytes) {
        return ReadRemote(blob, source, at, buffers, bytes, last_resort, skipped, slots, localize_range_fault);
      });
}
Status BlobConnections::MultiReadChunk(BlobId blob, const Unit& source, std::span<kytestore_chunk_read_range_t> ranges,
                                       bool& skipped, BlobRpcSlots* slots) {
  // The envelope is only used to detect overlapping cooldowns. Never mark the holes as damaged.
  const auto start = ranges.front().offset;
  const auto end = ranges.back().offset + ranges.back().length;
  return ReadRemote(blob, source, start, {}, end - start, false, skipped, slots, true, ranges);
}
Status BlobConnections::ReadRemote(BlobId blob, const ReadSlice::Unit& source, uint64_t offset,
                                   std::span<const iovec> output, size_t length, bool last_resort, bool& skipped,
                                   BlobRpcSlots* slots, bool localize_range_fault,
                                   std::span<kytestore_chunk_read_range_t> sparse) {
  skipped = false;
  if (!source.uid) return {KYTESTORE_CONFLICT, "unbound Blob read source"};
  BlobRpcSlots::Permit permit(slots);
  if (permit.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "read window deadline", KYTESTORE_BUSY};
  BlobDeadline attempt(BlobDeadline::Current().Capped(timeout_us_));
  if (BlobDeadline::Current().Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, {}};
  if (disk_health_.Cooling()) {
    auto status = CheckDisk(blob, source, {}, last_resort);
    if (!status.ok()) {
      skipped = true;
      return status;
    }
  }
  auto probe = health_.Begin(source, offset, length, last_resort);
  if (!sparse.empty() && (probe.skip || probe.id)) {
    // An active disk cooldown covers every run. A suspect interval in a gap or an expired probe
    // still needs the ordinary per-range checks. Release any probe before planning those reads.
    health_.Finish(probe, source, offset, length, KYTESTORE_BUSY);
    skipped = true;
    if (kyte::protocol::ReadSources::Stalled(probe.skip)) {
      metrics_.CooldownSkip();
      return {probe.skip, {}};
    }
    return {KYTESTORE_BUSY, {}};
  }
  if (probe.skip) {
    skipped = true;
    metrics_.CooldownSkip();
    return {probe.skip, "read source is cooling"};
  }
  if (probe.id) metrics_.Probe();
  try {
    std::shared_ptr<ChunkSdk> disk;
    bool dialed = false;
    auto status = Get(source.target, source.endpoint, blob, disk, &dialed, true);
    // A missing route or corrupt control reply prevented the read. Neither proves that a Chunk
    // is absent or corrupt. Only a completed data request can supply that evidence.
    if (status.code == KYTESTORE_NOT_FOUND || kyte::protocol::ReadSources::IntegrityError(status.code)) {
      status = {KYTESTORE_UNAVAILABLE, std::move(status.message)};
    } else if (status.ok()) {
      if (!sparse.empty()) {
        status = disk->MultiReadChunk(source.id, source.uid, sparse.data(), sparse.size());
        if (status.ok()) {
          for (const auto& item : sparse) {
            using Sources = kyte::protocol::ReadSources;
            if (!item.status) continue;
            if (item.count > 1 && Sources::Scope(item.status) == Sources::FaultScope::Range) continue;
            if (health_.Finish({}, source, item.offset, item.length, item.status) &&
                item.status == KYTESTORE_READ_PAST_END)
              RequestCheck(blob, source, item.offset + item.length);
          }
        }
      } else if (output.size() == 1) {
        uint64_t got = 0;
        status = disk->ReadUnitInto(source.id, source.uid, offset, output.front().iov_base, length, got);
        if (status.ok() && got != length) status = {KYTESTORE_READ_PAST_END, "short unit read inside adopted range"};
      } else {
        status = disk->ReadUnitIntoV(source.id, source.uid, offset, output.data(), output.size());
      }
    }
    // A disconnected read can be replayed safely. Local queue deadlines and
    // a failed Coordinator lookup do not provide disk-health evidence.
    if (status.code == KYTESTORE_OUTCOME_UNKNOWN) {
      const auto cause = status.cause_code;
      status.code = cause == KYTESTORE_IO_ERROR || cause == KYTESTORE_CLOSED || cause == KYTESTORE_OK ||
                            cause == KYTESTORE_OUTCOME_UNKNOWN
                        ? KYTESTORE_UNAVAILABLE
                        : cause;
    }
    // A scatter read can fail on just one constituent page. Its narrower retries record the affected interval.
    using Sources = kyte::protocol::ReadSources;
    const bool ambiguous = localize_range_fault && Sources::SourceFailure(status.code) &&
                           Sources::Scope(status.code) == Sources::FaultScope::Range;
    if ((disk || dialed) && (status.code == KYTESTORE_UNAVAILABLE || status.code == KYTESTORE_IO_TIMEOUT))
      ObserveDiskFailure(blob, source, status.code);
    if (health_.Finish(probe, source, offset, length, (disk || dialed) && !ambiguous ? status.code : KYTESTORE_BUSY) &&
        status.code == KYTESTORE_READ_PAST_END)
      RequestCheck(blob, source, offset + length);
    return status;
  } catch (...) {
    health_.Finish(probe, source, offset, length, KYTESTORE_INTERNAL);
    throw;
  }
}

}  // namespace kytestore::blob
#endif
