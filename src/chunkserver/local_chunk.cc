#include "chunkserver/local_chunk.h"

#include <algorithm>
#include <cstring>
#include <exception>
#include <limits>

#include "common/fault_injection.h"
#include "common/log.h"
#include "protocol/chunk_header.h"

namespace kyte::v2::local {
// An exception after a possible durable mutation cannot be treated as a clean
// rejection. Stop normal access without allocating a quarantine map entry.
struct LocalChunkStore::ExceptionFence {
  bool& fenced;                                       // Store mutation fence to raise on an unexpected exception.
  bool armed = false;                                 // Cleanup must fence mutations if unwinding begins.
  const int exceptions = std::uncaught_exceptions();  // Exception count captured at entry to detect unwinding.
  ~ExceptionFence() noexcept {
    if (armed && std::uncaught_exceptions() > exceptions) fenced = true;
  }
};

struct LocalChunkStore::CachedPage {
  explicit CachedPage(const std::shared_ptr<size_t>& count) noexcept : resident(count) { ++*resident; }
  ~CachedPage() { --*resident; }
  CachedPage(const CachedPage&) = delete;
  CachedPage& operator=(const CachedPage&) = delete;
  std::shared_ptr<size_t> resident;  // Shared byte-accounting counter for cached pages.
  Page data{};                       // Owned aligned tail page.
};

struct LocalChunkStore::TailSnapshot {
  std::shared_ptr<CachedPage> cached;  // Immutable until the cache is its sole owner.
  Page scratch;                        // Request-owned storage on a cache miss or with the cache disabled.
  const Page& Data() const noexcept { return cached ? cached->data : scratch; }
};

struct LocalChunkStore::PendingTail {
  PendingTail(LocalChunkStore& store, uint64_t id) noexcept : store(store), id(id) {}
  ~PendingTail() { Release(); }
  PendingTail(const PendingTail&) = delete;
  PendingTail& operator=(const PendingTail&) = delete;
  Result Pin(const ChunkState& state, IoTrace* trace, IoDeadline deadline);
  void Release() noexcept {
    if (published) {
      store.pending_tails_.erase(id);
      published = false;
    }
    snapshot.cached.reset();
  }
  LocalChunkStore& store;  // Store receiving the completed tail.
  uint64_t id;             // Logical Chunk owning this tail.
  TailSnapshot snapshot;   // Tail data held across the write.
  bool published = false;  // The new tail was installed in the cache.
};

Result ChunkFS::ExtendWriteSequence() {
  if (last_write_seq_sn_ == UINT64_MAX) return {Code::kNoSpace, "disk write sequence exhausted"};
  if (reserving_write_seq_) return {Code::kBusy, "disk write sequence reservation in progress"};
  reserving_write_seq_ = true;
  struct Reservation {
    bool& busy;  // Operation reservation released at scope exit.
    ~Reservation() { busy = false; }
  } reservation{reserving_write_seq_};
  // At startup the clock floor can be far ahead of the on-disk reservation.
  const auto next =
      last_write_seq_sn_ + std::min(ChunkStoreOptions::kWriteSeqReservationSize, UINT64_MAX - last_write_seq_sn_);
  auto result = PersistWriteSeqLimit(next);
  if (!result.ok()) {
    result.message = "reserve disk write sequence through " + std::to_string(next) + ": " + result.message;
    return result;
  }
  write_seq_limit_ = next;
  return {};
}

Result ChunkFS::AcquirePages(std::size_t count, PageBuffer& output, IoTrace* trace) {
  KYTE_FAULT_RETURN("memory.pages");
  if (output.data || !count || count > ChunkStoreOptions::kMaxIoBatchPages)
    return {Code::kInvalidArgument, "invalid IO batch size"};
  try {
    auto* data = static_cast<Page*>(kytestore::memory::Allocate(count * kPageBytes, kPageBytes));
    output = PageBuffer(data, count, nullptr, [](void*, Page* p) noexcept { kytestore::memory::Free(p, kPageBytes); });
    return {};
  } catch (const std::bad_alloc&) {
    return {Code::kOutOfMemory, {}};
  }
}
Result ChunkFS::AcquireBuffer(uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace) try {
  output.Reset();
  KYTE_FAULT_RETURN("memory.pages");
  auto result = kytestore::client::ValidateRange(offset, length);
  if (!result.ok()) return result;
  result = kytestore::client::ValidatePayload(length);
  if (!result.ok()) return result;
  ChunkBuffer buffer;
  buffer.offset = offset;
  buffer.length = length;
  buffer.page_count = ChunkBuffer::Pages(offset, length);
  buffer.block_pages = buffer.page_count;
  if (buffer.page_count) {
    buffer.blocks.resize(1);
    auto* pages = static_cast<Page*>(kytestore::memory::Allocate(buffer.page_count * kPageBytes, kPageBytes));
    buffer.blocks[0] = PageBuffer(pages, buffer.page_count, nullptr,
                                  [](void*, Page* p) noexcept { kytestore::memory::Free(p, kPageBytes); });
  }
  output = std::move(buffer);
  return {};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
}
Result ChunkFS::ReadPages(ChunkObjectKey id, std::uint64_t index, std::span<Page> pages, IoTrace* trace,
                          IoDeadline deadline) {
  for (auto& page : pages) {
    if (deadline.Expired()) return IoDeadline::Rejected();
    auto result = ReadPage(id, index++, page, trace);
    if (!result.ok()) return result;
  }
  return {};
}
Result ChunkFS::WritePages(ChunkObjectKey id, std::uint64_t index, std::span<const Page> pages, IoTrace* trace,
                           IoDeadline deadline) {
  if (deadline.Expired()) return IoDeadline::Rejected();
  const auto first = index;
  for (const auto& page : pages) {
    auto result = WritePage(id, index, page, trace);
    if (!result.ok()) {
      result.data_io_not_started = index == first && (result.data_io_not_started || result.code == Code::kBusy);
      return result;
    }
    ++index;
  }
  return {};
}

LocalChunkStore::LocalChunkStore(LocalKV& kv, ChunkFS& fs, std::uint64_t max_chunk_bytes, std::size_t tail_cache_bytes)
    : kv_(&kv), cache_capacity_(tail_cache_bytes / kPageBytes), fs_(fs), default_capacity_(max_chunk_bytes) {}
LocalChunkStore::LocalChunkStore(ChunkFS& fs, std::size_t tail_cache_bytes, std::uint64_t max_chunk_bytes)
    : cache_capacity_(tail_cache_bytes / kPageBytes), fs_(fs), default_capacity_(max_chunk_bytes) {}

// On the owner, reserve prospective allocations before the first yielding operation.
// A partially allocated request may be counted twice until it completes; a peer can retry Busy.
Result LocalChunkStore::AttachDisk(DiskSpace& disk, uint64_t image_bytes) {
  DiskAllocationSpace local;
  auto status = fs_.GetDiskAllocation(local);
  if (!status.ok()) return status;
  if (shared_disk_ || !disk.Add(local, image_bytes))
    return {Code::kInvalidArgument, "inconsistent partition allocation units"};
  shared_disk_ = &disk;
  RefreshDisk();
  return {};
}
void LocalChunkStore::RefreshDisk(uint64_t release) {
  if (!shared_disk_) return;
  DiskAllocationSpace s;
  if (!fs_.GetDiskAllocation(s).ok()) return;
  const uint64_t used = s.total_units - s.free_units;
  shared_disk_->Reconcile(used, charged_units_, release);
  charged_units_ = used;
}
unsigned LocalChunkStore::FreeSpacePercent() const {
  DiskAllocationSpace s;
  if (shared_disk_)
    s = shared_disk_->Admission();
  else if (!fs_.GetDiskAllocation(s).ok())
    return 100;
  if (!s.total_units) return shared_disk_ ? 0 : 100;  // A blocked backing filesystem admits no growth.
  if (s.free_units > s.total_units) return 100;
  return static_cast<unsigned>(100.0 * s.free_units / s.total_units);
}
bool LocalChunkStore::AcceptsNewGroups() const {
  DiskAllocationSpace space;
  if (IsFenced() || !fs_.GetDiskAllocation(space).ok()) return false;
  if (shared_disk_) space = shared_disk_->Admission();
  return !space.unit_bytes ||
         space.AllowsGrowth(stop_writing_capacity_rate_, space.UnitsFor(kPageBytes), reserved_write_units_);
}

struct LocalChunkStore::WriteReservation {
  LocalChunkStore& store;  // Store that owns the write admission.
  uint64_t units = 0;      // Physical allocation units held until completion.
  ~WriteReservation() {
    if (store.shared_disk_)
      store.RefreshDisk(units);
    else
      store.reserved_write_units_ -= units;
  }

  Result Admit(uint64_t allocated_extent, uint64_t requested_extent) {
    DiskAllocationSpace space;
    auto result = store.fs_.GetDiskAllocation(space);
    if (!result.ok()) {
      result.data_io_not_started = true;
      return result;
    }
    if (!space.unit_bytes) return {};
    if (store.shared_disk_) space = store.shared_disk_->Admission();
    const uint64_t used = space.total_units - space.free_units;
    const uint64_t growth =
        requested_extent == allocated_extent ? 0 : space.UnitsFor(requested_extent) - space.UnitsFor(allocated_extent);
    if (!space.AllowsGrowth(store.stop_writing_capacity_rate_, growth)) {
      result = {Code::kNoSpace, "disk write watermark " + std::to_string(store.stop_writing_capacity_rate_) +
                                    "%: used_bytes=" + std::to_string(used * space.unit_bytes) +
                                    ", usable_bytes=" + std::to_string(space.total_units * space.unit_bytes) +
                                    ", growth_bytes=" + std::to_string(growth * space.unit_bytes)};
    } else if (store.shared_disk_
                   ? !store.shared_disk_->Reserve(growth, store.stop_writing_capacity_rate_)
                   : !space.AllowsGrowth(store.stop_writing_capacity_rate_, growth, store.reserved_write_units_)) {
      result = {Code::kBusy, "disk write watermark reserved by in-flight writes"};
    } else {
      units = growth;
      if (!store.shared_disk_) store.reserved_write_units_ += units;
      return {};
    }
    ++store.watermark_rejections_;
    result.data_io_not_started = true;
    result.admission_neutral = true;
    return result;
  }
};

// Service snapshots run on the owner. Keep this scan out of GetIoResources(),
// which also feeds foreground admission on every request.
TrimReadMetrics LocalChunkStore::GetTrimReadMetrics() const noexcept {
  auto result = trim_reads_;
  if (!trimming_.empty()) {
    result.active = trimming_.size();
    const auto now = kytestore::SystemUtil::MonotonicMicros();
    for (const auto& [id, trim] : trimming_) result.oldest_us = std::max(result.oldest_us, now - trim.started_us);
  }
  return result;
}

IoResourceMetrics LocalChunkStore::GetIoResources(bool include_disk_allocation) const {
  auto r = fs_.GetIoResources();
  r.tail_wait = tail_waiters_.Snapshot();
  r.metadata = kv_->Metadata();
  DiskAllocationSpace space;
  if (include_disk_allocation && fs_.GetDiskAllocation(space).ok() && space.unit_bytes)
    r.disk_allocation = shared_disk_ ? shared_disk_->Sample() : space;
  r.stop_writing_capacity_rate = stop_writing_capacity_rate_;
  r.watermark_rejections = watermark_rejections_;
  return r;
}

Result ChunkFS::DiscoverRepairObject(LocalKV& directory, ChunkObjectKey key) {
  ChunkState selected;
  auto found = directory.Get(key.id, selected);
  if (!found.ok() && found.code != Code::kNotFound) return found;
  if (!found.ok() || selected.Object(key.id) != key) repair_garbage.insert(key);
  return {};
}
Result LocalChunkStore::ReclaimRepairObjects() try {
  if (lifecycle_failed_) return {Code::kJournalUnavailable, {}};
  if (reclaiming_repair_ || fs_.repair_garbage.empty()) return {};
  reclaiming_repair_ = true;
  struct Guard {
    LocalChunkStore& store;  // Store whose scoped operation must be finalized.
    ~Guard() {
      store.reclaiming_repair_ = false;
      store.reclaiming_object_.reset();
    }
  } guard{*this};
  Result last;
  if (reclaim_cursor_ && fs_.repair_garbage.upper_bound(*reclaim_cursor_) == fs_.repair_garbage.end())
    reclaim_cursor_.reset();
  for (size_t n = 0; n < 32; ++n) {
    const auto it = reclaim_cursor_ ? fs_.repair_garbage.upper_bound(*reclaim_cursor_) : fs_.repair_garbage.begin();
    if (it == fs_.repair_garbage.end()) break;
    const auto key = *it;
    reclaim_cursor_ = key;
    reclaiming_object_ = key;
    if (repair_target_ == key.id || active_reads_.contains(key)) continue;
    ChunkState current;
    auto result = GetState(key.id, current);
    if (!result.ok() && result.code != Code::kNotFound) return result;
    if (result.ok() && current.Object(key.id) == key) {
      fs_.repair_garbage.erase(key);
      continue;
    }
    result = fs_.VerifyGarbage(key, !key.generation && result.code == Code::kNotFound);
    if (result.code == Code::kConflict) {
      LOG(WARNING, kytestore::logging::Fields{key.generation}, "orphan_retained chunk=%llu generation=%llu detail=%s",
          (unsigned long long)key.id, (unsigned long long)key.generation, result.message.c_str());
      fs_.repair_garbage.erase(key);
      continue;
    }
    if (!result.ok()) {
      last = std::move(result);
      continue;
    }
    if (lifecycle_failed_) return {Code::kJournalUnavailable, {}};
    result = GetState(key.id, current);
    if (!result.ok() && result.code != Code::kNotFound) return result;
    if ((result.ok() && current.Object(key.id) == key) || active_reads_.contains(key) || repair_target_ == key.id)
      continue;
    result = fs_.Delete(key);
    RefreshDisk();
    if (result.ok()) {
      LOG(INFO, kytestore::logging::Fields{key.generation}, "orphan_reclaimed chunk=%llu generation=%llu",
          (unsigned long long)key.id, (unsigned long long)key.generation);
      fs_.repair_garbage.erase(key);
    } else {
      LOG_EVERY_N_SECONDS(WARNING, 5, kytestore::logging::Fields{key.generation},
                          "repair_reclaim chunk=%llu generation=%llu code=%s", (unsigned long long)key.id,
                          (unsigned long long)key.generation, kytestore::client::CodeName(result.code));
      last = std::move(result);
    }
    if (lifecycle_failed_) return {Code::kJournalUnavailable, {}};
  }
  return last;
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
}
Result LocalChunkStore::ReplicaInfo(uint64_t id, ChunkState& state) {
  if (lifecycle_failed_) return {Code::kJournalUnavailable, {}};
  auto result = GetState(id, state);
  if (result.ok() && state.status != ChunkStatus::LogicalDeleted) {
    if (const auto f = fenced_.find(id); f != fenced_.end()) {
      state.SetStatus(f->second.status);
      state.LimitReads(f->second.read_end);
    }
  }
  return result;
}
Result LocalChunkStore::OpenReplicaView(uint64_t id, ChunkState& state) {
  auto result = Load(id, state);
  if (!result.ok()) return result;
  if (state.status != ChunkStatus::Sealed || !state.target.revision || state.NeedsWriteRecovery())
    return {Code::kConflict, "repair source requires a healthy sealed revision"};
  if (HasMutation(id) || repair_target_ == id) return {Code::kBusy, "source has an active mutation"};
  ++source_views_[id];
  return {};
}
Result LocalChunkStore::ReadReplicaRange(uint64_t id, uint64_t uid, uint64_t offset, size_t length, ChunkBuffer& data,
                                         uint64_t& previous_sn, IoTrace* trace, IoDeadline deadline) {
  data.Reset();
  ChunkState current;
  auto result = Load(id, current);
  if (!result.ok()) return result;
  if (!length || !source_views_.contains(id) || current.unique_id != uid || current.status != ChunkStatus::Sealed ||
      current.NeedsWriteRecovery())
    return {Code::kConflict, "repair source view changed"};
  result = ReadData(id, offset, length, data, trace, deadline, true);
  if (!result.ok()) return result;
  if (ChunkFormat::WriteSeqSn(data.At(0)) < previous_sn) {
    data.Reset();
    return Fence(id, current, {Code::kInvalidPage, "decreasing source sequence between repair windows"},
                 ChunkStatus::BrokenReadOnly, offset - offset % kPayloadBytes);
  }
  previous_sn = ChunkFormat::WriteSeqSn(data.At(data.page_count - 1));
  return {};
}
void LocalChunkStore::CloseReplicaView(uint64_t id) noexcept {
  auto it = source_views_.find(id);
  if (it != source_views_.end() && !--it->second) source_views_.erase(it);
}
Result LocalChunkStore::GetState(std::uint64_t id, ChunkState& state) {
  auto result = kv_->Get(id, state);
  if (result.ok()) kytestore::tracing::Context::ObserveInstance(id, state.unique_id);
  return result;
}
Result LocalChunkStore::PutState(std::uint64_t id, const ChunkState& state) try {
  auto result = kv_->Put(id, state);
  if (result.ok()) kytestore::tracing::Context::ObserveInstance(id, state.unique_id);
  if (!result.ok() && lifecycle_) {
    kv_->InvalidateSnapshot();
    lifecycle_failed_ = true;
  }
  return result;
} catch (...) {
  if (lifecycle_) {
    kv_->InvalidateSnapshot();
    lifecycle_failed_ = true;
  }
  throw;
}
Result LocalChunkStore::PersistState(uint64_t id, ChunkState& state, LifecycleChange change, uint64_t retired_uid) {
  kytestore::tracing::StageTimer wait(IoStage::JournalWait);
  while (lifecycle_busy_) {
    if (!cooperative_yield_) return {Code::kConflict, "lifecycle requires cooperative scheduler"};
    cooperative_yield_();
  }
  wait.Stop();
  if (lifecycle_failed_) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
  ChunkState current;
  if (change == LifecycleChange::Install && (repair_target_ != id || GetState(id, current).code != Code::kBusy))
    return {Code::kConflict, "installation reservation changed"};
  if (change == LifecycleChange::Replace &&
      (!GetState(id, current).ok() || current.unique_id != retired_uid || !current.CanReplaceWith(state.target)))
    return {Code::kConflict, "old repair instance has changed"};
  if (change == LifecycleChange::Freeze &&
      (marking_.contains(id) || !GetState(id, current).ok() || current.unique_id != state.unique_id ||
       current.chunk_journal_sn != state.chunk_journal_sn))
    return {Code::kBusy, "local evidence changed while freezing"};
  if (change != LifecycleChange::Freeze && IsBroken(state.status)) {
    if (GetState(id, current).ok() && current.unique_id != state.unique_id)
      return {Code::kConflict, "retired chunk instance"};
    if (deleting_.contains(id) || (GetState(id, current).ok() && current.status == ChunkStatus::LogicalDeleted))
      return {Code::kConflict, "delete superseded broken transition"};
    const auto fence = fenced_.find(id);
    if (fence != fenced_.end()) {
      if (fence->second.status != state.status) return {Code::kConflict, "superseded chunk isolation"};
      if (GetState(id, current).ok()) {
        if (current.chunk_journal_sn != state.chunk_journal_sn) {
          if (!marking_.contains(id) || publishing_repair_)
            return {Code::kConflict, "damage record changed during publication"};
          const auto damage = state.damage;
          static_cast<ReplicaControl&>(state) = current;
          state.damage = damage;
          state.chunk_journal_sn = current.chunk_journal_sn;
        }
        state.length = state.target.revision ? std::min(state.length, current.length) : current.length;
        state.seal_time = current.seal_time;
        state.status.phase = current.status.phase;
        state.read_limit = current.read_limit;
        if (state.status.health != ReplicaHealth::BrokenReadOnly) state.read_limit = UINT64_MAX;
        state.LimitReads(fence->second.read_end);
      }
    }
  }
  if (recovering_id_ == id && !IsBroken(state.status) && fenced_.contains(id))
    return {Code::kConflict, "recovery superseded by foreground isolation"};
  if (change != LifecycleChange::Replace && state.status == ChunkStatus::Sealed && fenced_.contains(id) &&
      !(publishing_repair_ && repair_target_ == id))
    return {Code::kChunkBroken, "chunk isolated before seal journal"};
  lifecycle_busy_ = true;
  struct Guard {
    bool& busy;  // Busy flag cleared when the guarded operation exits.
    ~Guard() { busy = false; }
  } guard{lifecycle_busy_};
  Result result;
  switch (change) {
    case LifecycleChange::Update:
    case LifecycleChange::Freeze:
      result = lifecycle_->Persist(id, state);
      break;
    case LifecycleChange::PhysicalDelete:
      result = lifecycle_->PhysicalDelete(id, state.chunk_journal_sn);
      break;
    case LifecycleChange::Install:
      result = lifecycle_->Install(id, state);
      break;
    case LifecycleChange::Replace:
      result = lifecycle_->Replace(id, retired_uid, state);
      break;
  }
  if (!result.ok()) lifecycle_failed_ = true;
  return result;
}
void LocalChunkStore::DropTail(std::uint64_t id) {
  const auto it = cache_.find(id);
  if (it == cache_.end()) return;
  lru_.erase(it->second.lru);
  cache_.erase(it);
}
LocalChunkStore::CachedTail* LocalChunkStore::IndexTail(uint64_t id, uint64_t length,
                                                        std::shared_ptr<CachedPage> page) {
  auto it = cache_.find(id);
  if (it != cache_.end()) {
    it->second.page = std::move(page);
    it->second.length = length;
    lru_.splice(lru_.begin(), lru_, it->second.lru);
    return &it->second;
  }
  try {
    lru_.push_front(id);
    try {
      return &cache_.emplace(id, CachedTail{length, std::move(page), lru_.begin()}).first->second;
    } catch (...) {
      lru_.pop_front();
      throw;
    }
  } catch (const std::bad_alloc&) {
    return nullptr;
  }
}
LocalChunkStore::CachedTail* LocalChunkStore::CacheTail(uint64_t id, uint64_t length, const Page& page, IoTrace* trace,
                                                        uint64_t append_start) {
  if (!cache_capacity_) return nullptr;
  const size_t used = length % kPayloadBytes;
  if (!used) {
    DropTail(id);
    return nullptr;
  }
  auto it = cache_.find(id);
  // Readers can retain the previous version through a yield, even at the same EOF.
  if (it != cache_.end() && it->second.page.use_count() > 1) {
    DropTail(id);
    it = cache_.end();
  }
  CachedTail* entry = nullptr;
  if (it != cache_.end()) {
    entry = &it->second;
    lru_.splice(lru_.begin(), lru_, entry->lru);
  } else {
    if (*resident_tail_pages_ >= cache_capacity_ && !lru_.empty()) DropTail(lru_.back());
    if (*resident_tail_pages_ >= cache_capacity_) return nullptr;
    // Cache fill is optional, including after a successful disk write.
    try {
      entry = IndexTail(id, 0, std::make_shared<CachedPage>(resident_tail_pages_));
    } catch (const std::bad_alloc&) {
      return nullptr;
    }
    if (!entry) return nullptr;
  }
  auto& target = entry->page->data;
  const size_t previous = entry->length % kPayloadBytes;
  const size_t bytes = kHeaderBytes + used;
  const size_t retained =
      entry->length == append_start && append_start / kPayloadBytes == length / kPayloadBytes ? previous : 0;
  if (retained) {
    std::memcpy(target.data(), page.data(), kHeaderBytes);
    std::memcpy(target.data() + kHeaderBytes + retained, page.data() + kHeaderBytes + retained, used - retained);
  } else
    std::memcpy(target.data(), page.data(), bytes);
  if (previous > used) std::fill(target.begin() + bytes, target.begin() + kHeaderBytes + previous, std::byte{});
  IoTrace::Add(trace, IoCounter::TailCacheFillBytes, bytes - retained);
  entry->length = length;
  return entry;
}
bool LocalChunkStore::ReadUnavailable(uint64_t id) const {
  const auto it = fenced_.find(id);
  return it != fenced_.end() && it->second.status == ChunkStatus::BrokenNotAvailable;
}
Result LocalChunkStore::ClassifyFailure(uint64_t id, const ChunkState& state, Result error, uint64_t page) {
  if (error.code == Code::kOutcomeUnknown && error.cause != Code::kOk && error.cause != Code::kOutcomeUnknown) {
    const auto cause = error.cause;
    error.code = cause;
    error.cause = Code::kOk;
    auto classified = ClassifyFailure(id, state, std::move(error), page);
    classified.code = Code::kOutcomeUnknown;
    classified.cause = cause;
    return classified;
  }
  if (error.code == Code::kCrcFailed || error.code == Code::kInvalidPage)
    return Fence(id, state, std::move(error), ChunkStatus::BrokenReadOnly, UINT64_MAX, page,
                 page == UINT64_MAX ? UnknownRange : PageChecksum);
  if (fs_.DeviceFailure(error.code) && error.failed_eviction) {
    const auto victim = *error.failed_eviction;
    ChunkState evicted;
    if (!GetState(victim, evicted).ok() || evicted.Object(victim).generation != error.eviction_generation) return error;
    error.message += "; evicted_chunk=" + std::to_string(victim);
    return Fence(victim, evicted, std::move(error));
  }
  if (ProvenDamage(error) || fs_.DeviceFailure(error.code)) return Fence(id, state, std::move(error));
  return error;
}
Result LocalChunkStore::Fence(std::uint64_t id, ChunkState state, Result reason, ChunkStatus target, uint64_t read_end,
                              uint64_t page, uint32_t evidence) try {
  if (lifecycle_failed_) return reason;  // Preserve the failure that already fenced the store.
  // A concurrent reader may hold an older length. Preserve the current directory
  // observation when fencing rather than rolling its diagnostic length back.
  ChunkState current;
  if (GetState(id, current).ok()) {
    if (current.unique_id != state.unique_id || (publishing_repair_ && repair_target_ == id)) return reason;
    state = current;
  }
  if (state.status == ChunkStatus::LogicalDeleted || deleting_.contains(id)) return reason;
  if (!evidence)
    evidence = page != UINT64_MAX                          ? PageChecksum
               : read_end != UINT64_MAX                    ? SequenceRegression
               : target == ChunkStatus::BrokenNotAvailable ? StorageFailure
                                                           : ReplicaExcluded;
  // Identical observations can return the original read error immediately. Only a
  // distinct range waits for the in-flight journal entry, then merges its evidence.
  const auto active = fenced_.find(id);
  if (marking_.contains(id) && active != fenced_.end() && active->second.status == target &&
      active->second.read_end <= read_end) {
    ReplicaControl pending;
    pending.damage = active->second.damage;
    if (!pending.RecordDamage(evidence, page)) return reason;
  }
  // Concurrent reads can discover different regions while the journal is flushing.
  while (marking_.contains(id)) {
    if (!cooperative_yield_) return {Code::kBusy, "damage update in progress"};
    cooperative_yield_();
    if (lifecycle_failed_ || !GetState(id, current).ok() || current.unique_id != state.unique_id ||
        current.status == ChunkStatus::LogicalDeleted)
      return reason;
    state = current;
  }
  if (deleting_.contains(id) || (publishing_repair_ && repair_target_ == id)) return reason;
  const bool added = state.RecordDamage(evidence, page);
  if (state.status == ChunkStatus::BrokenNotAvailable) target = state.status.Summary();
  const auto pending = fenced_.find(id);
  if (!added &&
      (state.status == ChunkStatus::BrokenNotAvailable ||
       (state.status == target && !state.recheck_pending && state.ReadableEnd() <= read_end) ||
       (pending != fenced_.end() && (pending->second.status == ChunkStatus::BrokenNotAvailable ||
                                     (pending->second.status == target && pending->second.read_end <= read_end)))))
    return reason;
  marking_.insert(id);
  struct MarkGuard {
    std::set<uint64_t>& active;  // Set of Chunk IDs with a mark in progress.
    uint64_t id;                 // Chunk removed from the set on completion.
    ~MarkGuard() { active.erase(id); }
  } mark{marking_, id};
  LOG_EVERY_N_SECONDS(WARNING, 1, kytestore::logging::Fields{state.unique_id},
                      "chunk_fenced chunk=%llu state=%s length=%llu chunk_journal_sn=%llu code=%s reason=%s",
                      (unsigned long long)id, kChunkStatusNames[size_t(target)], (unsigned long long)state.length,
                      (unsigned long long)state.chunk_journal_sn, kytestore::client::CodeName(reason.code),
                      reason.ok() ? "explicit replica isolation" : reason.message.c_str());
  fenced_.insert_or_assign(id, ActiveFence{target, std::min(read_end, state.ReadableEnd()), state.damage});
  DropTail(id);
  state.SetStatus(target);
  state.LimitReads(read_end);
  state.recheck_pending = false;
  // Publish only journal-confirmed lifecycle fields into chunk_meta_checkpoint-visible KV.
  // The volatile fence immediately rejects concurrent operations while persisting.
  if (lifecycle_) {
    auto durable = PersistState(id, state);
    if (!durable.ok()) {
      return durable;
    }
  }
  const auto saved = PutState(id, state);
  if (!saved.ok()) return saved;
  if (!reason.ok()) {
    reason.message += "; ";
    reason.message += kChunkStatusNames[size_t(target)];
  }
  return reason;
} catch (const std::bad_alloc&) {
  lifecycle_failed_ = true;
  return {Code::kOutOfMemory, {}};
} catch (...) {
  lifecycle_failed_ = true;
  return {Code::kInternal, {}};
}
Code LocalChunkStore::CheckAppendTarget(uint64_t id, uint64_t unique_id, uint64_t expect_offset,
                                        AppendObservation& observation) {
  if (!unique_id) return Code::kInvalidArgument;
  if (IsFenced() || HasMutation(id) || RepairMutationBlocked(id) || fenced_.contains(id)) return Code::kOk;
  ChunkState state;
  if (!GetState(id, state).ok()) return Code::kOk;
  if (state.unique_id == unique_id && state.status == ChunkStatus::Frozen) {
    observation.observed_eof = state.length;
    observation.unique_id = state.unique_id;
    return Code::kChunkFrozen;
  }
  if (state.unique_id == unique_id && (state.status != ChunkStatus::Writable || state.target.revision ||
                                       state.NeedsWriteRecovery() || state.length == expect_offset))
    return Code::kOk;
  observation.observed_eof = state.length;
  observation.unique_id = state.unique_id;
  return state.unique_id == unique_id ? Code::kOffsetMismatch : Code::kConflict;
}
Result LocalChunkStore::MarkReadOnly(uint64_t id, uint64_t unique_id, uint64_t observed_eof) {
  if (RepairMutationBlocked(id)) return {Code::kBusy, "chunk is in a repair task or source view"};
  if (lifecycle_failed_) return {Code::kJournalUnavailable, "lifecycle journal unavailable"};
  if (deleting_.contains(id) || recovering_id_ == id) return {Code::kBusy, "chunk lifecycle operation in progress"};
  ChunkState state;
  auto result = GetState(id, state);
  if (!result.ok()) return result;
  if (!unique_id || state.unique_id != unique_id || state.length != observed_eof)
    return {Code::kConflict, "chunk incarnation or observed EOF changed"};
  if (state.status == ChunkStatus::LogicalDeleted) return {Code::kChunkDeleted, "deleted chunk"};
  if (state.status == ChunkStatus::BrokenNotAvailable || ReadUnavailable(id))
    return {Code::kChunkBroken, "chunk unavailable"};
  if (state.status == ChunkStatus::Sealed) return {Code::kChunkSealed, "chunk already sealed"};
  if (state.status.phase == ChunkPhase::Frozen) return {Code::kChunkFrozen, "chunk is frozen for writer recovery"};
  if (fenced_.contains(id) && state.status != ChunkStatus::BrokenReadOnly)
    return {Code::kBusy, "isolation journal pending"};
  return Fence(id, state, {}, ChunkStatus::BrokenReadOnly);
}
Result LocalChunkStore::Load(std::uint64_t id, ChunkState& state, size_t read_ranges) {
  if (lifecycle_failed_) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
  if (auto trim = trimming_.find(id); trim != trimming_.end()) {
    if (read_ranges) {
      trim_reads_.blocked_ranges += read_ranges;
      trim->second.contended = true;
    }
    return {Code::kBusy, "chunk discard in progress"};
  }
  const auto fence = fenced_.find(id);
  auto result = GetState(id, state);
  if (!result.ok()) return result;
  if (state.status == ChunkStatus::LogicalDeleted) return {Code::kChunkDeleted, "deleted chunk"};
  if (!read_ranges && deleting_.contains(id)) return {Code::kBusy, "chunk deletion in progress"};
  if (fence != fenced_.end()) {
    state.SetStatus(fence->second.status);
    state.LimitReads(fence->second.read_end);
  }
  if (state.status == ChunkStatus::BrokenNotAvailable || (!read_ranges && state.status == ChunkStatus::BrokenReadOnly))
    return {Code::kChunkBroken, kChunkStatusNames[size_t(state.status.Summary())]};
  if (!ChunkFormat::ValidExtent(state.options.capacity, state.length)) {
    return Fence(id, state, {Code::kCorruption, "invalid chunk metadata"});
  }
  return {};
}
Result LocalChunkStore::DeferWrites(uint64_t id, ChunkState state, const TailSnapshot* old_tail, Result error,
                                    IoTrace* trace) {
  error = kytestore::client::UnknownMutation(std::move(error));
  if (lifecycle_failed_ || fenced_.contains(id)) return error;
  state.pending_write = true;
  state.recovery_flags |= kytestore::client::kWriteRecoveryRequired;
  if (old_tail) {
    state.verify_old_tail = true;
    state.old_tail_crc = ChunkFormat::StoredCrc(old_tail->Data());
    state.old_tail_write_seq_sn = ChunkFormat::WriteSeqSn(old_tail->Data());
    // Reattach the already charged old version if it was evicted during the failed IO.
    if (old_tail->cached)
      IndexTail(id, state.length, old_tail->cached);
    else
      CacheTail(id, state.length, old_tail->scratch, trace);
  }
  if (lifecycle_) {
    auto durable = PersistState(id, state);
    if (!durable.ok()) {
      error.message += "; persist pending write: " + durable.message;
      return error;
    }
  }
  auto saved = PutState(id, state);
  if (!saved.ok()) {
    fenced_.insert_or_assign(id, ActiveFence{ChunkStatus::BrokenNotAvailable, 0, {}});
    error.message += "; pending write publication failed";
    return error;
  }
  LOG_EVERY_N_SECONDS(
      WARNING, 1, kytestore::logging::Fields{state.unique_id},
      "chunk_write_recovery_required chunk=%llu uid=%llu confirmed_eof=%llu attempted_end=%llu cause=%s",
      (unsigned long long)id, (unsigned long long)state.unique_id, (unsigned long long)state.length,
      (unsigned long long)state.pending_end, kytestore::client::CodeName(error.cause));
  error.message += "; tail outcome uncertain, writes require recovery";
  error.data_io_not_started = false;
  return error;
}
Result LocalChunkStore::ReadTail(std::uint64_t id, const ChunkState& state, TailSnapshot& tail, IoTrace* trace,
                                 IoDeadline deadline) {
  IoStageScope timing(trace, IoStage::TailRead);
  const auto pending = pending_tails_.find(id);
  if (pending != pending_tails_.end()) {
    IoTrace::Add(trace, IoCounter::TailHits);
    tail.cached = pending->second->cached;
    if (!tail.cached) {
      // A reader can outlive the writer that published its scratch page.
      tail.scratch = pending->second->scratch;
      IoTrace::Add(trace, IoCounter::PageCopyBytes, kPageBytes);
    }
    return {};
  }
  const auto it = cache_.find(id);
  if (it != cache_.end() && it->second.length == state.length) {
    IoTrace::Add(trace, IoCounter::TailHits);
    tail.cached = it->second.page;
    lru_.splice(lru_.begin(), lru_, it->second.lru);
    return {};
  }
  IoTrace::Add(trace, IoCounter::TailMisses);
  ++tail_reads_[id];
  struct TailReadGuard {
    std::unordered_map<std::uint64_t, std::size_t>& reads;  // Active tail-read counts indexed by Chunk.
    std::uint64_t id;                                       // Chunk whose reader count must be decremented.
    ~TailReadGuard() {
      const auto found = reads.find(id);
      if (--found->second == 0) reads.erase(found);
    }
  } guard{tail_reads_, id};
  auto& page = tail.scratch;
  auto result = fs_.ReadPages(state.Object(id), state.length / kPayloadBytes, {&page, 1}, trace, deadline);
  if (lifecycle_failed_) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
  if (ReadUnavailable(id)) return {Code::kChunkBroken, "chunk unavailable during tail IO"};
  if (!result.ok()) return ClassifyFailure(id, state, std::move(result));
  if (state.verify_old_tail) {
    // Recreate and authenticate only the page that was visible before the failed append.
    const auto used = state.length % kPayloadBytes;
    size_t disk_used = 0;
    const bool disk_valid =
        ChunkFormat::DataPageValid(page, id, state.unique_id, state.length / kPayloadBytes, disk_used);
    std::fill(page.begin() + kHeaderBytes + used, page.end(), std::byte{0});
    ChunkFormat::EncodePage(id, state.unique_id, state.length / kPayloadBytes, used, state.old_tail_write_seq_sn, page);
    if (ChunkFormat::StoredCrc(page) != state.old_tail_crc) {
      // A CRC-invalid physical page remains probeable. A self-consistent page with
      // the wrong published prefix must stay outside the readable extent.
      return Fence(id, state, {Code::kCrcFailed, "published tail prefix checksum mismatch"},
                   ChunkStatus::BrokenReadOnly, disk_valid ? state.length - used : state.length,
                   state.length / kPayloadBytes, PageChecksum);
    }
  } else {
    result =
        ChunkFormat::ValidateLogicalPage(page, id, state, state.length / kPayloadBytes, state.length % kPayloadBytes);
    if (!result.ok()) return ClassifyFailure(id, state, std::move(result), state.length / kPayloadBytes);
  }
  ChunkState current;
  if (!deleting_.contains(id) && !fenced_.contains(id) && !RepairMutationBlocked(id) && GetState(id, current).ok() &&
      current.unique_id == state.unique_id) {
    if (auto* entry = CacheTail(id, state.length, page, trace)) tail.cached = entry->page;
  }
  return {};
}
// Reserve local metadata and disk space before creating the physical instance. Its header binds ID and UID.
// The durable lifecycle record must precede publication of the live mapping and the successful response.
Result LocalChunkStore::Create(std::uint64_t id, ChunkCreateProfile options, uint64_t* created_uid) try {
  if (created_uid) *created_uid = 0;
  ExceptionFence effects{lifecycle_failed_};
  if (options == ChunkCreateProfile{}) options = fs_.DefaultCreateOptions(default_capacity_);
  if (!options.ValidProfile() || !ChunkFormat::ValidExtent(options.capacity, 0))
    return {Code::kInvalidArgument, "chunk capacity must be positive and addressable"};
  if (lifecycle_failed_) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
  if (deleting_.contains(id)) return {Code::kBusy, "chunk deletion in progress"};
  ChunkState previous;
  auto result = GetState(id, previous);
  if (result.ok()) {
    if (previous.status == ChunkStatus::LogicalDeleted)
      return {Code::kBusy, "logical deletion awaits physical reclamation"};
    return {Code::kAlreadyExists, "chunk ID is occupied"};
  }
  if (result.code != Code::kNotFound) return result;
  if (fs_.HasRepairGarbage(id) || repair_target_ == id) return {Code::kBusy, "prior repair objects await reclamation"};
  WriteReservation space{*this};
  result = space.Admit(0, options.preallocate ? ChunkFormat::StorageBytes(options.capacity) : kPageBytes);
  if (!result.ok()) return result;
  if (lifecycle_) {
    result = lifecycle_->AdmitChange();
    if (!result.ok()) return result;
  }
  result = kv_->PrepareCreate(id);
  if (!result.ok()) return result;
  struct PreparedCreate {
    LocalKV& kv;                                // Catalog holding a provisional create.
    uint64_t id;                                // Chunk ID reserved until the create commits or unwinds.
    ~PreparedCreate() { kv.CancelCreate(id); }  // No-op after publication.
  } prepared{*kv_, id};
  effects.armed = true;
  ChunkState state;
  state.options = options;
  result = ChunkHeader::NewUniqueId(state.unique_id);
  if (!result.ok()) return result;
  kytestore::tracing::Context::ObserveInstance(id, state.unique_id);
  result = lifecycle_ ? fs_.CreateDurable(id, options, state.unique_id) : fs_.Create(id, options, state.unique_id);
  if (!result.ok()) return result.failed_eviction ? ClassifyFailure(id, state, std::move(result)) : result;
  if (lifecycle_) {
    result = PersistState(id, state);
    if (!result.ok()) return result;
  }
  result = PutState(id, state);
  if (!result.ok() && lifecycle_)
    return {Code::kJournalUnavailable, "create committed; local directory fenced until replay"};
  if (result.ok() && created_uid) *created_uid = state.unique_id;
  return result;
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
Result LocalChunkStore::Stat(std::uint64_t id, ChunkState& state) try {
  return Load(id, state);
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
Result LocalChunkStore::GetInfo(std::uint64_t id, ChunkInfo& info, uint64_t creation_tag) try {
  info = {};
  if (IsFenced()) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
  ChunkState state;
  auto result = GetState(id, state);
  if (!result.ok()) return result;
  if (creation_tag && (state.options.creation_tag != creation_tag || state.replacement))
    return {Code::kConflict, "local instance does not match the Create tag"};
  const auto fence = fenced_.find(id);
  if (state.status != ChunkStatus::LogicalDeleted && fence != fenced_.end()) {
    state.SetStatus(fence->second.status);
    state.LimitReads(fence->second.read_end);
    if (fence->second.damage) state.damage = fence->second.damage;
    state.recheck_pending = false;
  }
  const auto flags = state.recovery_flags | (state.replacement ? uint32_t(KYTESTORE_REPAIR_INSTALLED) : 0U) |
                     (state.pending_write ? kytestore::client::kWriteRecoveryRequired : 0U) |
                     (state.recheck_pending ? kytestore::client::kRecoveryRetryPending : 0U);
  info = {id,
          state.length,
          state.options.capacity,
          state.seal_time,
          state.chunk_journal_sn,
          state.status,
          flags,
          state.options.preallocate,
          state.ReadableEnd(),
          state.target.revision,
          state.target.size,
          state.target.time,
          state.unique_id};
  info.freeze = state.freeze;
  if (state.damage) {
    info.damage_reasons = state.damage->reasons;
    info.damage_range_count = state.damage->count;
    for (size_t i = 0; i < info.damage_range_count; ++i)
      info.damaged_pages[i] = {state.damage->pages[i].first, state.damage->pages[i].count};
  }
  return {};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
Result LocalChunkStore::ReclaimDeleted(uint64_t id) try {
  if (!lifecycle_ || IsFenced()) return {Code::kJournalUnavailable, {}};
  if (fs_.HasRepairGarbage(id) || RepairMutationBlocked(id) || HasMutation(id))
    return {Code::kBusy, "chunk still has active or retired objects"};
  ChunkState state;
  auto result = GetState(id, state);
  if (!result.ok()) return result;
  if (!state.NeedsReclaim() || !state.chunk_journal_sn) return {Code::kConflict, "no logical deletion to reclaim"};
  if (active_reads_.contains(state.Object(id)) || !deleting_.insert(id).second)
    return {Code::kBusy, "chunk has an active reader or lifecycle operation"};
  struct Guard {
    std::set<uint64_t>& ids;  // Set of outstanding Chunk reservations.
    uint64_t id;              // Chunk ID removed from the set at scope exit.
    ~Guard() { ids.erase(id); }
  } guard{deleting_, id};
  // Both backends confirm durable absence, including retries after a crash.
  result = fs_.Delete(state.Object(id));
  // Reconcile on the owner even if deletion only partially completed.
  // Partition zero also serves standalone, without any Coordinator heartbeat.
  RefreshDisk();
  if (!result.ok()) return result;
  result = PersistState(id, state, LifecycleChange::PhysicalDelete);
  if (!result.ok()) return result;
  result = kv_->EraseDeleted(id, state.chunk_journal_sn);
  if (!result.ok()) {
    lifecycle_failed_ = true;
    kv_->InvalidateSnapshot();
    return result;
  }
  LOG(INFO, kytestore::logging::Fields{state.unique_id}, "physical_deleted chunk=%llu uid=%llu logical_delete_sn=%llu",
      (unsigned long long)id, (unsigned long long)state.unique_id, (unsigned long long)state.chunk_journal_sn);
  return {};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
}
Result LocalChunkStore::RetryRecovery(uint64_t id) try {
  if (RepairMutationBlocked(id)) return {Code::kBusy, "chunk is in a repair task or source view"};
  if (lifecycle_failed_ || !lifecycle_) return {Code::kJournalUnavailable, {}};
  ChunkState state;
  auto result = GetState(id, state);
  if (!result.ok()) return result;
  if (state.NeedsReclaim()) return ReclaimDeleted(id);
  if (state.NeedsSeal()) {
    uint64_t observed;
    return FinalizeSeal(id, state.unique_id, state.target, observed, state.freeze);
  }
  if (!state.recheck_pending) return {};
  if (deleting_.contains(id) || recovering_id_ || HasMutation(id)) return {Code::kBusy, {}};
  recovering_id_ = id;
  struct Guard {
    std::optional<uint64_t>& id;  // Optional active Chunk ID cleared when this guard exits.
    ~Guard() { id.reset(); }
  } guard{recovering_id_};
  // Keep the published Broken state throughout physical inspection and journal sync.
  const auto prior_read_limit = state.read_limit;
  const auto target = state.status.HealthyStatus();
  state.SetStatus(target);
  state.recheck_pending = false;
  RecoveryStats stats;
  bool retryable_io = false;
  result = fs_.InspectForRecovery(
      id, state, stats, retryable_io,
      state.pending_write || state.NeedsSeal() ? ChunkInspection::Scrub : ChunkInspection::Recover);
  if (!result.ok()) return result;
  if (IsBroken(state.status)) {
    // Replay only allows a wider read range after a successful recheck restores a healthy replica.
    state.LimitReads(prior_read_limit);
  } else {
    // A previous attempt may have cleared a torn suffix but failed its flush.
    // Even a clean re-read must pass a storage barrier before we reopen the object.
    result = fs_.SyncCreated(state.Object(id));
    if (!result.ok()) return result;
    if (state.damage && state.damage->reasons == StorageFailure) state.damage.reset();
  }
  if (fenced_.contains(id)) return {Code::kConflict, "recovery superseded by foreground isolation"};
  state.recovered_from.reset();
  state.verify_read_identity = false;
  ExceptionFence effects{lifecycle_failed_};
  effects.armed = true;
  result = PersistState(id, state);
  if (!result.ok()) return result;
  result = PutState(id, state);
  if (result.ok())
    LOG(INFO, kytestore::logging::Fields{state.unique_id},
        "chunk_recovery_retry_complete chunk=%llu target=%s state=%s chunk_journal_sn=%llu length=%llu pages=%llu",
        (unsigned long long)id, kChunkStatusNames[size_t(target)], kChunkStatusNames[size_t(state.status.Summary())],
        (unsigned long long)state.chunk_journal_sn, (unsigned long long)state.length, (unsigned long long)stats.pages);
  return result;
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
Result LocalChunkStore::Append(std::uint64_t id, uint64_t unique_id, std::uint64_t expect_offset, std::string_view data,
                               IoTrace* trace) try {
  ChunkBuffer input;
  auto result = PrepareBuffer(expect_offset, data.size(), input, trace);
  if (!result.ok()) return result;
  for (size_t i = 0; i < input.page_count; ++i) {
    const auto payload = input.Payload(i);
    std::memcpy(const_cast<char*>(payload.data()), data.data(), payload.size());
    data.remove_prefix(payload.size());
    IoTrace::Add(trace, IoCounter::PageCopyBytes, payload.size());
  }
  return Append(id, unique_id, input, trace);
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
Result LocalChunkStore::PrepareBuffer(uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace) {
  return fs_.AcquireBuffer(offset, length, output, trace);
}
Result LocalChunkStore::PendingTail::Pin(const ChunkState& state, IoTrace* trace, IoDeadline deadline) {
  auto result = store.ReadTail(id, state, snapshot, trace, deadline);
  if (!result.ok()) return result;
  if (store.fenced_.contains(id)) return {Code::kChunkBroken, "chunk closed before tail overwrite"};
  // Publish the immutable snapshot before draining pre-existing disk reads.
  published = store.pending_tails_.emplace(id, &snapshot).second;
  if (!published) return {Code::kConflict, "tail already pinned by a writer"};
  IoStageScope tail_wait(trace, IoStage::TailWait);
  kytestore::metrics::QueueTracker::Ticket waiting;
  if (store.tail_reads_.contains(id)) waiting.Enter(store.tail_waiters_, kPageBytes);
  while (store.tail_reads_.contains(id)) {
    if (deadline.Expired()) return IoDeadline::Rejected();
    if (!store.cooperative_yield_) return {Code::kConflict, "concurrent tail IO requires cooperative scheduler"};
    store.cooperative_yield_();
    if (store.lifecycle_failed_) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
    if (store.fenced_.contains(id)) return {Code::kChunkBroken, "chunk closed before tail overwrite"};
  }
  return {};
}
// Check the local incarnation and expected EOF before altering pages. Build the next tail under the writer
// reservation, submit data and publish the new EOF only after completion. Uncertain writes retain repair evidence.
Result LocalChunkStore::Append(uint64_t id, uint64_t unique_id, ChunkBuffer& input, IoTrace* trace, IoDeadline deadline,
                               bool grouped, uint64_t* assigned_offset, AppendObservation* observation) try {
  if (RepairMutationBlocked(id)) return {Code::kBusy, "chunk is in a repair task or source view"};
  Mutation mutation(*this, id);
  IoStageScope chunk_timing(trace, IoStage::Chunk);
  ExceptionFence effects{lifecycle_failed_};
  const auto expect_offset = input.offset;
  auto range = kytestore::client::ValidateRange(expect_offset, input.length);
  if (!range.ok()) return range;
  ChunkState state;
  auto result = Load(id, state);
  if (observation && state.unique_id && !lifecycle_failed_) {
    observation->observed_eof = state.length;
    observation->unique_id = state.unique_id;
  }
  if (!unique_id) return {Code::kInvalidArgument, "append requires the local unique_id"};
  if (state.unique_id && !IsFenced() && state.unique_id != unique_id)
    return {Code::kConflict, "append target unique_id changed"};
  if (!result.ok()) return result;
  if (state.status == ChunkStatus::Frozen) return {Code::kChunkFrozen, "chunk is frozen for writer recovery"};
  if (state.status != ChunkStatus::Writable) return {Code::kChunkSealed, "chunk is sealed"};
  if (state.NeedsWriteRecovery() || state.target.revision)
    return {Code::kConflict, "chunk writes require tail recovery"};
  result = kytestore::client::ValidatePayload(input.length);
  if (!result.ok()) return result;
  const uint64_t end = expect_offset + input.length;
  const uint64_t capacity = state.options.capacity;
  if (expect_offset != state.length)
    return {Code::kOffsetMismatch,
            "expect_offset=" + std::to_string(expect_offset) + ", current_offset=" + std::to_string(state.length)};
  if (grouped && end > capacity) return {Code::kChunkCapacityExceeded, "submit crossing appends individually"};
  if (state.length > capacity && input.length) return {Code::kChunkCapacityExceeded, "chunk already crossed capacity"};
  if (!input.length) {
    if (assigned_offset) *assigned_offset = state.length;
    return {};
  }
  // Thick spdk blobs include room for a footer. Thin writable blobs allocate only header and data.
  const auto extent = [&](uint64_t length) {
    return state.options.preallocate ? ChunkFormat::StorageBytes(std::max(capacity, length))
                                     : (1 + ChunkFormat::DataPages(length)) * kPageBytes;
  };
  WriteReservation space{*this};
  result = space.Admit(extent(state.length), extent(end));
  if (!result.ok()) return result;
  if (input.read_tail) {
    // A local caller can forward a read result. Its pinned cache page is immutable.
    ChunkBuffer writable;
    result = PrepareBuffer(input.offset, input.length, writable, trace);
    if (!result.ok()) return result;
    for (size_t i = 0; i < input.page_count; ++i) writable.MutableAt(i) = input.At(i);
    IoTrace::Add(trace, IoCounter::PageCopyBytes, input.page_count * kPageBytes);
    input = std::move(writable);
  }
  uint64_t write_seq_sn = 0;
  result = fs_.NextWriteSeqSn(write_seq_sn);
  if (!result.ok()) return ClassifyFailure(id, state, std::move(result));
  if (end > state.length && (end > capacity || !state.options.preallocate)) {
    result = fs_.EnsureLength(state.Object(id), end);
    if (!result.ok()) {
      if (result.failed_eviction || ProvenDamage(result)) return ClassifyFailure(id, state, std::move(result));
      result.data_io_not_started = true;
      return result;
    }
  }
  std::uint64_t index = state.length / kPayloadBytes;
  const auto new_length = state.length + input.length;
  std::size_t used = state.length % kPayloadBytes;
  PendingTail tail(*this, id);
  if (used) {
    result = tail.Pin(state, trace, deadline);
    if (!result.ok()) return result;
    std::memcpy(input.MutableAt(0).data() + kHeaderBytes, tail.snapshot.Data().data() + kHeaderBytes, used);
    IoTrace::Add(trace, IoCounter::PageCopyBytes, used);
  }
  bool wrote = false;
  size_t processed = 0;
  const auto batch_pages = fs_.BoundedBatchPages();
  for (auto& block : input.blocks) {
    // Backend batching is independent of the request's memory ownership.
    for (size_t start = 0; start < block.count; start += batch_pages) {
      const auto count = std::min(batch_pages, block.count - start);
      IoStageScope page_work(trace, IoStage::PageWork);
      for (size_t i = 0; i < count; ++i) {
        auto& target = block.data[start + i];
        ++processed;
        const size_t valid = processed == input.page_count ? (new_length - 1) % kPayloadBytes + 1 : kPayloadBytes;
        std::fill(target.begin() + kHeaderBytes + valid, target.end(), std::byte{0});
        ChunkFormat::EncodePage(id, state.unique_id, index + i, valid, write_seq_sn, target);
      }
      page_work.Stop();
      effects.armed = true;
      auto pages = std::span<Page>(block.data + start, count);
      try {
        result = fs_.WritePages(state.Object(id), index, pages, trace, wrote ? IoDeadline{} : deadline);
      } catch (const std::bad_alloc&) {
        result = {Code::kOutOfMemory, {}};
      } catch (...) {
        result = {Code::kInternal, {}};
      }
      if (lifecycle_failed_)
        return kytestore::client::UnknownMutation({Code::kJournalUnavailable, "journal failed during append IO"});
      if (!result.ok() && !wrote && result.data_io_not_started && !result.failed_eviction) return result;
      if (!result.ok() && ((fs_.DeviceFailure(result.code) && result.failed_eviction) || ProvenDamage(result))) {
        const bool partial = wrote && result.failed_eviction.has_value();
        result = ClassifyFailure(id, state, std::move(result));
        return partial ? DeferWrites(id, state, used ? &tail.snapshot : nullptr, std::move(result), trace) : result;
      }
      if (fenced_.contains(id))
        return kytestore::client::UnknownMutation({Code::kChunkBroken, "chunk isolated during append IO"});
      if (!result.ok()) {
        if (!wrote && result.data_io_not_started) return result;
        // Only ambiguous IO pays for a payload fingerprint. It is computed before the
        // ENOSPC probe reuses the DMA pages. Successful appends add no pass or journal IO.
        state.pending_end = end;
        uint32_t crc = 0;
        for (size_t i = 0; i < input.page_count; ++i) {
          crc = ExtendCrc32c(crc, input.Payload(i));
          if ((i + 1) % 256 == 0 && cooperative_yield_) cooperative_yield_();
        }
        state.pending_crc = crc;
        // A native ENOSPC may come from either submit or completion. Compare
        // the entire attempted first batch before allowing another append.
        if (!wrote && result.code == Code::kNoSpace) {
          auto checked = fs_.ReadPages(state.Object(id), index, pages, trace);
          if (checked.ok()) {
            const bool tail_matches = !used || pages.front() == tail.snapshot.Data();
            auto suffix = pages.subspan(used ? 1 : 0);
            if (tail_matches && std::all_of(suffix.begin(), suffix.end(), ChunkFormat::ZeroPage)) return result;
          } else if (fs_.DeviceFailure(checked.code) || ProvenDamage(checked)) {
            const bool foreign = checked.failed_eviction.has_value();
            checked = ClassifyFailure(id, state, std::move(checked));
            if (!foreign || lifecycle_failed_) return checked;
          }
        }
        return DeferWrites(id, state, used ? &tail.snapshot : nullptr, std::move(result), trace);
      }
      index += count;
      wrote = true;
    }
  }
  const uint64_t start_offset = state.length;
  state.length = new_length;
  result = PutState(id, state);
  if (!result.ok()) {
    state.length = start_offset;
    return kytestore::client::UnknownMutation(Fence(id, state, std::move(result)));
  }
  if (assigned_offset) *assigned_offset = start_offset;
  if (observation) observation->observed_eof = new_length;
  tail.Release();
  CacheTail(id, state.length, input.At(input.page_count - 1), trace, start_offset);
  return {};
} catch (const std::bad_alloc&) {
  Result failure{Code::kOutOfMemory, {}};
  return lifecycle_failed_ ? kytestore::client::UnknownMutation(std::move(failure)) : failure;
} catch (...) {
  Result failure{Code::kInternal, {}};
  return lifecycle_failed_ ? kytestore::client::UnknownMutation(std::move(failure)) : failure;
}
Result LocalChunkStore::Seal(uint64_t id, uint64_t uid, uint64_t time) {
  uint64_t actual;
  return SealChecked(id, uid, std::nullopt, time, actual);
}
// Promote a previously unacknowledged suffix only when its physical pages still
// match the exact request seen by this instance. A partial write is repaired from L.
Result LocalChunkStore::VerifyPendingAppend(uint64_t id, ChunkState& state) {
  if (!state.pending_end || state.pending_end <= state.length ||
      state.pending_end - state.length > KYTESTORE_IO_HARD_LIMIT)
    return {};
  const uint64_t first = state.length / kPayloadBytes, end = ChunkFormat::DataPages(state.pending_end);
  PageBuffer buffer;
  auto result = fs_.AcquirePages(std::min<uint64_t>(end - first, fs_.BoundedBatchPages()), buffer);
  if (!result.ok()) return result;
  uint32_t crc = 0;
  uint64_t previous = state.old_tail_write_seq_sn;
  if (first) {
    auto predecessor = buffer.pages().first(1);
    result = fs_.ReadPages(state.Object(id), first - 1, predecessor);
    if (!result.ok()) return result;
    if (!ChunkFormat::ValidatePage(predecessor.front(), id, state.unique_id, first - 1, kPayloadBytes).ok()) {
      state.SetStatus(ChunkStatus::BrokenReadOnly);
      state.RecordDamage(PageChecksum, first - 1);
      return {};
    }
    previous = std::max(previous, ChunkFormat::WriteSeqSn(predecessor.front()));
  }
  for (uint64_t index = first; index < end;) {
    auto batch = buffer.pages().first(std::min<uint64_t>(buffer.count, end - index));
    result = fs_.ReadPages(state.Object(id), index, batch);
    if (!result.ok()) return result;
    for (const auto& page : batch) {
      const auto start = index == first ? state.length % kPayloadBytes : 0;
      const auto used = std::min<uint64_t>(kPayloadBytes, state.pending_end - index * kPayloadBytes);
      if (!ChunkFormat::ValidatePage(page, id, state.unique_id, index, used).ok() ||
          ChunkFormat::WriteSeqSn(page) < previous)
        return {};
      previous = ChunkFormat::WriteSeqSn(page);
      if (start && state.verify_old_tail) {
        Page old = page;
        std::fill(old.begin() + kHeaderBytes + start, old.end(), std::byte{});
        ChunkFormat::EncodePage(id, state.unique_id, index, start, state.old_tail_write_seq_sn, old);
        if (ChunkFormat::StoredCrc(old) != state.old_tail_crc) return {};
      }
      crc = ExtendCrc32c(crc, {reinterpret_cast<const char*>(page.data() + kHeaderBytes + start), used - start});
      ++index;
    }
  }
  if (crc == state.pending_crc) {
    state.length = state.pending_end;
    state.ClearPendingWrite();
    state.recovery_flags &= ~kytestore::client::kWriteRecoveryRequired;
  }
  return {};
}
Result LocalChunkStore::SyncChunk(uint64_t id, uint64_t uid, uint64_t end) {
  if (!uid) return {Code::kInvalidArgument, "sync requires local unique_id"};
  if (HasMutation(id) || RepairMutationBlocked(id) || deleting_.contains(id) || recovering_id_ == id ||
      marking_.contains(id))
    return {Code::kBusy, "target has an active mutation"};
  Mutation mutation(*this, id);
  ChunkState state;
  auto result = GetState(id, state);
  if (!result.ok()) return result;
  if (state.unique_id != uid) return {Code::kConflict, "sync belongs to a retired replica"};
  if (state.NeedsReclaim()) return {Code::kChunkDeleted, "deleted chunk"};
  if (state.status != ChunkStatus::Writable || state.target.revision)
    return {Code::kConflict, "sync requires a healthy writable chunk"};
  if (lifecycle_failed_ || state.NeedsWriteRecovery() || state.recheck_pending)
    return {Code::kOutcomeUnknown, "local write outcome is unresolved"};
  if (state.length != end) return {Code::kOffsetMismatch, "sync EOF differs from local EOF"};
  return fs_.SyncData(state.Object(id));
}
Result LocalChunkStore::FreezeChunk(uint64_t id, uint64_t uid, ChunkFreezeToken token, ChunkInfo& observation) try {
  observation = {};
  if (!uid || !token.Valid())
    return {Code::kInvalidArgument, "freeze requires UID, writer epoch and freeze operation ID"};
  if (lifecycle_failed_ || !lifecycle_) return {Code::kJournalUnavailable, "cannot persist writer freeze"};
  if (HasMutation(id) || RepairMutationBlocked(id) || deleting_.contains(id) || recovering_id_ == id ||
      marking_.contains(id))
    return {Code::kBusy, "target has an active mutation"};
  Mutation mutation(*this, id);
  ChunkState state;
  auto result = GetState(id, state);
  if (!result.ok()) return result;
  if (state.unique_id != uid) return {Code::kConflict, "freeze belongs to a retired replica"};
  if (state.NeedsReclaim()) return {Code::kChunkDeleted, "deleted chunk"};
  if (!state.freeze.Empty() && state.freeze != token)
    return {Code::kConflict, "different writer recovery owns this instance"};
  if (state.WasSealed()) return {Code::kChunkSealed, "replica already finalized"};
  if (state.target.revision) return {Code::kConflict, "replica already has a final seal decision"};
  if (state.recheck_pending) return {Code::kBusy, "local IO inspection pending"};
  if (state.freeze == token && !state.NeedsWriteRecovery()) return GetInfo(id, observation);
  if (state.NeedsWriteRecovery() && !state.pending_write)
    return kytestore::client::UnknownMutation({Code::kConflict, "local tail needs storage recovery"});
  SealGuard guard(*this, id);
  result = lifecycle_->AdmitChange();
  if (!result.ok()) return result;
  const bool first = state.freeze.Empty();
  const auto previous_health = state.status.health;
  Result verification;
  if (state.pending_write && state.status.health == ReplicaHealth::Healthy) {
    verification = VerifyPendingAppend(id, state);
  }
  // A failed Append can have a partial device completion. Keep its fingerprint
  // and the durable barrier, but withhold a stable-EOF receipt until resolved.
  const bool uncertain = state.NeedsWriteRecovery();
  if (first || !uncertain || state.status.health != previous_health) {
    state.status.phase = ChunkPhase::Frozen;
    state.freeze = token;
    ExceptionFence effects{lifecycle_failed_, true};
    result = PersistState(id, state, LifecycleChange::Freeze);
    if (!result.ok()) return lifecycle_failed_ ? UnknownMutation(std::move(result)) : result;
    result = PutState(id, state);
    if (!result.ok()) return UnknownMutation(std::move(result));
    LOG_EVERY_N_SECONDS(INFO, 1, kytestore::logging::Fields{uid},
                        "chunk_frozen chunk=%llu writer_epoch=%llu freeze_operation_id=%llu local_eof=%llu "
                        "chunk_journal_sn=%llu pending_write=%u",
                        (unsigned long long)id, (unsigned long long)token.writer_epoch,
                        (unsigned long long)token.freeze_operation_id, (unsigned long long)state.length,
                        (unsigned long long)state.chunk_journal_sn, unsigned(uncertain));
  }
  if (!verification.ok()) return UnknownMutation(std::move(verification));
  if (uncertain)
    return kytestore::client::UnknownMutation({Code::kConflict, "frozen replica has an unverified append suffix"});
  return GetInfo(id, observation);
} catch (const std::bad_alloc&) {
  Result error{Code::kOutOfMemory, {}};
  return lifecycle_failed_ ? UnknownMutation(std::move(error)) : error;
} catch (...) {
  Result error{Code::kInternal, {}};
  return lifecycle_failed_ ? UnknownMutation(std::move(error)) : error;
}
Result LocalChunkStore::FinalizeSeal(uint64_t id, uint64_t uid, SealTarget target, uint64_t& observed,
                                     ChunkFreezeToken token) try {
  observed = UINT64_MAX;
  if (!uid || !target.revision || target.size > uint64_t(INT64_MAX) || (!token.Empty() && !token.Valid()))
    return {Code::kInvalidArgument, "invalid seal decision"};
  if (lifecycle_failed_ || !lifecycle_) return {Code::kJournalUnavailable, "cannot persist seal decision"};
  if (HasMutation(id) || RepairMutationBlocked(id) || deleting_.contains(id) || recovering_id_ == id ||
      marking_.contains(id))
    return {Code::kBusy, "target has an active operation"};
  Mutation mutation(*this, id);
  ChunkState state;
  auto result = GetState(id, state);
  if (!result.ok()) return result;
  if (state.status == ChunkStatus::LogicalDeleted) return {Code::kChunkDeleted, "deleted chunk"};
  if (state.unique_id != uid) return {Code::kConflict, "seal decision belongs to a retired replica"};
  if (!ChunkFormat::ValidExtent(state.options.capacity, target.size))
    return {Code::kOutOfRange, "seal size exceeds chunk extent"};
  observed = state.length;
  if (token != state.freeze) return {Code::kConflict, "seal does not match the replica's writer recovery"};
  if (state.target.revision && state.target != target) return {Code::kConflict, "conflicting seal decision"};
  if (state.WasSealed() && (state.length != target.size || state.seal_time != target.time))
    return {Code::kConflict, "sealed replica already finalized"};
  if (state.target == target && state.status == ChunkStatus::Sealed) return {};
  if (state.target == target && IsBroken(state.status))
    return {Code::kSealNeedsRepair, "seal decision retained for repair"};
  if (!state.target.revision) {
    // A second pending recheck is not a valid journal transition. Retry new decisions after inspection.
    if (state.recheck_pending) return {Code::kBusy, "local IO inspection pending"};
    result = lifecycle_->AdmitChange();
    if (!result.ok()) return result;
    if (state.status.health == ReplicaHealth::Healthy && state.pending_write && state.pending_end &&
        target.size >= state.pending_end) {
      result = VerifyPendingAppend(id, state);
      if (!result.ok()) return result;
    }
    state.target = target;
    if (state.status != ChunkStatus::BrokenNotAvailable && target.size > state.length) {
      state.RecordDamage(MissingSuffix);
      state.SetStatus(ChunkStatus::BrokenReadOnly);
      state.LimitReads(state.length);
    }
    if (state.status != ChunkStatus::BrokenNotAvailable && target.size <= state.length) {
      if (state.pending_write && state.verify_old_tail && target.size &&
          (target.size - 1) / kPayloadBytes == state.length / kPayloadBytes) {
        TailSnapshot prefix;
        DropTail(id);
        result = ReadTail(id, state, prefix, nullptr, {});
        if (!result.ok()) return result;
      }
      state.length = target.size;
      state.LimitReads(target.size);
      state.ClearPendingWrite();
      state.recovery_flags &= ~kytestore::client::kWriteRecoveryRequired;
    }
    // A source view is excluded by RepairMutationBlocked. A foreground read
    // that already yielded must revalidate its bound before returning bytes.
    auto pin = active_reads_.find(state.Object(id));
    if (pin != active_reads_.end()) pin->second.overlapped = true;
    result = PersistState(id, state);
    if (!result.ok()) return lifecycle_failed_ ? kytestore::client::UnknownMutation(std::move(result)) : result;
    pin = active_reads_.find(state.Object(id));
    if (pin != active_reads_.end()) pin->second.overlapped = true;
    DropTail(id);
    result = PutState(id, state);
    if (!result.ok()) {
      lifecycle_failed_ = true;
      return kytestore::client::UnknownMutation(std::move(result));
    }
    if (IsBroken(state.status))
      LOG(WARNING, kytestore::logging::Fields{state.unique_id},
          "seal_repair_required chunk=%llu uid=%llu revision=%llu readable_end=%llu final_size=%llu reasons=%u",
          (unsigned long long)id, (unsigned long long)uid, (unsigned long long)target.revision,
          (unsigned long long)state.ReadableEnd(), (unsigned long long)target.size,
          state.damage ? state.damage->reasons : 0);
  }
  observed = state.length;
  if (IsBroken(state.status)) return {Code::kSealNeedsRepair, "seal decision retained for repair"};
  if (state.status == ChunkStatus::Sealed) return {};
#ifdef KYTE_ENABLE_FAULT_INJECTION
  Code injected;
  if (kytestore::fault::Inject("seal.after_decision", injected))
    return kytestore::client::UnknownMutation({injected, "interrupted after durable seal decision"});
#endif
  if (state.length % kPayloadBytes) {
    TailSnapshot boundary;
    result = ReadTail(id, state, boundary, nullptr, {});
    if (!result.ok()) return result;
  }
  result = fs_.Seal(state.Object(id), target.size, target.time, state.unique_id);
  if (!result.ok()) return ClassifyFailure(id, state, UnknownMutation(std::move(result)));
  if (fenced_.contains(id)) return {Code::kSealNeedsRepair, "replica isolated during seal"};
  state.SetStatus(ChunkStatus::Sealed);
  state.seal_time = target.time;
  result = PersistState(id, state);
  if (!result.ok()) return lifecycle_failed_ ? kytestore::client::UnknownMutation(std::move(result)) : result;
  result = PutState(id, state);
  if (!result.ok()) {
    lifecycle_failed_ = true;
    return kytestore::client::UnknownMutation(std::move(result));
  }
  return fenced_.contains(id) ? Result{Code::kSealNeedsRepair, "replica isolated during seal publication"} : Result{};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
}
Result LocalChunkStore::SealAt(uint64_t id, uint64_t uid, uint64_t expected, uint64_t time, uint64_t& actual) {
  return SealChecked(id, uid, expected, time, actual);
}
Result LocalChunkStore::SealChecked(uint64_t id, uint64_t uid, std::optional<uint64_t> expected, uint64_t seal_time,
                                    uint64_t& actual) try {
  actual = UINT64_MAX;
  if (!uid) return {Code::kInvalidArgument, "local unique_id is required"};
  if (HasMutation(id)) return {Code::kBusy, "chunk mutation in progress"};
  if (RepairMutationBlocked(id)) return {Code::kBusy, "chunk is in a repair task or source view"};
  Mutation mutation(*this, id);
  ExceptionFence effects{lifecycle_failed_};
  ChunkState state;
  auto result = Load(id, state);
  if (!result.ok()) return result;
  if (state.unique_id != uid) return {Code::kConflict, "seal belongs to a retired replica"};
  if (!state.freeze.Empty()) return {Code::kConflict, "writer recovery must finalize this instance"};
  actual = state.length;
  if (expected && actual != *expected) return {Code::kOffsetMismatch, "local EOF differs from seal target"};
  if (state.status == ChunkStatus::Sealed) return {};
  if (state.NeedsWriteRecovery() || state.target.revision)
    return {Code::kConflict, "chunk writes require tail recovery"};
  if (!lifecycle_) return {Code::kInvalidArgument, "seal requires lifecycle journal"};
  SealGuard seal_guard(*this, id);
  result = lifecycle_->AdmitChange();
  if (!result.ok()) return result;
  effects.armed = true;
  result = fs_.Seal(state.Object(id), state.length, seal_time, state.unique_id);
  if (!result.ok()) {
    if (ProvenDamage(result) || fs_.DeviceFailure(result.code)) return ClassifyFailure(id, state, std::move(result));
    if (result.data_io_not_started) return result;
    // Local exact-EOF sealing can be recovered from its physical footer.
    // Only an ambiguous data mutation needs the durable append hold.
    state.recovery_flags |= kytestore::client::kWriteRecoveryRequired;
    auto saved = PutState(id, state);
    return saved.ok() ? result : saved;
  }
  if (lifecycle_failed_) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
  state.SetStatus(ChunkStatus::Sealed);
  state.seal_time = seal_time;
  result = PersistState(id, state);
  if (!result.ok()) {
    if (result.code == Code::kChunkBroken) return result;
    return Fence(id, state, std::move(result));
  }
  if (lifecycle_failed_) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
  // The durable Seal precedes any waiting damage record. Publish the base state
  // even when a concurrent reader has already installed a volatile isolation fence.
  result = PutState(id, state);
  if (result.ok() && fenced_.contains(id)) return {Code::kChunkBroken, "chunk broken during seal journal"};
  return result;
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
Result LocalChunkStore::Delete(std::uint64_t id, std::uint64_t unique_id) try {
  // Bind the request to the physical incarnation before claiming the mutation, even for a retried Delete.
  if (!unique_id) return {Code::kInvalidArgument, "local unique_id is required"};
  if (IsFenced()) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
  ExceptionFence effects{lifecycle_failed_};
  ChunkState state;
  auto result = GetState(id, state);
  if (!result.ok()) return result;
  if (state.unique_id != unique_id) return {Code::kConflict, "delete target unique_id changed"};
  if (!lifecycle_) return {Code::kInvalidArgument, "delete requires lifecycle journal"};
  if (state.NeedsReclaim()) return {};
  if (state.FreezeBlocksDelete()) return {Code::kChunkFrozen, "writer recovery must finalize this instance"};
  if (HasMutation(id) || RepairMutationBlocked(id) || recovering_id_ == id)
    return {Code::kBusy, "chunk mutation or repair in progress"};
  result = lifecycle_->AdmitChange();
  if (!result.ok()) return result;
  if (!deleting_.insert(id).second) return {Code::kBusy, "chunk deletion in progress"};
  struct Guard {
    std::set<uint64_t>& ids;  // Set tracking outstanding lifecycle operations.
    uint64_t id;              // Chunk ID removed at scope exit.
    ~Guard() { ids.erase(id); }
  } guard{deleting_, id};
  effects.armed = true;
  // Commit logical deletion before hiding the chunk from clients. Maintenance reclaims its SPDK blob and
  // records physical deletion separately, so restart can resume an interrupted reclaim.
  state.SetStatus(ChunkStatus::LogicalDeleted);
  state.recheck_pending = false;
  state.recovery_flags &= ~kytestore::client::kWriteRecoveryRequired;
  static_cast<ReplicaControl&>(state) = {};
  result = PersistState(id, state);
  if (!result.ok()) return result;
  result = PutState(id, state);
  if (!result.ok())
    return {Code::kJournalUnavailable, "logical deletion committed; local directory fenced until replay"};
  fenced_.erase(id);
  DropTail(id);
  recent_deletes_.Push({id, state.unique_id, state.chunk_journal_sn});
  LOG(INFO, kytestore::logging::Fields{state.unique_id},
      "logical_deleted chunk=%llu uid=%llu chunk_journal_sn=%llu length=%llu", (unsigned long long)id,
      (unsigned long long)unique_id, (unsigned long long)state.chunk_journal_sn, (unsigned long long)state.length);
  return {};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
Result ChunkFS::ValidateTrimPages(std::span<const DiscardedPages> pages, uint64_t full_pages, uint64_t interior_pages,
                                  bool clusters) {
  if (pages.empty()) return {Code::kInvalidArgument, "empty discard batch"};
  uint64_t end = 0;
  for (auto [first, count] : pages) {
    constexpr auto n = kytestore::protocol::kReclaimClusterPages;
    if (!count || first < end || first > full_pages || count > full_pages - first)
      return {Code::kOutOfRange, "invalid or unordered discard pages"};
    end = first + count;
    if (end > interior_pages) return {Code::kInvalidArgument, "discard must preserve the final data page"};
    if (clusters && ((first + 1) % n || count % n))
      return {Code::kInvalidArgument, "discard cannot release a partial cluster"};
  }
  return {};
}
Result LocalChunkStore::Trim(uint64_t id, uint64_t unique_id, uint64_t offset, uint64_t length) {
  const auto range = kytestore::client::ValidateRange(offset, length);
  if (!range.ok()) return range;
  if (!length || offset % kPayloadBytes || length % kPayloadBytes)
    return {Code::kInvalidArgument, "discard requires nonempty page-aligned bytes"};
  const DiscardedPages pages{offset / kPayloadBytes, length / kPayloadBytes};
  return TrimPages(id, unique_id, {&pages, 1}, false);
}
Result LocalChunkStore::TrimClusters(uint64_t id, uint64_t uid, std::span<const DiscardedPages> pages) {
  return TrimPages(id, uid, pages, true);
}
Result LocalChunkStore::TrimPages(uint64_t id, uint64_t unique_id, std::span<const DiscardedPages> pages,
                                  bool clusters) try {
  if (!unique_id || pages.empty()) return {Code::kInvalidArgument, "trim requires an instance and ranges"};
  if (RepairMutationBlocked(id) || trimming_.contains(id))
    return {Code::kBusy, "chunk is being repaired, read by repair or trimmed"};
  ExceptionFence effects{lifecycle_failed_};
  ChunkState state;
  auto result = Load(id, state);
  if (!result.ok()) return result;
  if (state.unique_id != unique_id) return {Code::kConflict, "trim target unique_id changed"};
  if (state.status != ChunkStatus::Sealed) return {Code::kConflict, "discard requires a sealed chunk"};
  if (state.NeedsWriteRecovery()) return {Code::kConflict, "chunk writes require tail recovery"};
  // Validate the entire batch before touching storage, including the header shift and the
  // original sealed tail. Replaying a partial device completion is safe for this UID.
  result = ChunkFS::ValidateTrimPages(pages, state.length / kPayloadBytes, DiscardedPages::InteriorPages(state.length),
                                      clusters);
  if (!result.ok()) return result;
  // Keep the original whole-Chunk exclusion. The map entry stays stable while
  // other Chunks acquire or release their own guards during cooperative waits.
  const auto [slot, inserted] = trimming_.try_emplace(id, ActiveTrim{kytestore::SystemUtil::MonotonicMicros()});
  if (!inserted) return {Code::kBusy, "chunk discard in progress"};
  struct TrimGuard {
    LocalChunkStore& store;                   // RTC-local owner of the guard and counters.
    decltype(trimming_)::iterator entry;      // Protected Chunk until backend completion or failure.
    std::optional<uint64_t> drained_us = {};  // Unset if we exited before finishing the reader drain.
    ~TrimGuard() {
      auto& stats = store.trim_reads_;
      const auto duration = kytestore::SystemUtil::MonotonicMicros() - entry->second.started_us;
      ++stats.guards;
      stats.guard_us += duration;
      stats.drain_us += drained_us.value_or(duration);
      if (entry->second.contended) stats.contended.Observe(duration);
      store.trimming_.erase(entry);
    }
  } guard{*this, slot};
  // Trim is exceptional maintenance, unlike Append: drain existing readers and
  // return BUSY to new ones so a read cannot race an extent deallocation.
  bool waited = false;
  while (active_reads_.contains(state.Object(id))) {
    if (!cooperative_yield_) return {Code::kConflict, "discard waiting for readers"};
    waited = true;
    cooperative_yield_();
  }
  guard.drained_us = waited ? kytestore::SystemUtil::MonotonicMicros() - slot->second.started_us : 0;
  effects.armed = true;
  if (clusters) {
    result = fs_.TrimClusters(state.Object(id), pages);
    // Partial completion also changes allocation. Reconcile once, even if Flush failed.
    RefreshDisk();
  } else {
    const auto [first, count] = pages.front();
    result = fs_.Trim(state.Object(id), first * kPageBytes, count * kPageBytes);
  }
  if (result.ok() || result.code == Code::kUnsupported) return result;
  return ClassifyFailure(id, state, std::move(result));
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
Result LocalChunkStore::Read(uint64_t id, uint64_t offset, size_t length, std::string& output, IoTrace* trace,
                             IoDeadline deadline) try {
  output.clear();
  ChunkBuffer data;
  auto result = Read(id, offset, length, data, trace, deadline);
  if (!result.ok()) return result;
  output.reserve(length);
  for (size_t i = 0; i < data.page_count; ++i) {
    const auto payload = data.Payload(i);
    output.append(payload);
    IoTrace::Add(trace, IoCounter::PageCopyBytes, payload.size());
  }
  return {};
} catch (const std::bad_alloc&) {
  output.clear();
  return {Code::kOutOfMemory, {}};
} catch (...) {
  output.clear();
  return {Code::kInternal, {}};
}
Result LocalChunkStore::Read(uint64_t id, uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace,
                             IoDeadline deadline, uint64_t uid, ReadPagesLoan loan) {
  return ReadData(id, offset, length, output, trace, deadline, false, uid, loan);
}
LocalChunkStore::ReadPin::ReadPin(LocalChunkStore& owner, ChunkObjectKey object)
    : store(owner), key(object), readers(store.active_reads_[key]) {
  ++readers.count;
  if (readers.overwriting) readers.overlapped = true;
}
LocalChunkStore::ReadPin::~ReadPin() {
  if (!--readers.count) {
    readers.overlapped = false;
    if (!readers.overwriting) store.active_reads_.erase(key);
  }
}
Result LocalChunkStore::CheckReadEnd(const ChunkState& state, uint64_t offset, size_t length) {
  if (offset <= state.ReadableEnd() && length <= state.ReadableEnd() - offset) return {};
  return {Code::kReadPastEnd, "read exceeds readable_end=" + std::to_string(state.ReadableEnd()) +
                                  ", observed_eof=" + std::to_string(state.length)};
}
Result LocalChunkStore::CheckReadIO(const ReadPin& pin, const ChunkState& state, Result result) {
  const auto id = pin.key.id;
  const auto& readers = pin.readers;
  if (lifecycle_failed_) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
  if (ReadUnavailable(id)) return {Code::kChunkBroken, "chunk unavailable during read IO"};
  if (!result.ok())
    return readers.overlapped && !fs_.DeviceFailure(result.code) ? result
                                                                 : ClassifyFailure(id, state, std::move(result));
  return {};
}
Result LocalChunkStore::ValidateHistoryPage(const ReadPin& pin, const ChunkState& state, uint64_t slot,
                                            const Page& page, size_t required) {
  const auto id = pin.key.id;
  Result result;
  if (state.status == ChunkStatus::BrokenReadOnly) {
    result = ChunkFormat::ValidateReadOnlyPage(page, id, state.unique_id, slot, required);
  } else {
    result = ChunkFormat::ValidatePage(page, id, state.unique_id, slot, kPayloadBytes);
  }
  if (!result.ok()) {
    if (pin.readers.overlapped) return result;
    // No Trim bitmap: a discarded internal page affects this read only.
    if (state.WasSealed() && slot < (state.length - 1) / kPayloadBytes && ChunkFormat::ZeroPage(page)) {
      result.admission_neutral = true;
      return result;
    }
    return ClassifyFailure(id, state, std::move(result), slot);
  }
  return {};
}
Result LocalChunkStore::SequenceFailure(const ReadPin& pin, const ChunkState& state, uint64_t slot) {
  Result failed{Code::kInvalidPage, "decreasing write sequence at page=" + std::to_string(slot)};
  if (pin.readers.overlapped) return failed;
  return Fence(pin.key.id, state, std::move(failed), ChunkStatus::BrokenReadOnly, slot * kPayloadBytes);
}
Result LocalChunkStore::FinishRead(const ReadPin& pin, const ChunkState& state, uint64_t offset, size_t length,
                                   IoDeadline deadline) {
  const auto id = pin.key.id;
  if (lifecycle_failed_) return {Code::kJournalUnavailable, "lifecycle journal unavailable; server fenced"};
  if (pin.readers.overlapped || state.status == ChunkStatus::BrokenReadOnly || fenced_.contains(id)) {
    ChunkState latest;
    auto result = Load(id, latest, 1);
    if (!result.ok()) return result;
    if (latest.unique_id == state.unique_id) {
      result = CheckReadEnd(latest, offset, length);
      if (!result.ok()) return result;
    }
  }
  if (deadline.Expired()) return {Code::kDeadlineExceeded, "read deadline expired before reply"};
  return {};
}
Result LocalChunkStore::ReadData(uint64_t id, uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace,
                                 IoDeadline deadline, bool repair_source, uint64_t uid, ReadPagesLoan loan) try {
  IoStageScope chunk_timing(trace, IoStage::Chunk);
  output.Reset();
  if (deadline.Expired()) return IoDeadline::Rejected();
  auto range = kytestore::client::ValidateRange(offset, length);
  if (!range.ok()) return range;
  auto size = kytestore::client::ValidatePayload(length);
  if (!size.ok()) return size;
  ChunkState state;
  auto result = Load(id, state, 1);
  if (!result.ok()) return result;
  if (uid && uid != state.unique_id) return {Code::kConflict, "read source instance changed"};
  result = CheckReadEnd(state, offset, length);
  if (!result.ok()) return result;
  ReadPin pin(*this, state.Object(id));
  if (length && state.verify_read_identity) {
    // Startup IO may have failed before the header was read. Verify the mapping/header
    // on this same owner before returning any bytes, without changing the repair target.
    ChunkState identity = state;
    RecoveryStats stats;
    bool retryable = false;
    result = fs_.InspectChunk(id, identity, stats, retryable);
    if (!result.ok()) return ClassifyFailure(id, state, std::move(result));
    if (identity.status == ChunkStatus::BrokenNotAvailable)
      return Fence(id, state, {Code::kChunkBroken, "physical identity verification failed"});
    result = Load(id, state, 1);
    if (!result.ok()) return result;
    if (state.unique_id != identity.unique_id) return {Code::kConflict, "read identity changed during inspection"};
    result = CheckReadEnd(state, offset, length);
    if (!result.ok()) return result;
    if (state.verify_read_identity) {
      state.verify_read_identity = false;
      if (!fenced_.contains(id)) {
        result = PutState(id, state);
        if (!result.ok()) return result;
      }
    }
  }
  // Snapshot the committed mutable tail before ANY yielding prefix IO. The
  // returned pages remain independent of later appends, deletes and cache evictions.
  TailSnapshot tail_snapshot;
  const auto tail_begin = state.length - state.length % kPayloadBytes;
  const bool includes_tail = (state.status != ChunkStatus::BrokenReadOnly || state.verify_old_tail) && length &&
                             state.length % kPayloadBytes && offset + length > tail_begin;
  if (includes_tail) {
    if (repair_source) {
      result = bandwidth_.Acquire(RepairTraffic::Serve, kPageBytes, deadline);
      if (!result.ok()) return result;
    }
    result = ReadTail(id, state, tail_snapshot, trace, deadline);
    if (!result.ok()) return result;
    if (deadline.Expired()) return {Code::kDeadlineExceeded, "read deadline expired after tail snapshot"};
  }
  ChunkBuffer data;
  const size_t owned_bytes = tail_snapshot.cached ? (offset < tail_begin ? tail_begin - offset : 0) : length;
  if (loan.block.empty()) {
    result = PrepareBuffer(offset, owned_bytes, data, trace);
    if (!result.ok()) return result;
  } else {
    // Borrow only complete pages. A cached tail has its own pin and must not consume a second block.
    data.offset = offset;
    data.length = owned_bytes;
    data.page_count = ChunkBuffer::Pages(offset, owned_bytes);
    if (loan.skip > loan.block.size() || data.page_count > loan.block.size() - loan.skip)
      return {Code::kInvalidArgument, "short read page loan"};
    data.block_pages = data.page_count;
    if (data.page_count)
      data.blocks.emplace_back(loan.block.data() + loan.skip, data.page_count, nullptr, [](void*, Page*) noexcept {});
  }
  if (tail_snapshot.cached) {
    const Page* page = &tail_snapshot.cached->data;
    data.read_tail = std::shared_ptr<const Page>(std::move(tail_snapshot.cached), page);
    data.length = length;
    ++data.page_count;
  }
  const size_t historical_pages = data.page_count - size_t(includes_tail);
  if (includes_tail && !data.read_tail) {
    data.MutableAt(historical_pages) = tail_snapshot.Data();
    IoTrace::Add(trace, IoCounter::PageCopyBytes, kPageBytes);
  }
  uint64_t previous_sn = 0;
  const auto batch_pages = repair_source ? std::min(fs_.BoundedBatchPages(), RepairBandwidth::kQuantum / kPageBytes)
                                         : fs_.BoundedBatchPages();
  size_t i = 0;
  while (i < historical_pages) {
    const uint64_t index = offset / kPayloadBytes + i;
    const auto count = std::min({batch_pages, data.block_pages - i % data.block_pages, historical_pages - i});
    if (repair_source) {
      result = bandwidth_.Acquire(RepairTraffic::Serve, count * kPageBytes, deadline);
      if (!result.ok()) return result;
    }
    if (loan.block.empty())
      result = fs_.ReadPages(state.Object(id), index, {&data.MutableAt(i), count}, trace, deadline);
    else
      result = fs_.ReadPageSlice(state.Object(id), index, loan.block.first(loan.skip + i + count), loan.skip + i, trace,
                                 deadline);
    result = CheckReadIO(pin, state, std::move(result));
    if (!result.ok()) return result;
    IoStageScope page_work(trace, IoStage::PageWork);
    for (size_t j = 0; j < count; ++j) {
      const auto slot = index + j;
      const auto& page = data.At(i + j);
      const auto required = std::min<uint64_t>(kPayloadBytes, offset + length - slot * kPayloadBytes);
      result = ValidateHistoryPage(pin, state, slot, page, required);
      if (!result.ok()) return result;
      const auto sn = ChunkFormat::WriteSeqSn(page);
      if (sn < previous_sn) return SequenceFailure(pin, state, slot);
      previous_sn = sn;
    }
    i += count;
  }
  if (includes_tail && historical_pages && ChunkFormat::WriteSeqSn(data.At(historical_pages)) < previous_sn)
    return SequenceFailure(pin, state, tail_begin / kPayloadBytes);
  result = FinishRead(pin, state, offset, length, deadline);
  if (!result.ok()) return result;
  output = std::move(data);
  return {};
} catch (const std::bad_alloc&) {
  output.Reset();
  return {Code::kOutOfMemory, {}};
} catch (...) {
  output.Reset();
  return {Code::kInternal, {}};
}
}  // namespace kyte::v2::local
