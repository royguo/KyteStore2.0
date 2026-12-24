#include "chunkserver/chunk_recovery.h"

#include <photon/thread/thread.h>

#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "common/log.h"
#include "common/photon_memory.h"
#include "common/system_util.h"
#include "protocol/chunk_format.h"
#include "protocol/metadata_format.h"

namespace kyte::v2::local {
Result RecoveryInspections::Run(ChunkFS& fs, uint64_t id, ChunkState& state, RecoveryStats& stats, bool& retryable,
                                ChunkInspection mode, uint64_t timeout_us, size_t limit) {
  const auto key = state.Object(id);
  retryable = true;
  for (;;) {
    if (auto pending = probes_.find(key); pending != probes_.end()) {
      if (pending->second.state.unique_id == state.unique_id) {
        if (stats.progress) *stats.progress = pending->second.progress;
        state = pending->second.state;
      }
      return {Code::kIoTimeout, "local inspection already outstanding"};
    }
    if (probes_.size() < limit) break;
    if (detached_ == probes_.size()) {
      if (stats.progress) {
        stats.progress->detached = true;
        stats.progress->stage = "recovery_slots";
      }
      return {Code::kIoTimeout, "recovery IO slots still owned by device"};
    }
    changed_.wait_no_lock(timeout_us);
  }
  auto it = probes_.try_emplace(key).first;
  auto& probe = it->second;
  probe.state = state;
  probe.stats.progress = &probe.progress;
  probe.stats.BeginIo("open");
  auto* worker = PhotonMemory::Create(
      [this, &fs, &probe, key, mode] {
        try {
          probe.result = fs.InspectChunk(key.id, probe.state, probe.stats, probe.retryable, mode);
        } catch (const std::bad_alloc&) {
          probe.result = {Code::kOutOfMemory, {}};
        } catch (...) {
          probe.result = {Code::kInternal, {}};
        }
        probe.done = true;
        if (probe.progress.detached) {
          LOG(INFO, kytestore::logging::Fields{probe.state.unique_id},
              "recovery_io_late_completion chunk=%llu stage=%s code=%s", (unsigned long long)key.id,
              probe.progress.stage, kytestore::client::CodeName(probe.result.code));
          --detached_;
          probes_.erase(key);
          changed_.notify_all();
        } else
          probe.finished.notify_all();
      },
      RuntimeDefaults::MaintenanceFiberStack(PhotonMemory::StackBytes()));
  if (!worker) {
    probes_.erase(it);
    changed_.notify_all();
    retryable = false;
    return {Code::kOutOfMemory, "recovery fiber"};
  }
  while (!probe.done) {
    const auto elapsed = kytestore::SystemUtil::MonotonicMicros() - probe.progress.last_io_us;
    if (elapsed >= timeout_us) break;
    probe.finished.wait_no_lock(timeout_us - elapsed);
  }
  stats.AddInspection(probe.stats);
  if (stats.progress) *stats.progress = probe.progress;
  state = probe.state;
  if (!probe.done) {
    probe.progress.detached = true;
    ++detached_;
    changed_.notify_all();
    LOG(ERROR, kytestore::logging::Fields{state.unique_id},
        "recovery_io_timeout chunk=%llu stage=%s verified_end=%llu timeout_us=%llu pending=%zu", (unsigned long long)id,
        probe.progress.stage, (unsigned long long)probe.progress.verified_end, (unsigned long long)timeout_us,
        detached_);
    return {Code::kIoTimeout, "local recovery IO still awaiting completion"};
  }
  retryable = probe.retryable;
  auto result = std::move(probe.result);
  probes_.erase(it);
  changed_.notify_all();
  return result;
}
void RecoveryInspections::Drain() {
  while (!probes_.empty()) {
    LOG_EVERY_N_SECONDS(ERROR, 5, "shutdown_waiting_for_recovery_io pending=%zu", probes_.size());
    changed_.wait_no_lock(1000000);
  }
}

bool ChunkRecovery::VerifyHeader(const Page& header, uint64_t id, const ChunkState& state, RecoveryStats& stats) {
  const bool verified = ChunkHeader::Matches(header, id, state);
  if (stats.progress) stats.progress->header_verified = verified;
  if (!verified)
    LOG(ERROR, kytestore::logging::Fields{state.unique_id}, "chunk_header_invalid chunk=%llu expected_unique_id=%llu",
        (unsigned long long)id, (unsigned long long)state.unique_id);
  return verified;
}

void ChunkRecovery::FinishInspection(uint64_t id, ChunkState& state, RecoveryStats& stats, bool contents_valid,
                                     bool extent_verified) {
  const bool addressable = ChunkFormat::ValidExtent(state.options.capacity, state.length);
  if (contents_valid && addressable) {
    stats.observed_bytes += state.length;
    return;
  }
  const auto target = extent_verified && addressable ? ChunkStatus::BrokenReadOnly : ChunkStatus::BrokenNotAvailable;
  const bool invalid_footer = state.WasSealed() && extent_verified;
  // Capture the journaled state before attaching new evidence. Replay needs
  // that state until it has durably recorded this transition.
  state.ObserveTransition(target);
  if (target == ChunkStatus::BrokenNotAvailable) {
    state.RecordDamage(StorageFailure);
    state.recheck_pending = false;
  } else if (invalid_footer) {
    state.RecordDamage(InvalidFooter);
  } else if (!state.damage) {
    state.RecordDamage(UnknownRange);
  }
  ++stats.damaged_files;
  LOG(ERROR, kytestore::logging::Fields{state.unique_id},
      "chunk_recovery_broken chunk=%llu length=%llu chunk_journal_sn=%llu state=%s damage_reasons=%u",
      (unsigned long long)id, (unsigned long long)state.length, (unsigned long long)state.chunk_journal_sn,
      kChunkStatusNames[size_t(target)], state.damage->reasons);
}

Result ChunkRecovery::Inspect(ChunkFS& fs, MemoryLocalKV& directory, const KVRecord& record, RecoveryStats& stats) {
  ChunkState state = record.state;
  state.recovery_flags = kytestore::client::kRecovered;
  if (state.NeedsReclaim()) return {};  // The journal owns the ID until the maintainer confirms physical deletion.
  if (state.status != ChunkStatus::BrokenNotAvailable) {
    ++stats.files;
    uint64_t verified_end = 0;
    bool header_verified = false;
    auto damage = state.damage;
    for (unsigned attempt = 1;; ++attempt) {
      bool retryable_io = false;
      // A failed attempt may have inspected only part of a writable tail.
      // Restart from the authoritative state before each independent probe.
      auto candidate = state;
      candidate.damage = damage;
      const bool held = state.status.phase == ChunkPhase::Frozen || state.pending_write ||
                        (state.target.revision && !state.WasSealed());
      RecoveryProgress progress;
      RecoveryStats probe;
      probe.progress = &progress;
      auto result = fs.InspectForRecovery(record.id, candidate, probe, retryable_io,
                                          held ? ChunkInspection::Scrub : ChunkInspection::Recover);
      stats.AddInspection(probe);
      header_verified |= progress.header_verified;
      verified_end = std::max(verified_end, progress.verified_end);
      if (candidate.damage) damage = candidate.damage;
      if (result.ok()) {
        // Confirmed checksum damage survives a later transient read failure or clean retry.
        if (damage != state.damage && !IsBroken(candidate.status)) {
          candidate.ObserveTransition(ChunkStatus::BrokenReadOnly);
          candidate.damage = damage;
          ++stats.damaged_files;
        }
        if (candidate.recovered_from) candidate.recovered_from->control.damage = state.damage;
        state = candidate;
        break;
      }
      if (!retryable_io) return result;
      if (attempt == kStartupAttempts || progress.detached) {
        LOG(ERROR, kytestore::logging::Fields{state.unique_id},
            "chunk_recovery_io_exhausted chunk=%llu uid=%llu action=mark_broken_readonly target=%s "
            "chunk_journal_sn=%llu attempts=%u stage=%s verified_end=%llu code=%s detail=%s",
            (unsigned long long)record.id, (unsigned long long)state.unique_id,
            kChunkStatusNames[size_t(state.status.Summary())], (unsigned long long)state.chunk_journal_sn, attempt,
            progress.stage, (unsigned long long)verified_end, kytestore::client::CodeName(result.code),
            result.message.c_str());
        state.verify_read_identity = !header_verified;
        if (state.status != ChunkStatus::BrokenReadOnly) {
          state.ObserveTransition(ChunkStatus::BrokenReadOnly);
          state.damage = damage;
          state.RecordDamage(StorageFailure);
          if (!state.WasSealed()) {
            state.length = std::max(state.length, verified_end);
            // Pending writes and seal intents already have an authoritative prefix.
            if (!held) state.LimitReads(verified_end);
          }
          state.recheck_pending = state.damage->reasons == StorageFailure;
        }
        ++stats.deferred_chunks;
        break;
      }
      LOG_EVERY_N_SECONDS(WARNING, 1, kytestore::logging::Fields{state.unique_id},
                          "chunk_recovery_io_retry chunk=%llu attempt=%u code=%s detail=%s",
                          (unsigned long long)record.id, attempt, kytestore::client::CodeName(result.code),
                          result.message.c_str());
      ++stats.io_retries;
      photon::thread_usleep(1000 * attempt);
    }
  }
  return directory.Put(record.id, state);
}

Result ChunkRecovery::Scan(ChunkFS& fs, MemoryLocalKV& directory, RecoveryStats& stats, size_t parallelism) {
  stats = {};
  size_t cursor = 0, next = 0, active = 0;
  const auto limit = directory.SnapshotLimit();
  std::vector<KVRecord> batch;
  Result failure;
  // All fibers run on the disk owner. Copy the record before the first IO yield:
  // another fiber may refill the directory batch while this one is waiting.
  auto worker = [&] {
    try {
      while (failure.ok()) {
        if (next == batch.size()) {
          if (cursor == limit) return;
          failure = directory.CopyBatch(cursor, limit, 256, batch);
          next = 0;
          if (!failure.ok() || batch.empty()) continue;
        }
        const auto record = batch[next++];
        ++active;
        stats.peak_concurrency = std::max<uint64_t>(stats.peak_concurrency, active);
        auto result = Inspect(fs, directory, record, stats);
        --active;
        if (!result.ok() && failure.ok()) failure = std::move(result);
      }
    } catch (const std::bad_alloc&) {
      failure = {Code::kOutOfMemory, {}};
    } catch (...) {
      failure = {Code::kInternal, {}};
    }
  };
  std::vector<photon::join_handle*> workers;
  const auto width = std::min(limit, parallelism);
  workers.reserve(width);
  for (size_t i = 1; i < width; ++i) {
    auto* fiber = PhotonMemory::Create([&worker] { worker(); },
                                       RuntimeDefaults::MaintenanceFiberStack(PhotonMemory::StackBytes()));
    if (!fiber) break;
    workers.push_back(photon::thread_enable_join(fiber));
  }
  worker();
  for (auto* fiber : workers) photon::thread_join(fiber);
  return failure;
}
static void RetryOne(LocalChunkStore& store, uint64_t id, const ChunkState& state, RecoveryWorkStats* stats,
                     Result& last_error) {
  auto* work = stats ? (state.NeedsReclaim() ? &stats->reclaim : &stats->repair) : nullptr;
  if (work) ++work->attempts;
  auto result = store.RetryRecovery(id);
  if (stats && result.ok() && state.NeedsReclaim()) stats->reclaim.bytes += state.length;
  if (work) {
    if (result.ok())
      ++work->successes;
    else
      ++work->failures;
  }
  if (!result.ok()) {
    LOG_EVERY_N_SECONDS(WARNING, 5, kytestore::logging::Fields{state.unique_id},
                        "chunk_recovery_retry_failed chunk=%llu code=%s detail=%s", (unsigned long long)id,
                        kytestore::client::CodeName(result.code), result.message.c_str());
    last_error = std::move(result);
  }
}

Result ChunkRecovery::ReclaimRecent(LocalChunkStore& store, MemoryLocalKV& directory, const std::atomic<bool>& stopping,
                                    RecoveryWorkStats& stats) {
  auto& queue = store.recent_deletes_;
  if (!queue.Size()) return {};
  const auto start = kytestore::SystemUtil::MonotonicMicros();
  const auto limit = std::min(queue.Size(), ReclaimQueue::kBatch);
  Result last_error;
  for (size_t i = 0; i < limit && !store.IsFenced() && !stopping.load(std::memory_order_relaxed); ++i) {
    // Recheck after every yield. A newly arrived request takes priority over
    // draining a backlog. An idle partition can use a longer bounded slice.
    if (i) {
      const auto budget =
          store.mutations_ || !store.active_reads_.empty() ? ReclaimQueue::kBusyUs : ReclaimQueue::kIdleUs;
      if (kytestore::SystemUtil::MonotonicMicros() - start >= budget) break;
    }
    ReclaimQueue::Hint hint;
    if (!queue.Pop(hint)) break;
    ChunkState state;
    // A scan or an explicit retry can finish this delete before the hint runs.
    // Never apply the old work to a replacement or to a different journal decision.
    if (!directory.Get(hint.id, state).ok() || !state.NeedsReclaim() || state.unique_id != hint.uid ||
        state.chunk_journal_sn != hint.sn)
      continue;
    ++stats.reclaim.recent;
    RetryOne(store, hint.id, state, &stats, last_error);
    photon::thread_yield();
  }
  return last_error;
}
Result ChunkRecovery::RetryPending(LocalChunkStore& store, MemoryLocalKV& directory, const std::atomic<bool>& stopping,
                                   RecoveryWorkStats* stats) {
  if (stopping.load(std::memory_order_relaxed) || store.IsFenced()) return {};
  // The scan covers the current directory. Deletes committed while it yields can queue new hints.
  store.recent_deletes_.Clear();
  if (!directory.HasPendingRecovery()) return {};
  Result last_error;
  size_t cursor = 0;
  const auto limit = directory.SnapshotLimit();
  while (cursor < limit && directory.HasPendingRecovery() && !store.IsFenced() &&
         !stopping.load(std::memory_order_relaxed)) {
    const auto end = std::min(cursor + 256, limit);
    while (cursor < end) {
      const auto start = kytestore::SystemUtil::MonotonicMicros();
      auto id = directory.NextRecoveryCandidate(cursor, end);
      if (stats)
        stats->retry_scan_max_us = std::max(stats->retry_scan_max_us, kytestore::SystemUtil::MonotonicMicros() - start);
      if (!id) break;
      if (store.IsFenced() || stopping.load(std::memory_order_relaxed)) return last_error;
      ChunkState state;
      if (!directory.Get(*id, state).ok()) continue;
      RetryOne(store, *id, state, stats, last_error);
      photon::thread_yield();
    }
    photon::thread_yield();
  }
  return last_error;
}
// Rebuild the catalog from its checkpoint and lifecycle journal first. Then inspect the referenced objects
// using their recorded state and EOF. Persist changed lifecycle decisions before exposing the recovered catalog.
Result RecoverChunks(const std::string& directory, const std::string& disk_id, ChunkFS& fs, PhotonChunkJournal& journal,
                     MemoryLocalKV& kv, RecoveryStats& stats, uint64_t& generation) try {
  auto result = journal.Ready();
  if (!result.ok()) return result;
  if (kv.SnapshotLimit()) return {Code::kConflict, "recovery requires an empty directory"};
  result = journal.RecoverDirectory(kv, generation);
  if (!result.ok()) return result;
  const auto scan_start = kytestore::SystemUtil::MonotonicMicros();
  result = fs.Recover(kv, stats);
  stats.scan_us = kytestore::SystemUtil::MonotonicMicros() - scan_start;
  if (!result.ok()) return result;
  // Reconcile only after a successful full scan. Rotation uses JournaledState
  // for observations whose lifecycle record has not been synced yet.
  size_t cursor = 0;
  const auto limit = kv.SnapshotLimit();
  std::vector<KVRecord> records;
  if (!stats.damaged_files && !stats.recovered_seals && !stats.deferred_chunks) return {};
  PhotonChunkMetaCheckpoint chunk_meta_checkpoint(directory, disk_id);
  chunk_meta_checkpoint.BindJournal(journal, kv);
  while (cursor < limit) {
    result = kv.CopyBatch(cursor, limit, 256, records);
    if (!result.ok()) return result;
    for (auto& record : records)
      if (record.state.recovered_from) {
        result = journal.Persist(record.id, record.state);
        if (!result.ok()) return result;
        record.state.recovered_from.reset();
        result = kv.Put(record.id, record.state);
        if (!result.ok()) return result;
        if (record.state.status == ChunkStatus::Sealed)
          LOG(WARNING, kytestore::logging::Fields{record.state.unique_id},
              "recovery_transition chunk=%llu state=sealed source=footer chunk_journal_sn=%llu length=%llu "
              "seal_time=%llu",
              (unsigned long long)record.id, (unsigned long long)record.state.chunk_journal_sn,
              (unsigned long long)record.state.length, (unsigned long long)record.state.seal_time);
        else
          LOG(ERROR, kytestore::logging::Fields{record.state.unique_id},
              "recovery_transition chunk=%llu state=%s chunk_journal_sn=%llu length=%llu retry_pending=%u",
              (unsigned long long)record.id, kChunkStatusNames[size_t(record.state.status.Summary())],
              (unsigned long long)record.state.chunk_journal_sn, (unsigned long long)record.state.length,
              unsigned(record.state.recheck_pending));
      }
  }
  generation = std::max(generation, journal.Anchor().chunk_meta_checkpoint_generation);
  return {};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
}  // namespace kyte::v2::local
