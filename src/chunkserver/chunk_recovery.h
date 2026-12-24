#pragma once
#include <photon/thread/thread.h>

#include <atomic>
#include <map>

#include "chunkserver/chunk_journal.h"
#include "common/log.h"
#include "protocol/chunk_format.h"
#include "protocol/chunk_header.h"
#include "transport/photon_chunk.h"
namespace kyte::v2::local {
// A timed-out inspection retains its fiber, handle and DMA until the device completes.
class RecoveryInspections {
 public:
  Result Run(ChunkFS&, uint64_t, ChunkState&, RecoveryStats&, bool&, ChunkInspection, uint64_t timeout_us,
             size_t limit);
  void Drain();

 private:
  struct Probe {
    ChunkState state;                     // Local metadata being reconstructed.
    RecoveryProgress progress;            // Latest validated boundary for a timed-out scan.
    RecoveryStats stats;                  // Counters private to this recovery attempt.
    Result result;                        // Final scan status.
    photon::condition_variable finished;  // Notifies the waiting recovery coordinator.
    bool done = false;                    // Scan has finished using its state.
    bool retryable = false;               // The failure permits another bounded attempt.
  };
  std::map<ChunkObjectKey, Probe> probes_;
  photon::condition_variable changed_;
  size_t detached_ = 0;
};
class ChunkRecovery {
 public:
  static constexpr size_t kFileBatchPages = 64, kFileConcurrency = 16;
  static constexpr unsigned kStartupAttempts = 3;
  // Both layouts validate the same on-disk identity before inspecting data or a footer.
  static bool VerifyHeader(const Page& header, uint64_t id, const ChunkState& state, RecoveryStats& stats);
  // The backend determines whether this object can address the recorded extent.
  // Only a verified mapping and addressable range can continue serving reads on damage.
  static void FinishInspection(uint64_t id, ChunkState& state, RecoveryStats& stats, bool contents_valid,
                               bool extent_verified);
  static Result Scan(ChunkFS& fs, MemoryLocalKV& directory, RecoveryStats& stats, size_t parallelism = 1);
  // Each backend supplies an aligned buffer and a complete, direct range read.
  // A zero physical slot ends the scan even if later slots contain old data.
  template <class Read>
  static Result FindWritableEnd(uint64_t id, uint64_t limit, ChunkState& state, RecoveryStats& stats,
                                PageBuffer& buffer, bool& valid, Read read) {
    const auto hint = state.length;
    const uint64_t anchor = hint ? (hint - 1) / kPayloadBytes : 0;
    uint64_t index = limit ? std::min(anchor, limit - 1) : 0;
    // Include the predecessor to verify the transition into the checkpoint tail.
    const uint64_t first = index ? index - 1 : 0;
    const size_t probe_pages = index ? 3 : 2;
    index = first;
    uint64_t observed = index * kPayloadBytes, previous_sn = 0;
    if (stats.progress) stats.progress->verified_end = observed;
    bool finished = false, damaged = false;
    uint64_t stale_suffix = UINT64_MAX;
    while (index < limit && !finished) {
      const size_t window = index == first ? std::min(probe_pages, buffer.count) : buffer.count;
      const size_t count = std::min<uint64_t>(window, limit - index);
      auto pages = buffer.pages().first(count);
      if (!stats.BeginIo("writable_data")) return {Code::kIoTimeout, "inspection detached"};
      auto result = read(index, pages);
      stats.pages += count;
      if (!result.ok()) return result;
      for (const Page& page : pages) {
        if (ChunkFormat::ZeroPage(page)) {
          finished = true;
          break;
        }
        size_t used = 0;
        if (!ChunkFormat::DataPageValid(page, id, state.unique_id, index, used)) {
          LOG(ERROR, "chunk_recovery_bad_page chunk=%llu page=%llu checkpoint_eof=%llu", (unsigned long long)id,
              (unsigned long long)index, (unsigned long long)hint);
          damaged = true;
          state.ObserveTransition(ChunkStatus::BrokenReadOnly);
          state.RecordDamage(PageChecksum, index);
          // The failed slot remains addressable for explicit reads and CRC diagnostics.
          // Its stored used-length is untrusted. Prefer a known checkpoint tail in this slot.
          observed = (hint > index * kPayloadBytes && hint <= (index + 1) * kPayloadBytes)
                         ? hint
                         : (index + 1) * kPayloadBytes;
          ++index;
          continue;
        }
        const auto sn = ChunkFormat::WriteSeqSn(page);
        if (sn < previous_sn) {
          LOG(ERROR,
              "chunk_recovery_write_seq_decreased chunk=%llu page=%llu previous_sn=%llu write_seq_sn=%llu "
              "checkpoint_eof=%llu",
              (unsigned long long)id, (unsigned long long)index, (unsigned long long)previous_sn,
              (unsigned long long)sn, (unsigned long long)hint);
          damaged = true;
          stale_suffix = observed;
          // A valid checksum alone cannot admit a stale suffix after a sequence inversion.
          finished = true;
          break;
        }
        previous_sn = sn;
        observed = index * kPayloadBytes + used;
        if (stats.progress) stats.progress->verified_end = observed;
        ++index;
        if (used < kPayloadBytes) {
          finished = true;
          break;
        }
      }
    }
    if (valid) {
      state.length = std::min(stale_suffix == UINT64_MAX ? observed : std::max(hint, observed),
                              state.options.capacity + KYTESTORE_IO_HARD_LIMIT);
      if (stale_suffix != UINT64_MAX) {
        state.ObserveTransition(ChunkStatus::BrokenReadOnly);
        state.RecordDamage(SequenceRegression);
        state.LimitReads(stale_suffix);
      }
      if (damaged) {
        valid = false;
        return {};
      }
      if (!observed) ++stats.empty_fast_paths;
      if (observed < hint) {
        state.recovery_flags |= kytestore::client::kTailRolledBack;
        ++stats.rolled_back_chunks;
        LOG(WARNING, "chunk_recovery_shorter chunk=%llu checkpoint_eof=%llu writable_offset=%llu",
            (unsigned long long)id, (unsigned long long)hint, (unsigned long long)observed);
      }
    }
    return {};
  }
  // Single owner, bounded first pass. Busy readers, failed IO and lost hints
  // are covered by the periodic retry scan without spinning on a single UID.
  static Result ReclaimRecent(LocalChunkStore&, MemoryLocalKV&, const std::atomic<bool>&, RecoveryWorkStats&);
  static Result RetryPending(LocalChunkStore& store, MemoryLocalKV& directory, const std::atomic<bool>& stopping,
                             RecoveryWorkStats* stats = nullptr);

 private:
  static Result Inspect(ChunkFS&, MemoryLocalKV&, const KVRecord&, RecoveryStats&);
};
// Startup only. Load the checkpoint selected by the durable head and replay
// the contiguous journal suffix across any retained segment boundaries.
// Chunk pages supply observed lengths, never data ACK boundaries.
Result RecoverChunks(const std::string& directory, const std::string& disk_id, ChunkFS& fs, PhotonChunkJournal& journal,
                     MemoryLocalKV& kv, RecoveryStats& stats, std::uint64_t& chunk_meta_checkpoint_generation);

}  // namespace kyte::v2::local
