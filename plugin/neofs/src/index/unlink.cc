#include <chrono>

#include "index/filesystem.h"
#include "index/lease_record.h"

namespace neofs {
constexpr size_t kInlineUnlinkLimit = 1u << 20;
constexpr size_t kReapExtents = 256;
static Status InvalidRetirement() { return Error(KYTESTORE_CORRUPTION); }

// Only the last directory entry of an exclusively written file needs this
// check. A live writable mount description preserves its peer's data lease
// through unlink. Unrelated readers must not prolong a native writer.
static Status PinnedWriter(Tables& t, Inode id, std::string_view writer, bool& pinned) {
  uint64_t until, owner = 0;
  auto s = Expiration(writer, until, false, &owner);
  if (!s.ok() || !owner) return s;
  std::vector<std::pair<uint64_t, std::string>> rows;
  for (auto from = kWritePin;;) {
    rows.clear();
    s = t.Scan(kOpenFiles, id, from, rows, kMaxBatch, kWritePin + kSequenceLimit - 1);
    if (!s.ok()) return s;
    for (auto& [token, bytes] : rows) {
      uint64_t peer = 0;
      s = Expiration(bytes, until, false, &peer);
      if (!s.ok()) return s;
      if (owner == peer && t.EditTime() < until) {
        pinned = true;
        return {};
      }
      from = token + 1;
    }
    if (rows.size() < kMaxBatch) return {};
  }
}

// The caller removes exactly one directory entry in the same private edit.
Status FileSystem::DropLink(Tables& t, Inode id, uint64_t transaction) {
  if (intents_.Held(id, transaction)) return Error(KYTESTORE_BUSY);
  File f;
  Files files(t, data_, config_.inlined_filesize_upper_limit);
  auto s = files.Load(id, f);
  if (!s.ok()) return s;
  if (!f.nlink) return InvalidRetirement();
  if (auto status = TouchLinks(t, id); !status.ok()) return status;
  if (--f.nlink) return files.Store(id, f);
  // A last unlink must protect volatile readers before any writer-specific
  // early return or inline removal. The one marker shares the name edit,
  // including its participant receipt on a cross-shard replacement.
  // Keep Prepare and Apply identical even if a reader opens, closes or
  // loses its lease between them. Non-data nodes can never have a reader.
  if (!f.NonData() && (transaction || readers_.Protects(id))) {
    s = t.Put(kOpenFiles, id, kOrphanPin, std::string(kOrphanValue));
    if (!s.ok()) return s;
  }
  // Revoke a native exclusive writer, preserving mount-pinned descriptions.
  // A failed preview cannot change the live hint.
  if (single_writers_.contains(id)) {
    std::vector<std::pair<uint64_t, std::string>> writers;
    s = t.Scan(kOpenFiles, id, kSingleWriterToken, writers, 2, kReadOnlyPin - 1);
    if (!s.ok()) return s;
    if (writers.size() > 1) return InvalidRetirement();
    if (!writers.empty()) {
      bool pinned = false;
      s = PinnedWriter(t, id, writers.front().second, pinned);
      if (!s.ok()) return s;
      if (pinned) return files.Store(id, f);
      s = t.Drop(kOpenFiles, id, writers.front().first);
      if (!s.ok()) return s;
    }
    t.RevokeOnStage(single_writers_, id);
  }
  return TryRetire(t, id, f);
}

// Only the last name or last lease can retire an inode. Keep the zero count
// durable while pinned. Large files enter the queue with the same atomic edit.
Status FileSystem::TryRetire(Tables& t, Inode id, File& f, bool orphan) {
  if (f.nlink) return InvalidRetirement();
  Files files(t, data_, config_.inlined_filesize_upper_limit);
  std::vector<std::pair<uint64_t, std::string>> handles;
  auto s = t.Scan(kOpenFiles, id, 0, handles, 1);
  if (!s.ok()) return s;
  if (handles.empty()) {
    // A single expiration batch can release many orphans. Leave multi-block
    // extents to the bounded, restartable reaper instead of expanding all
    // their mapping deletions into the same WAL frame.
    if (f.size <= (orphan ? kMaxFileBytes : kInlineUnlinkLimit)) return files.Remove(id, f);
    Encoder e;
    e.U64(f.size);
    s = t.Put(kRetiredFiles, id, 0, std::move(e.bytes));
    if (!s.ok()) return s;
  }
  return files.Store(id, f);
}

// The surviving mappings are the cursor. Drop them and release their usage
// together. A restart can only see whole committed slices. The queue row
// disappears in the same edit as the last mapping and the inode itself.
Status FileSystem::ReapFile(bool& changed) {
  Inode id;
  uint64_t size;
  {
    ScanRows rows;
    auto s = journal_.Rows().Scan(kRetiredFiles, {}, 1, rows);
    if (!s.ok() || rows.empty()) return s;
    const auto& [key, row] = *rows.begin();
    id = key.rank;
    if (!NumericKey(key.name) || NumberAt(key.name, 9) || !Local(id) || !Sequence(id) || IsStriped(id) || !row.embedded)
      return InvalidRetirement();
    Decoder d(row.data);
    size = d.U64();
    if (!d.Done()) return InvalidRetirement();
  }
  // Stage checks the actual WAL budget. A rejected edit is private, so a
  // smaller attempt can start again from the same committed mappings.
  for (size_t limit = kReapExtents; limit; limit /= 2) {
    Tables t(journal_);
    Files files(t, data_, config_.inlined_filesize_upper_limit);
    File file;
    auto s = files.Load(id, file);
    if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? InvalidRetirement() : s;
    if (file.nlink || file.size != size) return InvalidRetirement();
    std::vector<std::pair<uint64_t, std::string>> handles;
    s = t.Scan(kOpenFiles, id, 0, handles, 1);
    if (!s.ok()) return s;
    if (!handles.empty()) return InvalidRetirement();
    bool complete = false;
    s = files.Reap(id, file, limit, complete);
    if (s.ok() && complete) s = t.Drop(kRetiredFiles, id);
    if (s.ok()) s = t.Stage(config_.capacity);
    if (s.code == KYTESTORE_NO_SPACE && limit > 1) continue;
    changed = s.ok();
    return s;
  }
  return Error(KYTESTORE_INTERNAL);
}
// Prefer dropping dead mappings to moving their bytes. Under sustained
// deletes, reserve one in seventeen edits for the data cleaner, otherwise
// fully dead Blobs may remain reachable for the entire import. Never mix
// two private edits or their rollback boundaries in the same FIFO turn.
Status FileSystem::Maintain(bool force, Reply& out, ChangedInodes* published) {
  bool replayed = false;
  auto recovered = RecoverStreams(replayed);
  if (!recovered.ok()) return recovered;
  if (replayed) {
    out.data = "more";
    return {};
  }
  if (!force) {
    auto s = journal_.blobs.Refill(journal_.Storage(), Now());
    if (!s.ok())
      std::fprintf(stderr, "NeoFS data_refill shard=%u status=%d cause=%d\n", config_.shard, s.code, s.cause_code);
  }
  const bool enabled = config_.gc_ms || force;
  const bool yield = enabled && release_turns_ >= gc::kReleaseTurns;
  if (!yield) {
    bool changed = false;
    auto s = Expire(changed);
    if (s.ok() && !changed) s = ReapFile(changed);
    if (!s.ok()) return s;
    if (changed) {
      if (enabled) ++release_turns_;
      out.data = "more";
      return {};
    }
    if (!enabled) return {};
  }
  release_turns_ = 0;
  const auto start = std::chrono::steady_clock::now();
  // Growth grace is an elapsed interval, independent of persistent lease deadlines.
  const auto sample = std::chrono::duration_cast<std::chrono::milliseconds>(start.time_since_epoch()).count();
  auto s = gc::Step(gc_, config_, journal_, data_, force, clock_ ? clock_() : sample, published);
  auto& stats = journal_.Metrics();
  ++stats.data_gc_steps;
  if (!s.ok()) ++stats.data_gc_errors;
  stats.data_gc_us +=
      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count();
  if (s.ok() && (yield || gc_.scan.More())) out.data = "more";
  return s;
}
}  // namespace neofs
