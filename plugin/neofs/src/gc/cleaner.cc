#include "gc/cleaner.h"

#include <cstdio>

#include "gc/window.h"

namespace neofs::gc {
static Status BadRecord() { return Error(KYTESTORE_CORRUPTION); }
static Status Usage(Tables& t, SegmentId id, UsageRecord& usage) {
  std::string bytes;
  auto s = t.Get(kDataCatalog, id.low, id.high, bytes);
  if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? BadRecord() : s;
  return usage.Decode(bytes) ? Status{} : BadRecord();
}

// Decode only a bounded catalog window. Commit its cursor after all page
// reads succeed. The policy sees no Journal, tables, clock or cache.
static Status Pick(Scan& scan, DataWindow& window, Journal& journal, bool force, SegmentId active, uint64_t now_ms) {
  ++journal.Metrics().data_gc_catalog_scans;
  window.writer = scan.writer;
  const bool sparse = journal.Storage().SupportsDiscard();
  ScanRows rows;
  constexpr auto limit = kCatalogPages * kMaxBatch;
  if (auto s = journal.Rows().Scan(kDataCatalog, scan.cursor, limit, rows, true); !s.ok()) return s;
  Position next;
  for (const auto& [key, row] : rows) {
    next = key;
    UsageRecord usage;
    if (!NumericKey(key.name) || !row.embedded || !usage.Decode(row.data)) return BadRecord();
    const SegmentId id{NumberAt(key.name, 9), key.rank};
    if (!id.high || !id.low) return BadRecord();
    const auto grant = journal.blobs.writing.find(id);
    if (grant != journal.blobs.writing.end() && (grant->second.durable || !force)) {
      if (auto* activity = journal.Storage().GC(); activity && usage.Stored() > usage.live) ++activity->grant_skips;
      continue;
    }
    const bool discard = sparse && usage.live && grant == journal.blobs.writing.end() &&
                         usage.Discardable() - usage.discarded.value_or(0) >= UsageRecord::kMinDiscard;
    if (discard && !force && now_ms < scan.retry_ms) {
      window.deferred = true;
      continue;
    }
    Consider(window, {id, usage.Stored(), usage.live, discard}, active, force, now_ms);
    if (window.Full()) break;
  }
  scan.writer = window.writer;
  scan.cursor = (rows.size() == limit || window.Full()) ? std::move(next) : Position{};
  scan.victim = window.Victim();
  scan.another = window.More();
  scan.found |= scan.victim.low || window.count || window.deferred;
  scan.offset = scan.buffered_at = 0;
  scan.buffer.clear();
  return {};
}

// A maximum of one plan is outstanding per shard. The next maintenance
// turn can only submit the frozen subset, even if more releases intervened.
// The catalog itself is sufficient for a retry after any crash.
static Status Discard(Progress& progress, const Config& config, Journal& journal, DataLog& data, uint64_t now_ms) {
  auto& scan = progress.scan;
  const auto id = scan.victim;
  if (!journal.Storage().OwnsShard()) return Error(KYTESTORE_UNAVAILABLE);
  if (journal.blobs.writing.contains(id) || !data.Seal(id)) return BadRecord();
  Tables t(journal);
  UsageRecord usage;
  if (auto s = Usage(t, id, usage); !s.ok()) return s;
  auto& plan = scan.discard;
  uint64_t newly_confirmed = 0;
  if (!usage.live) {
    // The last extent disappeared between turns. Let the normal whole-Blob
    // path remove the catalog entry and sweep it after publication.
    plan = {};
    scan.victim = {};
    scan.another = true;
    return {};
  }
  if (!plan.published) {
    for (auto interval : usage.gaps.Entries()) {
      if (interval.Size() < UsageRecord::kMinDiscard) continue;
      plan.ranges.push_back({interval.start, interval.Size()});
      plan.bytes += interval.Size();
    }
    if (plan.bytes <= usage.discarded.value_or(0)) return BadRecord();
    plan.selected_ms = now_ms;
    if (usage.discarded) return {};
    usage.discarded = 0;
  } else {
    if (!usage.discarded || plan.bytes <= *usage.discarded) return BadRecord();
    // A concurrent release can grow or join gaps. Verify containment,
    // not just the total size, before submitting the original intervals.
    auto gaps = usage.gaps.Entries();
    for (auto r : plan.ranges) {
      while (!gaps.empty() && gaps.front().end <= r.offset) gaps = gaps.subspan(1);
      if (gaps.empty() || gaps.front().start > r.offset || gaps.front().end < r.offset + r.length) return BadRecord();
    }
    // A reader opened under an older Blob map must not survive the RPC,
    // even when MS committed but the response was lost.
    data.Evict(id);
    if (!journal.Storage().OwnsShard()) return Error(KYTESTORE_UNAVAILABLE);
    const auto wait_ms = now_ms - std::min(now_ms, plan.selected_ms);
    auto* activity = journal.Storage().GC();
    if (activity) ++activity->discard_active;
    const auto start = std::chrono::steady_clock::now();
    auto s = journal.Storage().DiscardData(id, plan.ranges);
    const auto elapsed = MicrosSince(start);
    const bool lost = !journal.Storage().OwnsShard();
    if (lost) s = Error(KYTESTORE_OUTCOME_UNKNOWN);
    if (activity) {
      --activity->discard_active;
      ++activity->discard_calls;
      activity->discard_ranges += plan.ranges.size();
      activity->discard_requested_bytes += plan.bytes;
      activity->discard_wait_ms += wait_ms;
      activity->discard_us += elapsed;
      if (!s.ok()) ++activity->discard_errors;
    }
    std::fprintf(stderr,
                 "NeoFS gc_discard shard=%u blob=%lu ranges=%zu bytes=%lu requested_bytes=%lu "
                 "wait_ms=%lu rpc_us=%lu status=%d cause=%d\n",
                 config.shard, id.low, plan.ranges.size(), plan.bytes - *usage.discarded, plan.bytes, wait_ms, elapsed,
                 s.code, s.cause_code);
    if (lost) return s;
    const auto confirmed = plan.bytes;
    plan = {};
    if (!s.ok()) {
      if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_CRC_FAILED || s.code == KYTESTORE_INTERNAL) return s;
      ++journal.Metrics().data_gc_errors;
      // Unsupported layouts or a request exceeding MS's group limit can
      // still use the normal bounded relocation on the next turn.
      if (s.code != KYTESTORE_UNSUPPORTED && s.code != KYTESTORE_REQUEST_TOO_LARGE &&
          s.code != KYTESTORE_METADATA_LIMIT_EXCEEDED) {
        scan.victim = {};
        scan.retry_ms = now_ms + config.gc_ms;
      }
      return {};
    }
    scan.victim = {};
    newly_confirmed = confirmed - *usage.discarded;
    usage.discarded = confirmed;
  }
  auto s = t.Put(kDataCatalog, id.low, id.high, usage.Encode());
  if (s.ok()) s = t.Stage(config.capacity);
  if (s.ok()) progress.staged_discard = newly_confirmed;
  return s;
}

struct Relocation {
  uint64_t scanned = 0;   // Whole input records in bytes, including their reverse headers.
  uint64_t copied = 0;    // Live payload bytes staged for relocation.
  bool deferred = false;  // A retired inode still maps the source. No writes were staged.
};

static Status Move(const Scan& scan, const Config& config, Tables& t, DataLog& data, std::string_view chunk,
                   Relocation& work, ChangedInodes* moved) {
  RecordWindow window;
  if (!ParseWindow(chunk, config.shard, window)) return BadRecord();
  // Gather each distinct inode leaf in one bounded batch. Retain those
  // writable leaves through Relocate so the liveness check and the change
  // see the same forward pointers. A single-inode run needs no gather.
  if (window.runs > 1) {
    std::vector<Position> keys;
    keys.reserve(window.runs);
    Inode last = 0;
    for (const auto& p : window.Records()) {
      if (p.inode != last) keys.push_back(NumberKey(p.inode));
      last = p.inode;
    }
    auto s = t.Prefetch(kInodes, keys);
    if (!s.ok()) return s;
  }
  Files files(t, data, config.inlined_filesize_upper_limit);
  std::array<Payload, kMaxRecords> old, output;
  std::vector<DataLog::Pending> writes;
  writes.reserve(window.count);
  Inode loaded = 0;
  File f;
  for (const auto& p : window.Records()) {
    if (loaded != p.inode) {
      auto s = files.Load(p.inode, f);
      if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
      if (!s.ok()) f = {};
      loaded = p.inode;
    }
    if (p.index * kMaxFileBytes < f.size) {
      Payload current;
      auto s = files.Block(p.inode, f, p.index, current);
      if (!s.ok()) return s;
      if (current.segment == scan.victim && current.offset == scan.offset + work.scanned + kDataHeader) {
        if (current.length != p.length) return BadRecord();
        if (!f.nlink) {
          // Unlinked readers and incomplete uploads still need their data.
          // Only the durable queue can defer copying. The reaper checks all
          // pins and removes mappings in its own edit, never from this scan.
          const Record* retired;
          if (auto status = t.Fetch(kRetiredFiles, NumberKey(p.inode), retired); !status.ok()) return status;
          if (retired) {
            work.deferred = true;
            return {};
          }
        }
        auto bytes = chunk.substr(kDataHeader, p.length);
        const auto n = writes.size();
        output[n] = current;
        writes.push_back({p.inode, p.index, bytes, &output[n]});
        work.copied += p.length;
      }
    }
    work.scanned += p.length + kDataHeader;
    chunk.remove_prefix(p.length + kDataHeader);
  }
  if (writes.empty()) return {};
  // Reorder only live descriptors in this scan window. Each descriptor
  // carries its old address and borrows bytes from the immutable read buffer.
  OrderRelocations(writes, data.Tail(DataLog::Stream::Relocation));
  // AppendMany overwrites the address slots. Preserve the exact old
  // mapping in the new order for Relocate's check before retiring it.
  for (size_t i = 0; i < writes.size(); ++i) old[i] = *writes[i].address;
  auto s = files.Relocate(std::span(old).first(writes.size()), writes);
  // Only validated forward addresses were rewritten. Stale reverse records
  // in the same window must not invalidate unrelated open handles.
  if (s.ok() && moved) moved->Collect(writes);
  return s;
}

static Status Stage(Progress& progress, const Config& config, Journal& journal, DataLog& data, bool force,
                    uint64_t now_ms, ChangedInodes* moved) {
  auto& scan = progress.scan;
  if (scan.discard.published) return Discard(progress, config, journal, data, now_ms);
  if (!scan.victim.low) {
    if (!scan.cursor.rank && scan.cursor.name.empty()) {
      // Appends cannot increase the obsolete fraction. Skip an unchanged
      // empty pass until a release or a forced sweep.
      if (scan.clean && !force && scan.observed == data.Invalidations()) return {};
      scan.observed = data.Invalidations();
      scan.found = scan.clean = false;
    }
    DataWindow window;
    auto s = Pick(scan, window, journal, force, data.Active(), now_ms);
    if (!s.ok()) return s;
    if (!scan.More() && !window.count) {
      scan.clean = !scan.found && scan.observed == data.Invalidations();
      progress.flush = true;
    }
    if (window.count) {
      Tables batch(journal);
      const auto dead = std::span(window.dead).first(window.count);
      uint64_t bytes = 0;
      for (const auto& row : dead) {
        journal.blobs.writing.erase(row.id);
        if (!data.Seal(row.id)) return BadRecord();
        s = batch.Drop(kDataCatalog, row.id.low, row.id.high);
        if (!s.ok()) return s;
        bytes += row.end;
      }
      s = batch.Stage(config.capacity);
      if (!s.ok()) return s;
      for (const auto& row : dead) data.Evict(row.id);
      progress.staged = {window.count, bytes};
      return {};
    }
    if (!scan.victim.low) return {};
    if (window.candidate.discard) return Discard(progress, config, journal, data, now_ms);
  }
  journal.blobs.writing.erase(scan.victim);
  if (!data.Seal(scan.victim)) return BadRecord();
  struct Pending {
    DataLog& data;        // Roll back only bytes appended after sealing the source.
    DataLog::Mark mark;   // Complete output boundary for this scan window.
    bool staged = false;  // Handed off to the journal and FIFO commit.
    ~Pending() {
      if (!staged) data.Rollback(mark);
    }
  } pending{data, data.Save(DataLog::Stream::Relocation)};
  Tables t(journal);
  UsageRecord usage;
  auto s = Usage(t, scan.victim, usage);
  if (!s.ok()) return s;
  Relocation work;
  if (usage.live) {
    if (scan.offset >= usage.end) return BadRecord();
    const auto range = usage.gaps.Window(scan.offset, usage.end, kScanBytes, UsageRecord::kMinSeek);
    if (!range.Size()) return BadRecord();
    journal.Metrics().data_gc_skipped += range.start - scan.offset;
    scan.offset = range.start;
    // Small records can hit the edit limit long before the read limit.
    // Keep the unused tail and avoid fetching it repeatedly. Refill when
    // it is too short to contain even one complete maximum-sized record.
    const auto remaining = scan.buffered_at + scan.buffer.size();
    if (remaining < scan.offset + std::min<uint64_t>(kDataHeader + kMaxFileBytes, range.Size())) {
      Segment* source;
      s = data.Reader(scan.victim, source);
      if (!s.ok()) return s;
      scan.buffer.clear();
      s = source->Read(range.start, range.Size(), scan.buffer);
      if (!s.ok() || scan.buffer.size() != range.Size()) {
        scan.buffer.clear();
        return s.ok() ? BadRecord() : s;
      }
      scan.buffered_at = range.start;
      journal.Metrics().data_gc_read_bytes += scan.buffer.size();
    }
    auto bytes = std::string_view(scan.buffer).substr(scan.offset - scan.buffered_at, range.Size());
    s = Move(scan, config, t, data, bytes, work, moved);
    if (!s.ok()) return s;
    if (work.deferred) {
      // Do not advance past a still-referenced record or pin this victim
      // across the backlog. A later pass will recheck the surviving mappings.
      scan.victim = {};
      scan.buffer.clear();
      scan.another = true;
      return {};
    }
    s = Usage(t, scan.victim, usage);
    if (!s.ok()) return s;
    if (usage.live && scan.offset + work.scanned >= usage.end) return BadRecord();
  }
  // Live is exact, including each record header, and updated in the same
  // atomic edit as every extent. Dead segments require no payload reads.
  if (!usage.live) {
    s = t.Drop(kDataCatalog, scan.victim.low, scan.victim.high);
    if (!s.ok()) return s;
  }
  s = t.Stage(config.capacity);
  if (!s.ok()) return s;
  pending.staged = true;
  scan.offset += work.scanned;
  journal.Metrics().data_gc_scanned += work.scanned;
  journal.Metrics().data_gc_bytes += work.copied;
  if (!usage.live) {
    progress.staged = {1, usage.Stored()};
    data.Evict(scan.victim);
  }
  return {};
}

Status Step(Progress& progress, const Config& config, Journal& journal, DataLog& data, bool force, uint64_t now_ms,
            ChangedInodes* moved) {
  auto s = Stage(progress, config, journal, data, force, now_ms, moved);
  if (!s.ok()) {
    // A failed window must not advance the cursor past an uncommitted
    // deletion. Preserve the durable retirement batch across a retry.
    progress.scan = {};
    progress.flush = progress.pending.blobs != 0;
  }
  return s;
}

Status AfterCommit(Progress& p, Journal& journal, bool rotated) {
  auto& metrics = journal.Metrics();
  // Count new gaps only once the local accounting record is durable. A
  // lost MS reply or a failed WAL write can cause the same RPC to replay.
  if (p.staged_discard) {
    if (auto* activity = journal.Storage().GC()) activity->discard_committed_bytes += p.staged_discard;
    p.staged_discard = 0;
  }
  if (p.staged.blobs) {
    p.pending.blobs += p.staged.blobs;
    p.pending.bytes += p.staged.bytes;
    p.staged = {};
    p.flush |= !p.scan.another;
    p.scan.victim = {};
    p.scan.buffer.clear();
    metrics.data_gc_pending = p.pending.blobs;
    metrics.data_gc_pending_bytes = p.pending.bytes;
  }
  auto& discard = p.scan.discard;
  const bool authorize = discard.bytes && !discard.published;
  const auto action = Publish(p.pending.blobs, p.flush || authorize, rotated);
  if (action == Publication::Checkpoint || (authorize && !rotated)) {
    if (auto s = journal.Checkpoint(); !s.ok()) {
      p.scan = {};
      return s;
    }
  }
  if (authorize) discard.published = true;
  if (action != Publication::Wait) {
    // The new head no longer references these Blobs. Physical cleanup
    // can still lag, so report dropped lengths separately from unlink IO.
    metrics.data_gc_retired += p.pending.blobs;
    metrics.data_gc_retired_bytes += p.pending.bytes;
    if (auto* activity = journal.Storage().GC()) activity->retired_bytes += p.pending.bytes;
    metrics.data_gc_pending = metrics.data_gc_pending_bytes = 0;
    p.pending = {};
  }
  p.flush = false;
  return {};
}
}  // namespace neofs::gc
