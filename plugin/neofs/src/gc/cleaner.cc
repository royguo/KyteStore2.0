#include "gc/cleaner.h"

#include <algorithm>
#include <tuple>

namespace neofs {
namespace {
// Cap each FIFO visit independently of how much garbage accumulated.
constexpr unsigned kMaxRecords = 128;
constexpr size_t kScanBytes = kMaxRecords * (kMaxFileBytes + kDataHeader);
Status BadRecord() { return Error(KYTESTORE_CORRUPTION); }
Status Usage(Tables& t, SegmentId id, UsageRecord& usage) {
  std::string bytes;
  auto s = t.Get(kDataCatalog, id.low, id.high, bytes);
  if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? BadRecord() : s;
  return usage.Decode(bytes) ? Status{} : BadRecord();
}
}  // namespace
// Avoid sealing a growing stream just to copy live files that the next
// unlink may retire. At most one partially live Blob is deferred per owner.
// No background spin while waiting. An unchanged end is eligible after 3s.
bool Cleaner::Growing(SegmentId id, uint64_t end, uint64_t now_ms) {
  if (id != growing_ || end != high_water_) {
    growing_ = id;
    high_water_ = end;
    observed_ms_ = now_ms;
  }
  // A clock correction must not make space unreclaimable.
  return now_ms >= observed_ms_ && now_ms - observed_ms_ < 3000;
}
Status Cleaner::Pick(Journal& journal, bool force, SegmentId active, uint64_t now_ms) {
  auto& pages = journal.Pages();
  ++journal.Metrics().data_gc_catalog_scans;
  size_t partial = 0;
  double best = 0;
  SegmentId candidate;
  dead_.clear();
  auto it = pages.lower_bound({kDataCatalog, cursor_});
  for (unsigned n = 0; n < 8 && it != pages.end() && it->first.directory == kDataCatalog; ++n, ++it) {
    Page scratch;
    PageView v;
    auto s = journal.View(it->first, scratch, v);
    if (!s.ok()) return s;
    for (auto& [key, r] : v.Rows(scratch)) {
      UsageRecord usage;
      if (!NumericKey(key.name) || !r.embedded || !usage.Decode(std::get<std::string>(r.data))) return BadRecord();
      if (!usage.live) {
        dead_.push_back({NumberAt(key.name, 9), key.rank});
        if (dead_.size() == 32) break;
        continue;
      }
      auto dead = usage.end - usage.live;
      if (!dead || (!force && usage.live && dead * 4 < usage.end)) continue;
      const SegmentId id{NumberAt(key.name, 9), key.rank};
      if (!force && id == active && usage.end >= kMaxRangeBytes && Growing(id, usage.end, now_ms)) {
        // Do not remember this pass as clean. Recheck at the next normal
        // maintenance interval even if no further invalidation occurs.
        found_ = true;
        continue;
      }
      ++partial;
      double score = double(dead) / double(usage.end + usage.live);
      if (score > best) {
        best = score;
        candidate = id;
      }
    }
    if (dead_.size() == 32) break;
  }
  cursor_ = (it != pages.end() && it->first.directory == kDataCatalog) ? it->first.low : Position{};
  victim_ = dead_.empty() ? candidate : SegmentId{};
  another_ = partial > (victim_.low ? 1u : 0u) || dead_.size() == 32;
  offset_ = buffered_at_ = 0;
  buffer_.clear();
  return {};
}
Status Cleaner::Move(const Config& config, Tables& t, DataLog& data, std::string_view chunk, uint64_t& scanned,
                     uint64_t& copied) {
  Files files(t, data, config.inlined_filesize_upper_limit);
  std::array<Payload, kMaxRecords> old, output;
  std::vector<DataLog::Pending> writes;
  writes.reserve(kMaxRecords);
  Inode loaded = 0;
  File f;
  for (unsigned i = 0; i < kMaxRecords && chunk.size() >= kDataHeader; ++i) {
    BackPointer p;
    if (!p.Decode(chunk.substr(0, kDataHeader)) || static_cast<uint16_t>(p.inode) != config.shard) return BadRecord();
    if (kDataHeader + p.length > chunk.size()) break;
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
      if (current.segment == victim_ && current.offset == offset_ + scanned + kDataHeader) {
        auto bytes = chunk.substr(kDataHeader, p.length);
        if (current.length != p.length) return BadRecord();
        const auto n = writes.size();
        output[n] = current;
        writes.push_back({p.inode, p.index, bytes, &output[n]});
        copied += p.length;
      }
    }
    scanned += p.length + kDataHeader;
    chunk.remove_prefix(p.length + kDataHeader);
  }
  if (!scanned) return BadRecord();
  if (writes.empty()) return {};
  // Reorder only live descriptors in this scan window. Each descriptor
  // carries its old address and borrows bytes from the immutable read buffer.
  auto before = [](const auto& a, const auto& b) { return std::tie(a.inode, a.index) < std::tie(b.inode, b.index); };
  if (!std::is_sorted(writes.begin(), writes.end(), before)) std::sort(writes.begin(), writes.end(), before);
  const auto tail = data.Tail(DataLog::Stream::Relocation);
  if (tail.length == kMaxFileBytes) {
    // A late overwrite may sort before the continuation. Move only
    // the contiguous run, never the intervening hole or its neighbors.
    auto first = std::find_if(writes.begin(), writes.end(),
                              [&](const auto& w) { return w.inode == tail.inode && w.index == tail.index + 1; });
    if (first != writes.end() && first != writes.begin()) {
      auto last = first + 1;
      while (last != writes.end() && last->inode == tail.inode && last->index == (last - 1)->index + 1) ++last;
      std::rotate(writes.begin(), first, last);
    }
  }
  // AppendMany overwrites the address slots. Preserve the exact old
  // mapping in the new order for Relocate's check before retiring it.
  for (size_t i = 0; i < writes.size(); ++i) old[i] = *writes[i].address;
  return files.Relocate(std::span(old).first(writes.size()), writes);
}
Status Cleaner::Step(const Config& config, Journal& journal, DataLog& data, bool force, uint64_t now_ms) {
  if (!victim_.low) {
    const bool first = !cursor_.rank && cursor_.name.empty();
    // Only a release can increase the obsolete fraction. A new append
    // alone cannot invalidate a completed, empty pass.
    if (first) {
      if (clean_ && !force && observed_ == data.Invalidations()) return {};
      observed_ = data.Invalidations();
      found_ = clean_ = false;
    }
    auto s = Pick(journal, force, data.Active(), now_ms);
    if (!s.ok()) return s;
    found_ |= victim_.low || !dead_.empty();
    if (!More() && dead_.empty()) {
      clean_ = !found_ && observed_ == data.Invalidations();
      flush_ = true;
    }
    if (!dead_.empty()) {
      Tables batch(journal);
      for (auto id : dead_) {
        data.Seal(id);
        s = batch.Drop(kDataCatalog, id.low, id.high);
        if (!s.ok()) return s;
      }
      s = batch.Stage(config.capacity);
      if (!s.ok()) return s;
      for (auto id : dead_) data.Evict(id);
      retiring_ = dead_.size();
      return {};
    }
    if (!victim_.low) return {};
  }
  data.Seal(victim_);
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
  auto s = Usage(t, victim_, usage);
  if (!s.ok()) return s;
  uint64_t scanned = 0, copied = 0;
  if (usage.live) {
    if (offset_ >= usage.end) return BadRecord();
    const auto range = usage.gaps.Window(offset_, usage.end, kScanBytes, UsageRecord::kMinSeek);
    if (!range.Size()) return BadRecord();
    journal.Metrics().data_gc_skipped += range.start - offset_;
    offset_ = range.start;
    // Small records can hit the edit limit long before the read limit.
    // Keep the unused tail and avoid fetching it repeatedly. Refill when
    // it is too short to contain even one complete maximum-sized record.
    const auto remaining = buffered_at_ + buffer_.size();
    if (remaining < offset_ + std::min<uint64_t>(kDataHeader + kMaxFileBytes, range.Size())) {
      Segment* source;
      s = data.Reader(victim_, source);
      if (!s.ok()) return s;
      buffer_.clear();
      s = source->Read(range.start, range.Size(), buffer_);
      if (!s.ok() || buffer_.size() != range.Size()) {
        buffer_.clear();
        return s.ok() ? BadRecord() : s;
      }
      buffered_at_ = range.start;
      journal.Metrics().data_gc_read_bytes += buffer_.size();
    }
    auto bytes = std::string_view(buffer_).substr(offset_ - buffered_at_, range.Size());
    s = Move(config, t, data, bytes, scanned, copied);
    if (!s.ok()) return s;
    s = Usage(t, victim_, usage);
    if (!s.ok()) return s;
    if (usage.live && offset_ + scanned >= usage.end) return BadRecord();
  }
  // Live is exact, including each record header, and updated in the same
  // atomic edit as every extent. Dead segments require no payload reads.
  if (!usage.live) {
    s = t.Drop(kDataCatalog, victim_.low, victim_.high);
    if (!s.ok()) return s;
  }
  s = t.Stage(config.capacity);
  if (!s.ok()) return s;
  pending.staged = true;
  offset_ += scanned;
  journal.Metrics().data_gc_scanned += scanned;
  journal.Metrics().data_gc_bytes += copied;
  if (!usage.live) {
    retiring_ = 1;
    data.Evict(victim_);
  }
  return {};
}
// A committed catalog removal is recoverable before physical deletion.
// Let adjacent victims share the expensive head switch and prefix sweep.
// An independent journal rotation already did this work. A lost reply
// always goes through the normal recovery path before another attempt.
Status Cleaner::AfterCommit(Journal& journal, bool rotated) {
  auto& metrics = journal.Metrics();
  if (retiring_) {
    metrics.data_gc_pending += retiring_;
    flush_ |= !another_ || metrics.data_gc_pending >= 16;
    retiring_ = 0;
    victim_ = {};
    dead_.clear();
    buffer_.clear();
  }
  if (metrics.data_gc_pending && (flush_ || rotated)) {
    if (!rotated) {
      auto s = journal.Checkpoint();
      if (!s.ok()) return s;
    }
    metrics.data_gc_retired += metrics.data_gc_pending;
    metrics.data_gc_pending = 0;
  }
  flush_ = false;
  return {};
}
}  // namespace neofs
