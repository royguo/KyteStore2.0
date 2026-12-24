#include "storage/data.h"

namespace neofs {
static Status CorruptData() { return Error(KYTESTORE_CORRUPTION); }
static constexpr uint64_t kSparseVersion = 1;
// The reverse scanner must always seek around every hole submitted to MS.
static_assert(UsageRecord::kMinDiscard >= UsageRecord::kMinSeek);
static_assert(UsageRecord::kMaxGaps <= KYTESTORE_BLOB_DISCARD_MAX_RANGES);
std::string UsageRecord::Encode() const {
  Encoder e;
  e.U64(end);
  e.U64(live);
  // Only a large gap saves a separate read. Keep a few small intervals
  // near the tail so sequential releases can grow, without describing
  // dozens of unrelated small writes in every subsequent catalog update.
  auto intervals = gaps.Entries();
  size_t small = 0;
  if (intervals.size() > kSmallGaps)
    for (auto gap : intervals) small += gap.Size() < kMinSeek;
  for (auto gap : intervals) {
    if (small > kSmallGaps && gap.Size() < kMinSeek) {
      --small;
      continue;
    }
    e.VarUInt(gap.start);
    e.VarUInt(gap.Size());
  }
  if (discarded) {
    // A zero-length interval cannot occur in the legacy format. Write
    // this marker before punching holes so older cleaners fail closed.
    e.VarUInt(kSparseVersion);
    e.VarUInt(0);
    e.VarUInt(*discarded);
  }
  return std::move(e.bytes);
}
bool UsageRecord::Decode(std::string_view bytes) {
  Decoder d(bytes);
  end = d.U64();
  live = d.U64();
  gaps = {};
  discarded.reset();
  if (!end || end > KYTESTORE_BLOB_MAX_CAPACITY_BYTES || live > end) return false;
  uint64_t previous = 0, allowance = end - live;
  while (d.Left()) {
    auto start = d.VarUInt();
    auto n = d.VarUInt();
    if (!n) {
      if (start != kSparseVersion) return false;
      discarded = d.VarUInt();
      auto total = Discardable();
      return d.Done() && total && *discarded <= total && (!*discarded || *discarded >= kMinDiscard);
    }
    if (gaps.Entries().size() == kMaxGaps || (previous && start <= previous) || n <= kDataHeader || n > allowance ||
        start > end - n || !gaps.Add(start, start + n))
      return false;
    previous = start + n;
    allowance -= n;
  }
  return d.Done();
}
BackPointer DataLog::Tail(Stream stream) const {
  const auto& writers = streams_[static_cast<size_t>(stream)];
  return writers.empty() ? BackPointer{} : writers.back().tail;
}
DataLog::Mark DataLog::Save(Stream stream) const {
  const auto& writers = streams_[static_cast<size_t>(stream)];
  return {stream, writers.empty() ? 0 : writers.back().retained.size(), writers.size(),
          writers.empty() ? 0 : writers.back().buffer.bytes.size(), Tail(stream)};
}
void DataLog::Rollback(Mark mark) {
  auto& writers = streams_[static_cast<size_t>(mark.stream)];
  writers.resize(mark.writers);
  if (!writers.empty()) {
    writers.back().retained.resize(mark.retained);
    writers.back().buffer.bytes.resize(mark.bytes);
    writers.back().tail = mark.tail;
  }
}
Status DataLog::Append(Tables& t, Inode inode, uint64_t index, std::string_view bytes, Payload& ref) {
  Pending item{inode, index, bytes, &ref};
  return AppendMany(t, {&item, 1});
}
Status DataLog::AppendMany(Tables& t, std::span<const Pending> pending, Stream stream) {
  auto& writers = streams_[static_cast<size_t>(stream)];
  // Load and stage the usage row once per output Blob, even if hundreds of
  // consecutive inodes share the same append. Logical file order is retained.
  while (!pending.empty()) {
    auto need = pending.front().bytes.size() + kDataHeader;
    if (writers.empty() ||
        writers.back().segment->Size() + writers.back().buffer.bytes.size() + need > config_.capacity) {
      Output next;
      auto s = backend_.CreateData(next.segment);
      if (!s.ok()) return s;
      writers.push_back(std::move(next));
    }
    auto& writer = writers.back();
    auto id = writer.segment->Id();
    auto begin = writer.segment->Size() + writer.buffer.bytes.size();
    UsageRecord usage;
    if (begin) {
      std::string record;
      auto s = t.Get(kDataCatalog, id.low, id.high, record);
      if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? CorruptData() : s;
      if (!usage.Decode(record) || usage.discarded || usage.end != begin) return CorruptData();
    }
    size_t n = 0;
    auto end = begin;
    for (auto& item : pending) {
      if (item.bytes.empty() || item.bytes.size() > kMaxFileBytes) return CorruptData();
      auto length = item.bytes.size() + kDataHeader;
      if (end + length > config_.capacity) break;
      end += length;
      ++n;
    }
    if (!n) return Error(KYTESTORE_NO_SPACE);
    if (n > 1) writer.buffer.bytes.reserve(writer.buffer.bytes.size() + end - begin);
    for (auto& item : pending.first(n)) {
      auto& ref = *item.address;
      // Release the old cache slot now. Rejection can cost one cache miss,
      // but an unsent suffix may reuse this offset and must never be cached.
      const bool warm = item.replaces && ref.length == item.bytes.size() && journal_.ForgetContent(ref);
      ref = {id, usage.end + kDataHeader, static_cast<uint32_t>(item.bytes.size())};
      if (warm) writer.retained.push_back(ref);
      BackPointer{item.inode, item.index, ref.length}.Append(writer.buffer);
      writer.buffer.bytes.append(item.bytes);
      usage.end += kDataHeader + ref.length;
    }
    const auto& last = pending[n - 1];
    writer.tail = {last.inode, last.index, last.address->length};
    usage.live += end - begin;
    auto s = t.Put(kDataCatalog, id.low, id.high, usage.Encode());
    if (!s.ok()) return s;
    pending = pending.subspan(n);
  }
  return {};
}
Status DataLog::ReleaseMany(Tables& t, std::span<const FileExtent> refs) {
  if (!refs.empty()) ++invalidations_;
  // Sequential truncation and evacuation normally touch only one usage row.
  while (!refs.empty()) {
    std::string record;
    auto id = refs.front().segment;
    auto s = t.Get(kDataCatalog, id.low, id.high, record);
    if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? CorruptData() : s;
    UsageRecord usage;
    if (!usage.Decode(record)) return CorruptData();
    do {
      const auto& ref = refs.front();
      const auto n = ref.Stored();
      const auto start = ref.offset - kDataHeader;
      if (!ref.length || ref.offset < kDataHeader || usage.live < n || start > usage.end || n > usage.end - start ||
          !usage.gaps.Add(start, start + n))
        return CorruptData();
      usage.live -= n;
      refs = refs.subspan(1);
    } while (!refs.empty() && refs.front().segment == id);
    s = t.Put(kDataCatalog, id.low, id.high, usage.Encode());
    if (!s.ok()) return s;
  }
  return {};
}
Status DataLog::Reader(SegmentId id, Segment*& source) {
  auto s = OpenReader(id, source);
  // A GC visit borrows only this most recently used handle.
  readers_.TrimToEntries(std::max(1u, config_.segments));
  return s;
}
DataLog::Output* DataLog::Writer(SegmentId id) {
  for (auto& stream : streams_)
    for (auto& w : stream)
      if (w.segment->Id() == id) return &w;
  return nullptr;
}
Status DataLog::OpenReader(SegmentId id, Segment*& source) {
  if (auto* w = Writer(id)) {
    source = w->segment.get();
    return {};
  }
  if (auto handle = readers_.Get(id)) {
    source = handle->get();
    return {};
  }
  std::unique_ptr<Segment> reader;
  auto s = backend_.Open(id, reader);
  if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? CorruptData() : s;
  if (!reader) return CorruptData();
  source = reader.get();
  if (!readers_.Put(id, std::move(reader))) return Error(KYTESTORE_INTERNAL);
  return {};
}
// The owner returns immutable addresses even if it has cached the content.
// Nothing borrows an index page after this call. The SDK reads the bytes.
void DataLog::Locate(Reply& reply, uint16_t row, uint32_t size, ContentRead read) {
  const auto& p = read.ref;
  reply.extents.push_back({row, size, read.target, p.segment.high, p.segment.low, p.offset + read.begin,
                           read.count ? read.count : p.length});
}
Status DataLog::Read(std::span<ContentRead> requests) {
  requests = journal_.CacheMisses(requests);
  if (requests.empty()) return {};
  auto s = Gather(requests);
  // Also release excess handles after a failed open or range read.
  readers_.TrimToEntries(config_.segments);
  return s;
}
Status DataLog::Gather(std::span<ContentRead> requests) {
  std::map<SegmentId, Segment*> sources;
  size_t misses = 0;
  for (auto req : requests) {
    auto id = req.ref.segment;
    auto& source = sources[id];
    if (!source) {
      auto s = OpenReader(id, source);
      if (!s.ok()) return s;
    }
    auto start = req.ref.offset;
    if (start >= source->Size()) {
      // Read-your-writes for another request in this sequencer group.
      auto it = Writer(id);
      auto offset = start - source->Size();
      if (!it || offset + req.ref.length > it->buffer.bytes.size()) return CorruptData();
      auto bytes = std::string_view(it->buffer.bytes).substr(offset, req.ref.length);
      req.Deliver(bytes);
    } else
      requests[misses++] = req;
  }
  return journal_.ReadContents(requests.first(misses), sources);
}
Status DataLog::StartFlush(WriteGroup& writes) {
  for (auto& writers : streams_) {
    for (auto& w : writers) {
      auto& bytes = w.buffer.bytes;
      // A previous commit may already have synced the final bytes of the outgoing segment.
      const bool terminal = &w != &writers.back() || w.segment->Size() + bytes.size() + kDataHeader >= config_.capacity;
      if (bytes.empty() && !terminal) continue;
      auto s = writes.Start(*w.segment, bytes, terminal);
      if (!s.ok()) return s;
    }
  }
  return {};
}

void DataLog::Committed() {
  auto& stats = journal_.Metrics();
  for (auto& writers : streams_) {
    for (auto& w : writers) {
      if (w.buffer.bytes.empty()) continue;
      const auto base = w.segment->Size() - w.buffer.bytes.size();
      ++stats.data_appends;
      stats.data_bytes += w.buffer.bytes.size();
      ++stats.data_syncs;
      // Contents are now immutable. Only the committed metadata can make
      // the new address reachable. Keep the existing shared cache budget.
      for (const auto& ref : w.retained)
        journal_.CacheContent(ref, std::string_view(w.buffer.bytes).substr(ref.offset - base, ref.length));
      w.retained.clear();
      w.buffer.bytes.clear();
    }
    if (writers.size() > 1) writers.erase(writers.begin(), writers.end() - 1);
    if (!writers.empty() && writers.back().segment->Size() + kDataHeader >= config_.capacity) writers.clear();
  }
}
SegmentId DataLog::Active() const {
  const auto& writers = streams_[static_cast<size_t>(Stream::Foreground)];
  if (writers.empty()) return {};
  const auto& active = *writers.back().segment;
  return active.Size() + kDataHeader < config_.capacity ? active.Id() : SegmentId{};
}
bool DataLog::Seal(SegmentId id) {
  // Maintenance runs alone in the FIFO, after the previous group synced.
  for (auto& writers : streams_) {
    if (!writers.empty() && writers.back().segment->Id() == id && writers.back().buffer.bytes.empty()) writers.clear();
  }
  return !Writer(id);
}
}  // namespace neofs
