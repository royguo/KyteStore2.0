#include "format/direct.h"

#include "index/filesystem.h"
#include "index/upload.h"

namespace neofs {
// The owner only reads metadata. The SDK obtains partial blocks from the CS
// and sends the old immutable addresses back as compare-and-swap conditions.
static Status DescribeEdges(Files& files, const File& file, Op op, const direct::Row& row, direct::Basis& basis) {
  if (!row.Guarded(op) && !(op == Op::PWrite && !file.small.empty() &&
                            std::ranges::none_of(row.slices, [](auto& x) { return !x.offset && x.size; })))
    return {};
  basis.size = file.size;
  basis.small = file.small;
  auto probe = row;
  probe.basis = basis;
  direct::Layout blocks;
  uint64_t end;
  if (!direct::Plan(op, probe, blocks, end)) return Error(KYTESTORE_INVALID_ARGUMENT);
  for (auto& [i, block] : blocks) {
    if (!block.partial || i >= file.Blocks() || !file.small.empty()) continue;
    Payload old{};
    auto s = files.Block(row.inode, file, i, old);
    if (!s.ok()) return s;
    if (old.length) basis.edges[i] = {old.segment, old.offset, old.length};
  }
  return {};
}

// A single journal edit installs the new addresses and retires precisely the
// old runs they cover. Sparse gaps outside that set survive MultiPWrite.
Status Files::Install(Inode id, File& file, std::span<const DataLog::Pending> writes, uint64_t end, bool replace,
                      std::optional<uint64_t> append_begin) {
  if (replace) {
    auto s = Discard(id, file, 0, file.Blocks());
    if (!s.ok()) return s;
    file.size = 0;
    file.small.clear();
  } else {
    std::vector<FileExtent> retired;
    auto s = CutWrites(id, file, writes, retired);
    if (s.ok()) s = ReleaseWrites(retired);
    if (!s.ok()) return s;
  }
  if (!file.small.empty() && (writes.empty() || writes.front().index != 0)) return Error(KYTESTORE_CONFLICT);
  file.small.clear();
  auto s = Place(file, writes, append_begin);
  if (!s.ok()) return s;
  file.size = std::max(end, file.size);
  file.times.modified = t_.EditTime();
  return Store(id, file);
}

Status FileSystem::DataRequest(const Request& r, Reply& out, ChangedInodes* published) {
  using namespace direct;
  const auto now = Now();
  auto& grants = journal_.blobs.writing;
  if (!r.sender) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (r.op == Op::AllocateData) {
    auto next = journal_.Next();
    if (next >= kSequenceLimit - kReserved) return Error(KYTESTORE_NO_SPACE);
    SegmentId id;
    auto s = journal_.blobs.Allocate(journal_.Storage(), now, r.sender, next, next + kReserved, id);
    if (!s.ok()) return s;
    // Only streams with early acknowledgements need a durable grant.
    // The sequencer commits this row before returning the Blob ID.
    if (r.limit == kDeferred) {
      Tables t(journal_);
      Encoder record;
      record.U64(r.sender);
      s = t.Put(kWritingBlobs, id.low, id.high, std::move(record.bytes));
      if (s.ok()) s = t.Stage(config_.capacity);
      if (!s.ok()) {
        grants.erase(id);
        return s;
      }
      grants.at(id).durable = true;
    }
    journal_.AdvanceTo(next + kReserved);
    Encoder e;
    e.U32(kVersion);
    e.U64(id.high);
    e.U64(id.low);
    e.U64(next);
    e.U32(config_.inlined_filesize_upper_limit);
    out.data = std::move(e.bytes);
    return {};
  }
  if (r.op == Op::ReleaseData || (r.op == Op::InspectData && r.limit == kDeferred)) {
    Decoder d(r.data);
    if (d.U32() != kVersion) return Error(KYTESTORE_INVALID_ARGUMENT);
    SegmentId id{d.U64(), d.U64()};
    auto it = grants.find(id);
    if (r.op == Op::InspectData) {
      // Before accepting a new writer on this append session, prove that
      // both its lease and the issued Blob survived any recovery race.
      if (it == grants.end() || !it->second.durable || it->second.peer != r.sender || it->second.draining ||
          it->second.until <= now)
        return Error(KYTESTORE_CONFLICT);
      if (!d.Left() || d.Left() % 16 || d.Left() / 16 > kMaxBatch) return Error(KYTESTORE_INVALID_ARGUMENT);
      Tables t(journal_);
      while (d.Left()) {
        const auto inode = d.U64(), token = d.U64();
        if (!Local(inode) || !(token & kSingleWriterToken) || token & kReadOnlyPin)
          return Error(KYTESTORE_INVALID_ARGUMENT);
        auto s = CheckOpen(t, inode, token, r.sender);
        if (!s.ok()) return s;
      }
      return {};
    }
    if (!d.Done()) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (it == grants.end() || it->second.peer != r.sender) return {};
    if (it->second.durable) {
      if (r.limit != kDeferred) return Error(KYTESTORE_CONFLICT);
      std::unique_ptr<Segment> blob;
      auto s = journal_.Storage().Open(id, blob);
      if (!s.ok()) return s;
      if (blob->Size() != it->second.end) return Error(KYTESTORE_OFFSET_MISMATCH);
      return RetireStream(id);
    }
    if (journal_.blobs.Release(id, r.sender)) data_.ReconsiderGarbage();
    return {};
  }
  if (r.limit == kDeferred) return PublishAligned(r, published);
  Transfer transfer;
  const bool inspect = r.op == Op::InspectData;
  if (!transfer.Decode(r.data) || inspect != transfer.parts.empty()) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto op = transfer.op;
  const bool create = op == Op::Create, ingest = op == Op::Ingest;
  if (inspect && (transfer.many || create || ingest)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!parents_.Contains(r.parent)) return Error(KYTESTORE_NOT_FOUND);
  Tables tables(journal_, Tables::Access::Edit, now);
  Files files(tables, data_, config_.inlined_filesize_upper_limit);
  uint64_t reserved = 0, sum = 0;
  std::set<SegmentId> seen;
  // Check the precise MS-confirmed frontiers. A client-supplied Blob ID, a
  // successful SEND or a stale grant alone is never publication authority.
  for (auto& p : transfer.parts) {
    if (!seen.insert(p.id).second || p.end <= p.begin || p.end > config_.capacity ||
        (sum += p.end - p.begin) > kMaxBytes + 2 * kMaxRangeBytes)
      return Error(KYTESTORE_INVALID_ARGUMENT);
    auto it = grants.find(p.id);
    if (it == grants.end() || it->second.durable || it->second.peer != r.sender || it->second.until <= now ||
        it->second.end != p.begin)
      return Error(KYTESTORE_CONFLICT);
    if (!reserved) reserved = it->second.next;
    std::unique_ptr<Segment> durable;
    auto s = journal_.Storage().Open(p.id, durable);
    if (!s.ok()) return s;
    if (durable->Size() != p.end) return Error(KYTESTORE_OFFSET_MISMATCH);
    data_.Evict(p.id);
  }
  size_t part = 0;
  uint64_t cursor = inspect ? 0 : transfer.parts.front().begin;
  std::vector<uint64_t> live(transfer.parts.size());
  std::vector<BatchResult> results(transfer.rows.size());
  auto next = reserved;
  const bool replace_batch = op == Op::Write && transfer.many;
  std::set<Inode> replaced;
  for (size_t ri = 0; ri < transfer.rows.size(); ++ri) {
    auto& row = transfer.rows[ri];
    auto& result = results[ri];
    const bool named = !row.name.empty();
    if ((named &&
         ((!create && !ingest && !replace_batch) || !ValidName(row.name) ||
          Route(r.parent, row.name, config_.options.shard_count) != config_.shard || (row.token && !ingest))) ||
        (!named && (create || ingest || replace_batch || r.parent != kRoot || !row.token)) ||
        (row.token & kReadOnlyPin) || (op != Op::PWrite && row.slices.size() != 1) ||
        (transfer.many && !create && op != Op::PWrite && !replace_batch) ||
        (!row.small.empty() && (!create || row.small.size() > config_.inlined_filesize_upper_limit)))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    const auto slice = row.slices.front();
    if ((op != Op::PWrite && !ingest && slice.offset) ||
        (ingest && (!slice.size || !transfer.total || transfer.total > INT64_MAX || slice.offset % kMaxFileBytes ||
                    slice.offset + slice.size > transfer.total || bool(row.token) != bool(slice.offset))))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    if (create || (ingest && !row.token)) {
      if (next >= grants.at(transfer.parts.front().id).last || row.inode != ((next++ << 16) | config_.shard))
        return Error(KYTESTORE_CONFLICT);
    }
    if (ingest && row.token && row.token != row.inode) return Error(KYTESTORE_CONFLICT);
    File file;
    const bool last = ingest && slice.offset + slice.size == transfer.total;
    auto resolve = [&]() -> Status {
      if (named) {
        if (!replace_batch && intents_.BlocksItem(op, r.parent, row.name, {})) return Error(KYTESTORE_BUSY);
        const Record* entry;
        auto s = tables.Fetch(r.parent, Key(row.name), entry);
        if (!s.ok()) return s;
        if (replace_batch) {
          if (!entry || entry->directory || entry->inode != row.inode) return Error(KYTESTORE_CONFLICT);
          if (!replaced.insert(row.inode).second) return Error(KYTESTORE_INVALID_ARGUMENT);
        } else if (entry && (!row.token || last))
          return Error(KYTESTORE_ALREADY_EXISTS);
      }
      if (!Local(row.inode) || !Sequence(row.inode) || IsStriped(row.inode)) return Error(KYTESTORE_INVALID_ARGUMENT);
      if (create || (ingest && !row.token)) {
        file.times = Times::New(now);
        return {};
      }
      if (ingest) {
        std::string bytes;
        auto s = tables.Get(kOpenFiles, row.inode, 0, bytes);
        if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Error(KYTESTORE_CLOSED) : s;
        UploadBinding binding;
        if (!binding.Decode(bytes)) return Error(KYTESTORE_CORRUPTION);
        if (binding.until <= now) return Error(KYTESTORE_CLOSED);
        if (binding.parent != r.parent || binding.name != row.name || binding.size != transfer.total)
          return Error(KYTESTORE_CONFLICT);
      } else {
        auto s = replace_batch ? CheckWriters(tables, row.inode) : CheckOpen(tables, row.inode, row.token, r.sender);
        if (!s.ok()) return s;
      }
      auto s = files.Load(row.inode, file);
      if (!s.ok()) return s;
      if (file.NonData()) return Error(KYTESTORE_UNSUPPORTED);
      if (ingest && (file.nlink || file.size != slice.offset)) return Error(KYTESTORE_OFFSET_MISMATCH);
      Basis current;
      s = DescribeEdges(files, file, op, row, current);
      if (!s.ok()) return s;
      if (inspect) {
        Encoder e;
        e.U64(row.inode);
        current.Encode(e);
        out.data = std::move(e.bytes);
      } else if (current != row.basis)
        return Error(KYTESTORE_CONFLICT);
      return {};
    };
    auto s = resolve();
    if (inspect) return s;
    if (!s.ok() && !(replace_batch && s.code == KYTESTORE_UNSUPPORTED) &&
        ((s.code != KYTESTORE_BUSY && s.code != KYTESTORE_ALREADY_EXISTS && s.code != KYTESTORE_CLOSED &&
          s.code != KYTESTORE_NOT_FOUND && s.code != KYTESTORE_CONFLICT)))
      return s;
    result.status = s;
    Layout layout;
    uint64_t end;
    if (!Plan(op, row, layout, end)) return Error(KYTESTORE_INVALID_ARGUMENT);
    std::vector<Payload> refs;
    std::vector<DataLog::Pending> pending;
    refs.reserve(layout.size());
    for (auto& [block, b] : layout) {
      const auto n = b.length + kDataHeader;
      if (part >= transfer.parts.size() || cursor + n > transfer.parts[part].end)
        return Error(KYTESTORE_INVALID_ARGUMENT);
      auto& p = transfer.parts[part];
      refs.push_back({p.id, cursor + kDataHeader, b.length});
      pending.push_back({row.inode, block, {}, &refs.back()});
      if (s.ok()) live[part] += n;
      cursor += n;
      if (cursor == p.end && ++part < transfer.parts.size()) cursor = transfer.parts[part].begin;
    }
    if (!s.ok()) continue;
    if (ingest) file.nlink = last ? 1 : 0;
    if (op == Op::Append) {
      Encoder e;
      e.U64(file.size);
      out.data = std::move(e.bytes);
    }
    if (create && pending.empty()) {
      file.small = row.small;
      file.size = row.small.size();
      s = files.Store(row.inode, file);
    } else if (!pending.empty() || op == Op::Write) {
      s = files.Install(row.inode, file, pending, end, op == Op::Write);
    }
    if (!s.ok()) return s;
    if (ingest) {
      if (last && row.token) s = tables.Drop(kOpenFiles, row.inode, 0);
      if (!last)
        s = tables.Put(kOpenFiles, row.inode, 0,
                       UploadBinding{now + kFileLeaseMs, r.parent, transfer.total, row.name}.Encode());
    }
    if (s.ok() && (create || last)) s = tables.Set(r.parent, Key(row.name), Record{row.inode, false, {}});
    if (!s.ok()) return s;
    if (create || ingest) {
      result.entry = {row.name, row.inode, false, file.size, file.nlink};
      file.times.Describe(result.entry);
    }
  }
  if (part != transfer.parts.size()) return Error(KYTESTORE_INVALID_ARGUMENT);
  for (size_t i = 0; i < part; i++) {
    auto& p = transfer.parts[i];
    UsageRecord u;
    if (p.begin) {
      std::string bytes;
      auto s = tables.Get(kDataCatalog, p.id.low, p.id.high, bytes);
      if (!s.ok()) return s;
      if (!u.Decode(bytes) || u.discarded || u.end != p.begin) return Error(KYTESTORE_CONFLICT);
    }
    u.end = p.end;
    u.live += live[i];
    auto s = tables.Put(kDataCatalog, p.id.low, p.id.high, u.Encode());
    if (!s.ok()) return s;
  }
  auto s = tables.Stage(config_.capacity);
  if (!s.ok()) return s;
  if (published && transfer.EditsHandles()) published->Collect(transfer.rows);
  grants.at(transfer.parts.front().id).next = next;
  for (auto& p : transfer.parts) {
    auto& grant = grants.at(p.id);
    grant.end = p.end;
    grant.until = now + kFileLeaseMs;
  }
  auto& stats = journal_.Metrics();
  stats.data_bytes += sum;
  stats.data_appends += part;
  stats.data_syncs += part;
  if (transfer.many || !results.front().status.ok())
    out.results = std::move(results);
  else if (create || ingest)
    out.entries.push_back(std::move(results.front().entry));
  return {};
}
}  // namespace neofs
