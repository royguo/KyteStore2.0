#include "index/files.h"

#include "index/extent_index.h"
#include "index/inode_usage.h"

namespace neofs {
static Status Damage() { return Error(KYTESTORE_CORRUPTION); }
template <class Bytes>
std::string BasicFile<Bytes>::Encode() const {
  Encoder e;
  e.VarUInt(size);
  // Keep the common one-name image and the zero-name marker compact.
  // Only a multiply linked inode pays for an explicit count.
  e.U8((special.kind != sdk::NodeKind::kNone ? 32 : 0) | (times.created != times.modified ? 16 : 0) |
       (!nlink      ? 4
        : nlink > 1 ? 8
                    : 0) |
       (symlink          ? 3
        : first.length   ? 2
        : !small.empty() ? 1
                         : 0));
  times.Encode(e);
  if (nlink > 1) e.VarUInt(nlink);
  if (special.kind != sdk::NodeKind::kNone) {
    e.U8(static_cast<uint8_t>(special.kind));
    e.U32(special.device);
  } else if (first.length)
    e.bytes += first.Encode();
  else
    e.bytes += small;
  return std::move(e.bytes);
}
template <class Bytes>
bool BasicFile<Bytes>::Decode(std::string_view bytes) {
  *this = {};
  Decoder d(bytes);
  uint8_t kind;
  if (!DecodeFilePrefix(d, size, kind) || !times.Decode(d, kind & 16)) return false;
  if (kind & 8) {
    const auto count = d.VarUInt();
    if (count < 2 || count > UINT32_MAX) return false;
    nlink = static_cast<uint32_t>(count);
  } else if (kind & 4) {
    nlink = 0;
  }
  if (kind & 32) {
    special.kind = static_cast<sdk::NodeKind>(d.U8());
    special.device = d.U32();
    return special.Valid() && d.Done();
  }
  if ((kind & 3) == 2) {
    if (!first.Decode(0, d.Take(d.Left())) || first.length > size) return false;
  } else if ((kind & 3) == 1) {
    if (!size || size > kMaxInlinedFileSize) return false;
    small = d.Take(size);
  } else if ((kind & 3) == 3) {
    if (size > sdk::kMaxSymlinkBytes || !nlink || size != d.Left()) return false;
    symlink = true;
    small = d.Take(size);
    if (!ValidLinkTarget(small)) return false;
  }
  return d.Done();
}
template struct BasicFile<std::string>;
template struct BasicFile<std::string_view>;
Status Files::Load(Inode id, File& f) {
  std::string bytes;
  auto s = t_.Get(kInodes, id, 0, bytes);
  if (!s.ok()) return s;
  return f.Decode(bytes) ? Status{} : Damage();
}
Status Files::Store(Inode id, const File& f) { return t_.Put(kInodes, id, 0, f.Encode()); }
Status Files::Block(Inode id, const File& f, uint64_t index, Payload& ref) {
  FileExtent range;
  auto s = ExtentIndex(t_, id).Find(f.first, index, range);
  if (!s.ok()) return s;
  if (!range.Fits(f.size)) return Damage();
  ref = range.length ? range.At(index) : Payload{};
  return {};
}
Status Files::Read(Inode id, const File& f, uint64_t offset, size_t n, std::string& out, Reply* locate) {
  std::vector<ContentRead> reads;
  auto s = PlanRead(id, f, offset, n, out, reads, locate);
  return s.ok() ? log_.Read(reads) : s;
}
Status Files::PlanRead(Inode id, const File& f, uint64_t offset, size_t n, std::string& out,
                       std::vector<ContentRead>& reads, Reply* locate, uint16_t row) {
  out.clear();
  if (offset >= f.size || !n) return {};
  n = std::min<uint64_t>(n, f.size - offset);
  if (!f.small.empty()) {
    out = f.small.substr(offset, n);
    return {};
  }
  const auto first = offset / kMaxFileBytes, last = (offset + n - 1) / kMaxFileBytes;
  // The same inode, EOF and extent walk serve both transports. A mapped row
  // needs no data-sized server buffer. An all-hole row uses the ordinary reply.
  auto emit = [&](ContentRead part, const FileExtent& range, uint64_t block) {
    if (!locate) {
      reads.push_back(part);
      return;
    }
    auto begin = locate->extents.size();
    log_.Locate(*locate, row, n, part);
    // A data-cache hit or partial record conveys no authority over its neighbors.
    if (locate->extents.size() == begin || locate->extents.back().length != kMaxFileBytes) return;
    auto& x = locate->extents.back();
    const auto preceding = block - range.block;
    x.before = std::min<uint64_t>(UINT16_MAX, preceding);
    x.after = std::min<uint64_t>(UINT16_MAX, range.length / kMaxFileBytes - preceding - 1);
  };
  // A complete record replaces the entire result, even at a nonzero
  // offset in a fragmented file. Only holes and partial records need padding.
  if (first == last && offset % kMaxFileBytes == 0) {
    FileExtent range;
    auto s = ExtentIndex(t_, id).Find(f.first, first, range);
    if (!s.ok()) return s;
    if (!range.Fits(f.size)) return Damage();
    auto p = range.length ? range.At(first) : Payload{};
    if (p.length == n) {
      emit({p, &out}, range, first);
    } else {
      if (!locate || !p.length) out.assign(n, 0);
      if (p.length) emit({p, &out, 0, 0, static_cast<uint32_t>(std::min<size_t>(n, p.length))}, range, first);
    }
    return {};
  }
  const auto before = locate ? locate->extents.size() : 0;
  if (!locate) out.assign(n, 0);
  // Large reads are typically a scan. Existing cache hits are still reusable,
  // but a scan cannot replace the entire probationary queue on every call.
  const bool admit = n < (64u << 10);
  ExtentIndex index(t_, id);
  FileExtent range = f.first;
  for (auto i = first; i <= last; ++i) {
    if (!range.Contains(i)) {
      auto s = index.Find(f.first, i, range);
      if (!s.ok()) return s;
      if (!range.length) continue;
      if (!range.Fits(f.size)) return Damage();
    }
    auto p = range.At(i);
    auto start = i * kMaxFileBytes;
    auto begin = std::max(start, offset);
    auto end = std::min(start + p.length, offset + n);
    if (begin < end)
      emit({p, &out, static_cast<uint32_t>(begin - start), static_cast<uint32_t>(begin - offset),
            static_cast<uint32_t>(end - begin), admit},
           range, i);
  }
  if (locate && locate->extents.size() == before) out.assign(n, 0);
  return {};
}
// Coalesce the whole write before editing any index page. A new Blob,
// a logical gap or a short record closes the current range. Insert also
// checks starts from earlier appends and neighboring leaves.
Status Files::Place(File& file, std::span<const DataLog::Pending> writes, std::optional<uint64_t> append_begin) {
  while (!writes.empty()) {
    auto id = writes.front().inode;
    auto range = FileExtent::Single(writes.front().index, *writes.front().address);
    writes = writes.subspan(1);
    while (!writes.empty() && writes.front().inode == id &&
           range.Merge(FileExtent::Single(writes.front().index, *writes.front().address)))
      writes = writes.subspan(1);
    auto s = ExtentIndex(t_, id).Insert(file.first, range, file.Blocks(), append_begin);
    if (!s.ok()) return s;
  }
  return {};
}

// Both writer paths supply sorted, unique blocks. Keep the retired slices in
// logical order until the buffered path has matched them with its cached blocks.
Status Files::CutWrites(Inode id, File& file, std::span<const DataLog::Pending> writes,
                        std::vector<FileExtent>& retired) {
  ExtentIndex index(t_, id);
  const auto blocks = file.Blocks();
  // Gather the displaced mappings before the first cut. Floor still
  // consults private edits first when a later cut hits the same old run.
  if (writes.size() > 1 && writes.front().index < blocks &&
      writes.back().index - writes.front().index + 1 > writes.size()) {
    std::vector<Position> keys;
    keys.reserve(writes.size());
    const auto first = std::max<uint64_t>(1, file.first.End());
    for (auto& write : writes) {
      if (write.index >= blocks) break;
      if (write.index >= first) keys.push_back(NumberKey(id, write.index));
    }
    if (!keys.empty()) {
      if (auto s = t_.PrefetchFloors(keys); !s.ok()) return s;
    }
  }
  for (size_t i = 0; i < writes.size() && writes[i].index < blocks;) {
    const auto begin = writes[i++].index;
    auto end = begin + 1;
    while (i < writes.size() && writes[i].index == end) {
      ++end;
      ++i;
    }
    auto s = index.Cut(file.first, begin, std::min(end, blocks), retired);
    if (!s.ok()) return s;
  }
  return {};
}

// Publish one usage edit per source Blob even for interleaved overwrites.
// The index, usage records and writer cursor still share one journal commit.
Status Files::ReleaseWrites(std::span<FileExtent> retired) {
  if (retired.empty()) return {};
  std::sort(retired.begin(), retired.end(),
            [](const auto& a, const auto& b) { return std::tie(a.segment, a.offset) < std::tie(b.segment, b.offset); });
  return log_.ReleaseMany(t_, retired);
}

Status Files::Discard(Inode id, File& file, uint64_t begin, uint64_t end) {
  std::vector<FileExtent> removed;
  auto s = ExtentIndex(t_, id).Cut(file.first, begin, std::min(end, file.Blocks()), removed);
  return s.ok() ? log_.ReleaseMany(t_, removed) : s;
}

Status Files::Relocate(std::span<const Payload> old, std::span<const DataLog::Pending> writes) {
  if (old.size() != writes.size()) return Damage();
  auto s = log_.AppendMany(t_, writes, DataLog::Stream::Relocation);
  if (!s.ok()) return s;
  // The cleaner can copy only part of a long run. Recheck the exact
  // discarded slices, then publish both sides and their new addresses
  // under the same owner edit, including any change to the inode.
  std::vector<FileExtent> removed;
  while (!writes.empty()) {
    auto id = writes.front().inode;
    size_t count = 1;
    while (count < writes.size() && writes[count].inode == id && writes[count].index == writes[0].index + count)
      ++count;
    File file;
    s = Load(id, file);
    if (!s.ok()) return s;
    auto first = file.first;
    const auto begin = writes.front().index;
    removed.clear();
    s = ExtentIndex(t_, id).Cut(file.first, begin, begin + count, removed);
    if (!s.ok()) return s;
    size_t checked = 0;
    for (const auto& range : removed) {
      for (auto i = range.block; i < range.End(); ++i) {
        if (checked >= count || i != begin + checked || range.At(i) != old[checked]) return Damage();
        ++checked;
      }
    }
    if (checked != count) return Damage();
    s = log_.ReleaseMany(t_, removed);
    if (s.ok()) s = Place(file, writes.first(count));
    if (s.ok() && first != file.first) s = Store(id, file);
    if (!s.ok()) return s;
    old = old.subspan(count);
    writes = writes.subspan(count);
  }
  return {};
}

Status Files::Resize(Inode id, File& f, uint64_t size) {
  if (size > INT64_MAX) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (size == f.size) return {};
  Status s;
  if (!f.small.empty()) {
    if (size <= limit_) {
      f.small.resize(size, 0);
    } else {
      f.small.resize(std::min<uint64_t>(size, f.size));
      Payload p;
      s = log_.Append(t_, id, 0, f.small, p);
      if (!s.ok()) return s;
      f.first = FileExtent::Single(0, p);
      f.small.clear();
    }
  } else if (size < f.size) {
    const auto idx = size / kMaxFileBytes;
    const auto n = size % kMaxFileBytes;
    std::string keep;
    if (n) {
      Payload tail;
      s = Block(id, f, idx, tail);
      if (!s.ok()) return s;
      if (tail.length > n) {
        s = Read(id, f, idx * kMaxFileBytes, n, keep);
        if (!s.ok()) return s;
      }
    }
    s = Discard(id, f, idx + (n && keep.empty()), f.Blocks());
    if (!s.ok()) return s;
    if (!keep.empty()) {
      Payload p;
      s = log_.Append(t_, id, idx, keep, p);
      if (s.ok()) s = ExtentIndex(t_, id).Insert(f.first, FileExtent::Single(idx, p), idx + 1);
      if (!s.ok()) return s;
    }
  }
  f.size = size;
  f.times.modified = t_.EditTime();
  return Store(id, f);
}
Status Files::AllocateRange(Inode id, File& f, uint64_t offset, uint64_t length, sdk::RangeMode mode) {
  using sdk::RangeMode;
  if (!ValidAllocation(offset, length, mode)) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto end = offset + length;
  if (mode == RangeMode::kKeepSize) return {};
  if (mode == RangeMode::kExtend) return Resize(id, f, std::max(f.size, end));
  const auto size = mode == RangeMode::kZeroRange ? std::max(f.size, end) : f.size;
  if (offset >= f.size) return Resize(id, f, size);

  const uint64_t stop = std::min(end, f.size);
  if (!f.small.empty()) {
    if (!offset && stop == f.size)
      f.small.clear();
    else
      std::fill(f.small.begin() + offset, f.small.begin() + stop, 0);
  } else {
    // Capture at most two partial blocks before editing the index. Cutting
    // the interior visits extent rows, not all blocks of a sparse file.
    const auto first = offset / kMaxFileBytes, last = (stop - 1) / kMaxFileBytes;
    std::array<std::string, 2> edges;
    std::array<Payload, 2> addresses;
    std::vector<DataLog::Pending> writes;
    for (size_t i = 0; i < (first == last ? 1u : 2u); ++i) {
      const auto block = i ? last : first, start = block * kMaxFileBytes;
      const auto left = std::max(offset, start) - start;
      const auto right = std::min(stop - start, uint64_t{kMaxFileBytes});
      if (!left && (right == kMaxFileBytes || start + right == f.size)) continue;
      Payload ref;
      auto s = Block(id, f, block, ref);
      if (!s.ok()) return s;
      if (!ref.length || (!left && right >= ref.length)) continue;
      auto& image = edges[i];
      s = Read(id, f, start, ref.length, image);
      if (!s.ok()) return s;
      if (left < image.size())
        std::fill(image.begin() + left, image.begin() + std::min<uint64_t>(right, image.size()), 0);
      writes.push_back({id, block, image, &addresses[i]});
    }
    auto s = Discard(id, f, first, last + 1);
    if (s.ok() && !writes.empty()) s = log_.AppendMany(t_, writes);
    if (s.ok()) s = Place(f, writes);
    if (!s.ok()) return s;
  }
  if (size > f.size) return Resize(id, f, size);
  f.times.modified = t_.EditTime();
  return Store(id, f);
}
Status Files::PrepareReplacement(Inode id, FileView& image) {
  const Record* row;
  auto s = t_.Fetch(kInodes, NumberKey(id), row);
  if (!s.ok()) return s;
  if (!row) return Error(KYTESTORE_NOT_FOUND);
  if (!row->embedded || row->inode != kInodes || !image.Decode(row->data)) return Damage();
  if (!image.nlink) return Error(KYTESTORE_NOT_FOUND);
  if (image.NonData()) return Error(KYTESTORE_UNSUPPORTED);
  return {};
}
// Whole-file creates and overwrites share one append plan. Each source
// Blob can release a run of old records in one usage edit. A failed plan
// discards the private tables and the unsent tail together.
Status Files::Assign(std::span<const Contents> input, Op operation, std::span<FileView> originals) {
  if ((operation != Op::Create && operation != Op::Write) ||
      originals.size() != (operation == Op::Write ? input.size() : 0))
    return Error(KYTESTORE_INTERNAL);
  std::vector<FileExtent> previous;
  std::vector<File> images(input.size());
  for (auto& f : images) f.times = Times::New(t_.EditTime());
  if (operation == Op::Write) {
    previous.reserve(input.size());
    for (size_t i = 0; i < input.size(); ++i) {
      const auto& item = input[i];
      auto& old = originals[i];
      // Replacing contents preserves all directory bindings of this inode.
      images[i].nlink = old.nlink;
      images[i].times.created = old.times.created;
      if (item.bytes.size() > limit_ && item.bytes.size() == old.size && old.size <= kMaxFileBytes)
        images[i].first = old.first;
      if (old.size <= kMaxFileBytes) {
        if (old.first.length) previous.push_back(old.first);
      } else {
        auto s = ExtentIndex(t_, item.inode).Cut(old.first, 0, old.Blocks(), previous);
        if (!s.ok()) return s;
      }
    }
  }
  size_t extra = 0, external = 0;
  for (const auto& item : input) {
    if (item.bytes.size() <= limit_) continue;
    ++external;
    extra += (item.bytes.size() - 1) / kMaxFileBytes;
  }
  // Pending writes borrow individual slots, so the address array must
  // stay stable until all Blob appends have assigned their positions.
  std::vector<Payload> addresses;
  addresses.reserve(external + extra);
  std::vector<DataLog::Pending> pending;
  pending.reserve(external + extra);
  for (size_t i = 0; i < input.size(); ++i) {
    auto& file = images[i];
    auto parts = input[i].bytes;
    file.size = parts.size();
    if (file.size <= limit_) {
      file.small = parts;
      continue;
    }
    uint64_t block = 0;
    while (!parts.empty()) {
      auto slice = parts.substr(0, kMaxFileBytes);
      auto* target = &addresses.emplace_back();
      const bool replaces = !block && file.first.length;
      if (replaces) *target = file.first.At(0);
      pending.push_back({input[i].inode, block++, slice, target, replaces});
      parts.remove_prefix(slice.size());
    }
  }
  auto s = log_.ReleaseMany(t_, previous);
  if (s.ok()) s = log_.AppendMany(t_, pending);
  if (!s.ok()) return s;
  std::span<const DataLog::Pending> next(pending);
  for (size_t i = 0; i < input.size(); ++i) {
    auto& file = images[i];
    if (file.size > limit_) {
      auto blocks = file.Blocks();
      file.first = {};
      s = Place(file, next.first(blocks));
      if (!s.ok()) return s;
      next = next.subspan(blocks);
    }
    s = Store(input[i].inode, file);
    if (!s.ok()) return s;
  }
  return {};
}
// Full replacements and appends borrow their input directly. Only the two
// boundary images may need old bytes. Resolve both before editing usage so
// a failed Blob read cannot have side effects on the output stream.
Status Files::WriteBlocks(Inode id, File& f, uint64_t offset, std::string_view bytes) {
  const auto end = offset + bytes.size();
  const auto first = offset / kMaxFileBytes, last = (end - 1) / kMaxFileBytes;
  const auto count = last - first + 1;
  std::vector<Payload> addresses(count + 1);
  std::vector<DataLog::Pending> writes;
  writes.reserve(count + 1);
  if (first && !f.small.empty()) writes.push_back({id, 0, f.small, &addresses.back()});
  std::array<std::string, 2> images;
  std::array<size_t, 2> boundary;
  size_t edges = 0;
  std::vector<ContentRead> reads;
  for (auto i = first; i <= last; ++i) {
    const auto start = i * kMaxFileBytes;
    const auto left = std::max(start, offset), right = std::min(end, start + kMaxFileBytes);
    Payload old{};
    if (start < f.size && (count == 1 || left != start || right < start + kMaxFileBytes)) {
      auto s = Block(id, f, i, old);
      if (!s.ok()) return s;
    }
    if (left != start || right - start < std::max<size_t>(old.length, i ? 0 : f.small.size())) {
      if (old.length)
        reads.push_back({old, &images[edges]});
      else if (!i)
        images[edges] = f.small;
      boundary[edges++] = writes.size();
    }
    auto* ref = &addresses[i - first];
    const bool replaces = count == 1 && old.length;
    if (replaces) *ref = old;
    writes.push_back({id, i, bytes.substr(left - offset, right - left), ref, replaces});
  }
  auto s = log_.Read(reads);
  if (!s.ok()) return s;
  for (size_t i = 0; i < edges; ++i) {
    auto& job = writes[boundary[i]];
    auto& image = images[i];
    const size_t at = job.index == first ? offset % kMaxFileBytes : 0;
    if (at > image.size()) image.resize(at, 0);
    image.replace(at, job.bytes.size(), job.bytes);
    job.bytes = image;
  }
  s = Discard(id, f, first, last + 1);
  if (s.ok()) s = log_.AppendMany(t_, writes);
  if (!s.ok()) return s;
  f.small.clear();
  return Place(f, writes);
}
Status Files::Write(Inode id, File& f, uint64_t offset, std::string_view bytes) {
  if (offset > INT64_MAX || bytes.size() > INT64_MAX - offset) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (bytes.empty()) return {};
  auto end = offset + bytes.size();
  auto size = std::max(end, f.size);
  if (size <= limit_) {
    if (f.first.length) {
      if (offset || end < f.size) {
        auto s = Read(id, f, 0, f.size, f.small);
        if (!s.ok()) return s;
      }
      auto s = Discard(id, f, 0, 1);
      if (!s.ok()) return s;
    }
    f.small.resize(size, 0);
    f.small.replace(offset, bytes.size(), bytes);
  } else {
    auto s = WriteBlocks(id, f, offset, bytes);
    if (!s.ok()) return s;
  }
  f.size = size;
  f.times.modified = t_.EditTime();
  return Store(id, f);
}
Status Files::Reap(Inode id, File& f, size_t limit, bool& complete) {
  // Only the durable retirement queue uses this path. Keep the original EOF
  // while draining, so the remaining sparse mappings survive a restart.
  const bool had_first = f.first.length != 0;
  std::vector<FileExtent> removed;
  auto s = ExtentIndex(t_, id).Drain(f.first, f.size, limit, removed, complete);
  if (s.ok()) s = ReleaseWrites(removed);
  if (!s.ok()) return s;
  if (complete) return t_.Drop(kInodes, id);
  return had_first ? Store(id, f) : Status{};
}
Status Files::Remove(Inode id, File& f) {
  if (f.first.length || f.size > kMaxFileBytes) {
    if (auto s = Discard(id, f, 0, f.Blocks()); !s.ok()) return s;
  }
  return t_.Drop(kInodes, id);
}
}  // namespace neofs
