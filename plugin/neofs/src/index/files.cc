#include "index/files.h"
namespace neofs {
static Status Damage() { return Error(KYTESTORE_CORRUPTION); }
static std::string Address(const Payload& p) {
  Encoder e;
  e.U64(p.segment.high);
  e.U64(p.segment.low);
  e.U64(p.offset);
  e.U32(p.length);
  return std::move(e.bytes);
}
bool DecodeAddress(std::string_view bytes, Payload& p) {
  Decoder d(bytes);
  p = {{d.U64(), d.U64()}, d.U64(), d.U32()};
  return d.Done() && p.segment.high && p.segment.low && p.length && p.length <= kMaxFileBytes &&
         p.offset >= kDataHeader && p.offset <= KYTESTORE_BLOB_MAX_CAPACITY_BYTES - p.length;
}
template <class Bytes>
std::string BasicFile<Bytes>::Encode() const {
  Encoder e;
  e.VarUInt(size);
  e.U8((unlinked ? 4 : 0) | (first.length ? 2 : !small.empty() ? 1 : 0));
  if (first.length)
    e.bytes += Address(first);
  else
    e.bytes += small;
  return std::move(e.bytes);
}
template <class Bytes>
bool BasicFile<Bytes>::Decode(std::string_view bytes) {
  *this = {};
  Decoder d(bytes);
  size = d.VarUInt();
  auto kind = d.U8();
  if (size > INT64_MAX || kind > 6) return false;
  unlinked = kind & 4;
  if ((kind & 3) == 2) {
    if (!DecodeAddress(d.Take(kAddressBytes), first) || first.length > size) return false;
  } else if ((kind & 3) == 1) {
    if (!size || size > kMaxInlinedFileSize) return false;
    small = d.Take(size);
  } else if (kind & 3)
    return false;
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
  if (!index) {
    ref = f.first;
    return {};
  }
  std::string bytes;
  auto s = t_.Get(kExtents, id, index, bytes);
  if (s.code == KYTESTORE_NOT_FOUND) {
    ref = {};
    return {};
  }
  if (!s.ok()) return s;
  if (!DecodeAddress(bytes, ref) || index * kMaxFileBytes + ref.length > f.size) return Damage();
  return {};
}
Status Files::Read(Inode id, const File& f, uint64_t offset, size_t n, std::string& out) {
  std::vector<ContentRead> reads;
  auto s = PlanRead(id, f, offset, n, out, reads);
  return s.ok() ? log_.Read(reads) : s;
}
Status Files::PlanRead(Inode id, const File& f, uint64_t offset, size_t n, std::string& out,
                       std::vector<ContentRead>& reads) {
  out.clear();
  if (offset >= f.size || !n) return {};
  n = std::min<uint64_t>(n, f.size - offset);
  if (!f.small.empty()) {
    out = f.small.substr(offset, n);
    return {};
  }
  if (!offset && n == f.first.length) {
    reads.push_back({f.first, &out});
    return {};
  }
  const auto first = offset / kMaxFileBytes, last = (offset + n - 1) / kMaxFileBytes;
  out.assign(n, 0);
  // Large reads are typically a scan. Existing cache hits are still reusable,
  // but a scan cannot replace the entire probationary queue on every call.
  const bool admit = n < (64u << 10);
  for (auto i = first; i <= last; ++i) {
    Payload p;
    auto s = Block(id, f, i, p);
    if (!s.ok()) return s;
    auto start = i * kMaxFileBytes;
    auto begin = std::max(start, offset);
    auto end = std::min(start + p.length, offset + n);
    if (begin < end)
      reads.push_back({p, &out, static_cast<uint32_t>(begin - start), static_cast<uint32_t>(begin - offset),
                       static_cast<uint32_t>(end - begin), admit});
  }
  return {};
}
Status Files::Change(Inode id, File& f, uint64_t index, const Payload& old, std::string_view bytes) {
  if (old.length) {
    auto s = log_.Release(t_, old);
    if (!s.ok()) return s;
  }
  Payload p{};
  if (!bytes.empty()) {
    auto s = log_.Append(t_, id, index, bytes, p);
    if (!s.ok()) return s;
  }
  if (!index) {
    f.first = p;
    return {};
  }
  if (p.length) return t_.Put(kExtents, id, index, Address(p));
  return old.length ? t_.Drop(kExtents, id, index) : Status{};
}
Status Files::Relocate(std::span<const Payload> old, std::span<const DataLog::Pending> writes) {
  if (old.size() != writes.size()) return Damage();
  auto s = log_.ReleaseMany(t_, old);
  if (s.ok()) s = log_.AppendMany(t_, writes, DataLog::Stream::Relocation);
  if (!s.ok()) return s;
  return Place(writes);
}
Status Files::Place(std::span<const DataLog::Pending> writes) {
  Status s;
  for (const auto& item : writes) {
    if (item.index) {
      s = t_.Put(kExtents, item.inode, item.index, Address(*item.address));
    } else {
      File f;
      s = Load(item.inode, f);
      if (!s.ok()) return s;
      f.first = *item.address;
      s = Store(item.inode, f);
    }
    if (!s.ok()) return s;
  }
  return {};
}
Status Files::EraseTail(Inode id, uint64_t from, size_t limit, size_t* erased) {
  std::vector<std::pair<uint64_t, std::string>> rows;
  auto s = t_.Scan(kExtents, id, from, rows, limit);
  if (erased) *erased = rows.size();
  if (!s.ok()) return s;
  std::array<Payload, 128> refs;
  size_t n = 0;
  for (auto& [index, bytes] : rows) {
    if (!index || !DecodeAddress(bytes, refs[n++])) return Damage();
    if (n == refs.size()) {
      s = log_.ReleaseMany(t_, refs);
      if (!s.ok()) return s;
      n = 0;
    }
    s = t_.Drop(kExtents, id, index);
    if (!s.ok()) return s;
  }
  return log_.ReleaseMany(t_, std::span(refs).first(n));
}
Status Files::Resize(Inode id, File& f, uint64_t size) {
  if (size > INT64_MAX) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (size == f.size) return {};
  Status s;
  if (!f.small.empty()) {
    if (size <= limit_)
      f.small.resize(size, 0);
    else {
      f.small.resize(std::min<uint64_t>(size, f.size));
      s = Change(id, f, 0, {}, f.small);
      if (!s.ok()) return s;
      f.small.clear();
    }
  } else if (size < f.size) {
    auto idx = size / kMaxFileBytes;
    if (f.size > kMaxFileBytes) {
      s = EraseTail(id, std::max<uint64_t>(1, idx + (size % kMaxFileBytes != 0)));
      if (!s.ok()) return s;
    }
    if (!idx || size % kMaxFileBytes) {
      Payload ref;
      s = Block(id, f, idx, ref);
      if (!s.ok()) return s;
      auto n = size % kMaxFileBytes;
      if (ref.length > n) {
        std::string keep;
        if (n) {
          s = Read(id, f, idx * kMaxFileBytes, n, keep);
          if (!s.ok()) return s;
        }
        s = Change(id, f, idx, ref, keep);
        if (!s.ok()) return s;
      }
    }
  }
  f.size = size;
  return Store(id, f);
}
// Whole-file creates and overwrites share one append plan. Each source
// Blob can release a run of old records in one usage edit. A failed plan
// discards the private tables and the unsent tail together.
Status Files::Assign(std::span<const Contents> input, Op operation) {
  if (operation != Op::Create && operation != Op::Write) return Error(KYTESTORE_INTERNAL);
  std::vector<Payload> previous;
  std::vector<File> images(input.size());
  if (operation == Op::Write) {
    previous.reserve(input.size());
    for (size_t i = 0; i < input.size(); ++i) {
      const auto& item = input[i];
      File old;
      auto s = Load(item.inode, old);
      if (!s.ok()) return s;
      if (old.unlinked) return Error(KYTESTORE_NOT_FOUND);
      if (old.size > kMaxFileBytes) {
        s = EraseTail(item.inode, 1);
        if (!s.ok()) return s;
      }
      if (old.first.length) previous.push_back(old.first);
      if (item.bytes.size() > limit_ && item.bytes.size() == old.size && old.size <= kMaxFileBytes)
        images[i].first = old.first;
    }
  }
  size_t extra = 0, external = 0;
  for (const auto& item : input) {
    if (item.bytes.size() <= limit_) continue;
    ++external;
    extra += (item.bytes.size() - 1) / kMaxFileBytes;
  }
  // Reserve before taking addresses. Continuation storage is bounded by
  // the aggregate create frame, independent of the logical file count.
  std::vector<Payload> continuations;
  continuations.reserve(extra);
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
      auto* target = block ? &continuations.emplace_back() : &file.first;
      const bool replaces = !block && file.first.length;
      pending.push_back({input[i].inode, block++, slice, target, replaces});
      parts.remove_prefix(slice.size());
    }
  }
  auto s = log_.ReleaseMany(t_, previous);
  if (s.ok()) s = log_.AppendMany(t_, pending);
  if (!s.ok()) return s;
  if (extra) {
    std::erase_if(pending, [](const auto& item) { return !item.index; });
    s = Place(pending);
    if (!s.ok()) return s;
  }
  for (size_t i = 0; i < input.size(); ++i) {
    s = Store(input[i].inode, images[i]);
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
  if (count > 1) {
    std::vector<Position> keys;
    keys.reserve(count);
    for (auto i = std::max<uint64_t>(first, 1); i <= last; ++i) keys.push_back(NumberKey(id, i));
    auto s = t_.Prefetch(kExtents, keys);
    if (!s.ok()) return s;
  }
  std::vector<Payload> previous;
  const auto first_extent = std::max<uint64_t>(1, first);
  std::vector<Payload> addresses(last + 1 - first_extent);
  std::vector<DataLog::Pending> writes;
  writes.reserve(count + 1);
  if (first && !f.small.empty()) writes.push_back({id, 0, f.small, &f.first});
  std::array<std::string, 2> images;
  std::array<size_t, 2> boundary;
  size_t edges = 0;
  std::vector<ContentRead> reads;
  for (auto i = first; i <= last; ++i) {
    const auto start = i * kMaxFileBytes;
    const auto left = std::max(start, offset), right = std::min(end, start + kMaxFileBytes);
    Payload old{};
    if (start < f.size) {
      auto s = Block(id, f, i, old);
      if (!s.ok()) return s;
      if (old.length) previous.push_back(old);
    }
    if (left != start || right - start < std::max<size_t>(old.length, i ? 0 : f.small.size())) {
      if (old.length)
        reads.push_back({old, &images[edges]});
      else if (!i)
        images[edges] = f.small;
      boundary[edges++] = writes.size();
    }
    auto* ref = i ? &addresses[i - first_extent] : &f.first;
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
  s = log_.ReleaseMany(t_, previous);
  if (s.ok()) s = log_.AppendMany(t_, writes);
  if (!s.ok()) return s;
  f.small.clear();
  // The caller stores the inode (including block zero and the new EOF) once.
  return Place(std::span(writes).subspan(writes.front().index == 0));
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
      auto s = Change(id, f, 0, f.first, {});
      if (!s.ok()) return s;
    }
    f.small.resize(size, 0);
    f.small.replace(offset, bytes.size(), bytes);
  } else {
    auto s = WriteBlocks(id, f, offset, bytes);
    if (!s.ok()) return s;
  }
  f.size = size;
  return Store(id, f);
}
Status Files::Reap(Inode id, File& f, size_t limit, bool& complete) {
  complete = false;
  size_t erased = 0;
  if (f.size > kMaxFileBytes) {
    auto s = EraseTail(id, 1, limit, &erased);
    if (!s.ok() || erased == limit) return s;
  }
  if (f.first.length) {
    auto s = log_.Release(t_, f.first);
    if (!s.ok()) return s;
  }
  complete = true;
  return t_.Drop(kInodes, id);
}
Status Files::Remove(Inode id, File& f) {
  bool complete = false;
  return Reap(id, f, SIZE_MAX, complete);
}
}  // namespace neofs
