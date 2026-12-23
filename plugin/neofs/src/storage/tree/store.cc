#include "storage/tree/store.h"

#include <algorithm>
#include <chrono>

#include "codec.h"
#include "kytestore/c/blob.h"
#include "protocol.h"

namespace neofs::metadata {
namespace {
constexpr uint64_t kMagic = 0x01314d4e54594bULL;
constexpr size_t kHeader = 8 + 2 + 2 + 2 + 4 + 4;
constexpr size_t kPart = 8 + 8 + 8 + 8;
Status Bad() { return Error(KYTESTORE_CORRUPTION); }
uint64_t Micros() {
  using namespace std::chrono;
  return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
}
Status AppendBytes(Segment& segment, std::string_view bytes) {
  while (!bytes.empty()) {
    auto part = bytes.substr(0, kSegmentIoBytes);
    if (auto s = segment.Append(part); !s.ok()) return s;
    bytes.remove_prefix(part.size());
  }
  return {};
}
Status ReadBytes(Segment& head, uint64_t offset, size_t length, std::string& out) {
  out.clear();
  while (length) {
    const auto n = std::min(length, kSegmentIoBytes);
    std::string bytes;
    if (auto s = head.Read(offset, n, bytes); !s.ok()) return s;
    out += bytes;
    offset += n;
    length -= n;
  }
  return {};
}
}  // namespace

Status Store::Load(std::string& manifest, std::string& wal, std::vector<uint64_t>& ids) {
  if (!head_) return {};
  stats_.replay_bytes = head_->Size();
  if (head_->Size() < kHeader || head_->Size() > config_.capacity) return Bad();
  std::string header;
  if (auto s = head_->Read(0, kHeader, header); !s.ok()) return s;
  Decoder d(header);
  if (d.U64() != kMagic) return Bad();
  if (d.U16() != config_.options.namespace_id || d.U16() != config_.shard || d.U16() != config_.options.shard_count)
    return Error(KYTESTORE_CONFLICT);
  const auto parts = d.U32(), length = d.U32();
  const uint64_t base = kHeader + uint64_t(parts) * kPart;
  if (!d.Done() || !length || base + length > head_->Size()) return Bad();
  std::string map;
  if (auto s = ReadBytes(*head_, kHeader, base - kHeader, map); !s.ok()) return s;
  Decoder entries(map);
  std::set<SegmentId> seen{head_->Id()};
  for (size_t i = 0; i < parts; ++i) {
    auto gen = entries.U64();
    SegmentId id{entries.U64(), entries.U64()};
    auto size = entries.U64();
    if (!gen || !id.low || !size || size > config_.capacity || !seen.insert(id).second) return Bad();
    auto& slices = generations_[gen];
    if (slices.empty()) ids.push_back(gen);
    std::unique_ptr<Segment> page;
    if (auto s = backend_.Open(id, page); !s.ok()) {
      if (s.code == KYTESTORE_NOT_FOUND) return {KYTESTORE_CORRUPTION, "missing KyteTree page Blob", s.code};
      return s;
    }
    if (!page || page->Id() != id || page->Size() != size) return Bad();
    const auto begin = slices.empty() ? 0 : slices.back().begin + slices.back().segment->Size();
    slices.push_back({begin, std::move(page)});
  }
  if (!entries.Done()) return Bad();
  if (auto s = ReadBytes(*head_, base, length, manifest_); !s.ok()) return s;
  wal_bytes_ = head_->Size() - base - length;
  if (auto s = ReadBytes(*head_, base + length, wal_bytes_, suffix_); !s.ok()) return s;
  manifest = manifest_;
  wal = suffix_;
  return {};
}

// The generic engine may checkpoint midway through replay with a smaller
// memory budget. Only change the provisional mapping until all rows validate.
Status Store::TrimTail(uint64_t valid) {
  if (active_ || valid > suffix_.size() || !head_) return Bad();
  // A low-memory replay can consume multiple prefixes before finding
  // the torn frame. Compare absolute offsets in the original head.
  if (head_->Size() - (suffix_.size() - valid) < confirmed_) return Bad();
  suffix_.resize(valid);
  wal_bytes_ = valid;
  return {};
}
Status Store::Activate() {
  if (active_ || manifest_.empty()) return Bad();
  if (auto s = Switch(manifest_, suffix_); !s.ok()) return s;
  active_ = true;
  std::string{}.swap(manifest_);
  std::string{}.swap(suffix_);
  return {};
}
Status Store::Publish(std::string_view manifest, uint64_t discard) {
  if (discard > wal_bytes_) return Bad();
  if (!active_) {
    manifest_ = manifest;
    suffix_.erase(0, discard);
    wal_bytes_ -= discard;
    return {};
  }
  // No later commits can overlap a sequenced checkpoint.
  if (discard != wal_bytes_) return Bad();
  return Switch(manifest, {});
}
Status Store::Switch(std::string_view manifest, std::string_view suffix) {
  const auto start = Micros();
  std::set<SegmentId> keep = data;
  keep.insert(streams.begin(), streams.end());
  grants_.Retain(keep);
  size_t count = 0;
  for (auto& [gen, parts] : generations_) count += parts.size();
  if (count > UINT32_MAX || manifest.size() > UINT32_MAX ||
      kHeader + count * kPart + manifest.size() + suffix.size() > config_.capacity)
    return Error(KYTESTORE_NO_SPACE);
  Encoder e;
  e.U64(kMagic);
  e.U16(config_.options.namespace_id);
  e.U16(config_.shard);
  e.U16(config_.options.shard_count);
  e.U32(count);
  e.U32(manifest.size());
  uint64_t bytes = 0, physical = 0;
  for (auto& [gen, parts] : generations_) {
    for (auto& part : parts) {
      auto id = part.segment->Id();
      const auto size = part.segment->Size();
      if (!size || !keep.insert(id).second) return Bad();
      e.U64(gen);
      e.U64(id.high);
      e.U64(id.low);
      e.U64(size);
      bytes += size;
      physical += backend_.PhysicalBytes(size);
    }
  }
  e.bytes += manifest;
  e.bytes += suffix;
  std::unique_ptr<Segment> fresh;
  if (auto s = backend_.Create(fresh); !s.ok()) return s;
  if (!backend_.OwnsShard()) return Error(KYTESTORE_UNAVAILABLE);
  if (auto s = AppendBytes(*fresh, e.bytes); !s.ok()) return s;
  if (!backend_.OwnsShard()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  if (auto s = fresh->Sync(); !s.ok()) return s;
  if (head_) head_->Freeze();
  // PublishHead is the sole authority for both metadata and data reclamation.
  // An ambiguous switch prohibits same-lease recovery in Service::Recover.
  if (auto s = backend_.Publish(*fresh, keep); !s.ok()) return s;
  head_ = std::move(fresh);
  wal_bytes_ = suffix.size();
  if (active_) {
    ++stats_.collections;
    stats_.copied_bytes += built_ + head_->Size();
    stats_.cleaning_us += Micros() - start;
    if (stats_.storage_bytes > bytes + head_->Size())
      stats_.reclaimed_bytes += stats_.storage_bytes - bytes - head_->Size();
  }
  built_ = 0;
  stats_.segments = count + 1;
  stats_.tail_bytes = head_->Size();
  stats_.checkpoint_bytes = head_->Size() - wal_bytes_;
  stats_.storage_bytes = bytes + head_->Size();
  stats_.meta_physical_bytes = physical + backend_.PhysicalBytes(head_->Size());
  const auto sweep = backend_.Sweeps();
  stats_.gc_sweep_unlinks = sweep.unlinks;
  stats_.gc_sweep_errors = sweep.errors;
  return {};
}
void Store::Protect(const std::map<SegmentId, bool>& catalog, const std::map<SegmentId, bool>& changes) {
  auto pin = [](const auto& updates, auto& keep, auto& remove) {
    remove.clear();
    for (const auto& [id, add] : updates) {
      if (add)
        keep.insert(id);
      else
        remove.push_back(id);
    }
  };
  pin(catalog, data, drop_data_);
  pin(changes, streams, drop_streams_);
}
Status Store::Commit(std::string_view frame) {
  if (!active_ || frame.size() > config_.capacity - head_->Size()) return Error(KYTESTORE_NO_SPACE);
  auto start = Micros();
  if (!backend_.OwnsShard()) return Error(KYTESTORE_UNAVAILABLE);
  auto s = AppendBytes(*head_, frame);
  stats_.append_us += Micros() - start;
  if (!s.ok()) return s;
  ++stats_.appends;
  if (!backend_.OwnsShard()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  start = Micros();
  s = head_->Sync();
  stats_.sync_us += Micros() - start;
  if (!s.ok()) return s;
  // A delayed successful WAL completion must never release tentative
  // protection for GC or advance our witness after losing this grant.
  if (!backend_.OwnsShard()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  // An oversized FIFO group can checkpoint immediately on return, before
  // Tree::Commit returns to Index. Its new head must see the post-WAL set.
  for (auto id : drop_data_) data.erase(id);
  for (auto id : drop_streams_) streams.erase(id);
  ++stats_.syncs;
  stats_.appended_bytes += frame.size();
  stats_.storage_bytes += frame.size();
  stats_.meta_physical_bytes += backend_.PhysicalBytes(head_->Size()) - backend_.PhysicalBytes(stats_.tail_bytes);
  stats_.tail_bytes = head_->Size();
  wal_bytes_ += frame.size();
  return {};
}
Status Store::Append(uint64_t gen, std::string_view bytes, bool last) {
  auto& parts = generations_[gen];
  const auto start = Micros();
  if (!bytes.empty()) {
    // Never split a page across Blobs. The builder passes whole frames and
    // limits a flush to at most one segment.
    if (bytes.size() > config_.capacity) return Error(KYTESTORE_NO_SPACE);
    if (parts.empty() || bytes.size() > config_.capacity - parts.back().segment->Size()) {
      uint64_t begin = 0;
      if (!parts.empty()) {
        auto& prev = parts.back();
        if (auto s = prev.segment->Sync(); !s.ok()) return s;
        prev.segment->Freeze();
        begin = prev.begin + prev.segment->Size();
      }
      std::unique_ptr<Segment> next;
      if (auto s = backend_.Create(next); !s.ok()) return s;
      parts.push_back({begin, std::move(next)});
    }
    if (auto s = AppendBytes(*parts.back().segment, bytes); !s.ok()) return s;
    built_ += bytes.size();
  }
  if (last && !parts.empty()) {
    if (auto s = parts.back().segment->Sync(); !s.ok()) return s;
    parts.back().segment->Freeze();
  }
  if (active_) stats_.cleaning_us += Micros() - start;
  return {};
}
Status Store::Read(std::span<Range> ranges) {
  auto start = Micros();
  std::map<Segment*, std::vector<Extent>> groups;
  for (auto& r : ranges) {
    auto gen = generations_.find(r.segment);
    if (gen == generations_.end()) return Bad();
    const auto& parts = gen->second;
    auto it =
        std::upper_bound(parts.begin(), parts.end(), r.offset, [](uint64_t k, const Part& p) { return k < p.begin; });
    if (it == parts.begin()) return Bad();
    const auto& part = *--it;
    groups[part.segment.get()].push_back({r.offset - part.begin, r.length, &r.data});
    if (!active_) stats_.recovery_page_bytes += r.length;
  }
  for (auto& [segment, batch] : groups) {
    std::span<Extent> left(batch);
    while (!left.empty()) {
      auto piece = left.first(std::min<size_t>({left.size(), config_.read_window, KYTESTORE_BLOB_MAX_READ_RANGES}));
      if (auto s = segment->Gather(piece); !s.ok()) return s;
      if (active_) {
        ++stats_.read_calls;
        stats_.read_ranges += piece.size();
        stats_.page_reads += piece.size();
      }
      left = left.subspan(piece.size());
    }
  }
  if (active_) stats_.read_us += Micros() - start;
  return {};
}
Status Store::Remove(uint64_t id) {
  // A generation can still be named in the last published directory. Drop
  // the in-memory handle now and let the *next* fenced publication unlink it.
  generations_.erase(id);
  return {};
}
}  // namespace neofs::metadata
