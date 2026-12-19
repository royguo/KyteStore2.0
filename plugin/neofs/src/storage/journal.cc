#include "storage/journal.h"

#include <algorithm>

#include "index/delta.h"

namespace neofs {
Segment& Journal::Source(SegmentId id) const { return segment_->Id() == id ? *segment_ : *sealed_.at(id); }
Status Journal::Pin(SegmentId id) {
  if (id == segment_->Id() || id.high != segment_->Id().high) return Corrupt();
  if (!sealed_.contains(id)) {
    if (sealed_.size() + 1 >= config_.segments) return Error(KYTESTORE_CONFLICT);
    std::unique_ptr<Segment> source;
    auto s = backend_.Open(id, source);
    if (!s.ok()) return s;
    if (!source || source->Id() != id || source->Size() > config_.capacity) return Corrupt();
    sealed_.emplace(id, std::move(source));
  }
  return {};
}
size_t Journal::MaxDeltas() const {
  // This is a format bound independent of the current cache size. Recovery may use a smaller cache than the writer.
  return std::min<uint64_t>(1024, config_.capacity / 16 / (kPageBytes + kItemHeader));
}
const CompactPage* Journal::Resident(const PageKey& key) const {
  if (auto it = deltas_.find(key); it != deltas_.end()) return &it->second.image;
  return cache_.Peek(key);
}
PageView Journal::GetPage(const PageKey& key, PageAccess access) {
  if (auto it = deltas_.find(key); it != deltas_.end()) return PageView(&it->second.image);
  return PageView(cache_.Get(key, access == PageAccess::Demand));
}
Status Journal::RecoverPage(const StripeReader& reader, const PageKey& key, const Location& loc, Page& page) {
  auto image = reader.Buffered(loc);
  if (!image.empty()) return CheckPage(key, loc, image, page);
  auto s = ReadPage(key, loc, page);
  if (s.ok()) stats_.recovery_page_bytes += loc.bytes;
  return s;
}
Status Journal::ReplayDelta(const StripeReader& reader, std::string_view bytes, uint64_t offset) {
  Decoder d(bytes);
  PageKey key;
  if (!DeltaKey(d, key)) return Corrupt();
  auto base = index_.find(key);
  if (base == index_.end()) return Corrupt();
  // Recovery reconstructs each changed interval once and writes it into a new
  // head before serving. It does not depend on the new owner's cache budget.
  auto [it, first] = dirty_.try_emplace(key);
  if (first) {
    if (dirty_.size() > MaxDeltas()) return Corrupt();
    auto s = RecoverPage(reader, key, base->second, it->second);
    if (!s.ok()) return s;
  }
  if (!ApplyDelta(d, key, it->second, segment_->Id(), offset) || !ValidRecords(key, it->second) ||
      PayloadBytes(it->second) > PayloadLimit(config_.capacity))
    return Corrupt();
  // A delta may retain an earlier extent or move it across pages. It cannot introduce an
  // arbitrary foreign Blob or point past the prefix made durable by the checkpoint.
  for (const auto& [pos, r] : it->second) {
    const auto* ref = std::get_if<Payload>(&r.data);
    if (!ref || ref->segment == segment_->Id()) continue;
    auto source = sealed_.find(ref->segment);
    if (source == sealed_.end() || ref->offset + ref->length > source->second->Size()) return Corrupt();
  }
  return {};
}
Status Journal::DecodeFrame(StripeReader& reader, std::string_view body, uint64_t end, bool& complete) {
  Decoder d(body);
  auto kind = static_cast<Frame>(d.U8());
  if (complete ? kind != Frame::Commit : (kind != Frame::Part && kind != Frame::Last)) return Corrupt();
  if (d.U16() != config_.options.namespace_id || d.U16() != config_.shard || d.U16() != config_.options.shard_count)
    return Error(KYTESTORE_CONFLICT);
  auto next = d.U64();
  if (next < next_ || next > kSequenceLimit) return Corrupt();
  next_ = next;
  // Absolute totals cover this frame. Replay and takeover restore the
  // counters together with the corresponding metadata, with no inode scan.
  inodes.files = d.U64();
  inodes.bytes = d.U64();
  inodes.bytes |= static_cast<__uint128_t>(d.U64()) << 64;
  while (d.Left()) {
    auto item = static_cast<Item>(d.U8());
    PageKey key;
    Location ref;
    if (item == Item::Payload) {
      if (d.String(kMaxFileBytes).empty()) return Corrupt();
      continue;
    }
    if (item == Item::Reference && !complete) {
      if (!DecodeReference(d, key, ref)) return Corrupt();
      auto s = Pin(ref.segment);
      if (!s.ok()) return s;
      auto size = Source(ref.segment).Size();
      if (ref.offset > size || ref.bytes > size - ref.offset) return Corrupt();
    } else if (item == Item::Delta && complete) {
      auto delta = d.String(kPageBytes);
      auto s = ReplayDelta(reader, delta, end - d.Left() - delta.size());
      if (!s.ok()) return s;
      continue;
    } else if (item == Item::Page) {
      auto image = d.String(kPageBytes);
      Page page;
      const auto offset = end - d.Left() - image.size();
      if (!DecodePage(image, key, page, segment_->Id(), offset) || !ValidRecords(key, page)) return Corrupt();
      dirty_.erase(key);
      if (page.empty()) {
        if (!complete) return Corrupt();
        index_.erase(key);
        continue;
      }
      reader.SavePage(offset, image);
      ref = {segment_->Id(), offset, static_cast<uint32_t>(image.size()), HasDirectories(page),
             static_cast<uint16_t>(page.size())};
      ref.DescribeContents(page);
      ref.filter = NameFilter(page);
    } else
      return Corrupt();
    if ((!complete && index_.contains(key)) || ref.payload > PayloadLimit(config_.capacity)) return Corrupt();
    for (const auto& [id, size] : ref.SourcesUsed()) {
      // A foreground append can only reuse sources already pinned by this head's checkpoint.
      if (complete && !sealed_.contains(id)) return Corrupt();
      auto s = Pin(id);
      if (!s.ok()) return s;
      if (size > Source(id).Size()) return Corrupt();
    }
    index_[std::move(key)] = std::move(ref);
  }
  if (!d.Done()) return Corrupt();
  if (kind == Frame::Last) complete = true;
  return {};
}
Status Journal::Replay(Parents& parents) {
  stats_.replay_bytes = segment_->Size();
  if (segment_->Size() > config_.capacity) return Corrupt();
  StripeReader reader(*segment_);
  bool complete = false;
  for (;;) {
    uint64_t end = 0;
    std::string_view body;
    auto s = reader.Next(body, end);
    if (!s.ok()) return s;
    if (body.empty()) break;
    s = DecodeFrame(reader, body, end, complete);
    if (!s.ok()) return s;
  }
  // A missing checkpoint suffix cannot be treated as an incomplete foreground append.
  if (!complete) return Corrupt();
  for (const auto& [key, ref] : index_) {
    if (auto p = dirty_.find(key); p != dirty_.end()) {
      reservation_ += ReserveCost(key, PageBytes(key, p->second), PayloadBytes(p->second), p->second.size());
      stats_.live_bytes += StoredBytes(key, p->second);
    } else {
      reservation_ += ReserveCost(key, ref.bytes, ref.payload, ref.entries);
      stats_.live_bytes += ref.Stored();
    }
  }
  stats_.pages = index_.size();
  return RecoverParents(reader, parents);
}
Status Journal::RecoverParents(const StripeReader& reader, Parents& parents) {
  for (const auto& [key, loc] : index_) {
    auto existing = dirty_.find(key);
    const Page* current = existing == dirty_.end() ? nullptr : &existing->second;
    Page page;
    if (!current) {
      // The final index excludes superseded images. Warm the existing cache only from bytes
      // already verified during replay. Never read an old segment just to populate the cache.
      if (!loc.has_dirs && key.directory != kParentLinks && (!config_.cache_pages || reader.Buffered(loc).empty()))
        continue;
      auto s = RecoverPage(reader, key, loc, page);
      if (!s.ok()) return s;
      current = &page;
    }
    for (const auto& [pos, r] : *current) {
      if (key.directory == kParentLinks) {
        Decoder d(std::get<std::string>(r.data));
        auto parent = d.U64();
        if (!d.Done() || !ValidDirectory(parent, config_.options.shard_count) || !Sequence(pos.rank) ||
            Sequence(pos.rank) >= next_ || static_cast<uint16_t>(pos.rank) != config_.shard ||
            !parents.Insert(pos.rank, parent))
          return Corrupt();
      } else if (r.directory && !parents.Remote(r.inode) && !parents.Insert(r.inode, key.directory))
        return Corrupt();
    }
    if (current == &page) Remember(key, page);
  }
  Inode previous = 0;
  for (const auto& [key, ref] : index_) {
    if (Internal(key.directory)) continue;
    if (!ValidDirectory(key.directory, config_.options.shard_count) ||
        !Placement(key.directory, config_.options.shard_count).Contains(config_.shard))
      return Corrupt();
    if (key.directory == previous) continue;
    previous = key.directory;
    // Only a live range can seed a remote confirmation. Final deletion requires every
    // participant to prove emptiness and removes cached confirmations before release.
    if (parents.Remote(key.directory))
      parents.Remember(key.directory);
    else if (!parents.Contains(key.directory))
      return Corrupt();
  }
  // Parents can follow their children in the journal. Check every local edge once
  // after loading both directory entries and the links for remotely named directories.
  for (const auto& [id, parent] : parents.Links())
    if (!parents.Remote(parent) && !parents.Contains(parent)) return Corrupt();
  return {};
}
Status Journal::Recover(Parents& parents, PublishedPrefix expected, std::function<Status()> verify) {
  if (!config_.read_window || config_.read_window > kMaxBatch || !config_.segments || config_.segments > kMaxSegments ||
      config_.capacity < 32768 || config_.capacity > KYTESTORE_BLOB_MAX_CAPACITY_BYTES)
    return Error(KYTESTORE_INVALID_ARGUMENT);
  auto start = Micros();
  auto s = backend_.Previous(segment_);
  if (!s.ok()) return s;
  // Reject even a valid older frame boundary, before Replace can publish an empty or stale checkpoint.
  if (expected.head.low && (!segment_ || segment_->Id() != expected.head || segment_->Size() < expected.length))
    return Corrupt();
  if (segment_) {
    s = Replay(parents);
    if (s.ok() && verify) s = verify();
    if (!s.ok()) return s;
  }
  // Always create a distinct head. In-flight appends from a former owner cannot modify pinned extents.
  Materialize();
  s = Replace(true);
  // Normal rotation updates staged offsets in place. A dense pack rewrites private copies
  // instead, so none of the old staged offsets may survive that switch.
  if (s.ok() && !config_.pack_on_open)
    for (auto& [key, page] : dirty_) Remember(key, page);
  stats_.recovery_us = Micros() - start;
  dirty_.clear();
  dirty_bytes_ = 0;
  return s;
}
Status Journal::ReadPage(const PageKey& key, const Location& ref, Page& out) {
  std::string bytes;
  auto s = Source(ref.segment).Read(ref.offset, ref.bytes, bytes);
  if (!s.ok()) return s;
  return CheckPage(key, ref, bytes, out);
}
Status Journal::CheckPage(const PageKey& key, const Location& ref, std::string_view bytes, Page& out) const {
  PageKey actual;
  if (out.size() || bytes.size() != ref.bytes || !DecodePage(bytes, actual, out, ref.segment, ref.offset) ||
      actual != key || out.empty() || HasDirectories(out) != ref.has_dirs || out.size() != ref.entries)
    return Corrupt();
  if (ref.filter != NameFilter(out) || ref.payload != PayloadBytes(out)) return Corrupt();
  if (ref.payload) {
    Location actual_contents;
    actual_contents.segment = ref.segment;
    actual_contents.DescribeContents(out);
    if (actual_contents.SourcesUsed() != ref.SourcesUsed()) return Corrupt();
  }
  return ValidRecords(key, out) ? Status{} : Corrupt();
}
bool Journal::ValidRecords(const PageKey& key, const Page& page) const {
  // A stale fence can hide a run starting in the preceding leaf.
  if (key.directory == kExtents && !page.empty() && !key.low.name.empty() && key.low != page.begin()->first)
    return false;
  for (const auto& [pos, r] : page) {
    if (Internal(key.directory)) {
      if (!NumericKey(pos.name) || r.directory || !r.embedded || r.inode != key.directory) return false;
      continue;
    }
    if (r.embedded || !ValidName(pos.name)) return false;
    if (auto payload = std::get_if<Payload>(&r.data)) {
      if (payload->offset < kFixed + kItemHeader || payload->offset > config_.capacity ||
          payload->length > config_.capacity - payload->offset)
        return false;
    }
    if ((IsStriped(r.inode) && !r.directory) || !Sequence(r.inode) ||
        static_cast<uint16_t>(r.inode) >= config_.options.shard_count ||
        (static_cast<uint16_t>(r.inode) == config_.shard ? Sequence(r.inode) >= next_ : r.Size() != 0) ||
        Route(key.directory, pos.name, config_.options.shard_count) != config_.shard)
      return false;
  }
  return true;
}
void Journal::Remember(const PageKey& key, const Page& page) {
  if (!config_.cache_pages || page.empty()) return;
  cache_.Put(key, CompactPage(page));
  contents_.Trim(SpareBytes());
}
bool Journal::MayContain(Index::const_iterator it, const Position& pos) const {
  if (it == index_.end()) return false;
  // A newer logical image may have inserted this name after the base filter was written.
  if (dirty_.contains(it->first) || deltas_.contains(it->first)) return true;
  const auto bits = NameBits(pos.rank, it->second.entries);
  return (it->second.filter & bits) == bits;
}
Status Journal::View(const PageKey& key, Page& scratch, PageView& page, const Changes* prefetched) {
  if (auto it = dirty_.find(key); it != dirty_.end()) {
    page = it->second;
    return {};
  }
  // A batch can pin a snapshot of its original intervals. An earlier successful edit always
  // wins, including a split that reused this boundary. Never reach this path after Commit.
  if (prefetched) {
    if (auto it = prefetched->find(key); it != prefetched->end()) {
      page = it->second;
      return {};
    }
  }
  if (auto resident = GetPage(key, PageAccess::Demand)) {
    ++stats_.page_hits;
    page = resident;
    return {};
  }
  auto it = index_.find(key);
  if (it == index_.end()) return Corrupt();
  ++stats_.page_reads;
  ++stats_.read_calls;
  ++stats_.read_ranges;
  auto start = Micros();
  auto s = ReadPage(key, it->second, scratch);
  stats_.read_us += Micros() - start;
  if (!s.ok()) return s;
  // Return the verified scratch image even if it cannot fit in the cache.
  Remember(key, scratch);
  page = scratch;
  return {};
}

uint64_t Journal::ReserveCost(const PageKey& key, size_t bytes, size_t payload, size_t entries) const {
  // A page can require one metadata rewrite for each distinct foreign content source. Bound that
  // count without loading the page. Scale reference bytes by N to round only once across the index.
  const auto sources = std::min<size_t>({config_.segments - 1, entries, payload / (1 + kItemHeader)});
  return config_.segments * RefBytes(key, sources) + sources * (bytes + kItemHeader);
}
Status Journal::Stage(Changes changes, Edit edit, bool preview) {
  auto live = stats_.live_bytes;
  auto reserved = reservation_;
  auto dirty = dirty_bytes_;
  for (const auto& [key, page] : changes) {
    if (auto old = index_.find(key); old != index_.end()) {
      auto prev = dirty_.find(key);
      if (prev != dirty_.end()) {
        auto size = StoredBytes(key, prev->second);
        dirty -= CheckpointBytes(key, prev->second);
        live -= size;
        reserved -= ReserveCost(key, PageBytes(key, prev->second), PayloadBytes(prev->second), prev->second.size());
      } else {
        const auto& loc = old->second;
        if (auto p = deltas_.find(key); p != deltas_.end()) {
          const auto& pin = p->second;
          live -= kItemHeader + pin.bytes + pin.payload;
          reserved -= ReserveCost(key, pin.bytes, pin.payload, pin.image.size());
        } else {
          live -= loc.Stored();
          reserved -= ReserveCost(key, loc.bytes, loc.payload, loc.entries);
        }
      }
    }
    if (!page.empty()) {
      const auto bytes = PageBytes(key, page);
      const auto payload = PayloadBytes(page);
      auto size = kItemHeader + bytes + payload;
      dirty += CheckpointBytes(key, page);
      live += size;
      reserved += ReserveCost(key, bytes, payload, page.size());
    }
  }
  // The cheapest victim costs at most the sum of all move costs divided by N. Include a full
  // checkpoint reference table, pending changes, one deletion and the materialized delta pins.
  auto reserve = std::max<uint64_t>(dirty, kPageBytes + kItemHeader + PayloadLimit(config_.capacity));
  if (!Fits(live) && !Fits((reserved + live) / config_.segments + reserve + MaxDeltas() * (kPageBytes + kItemHeader)))
    return Error(KYTESTORE_NO_SPACE);
  // Never let GC turn an atomic namespace edit into a copy of old file contents.
  // Later operations in the same group inherit the restriction before staging any edits.
  const bool protect = keep_contents_ || edit == Edit::Move;
  if (protect && !CanKeepContents(changes, dirty)) return Error(KYTESTORE_NO_SPACE);
  if (preview) return {};
  keep_contents_ = protect;
  // Other requests see these edits only within the sequencer until the group commits.
  for (auto& [key, page] : changes) {
    if (page.empty())
      index_.erase(key);
    else
      index_.try_emplace(key);
    dirty_[key] = std::move(page);
  }
  reservation_ = reserved;
  dirty_bytes_ = dirty;
  stats_.live_bytes = live;
  stats_.pages = index_.size();
  return {};
}

void Journal::Materialize() {
  // A staged replacement (including a tombstone) supersedes the earlier synced delta image.
  for (const auto& [key, pin] : deltas_) {
    auto [it, missing] = dirty_.try_emplace(key);
    if (missing) pin.image.Expand(it->second);
  }
  deltas_.clear();
  delta_charge_ = 0;
  dirty_bytes_ = 0;
  for (const auto& [key, page] : dirty_)
    if (!page.empty()) dirty_bytes_ += CheckpointBytes(key, page);
}
Status Journal::Commit(uint32_t mutations, WriteGroup* data) {
  if (dirty_.empty()) return data ? data->Wait() : Status{};
  Stripe stripe(config_, next_, *segment_, inodes);
  // Compute the redo size before assigning payload offsets. The full unmodified pending strings
  // must still be available if the group needs to rotate instead of appending to the current head.
  std::map<PageKey, DeltaPlan> patches;  // Borrow only the changed records through extent assignment.
  Pins proposed(&pin_meter_);            // Move to deltas_ only after the durability barrier.
  std::vector<Record*> pending;
  // Count the physical allocations of both the index and the image. Leave
  // half the budget evictable even for an update-only workload. Keep the old
  // count limit for tiny pins, independent of the on-disk recovery bound.
  const auto budget = config_.deltas && config_.cache_pages >= 2 ? CacheBytes() / 2 : 0;
  const auto max_pins = std::min<size_t>(MaxDeltas(), CacheBytes() / 4 / 512);
  auto pins = deltas_.size();
  auto charged = delta_charge_;
  size_t encoded = 0, planned = stripe.Size();
  for (auto& [key, page] : dirty_) {
    auto base = Resident(key);
    if (auto pin = deltas_.find(key); pin != deltas_.end()) {
      --pins;
      charged -= pin->second.charge;
    }
    const auto size = PageBytes(key, page);
    planned += CollectContents(nullptr, page, pending);
    if (base && !page.empty() && pins < max_pins && charged + 512 <= budget) {
      DeltaPlan patch(*base, page);
      const auto bytes = patch.Bytes(key);
      if (bytes < size) {
        auto initial = pin_meter_.Bytes();
        auto it = proposed.emplace(key, Pinned{CompactPage::Reserve(page), 0, size, PayloadBytes(page)}).first;
        auto& pin = it->second;
        pin.charge = std::max<size_t>(512, pin_meter_.Bytes() - initial + PageCost{}(it->first, pin.image));
        if (charged + pin.charge <= budget) {
          ++pins;
          charged += pin.charge;
          encoded += bytes + kItemHeader;
          patches.emplace(key, std::move(patch));
          continue;
        }
        proposed.erase(it);
      }
    }
    planned += size + kItemHeader;
  }
  planned += encoded;
  Status s;
  const bool rotated =
      planned > kStripeBytes || planned + segment_->Size() > config_.capacity || (!keep_contents_ && ShouldRotate());
  if (rotated) {
    patches.clear();
    proposed.clear();
    Materialize();
  } else {
    stripe.Reserve(planned);
    s = WriteContents(stripe, pending);
    if (!s.ok()) return s;
    for (const auto& [key, page] : dirty_) {
      if (auto patch = patches.find(key); patch != patches.end()) {
        auto& image = proposed.at(key).image;
        const auto reserved = image.StorageBytes();
        image.Fill(page);
        if (reserved != image.StorageBytes()) return Error(KYTESTORE_INTERNAL);
        stripe.Delta(patch->second.Encode(key));
        continue;
      }
      auto loc = stripe.Add(key, page);
      if (!page.empty()) index_.at(key) = std::move(loc);
    }
    if (stripe.Size() != planned) return Error(KYTESTORE_INTERNAL);
  }
  // A crashed writer can leave a recoverable Meta Blob append even without a Sync reply. Only private
  // CPU work may overlap Data Blob publication. Check this once, before either path writes any metadata.
  if (data) {
    s = data->Wait();
    if (!s.ok()) return s;
  }
  if (rotated) {
    auto start = Micros();
    s = Replace(false);
    stats_.cleaning_us += Micros() - start;
  } else {
    auto start = Micros();
    s = stripe.Flush(*segment_, Frame::Commit);
    stats_.append_us += Micros() - start;
    if (s.ok()) {
      ++stats_.appends;
      start = Micros();
      s = segment_->Sync();
      stats_.sync_us += Micros() - start;
      if (s.ok()) {
        ++stats_.syncs;
        stats_.appended_bytes += stripe.Size();
        stats_.delta_records += patches.size();
        stats_.delta_bytes += encoded;
        stats_.storage_bytes += stripe.Size();
        // Two appends may share the last physical page of the active Blob.
        stats_.meta_physical_bytes += PhysicalBytes(segment_->Size()) - PhysicalBytes(stats_.tail_bytes);
      }
    }
  }
  // An unconfirmed group poisons this journal. A new directory must replay before service resumes.
  if (s.ok()) {
    // A successful foreground append still owns the serialized bytes here. Populate the read cache
    // only after Sync and before moving dirty pages, while pointers into the plan are valid.
    if (!rotated) {
      for (auto* record : pending) {
        const auto& ref = std::get<Payload>(record->data);
        CacheContent(ref, stripe.Contents(ref));
      }
    }
    for (auto& [key, page] : dirty_) {
      cache_.Erase(key);
      deltas_.erase(key);
    }
    deltas_.merge(proposed);
    // Pinned and ordinary pages share the configured byte budget. A small descriptor page may
    // grow on an overwrite, so make room before admitting more pages or cached file contents.
    if (!rotated) delta_charge_ = charged;
    cache_.Resize(CacheBytes() - delta_charge_);
    contents_.Trim(SpareBytes());
    for (auto& [key, page] : dirty_)
      if (!patches.contains(key)) Remember(key, page);
    stats_.delta_pages = deltas_.size();
    keep_contents_ = false;
    dirty_.clear();
    dirty_bytes_ = 0;
    stats_.mutations += mutations;
    stats_.tail_bytes = segment_->Size();
  }
  return s;
}
}  // namespace neofs
