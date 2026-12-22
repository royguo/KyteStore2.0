#include <folly/container/small_vector.h>

#include <algorithm>
#include <array>

#include "gc/policy.h"
#include "journal.h"
#include "storage/usage.h"

namespace neofs::test {
bool RawJournal::Fits(uint64_t bytes) const {
  // Every non-final frame is full except for less than one maximum-sized item.
  constexpr size_t payload = kStripeBytes - kFixed - kPageBytes - kItemHeader - kMaxPagePayload;
  return bytes + (bytes / payload + 1) * kFixed <= config_.capacity;
}
bool RawJournal::ShouldRotate() const { return gc::Rotate(segment_->Size(), stats_.live_bytes, index_.size()); }
// Most groups append directly. A conservative bound covers full images and tombstones.
// Only an imminent rollover needs to inspect the reference table.
bool RawJournal::CanKeepContents(const Changes& changes, uint64_t dirty) const {
  const auto tail = std::min<uint64_t>(kStripeBytes, config_.capacity - segment_->Size());
  constexpr size_t max_tombstone = kItemHeader + 8 + 1 + kNameLimit + 2;
  if (kFixed + dirty + (changes.size() + dirty_.size()) * max_tombstone <= tail) return true;
  size_t frame = kFixed + dirty;
  auto tombstone = [&](const PageKey& key, const Page& page) {
    if (page.empty()) frame += kItemHeader + PageBytes(key, page);
  };
  for (const auto& [key, page] : dirty_)
    if (!changes.contains(key)) tombstone(key, page);
  for (const auto& [key, page] : changes) tombstone(key, page);
  if (frame <= tail) return true;

  // Reserve a fresh checkpoint without retiring any referenced segment. Materialized
  // delta images are metadata only. Their extents may reside in different segments.
  std::set<SegmentId> kept;
  auto remember = [&](const Page& page) {
    for (const auto& [pos, row] : page)
      if (auto ref = std::get_if<Payload>(&row.data)) kept.insert(ref->segment);
  };
  for (const auto& [key, page] : changes) remember(page);
  auto projected = dirty;
  for (const auto& [key, loc] : index_) {
    if (changes.contains(key)) continue;
    if (auto it = dirty_.find(key); it != dirty_.end()) {
      remember(it->second);
    } else if (auto pin = deltas_.find(key); pin != deltas_.end()) {
      Page expanded;
      pin->second.image.Expand(expanded);
      remember(expanded);
      projected += kItemHeader + pin->second.bytes;
    } else {
      projected += RefBytes(key, loc.SourcesUsed().size());
      kept.insert(loc.segment);
      for (auto [id, bytes] : loc.SourcesUsed()) kept.insert(id);
    }
  }
  return kept.size() < config_.segments && Fits(projected);
}

std::set<SegmentId> RawJournal::Retain(uint64_t& sparse) const {
  std::map<SegmentId, gc::MetaSegment> usage;
  uint64_t projected = dirty_bytes_;
  for (const auto& [key, loc] : index_) {
    if (auto staged = dirty_.find(key); staged != dirty_.end()) {
      // The old image is obsolete, but an unchanged file can be the only user of its source.
      // Its replacement image is already reserved, so charge just the file if the source moves.
      for (const auto& [position, record] : staged->second) {
        if (const auto* ref = std::get_if<Payload>(&record.data)) {
          auto& source = usage[ref->segment];
          source.live += ref->length + kItemHeader;
          source.move += ref->length + kItemHeader;
          ++source.pages;
        }
      }
      continue;
    }
    const auto image = kItemHeader + loc.bytes;
    auto& owner = usage[loc.segment];
    owner.live += image + loc.LocalBytes();
    owner.move += image + loc.LocalBytes();
    ++owner.pages;
    projected += RefBytes(key, loc.SourcesUsed().size());
    for (const auto& [id, size] : loc.SourcesUsed()) {
      auto& source = usage[id];
      source.live += size;
      source.move += size + image;
      ++source.pages;
    }
  }
  for (auto& [id, u] : usage) u.size = Source(id).Size();
  auto plan =
      gc::Retain(usage, projected, config_.segments, keep_contents_, [this](uint64_t bytes) { return Fits(bytes); });
  sparse = plan.sparse;
  return std::move(plan.keep);
}
Status RawJournal::BuildCheckpoint(Segment& fresh, const std::set<SegmentId>& keep) {
  Stripe stripe(config_, next_, fresh, inodes);
  // Adjacent payloads can belong to unrelated hash leaves. Plan these leaves together and
  // allocate all relocated contents before writing the corresponding page images. Staged
  // pages survive commit, while decoded victim pages are owned only until the next flush.
  // space() drains before the next block member would exceed kMaxBatch. Each decoded page
  // has one block entry, so the inline storage keeps borrowed Page pointers stable until drain.
  folly::small_vector<Page, kMaxBatch, folly::small_vector_policy::policy_in_situ_only<true>> decoded;
  std::vector<std::pair<Index::iterator, Page*>> block;
  size_t deferred = 0;
  auto drain = [&]() -> Status {
    if (block.empty()) return {};
    const size_t expected = stripe.Size() + deferred;
    std::vector<Record*> pending;
    for (const auto& entry : block) CollectContents(&keep, *entry.second, pending);
    auto s = WriteContents(stripe, pending);
    if (!s.ok()) return s;
    for (const auto& [it, page] : block) it->second = stripe.Add(it->first, *page);
    if (stripe.Size() != expected) return Error(KYTESTORE_INTERNAL);
    block.clear();
    decoded.clear();
    deferred = 0;
    return {};
  };
  auto space = [&](size_t bytes) {
    if (block.size() == kMaxBatch || stripe.Size() + deferred + bytes > kStripeBytes) {
      auto s = drain();
      if (!s.ok()) return s;
    }
    if (stripe.Size() + bytes > kStripeBytes) {
      auto s = stripe.Flush(fresh, Frame::Part);
      if (!s.ok()) return s;
      stripe = Stripe(config_, next_, fresh, inodes);
    }
    return fresh.Size() + stripe.Size() + deferred + bytes <= config_.capacity ? Status{} : Error(KYTESTORE_NO_SPACE);
  };
  std::vector<Index::iterator> victims;
  for (auto it = index_.begin(); it != index_.end(); ++it) {
    auto& [key, loc] = *it;
    if (auto staged = dirty_.find(key); staged != dirty_.end()) {
      auto moving = CheckpointBytes(key, staged->second, &keep);
      auto s = space(moving);
      if (!s.ok()) return s;
      block.emplace_back(it, &staged->second);
      deferred += moving;
    } else if (!loc.MovingBytes(keep)) {
      auto s = space(RefBytes(key, loc.SourcesUsed().size()));
      if (!s.ok()) return s;
      stripe.Reference(key, loc);
    } else
      victims.push_back(it);
  }
  // Copy only live extents from the victim. Coalesce at most 4 KiB gaps and bound readahead to 1 MiB.
  std::sort(victims.begin(), victims.end(), [](auto a, auto b) {
    if (a->second.segment != b->second.segment) return a->second.segment < b->second.segment;
    return a->second.offset < b->second.offset;
  });
  for (size_t i = 0; i < victims.size();) {
    const auto& first = victims[i]->second;
    const auto start = first.offset;
    auto end = first.offset + first.bytes;
    auto until = i + 1;
    while (until < victims.size()) {
      const auto& next = victims[until]->second;
      if (next.segment != first.segment || next.offset > end + 4096 ||
          next.offset + next.bytes > first.offset + kStripeBytes)
        break;
      if (next.offset < end) return Corrupt();
      end = next.offset + next.bytes;
      ++until;
    }
    std::string window;
    auto s = Source(first.segment).Read(first.offset, end - first.offset, window);
    if (!s.ok()) return s;
    if (window.size() != end - first.offset) return Corrupt();
    stats_.relocation_read_bytes += window.size();
    for (; i < until; i++) {
      auto& loc = victims[i]->second;
      auto image = std::string_view(window).substr(loc.offset - start, loc.bytes);
      const auto moving = loc.MovingBytes(keep);
      s = space(moving);
      if (!s.ok()) return s;
      stats_.relocated_bytes += moving - kItemHeader;
      if (loc.payload) {
        const auto& key = victims[i]->first;
        auto& page = decoded.emplace_back();
        s = CheckPage(key, loc, image, page);
        if (!s.ok()) return s;
        block.emplace_back(victims[i], &page);
        deferred += moving;
        cache_.Erase(key);
      } else {
        loc = stripe.Add(image, loc.has_dirs, loc.entries, loc.filter);
      }
    }
  }
  auto s = drain();
  return s.ok() ? stripe.Flush(fresh, Frame::Last) : s;
}
// A bulk ingestion can leave neighboring directory ranges scattered over many append groups.
// This optional maintenance pass rewrites them in cursor order and bounds RAM to a read window
// plus one stripe. The old published set remains authoritative until the final fenced switch.
Status RawJournal::PackCheckpoint(Segment& fresh) {
  // Place all contents at the front of each frame. Metadata ranges then remain sequential for ListFiles.
  Changes block;
  size_t planned = kFixed;
  auto flush = [&](Frame kind) -> Status {
    Stripe stripe(config_, next_, fresh, inodes);
    stripe.Reserve(planned);
    std::vector<Record*> pending;
    const std::set<SegmentId> none;
    for (auto& [key, page] : block) CollectContents(&none, page, pending);
    auto s = WriteContents(stripe, pending);
    if (!s.ok()) return s;
    for (const auto& [key, page] : block) index_.at(key) = stripe.Add(key, page);
    if (stripe.Size() != planned) return Error(KYTESTORE_INTERNAL);
    block.clear();
    planned = kFixed;
    return stripe.Flush(fresh, kind);
  };
  auto it = index_.cbegin();
  while (it != index_.cend()) {
    std::array<Index::const_iterator, kMaxBatch> keys;
    size_t count = 0;
    do {
      keys[count++] = it++;
    } while (it != index_.cend() && count < config_.read_window);
    Status written;
    auto read = Visit(
        {keys.data(), count},
        [&](const PageKey& key, PageView view) {
          if (!written.ok()) return;
          Page scratch;
          const auto& page = view.Rows(scratch);
          const auto size = StoredBytes(key, page);
          if (planned + size > kStripeBytes) {
            written = flush(Frame::Part);
            if (!written.ok()) return;
          }
          if (!dirty_.contains(key)) stats_.relocation_read_bytes += index_.at(key).bytes;
          block.emplace_hint(block.end(), key, page);
          planned += size;
          stats_.relocated_bytes += size - kItemHeader;
        },
        PageAccess::Scan);
    if (!read.ok()) return read;
    if (!written.ok()) return written;
  }
  return flush(Frame::Last);
}
Status RawJournal::Checkpoint() {
  if (!dirty_.empty()) return Error(KYTESTORE_BUSY);
  Materialize();
  auto s = Replace(false);
  if (s.ok()) {
    for (auto& [key, page] : dirty_) {
      cache_.Erase(key);
      Remember(key, page);
    }
    dirty_.clear();
    dirty_bytes_ = 0;
    stats_.delta_pages = 0;
    stats_.tail_bytes = segment_->Size();
  }
  return s;
}
Status RawJournal::Replace(bool startup) {
  // A single head authorizes retirement in both streams. Read the final catalog,
  // including staged edits and materialized redo, before mutating page offsets.
  CatalogDelta recovered;
  std::set<SegmentId> data;
  if (startup) {
    // Restore reachability BEFORE publishing the replacement head. A newly
    // issued stream can contain acknowledged bytes but no catalog entry yet.
    for (auto it = index_.lower_bound({kWritingBlobs, {}}); it != index_.end() && it->first.directory == kWritingBlobs;
         ++it) {
      Page scratch;
      PageView view;
      auto s = View(it->first, scratch, view);
      if (!s.ok()) return s;
      for (auto& [key, row] : view.Rows(scratch)) {
        if (!NumericKey(key.name) || !row.embedded || row.inode != kWritingBlobs) return Corrupt();
        SegmentId id{NumberAt(key.name, 9), key.rank};
        Decoder d(std::get<std::string>(row.data));
        const auto peer = d.U64();
        if (!id.high || !id.low || !peer || !d.Done() || blobs.writing.size() >= DataBlobManager::kMaxWriting)
          return Corrupt();
        DataBlobManager::Grant grant{peer, 0, 0, 0, 0};
        grant.durable = grant.draining = grant.resumable = true;
        if (!blobs.writing.emplace(id, std::move(grant)).second) return Corrupt();
      }
    }
  }
  for (auto it = index_.lower_bound({kDataCatalog, {}}); it != index_.end() && it->first.directory == kDataCatalog;
       ++it) {
    Page scratch;
    PageView view;
    auto status = View(it->first, scratch, view);
    if (!status.ok()) return status;
    for (const auto& [pos, rec] : view.Rows(scratch)) {
      if (!NumericKey(pos.name) || !rec.embedded || (startup && !recovered.Account(rec, 1, backend_))) return Corrupt();
      auto id = SegmentId{NumberAt(pos.name, 9), pos.rank};
      if (!id.low || !id.high || !data.insert(id).second) return Corrupt();
      if (startup) {
        auto writing = blobs.writing.find(id);
        if (writing == blobs.writing.end()) continue;
        UsageRecord u;
        if (!u.Decode(std::get<std::string>(rec.data)) || u.end > config_.capacity ||
            u.end % (kDataHeader + kMaxFileBytes))
          return Corrupt();
        writing->second.end = u.end;
      }
    }
  }
  if (startup) {
    for (auto it = index_.lower_bound({kRetiredFiles, {}}); it != index_.end() && it->first.directory == kRetiredFiles;
         ++it)
      recovered.retired += Entries(it);
    recovered.Apply(stats_);
  }
  const bool pack = startup && config_.pack_on_open;
  if (pack && !Fits(stats_.live_bytes)) return Error(KYTESTORE_NO_SPACE);
  uint64_t previous = segment_ ? segment_->Size() : 0;
  for (const auto& [id, sealed] : sealed_) previous += sealed->Size();
  uint64_t sparse = 0;
  auto keep = pack ? std::set<SegmentId>{} : Retain(sparse);
  if (keep_contents_ && keep.size() >= config_.segments) return Error(KYTESTORE_NO_SPACE);
  std::unique_ptr<Segment> fresh;
  auto s = backend_.Create(fresh);
  if (!s.ok()) return s;
  s = pack ? PackCheckpoint(*fresh) : BuildCheckpoint(*fresh, keep);
  if (pack) {
    // Visit may have cached the old offsets. These pages now point into the replacement Blob.
    cache_.Clear();
  }
  if (!s.ok()) return s;
  // Rewriting a dependent page may remove the last reference to its previous image.
  // Publish the exact post-copy closure, never the candidate set used to plan copying.
  std::set<SegmentId> reachable;
  for (const auto& [key, loc] : index_) {
    if (loc.segment != fresh->Id()) reachable.insert(loc.segment);
    for (const auto& [id, bytes] : loc.SourcesUsed()) reachable.insert(id);
  }
  if (!std::includes(keep.begin(), keep.end(), reachable.begin(), reachable.end())) return Corrupt();
  keep = std::move(reachable);
  s = fresh->Sync();
  if (!s.ok()) return s;
  // Publish can immediately unlink the previous head. Leaving our own writer open would force
  // MS to fence it on the shard's critical path. Closing preserves the synced old head even
  // if publication fails. The sequencer stops on that error and recovery opens a new writer.
  if (segment_) segment_->Freeze();
  data.insert(keep.begin(), keep.end());
  blobs.Retain(data);
  s = backend_.Publish(*fresh, data);
  if (!s.ok()) return s;
  // Only the confirmed head authorizes reclamation. Future accesses use the pinned page offsets exclusively.
  if (segment_ && keep.contains(segment_->Id())) {
    const auto id = segment_->Id();
    sealed_.emplace(id, std::move(segment_));
  }
  std::erase_if(sealed_, [&](const auto& pair) { return !keep.contains(pair.first); });
  contents_.Trim(0);
  segment_ = std::move(fresh);
  stats_.tail_bytes = stats_.checkpoint_bytes = segment_->Size();
  stats_.segments = 1 + sealed_.size();
  stats_.storage_bytes = segment_->Size();
  stats_.meta_physical_bytes = PhysicalBytes(segment_->Size());
  for (const auto& [id, other] : sealed_) {
    stats_.storage_bytes += other->Size();
    stats_.meta_physical_bytes += PhysicalBytes(other->Size());
  }
  const auto sweep = backend_.Sweeps();
  stats_.gc_sweep_unlinks = sweep.unlinks;
  stats_.gc_sweep_errors = sweep.errors;
  stats_.sparse_segments += sparse;
  if (previous > stats_.storage_bytes) stats_.reclaimed_bytes += previous - stats_.storage_bytes;
  if (!startup) {
    ++stats_.collections;
    stats_.copied_bytes += segment_->Size();
  }
  return {};
}
}  // namespace neofs::test
