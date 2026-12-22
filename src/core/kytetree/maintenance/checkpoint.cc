#include <chrono>

#include "engine.h"

namespace kytestore::tree::detail {
// A frozen version is immutable. Foreground edits may simultaneously install
// a newer head. Only the final manifest switch consumes the writer permit.
class Builder {
 public:
  Builder(Context& c, Generation segment) : c_(c), segment_(std::move(segment)) {}
  Status Build(const Root& snapshot, bool compact, Root& fresh) {
    fresh.lsn = snapshot.lsn;
    fresh.next = snapshot.next;
    if (compact) {
      if (auto s = Repack(snapshot, fresh); !s.ok()) return s;
    } else {
      fresh.pages.reserve(snapshot.pages.size());
      for (auto& p : snapshot.pages) {
        if (p->parts.size() > 1 + c_.options.max_deltas) {
          // Materialize at most one overflowing chain at a time. The active
          // overlay is never persisted as an extra fragment beyond the limit.
          Directory<Slot> output;
          uint64_t charge = 0;
          if (auto s = Consolidate(c_, *p, fresh.next, output, charge, true); !s.ok()) return s;
          for (auto& page : output) {
            auto leaf = std::make_shared<Leaf>(*page);
            if (auto s = Write(*leaf); !s.ok()) return s;
            fresh.pages.push_back(std::move(leaf));
          }
          continue;
        }
        if (!p->Dirty()) {
          fresh.pages.push_back(p);
          continue;
        }
        auto leaf = std::make_shared<Leaf>(*p);
        if (auto s = Write(*leaf); !s.ok()) return s;
        fresh.pages.push_back(std::move(leaf));
      }
    }
    return buffer_.empty() ? Status{} : Drain(true);
  }
  uint64_t Written() const { return offset_; }
  uint64_t delta_writes = 0;  // Count only frames from a successfully published generation.
  uint64_t delta_bytes = 0;   // Includes the encoded frame header.

 private:
  Status Drain(bool last) {
    if (auto s = c_.store->Append(*segment_, buffer_, last); !s.ok()) return s;
    offset_ += buffer_.size();
    buffer_.clear();
    return {};
  }
  Status Write(Leaf& p) {
    for (size_t i = 0; i < p.parts.size(); ++i) {
      auto& part = p.parts[i];
      if (!part.dirty) continue;
      auto data = PageFrame(*part.dirty, p.id, i != 0);
      if (i) {
        ++delta_writes;
        delta_bytes += data.size();
      }
      if (!buffer_.empty() && buffer_.size() + data.size() > c_.options.flush_bytes) {
        if (auto s = Drain(false); !s.ok()) return s;
      }
      Part ref{{}, segment_, offset_ + buffer_.size(), static_cast<uint32_t>(data.size())};
      buffer_ += data;
      // Keep hot deltas resident across flush. A failed build never exposes
      // this generation and generation IDs are not reused in this session.
      c_.cache.Keep(ref, i != 0, part.dirty);
      part = std::move(ref);
    }
    return {};
  }
  Status Repack(const Root& root, Root& fresh) {
    auto batch = std::make_shared<Image>();
    size_t used = kPageOverhead;
    auto emit = [&]() -> Status {
      auto leaf = std::make_shared<Leaf>();
      leaf->id = fresh.next++;
      if (!fresh.pages.empty()) leaf->low = batch->Key(0);
      leaf->parts.push_back({std::move(batch), {}, 0, 0});
      if (auto s = Write(*leaf); !s.ok()) return s;
      fresh.pages.push_back(std::move(leaf));
      batch = std::make_shared<Image>();
      used = kPageOverhead;
      return {};
    };
    for (auto& p : root.pages) {
      Pin rows;
      if (auto s = Materialize(c_, *p, rows); !s.ok()) return s;
      for (size_t i = 0; i < rows->Count(); ++i) {
        auto r = rows->At(i);
        if (used + Wire(r) > c_.options.page_bytes) {
          if (auto s = emit(); !s.ok()) return s;
        }
        used += Wire(r);
        batch->Append(r);
      }
    }
    if (batch->Count() || fresh.pages.empty())
      if (auto s = emit(); !s.ok()) return s;
    return {};
  }
  Context& c_;           // Shared cache and storage for the lifetime of this build.
  Generation segment_;   // One fresh immutable file for this checkpoint.
  std::string buffer_;   // Sequential flush, possibly containing many logical pages.
  uint64_t offset_ = 0;  // Already written bytes in segment_.
};

void Engine::Collect() {
  for (auto it = segments_.begin(); it != segments_.end();) {
    // A read view can outlive any number of manifest switches. Old roots
    // pin the generation directly, including during a suspended page read.
    if (it->second.expired() && context->store->Remove(it->first).ok()) {
      context->cache.Forget(it->first);
      it = segments_.erase(it);
    } else
      ++it;
  }
}

Status Engine::Checkpoint(bool compact, bool exclusive) {
  Gate::Guard maintenance(maintenance_);
  std::optional<Gate::Guard> turn;
  if (exclusive) turn.emplace(writer_);
  Snapshot frozen;
  uint64_t discard;
  {
    std::lock_guard lock(mutex_);
    if (auto s = State(); !s.ok()) return s;
    frozen = live_;
    discard = tail_;
  }
  Collect();
  if (!compact && !discard && !frozen->dirty) return {};
  compact |= segments_.size() >= context->options.max_segments;
  if (generation_ == UINT64_MAX) return {KYTESTORE_NO_SPACE, {}};
  auto gen = std::make_shared<const uint64_t>(++generation_);
  segments_[generation_] = gen;
  Builder builder(*context, gen);
  auto clean = std::make_shared<Root>();
  if (auto s = builder.Build(*frozen, compact, *clean); !s.ok()) return s;
  for (const auto& p : clean->pages) clean->footprint.Account(*p, 1);
  auto manifest = Manifest(*clean, context->options.page_bytes);
  if (!turn) turn.emplace(writer_);
  Snapshot latest;
  {
    std::lock_guard lock(mutex_);
    if (auto s = State(); !s.ok()) return s;
    latest = live_;
  }
  Snapshot updated = clean;
  if (frozen != latest) {
    // Preserve all post-freeze mutations. Reuse the flushed representation
    // only for identical leaves or base images. A matching ID is insufficient.
    updated = latest;
    if (!compact && clean->pages.size() == frozen->pages.size()) {
      auto next = std::make_shared<Root>();
      next->lsn = latest->lsn;
      next->next = latest->next;
      next->dirty = latest->dirty;
      next->pages.reserve(latest->pages.size());
      size_t j = 0;
      for (auto leaf : latest->pages) {
        while (j < frozen->pages.size() && frozen->pages[j]->low < leaf->low) ++j;
        if (j < frozen->pages.size()) {
          const auto& prior = frozen->pages[j];
          const auto& written = clean->pages[j];
          if (leaf == prior) {
            next->dirty -= leaf->Dirty();
            leaf = written;
          } else if (prior->parts.front().dirty && leaf->parts.front().dirty == prior->parts.front().dirty &&
                     written->id == leaf->id && written->parts.size() == prior->parts.size()) {
            // A post-freeze edit replaced the active delta alone. Its base
            // is byte-for-byte the image we flushed. Keep the new overlay
            // intact, but do not pin and rewrite that same base next time.
            auto edited = std::make_shared<Leaf>(*leaf);
            next->dirty -= edited->parts.front().dirty->Charge();
            edited->parts.front() = written->parts.front();
            leaf = std::move(edited);
          }
        }
        next->footprint.Account(*leaf, 1);
        next->pages.push_back(std::move(leaf));
      }
      updated = std::move(next);
    }
  }
  const auto io_start = std::chrono::steady_clock::now();
  if (auto s = context->store->Publish(manifest, discard); !s.ok()) return Unknown(s);
  auto io_us =
      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - io_start).count();
  context->Resize(updated->dirty);
  {
    std::lock_guard lock(mutex_);
    tail_ -= discard;
    stats_.publish_us += io_us;
    stats_.wal_suffix_bytes += tail_;
    anchor_ = clean;
    live_ = updated;
    stats_.checkpoint_lsn = clean->lsn;
    stats_.page_bytes += builder.Written();
    stats_.delta_writes += builder.delta_writes;
    stats_.delta_bytes += builder.delta_bytes;
    stats_.manifest_bytes += manifest.size();
    ++stats_.checkpoints;
  }
  if (compact && frozen->pages.size() > clean->pages.size())
    context->counters.merges += frozen->pages.size() - clean->pages.size();
  turn.reset();
  frozen.reset();
  latest.reset();
  Collect();
  return {};
}

Status Engine::Recover() {
  std::string manifest, wal;
  std::vector<uint64_t> ids;
  if (auto s = context->store->Load(manifest, wal, ids); !s.ok()) return s;
  for (auto id : ids) {
    generation_ = std::max(id, generation_);
    segments_.try_emplace(id);
  }
  auto initial = std::make_shared<Root>();
  if (manifest.empty()) {
    auto first = std::make_shared<Leaf>();
    first->id = 1;
    first->parts.push_back({std::make_shared<Image>(), {}, 0, 0});
    initial->dirty = first->Dirty();
    initial->pages.push_back(std::move(first));
  } else if (auto s = DecodeManifest(manifest, context->options.page_bytes, segments_, *initial); !s.ok())
    return s;
  stats_.checkpoint_lsn = initial->lsn;
  for (const auto& p : initial->pages) initial->footprint.Account(*p, 1);
  anchor_ = live_ = std::move(initial);
  std::string_view input = wal;
  uint64_t previous = 0;
  Rows edits;
  if (manifest.empty() && wal.empty()) return Checkpoint(false, true);
  while (!input.empty()) {
    uint64_t lsn = 0;
    bool torn = false;
    const size_t before = input.size();
    if (auto s = NextBatch(input, lsn, edits, torn); !s.ok()) return s;
    if (torn) {
      if (auto s = context->store->TrimTail(tail_); !s.ok()) return s;
      break;
    }
    if (previous && lsn != previous + 1) return Corrupt();
    previous = lsn;
    tail_ += before - input.size();
    if (lsn <= live_->lsn) continue;
    if (lsn != live_->lsn + 1) return Corrupt();
    for (auto& r : edits)
      if (Wire(r) > context->options.page_bytes - kPageOverhead) return Corrupt();
    Snapshot next;
    if (auto s = Apply(*context, live_, edits, next); !s.ok()) return s;
    live_ = std::move(next);
    ++stats_.replayed;
    // A smaller replacement owner may flush some replayed prefixes before
    // finishing recovery. Publish preserves the exact unconsumed WAL suffix.
    if (live_->dirty >= context->options.memory_bytes / 2) {
      if (auto s = Checkpoint(false, true); !s.ok()) return s;
    }
  }
  context->Resize(live_->dirty);
  Collect();
  return {};
}
}  // namespace kytestore::tree::detail
