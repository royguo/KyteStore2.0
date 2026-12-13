#include "follower/follower.h"

#include <algorithm>
#include <utility>

namespace kytestore::kitecache {
Follower::Follower(const FollowerOptions& options, std::vector<uint32_t> buckets, Metrics& metrics, Inspect inspect,
                   Open open, Clock now)
    : options_(options),
      metrics_(metrics),
      inspect_(std::move(inspect)),
      open_(std::move(open)),
      now_(std::move(now)),
      slots_(buckets.size()) {
  std::sort(buckets.begin(), buckets.end());
  for (size_t i = 0; i < buckets.size(); ++i) slots_[i].bucket = buckets[i];
}

bool Follower::Fresh(uint64_t checked) const {
  const auto now = now_();
  return now != UINT64_MAX && now >= checked && now - checked < options_.max_staleness_ms;
}

// The head check is not a pin. A concurrent publication can retire this directory
// before RocksDB opens it. Retry once only if the pointer has actually moved.
kytestore_status_t Follower::OpenCurrent(uint32_t bucket, BlobId& head, uint64_t& started,
                                         std::shared_ptr<View>& next) {
  auto code = next ? next->CatchUp(head).code : KYTESTORE_OK;
  if (!next || code == KYTESTORE_CONFLICT) {
    next.reset();
    code = open_(bucket, head, next).code;
  }
  if (code != KYTESTORE_IO_ERROR && code != KYTESTORE_NOT_FOUND) return code;
  if (!Fresh(started)) return KYTESTORE_DEADLINE_EXCEEDED;
  const auto rechecked = now_();
  std::vector<BlobId> heads;
  const auto status = Lookup({bucket}, heads, rechecked);
  if (status != KYTESTORE_OK) return status;
  if (head.high == heads.front().high && head.low == heads.front().low) return code;
  // Published slots retain the last nonzero pointer across writer changes.
  if (!heads.front().low || !heads.front().high) return KYTESTORE_CORRUPTION;
  if (!Fresh(rechecked)) return KYTESTORE_DEADLINE_EXCEEDED;
  metrics_.Log(Metrics::Event::kHeadReplaced, code, Metrics::Clock::now(), bucket);
  head = heads.front();
  started = rechecked;
  next.reset();
  return open_(bucket, head, next).code;
}

// A slow backend must not turn a directory check, an open or a block read into an unbounded stale hit.
// A reader can still invalidate a file while the worker fetches a new directory. Never reinstall that DB.
void Follower::Install(Slot& slot, BlobId head, uint64_t started, kytestore_status_t code) {
  std::shared_ptr<View> next, retired;
  if (code == KYTESTORE_OK && (head.low == 0) != (head.high == 0)) code = KYTESTORE_CORRUPTION;
  std::unique_lock lock(mutex_);
  const bool changed =
      code == KYTESTORE_OK && (!slot.ready || slot.head.high != head.high || slot.head.low != head.low);
  if (changed && head.low) {
    const auto revision = slot.revision;
    next = slot.view;
    lock.unlock();
    try {
      code = OpenCurrent(slot.bucket, head, started, next);
      if (code == KYTESTORE_OK && !next) code = KYTESTORE_PROTOCOL_ERROR;
    } catch (const std::bad_alloc&) {
      code = KYTESTORE_OUT_OF_MEMORY;
    } catch (...) {
      code = KYTESTORE_UNAVAILABLE;
    }
    lock.lock();
    if (revision != slot.revision) code = KYTESTORE_UNAVAILABLE;
  }
  if (code == KYTESTORE_OK && !Fresh(started)) code = KYTESTORE_DEADLINE_EXCEEDED;
  if (code == KYTESTORE_OK) {
    if (changed) slot.view.swap(next);
    slot.head = head;
    slot.checked = started;
    slot.ready = true;
  } else {
    // A failed lookup leaves the previous confirmation intact. If the head actually changed,
    // do not fall back to the superseded files when the new view cannot be opened.
    if (changed) {
      slot.ready = false;
      retired.swap(slot.view);
    }
  }
  ++slot.revision;

  lock.unlock();

  metrics_.Refreshed(changed, code);
}

kytestore_status_t Follower::Lookup(const std::vector<uint64_t>& ids, std::vector<BlobId>& heads,
                                    uint64_t started) const try {
  if (started == UINT64_MAX) return KYTESTORE_UNAVAILABLE;
  const auto code = inspect_(ids, heads).code;
  if (code == KYTESTORE_OK && heads.size() != ids.size()) return KYTESTORE_PROTOCOL_ERROR;
  return code;
} catch (const std::bad_alloc&) {
  return KYTESTORE_OUT_OF_MEMORY;
} catch (...) {
  return KYTESTORE_UNAVAILABLE;
}

Status Follower::Acquire(uint32_t id, Pin& pin) {
  const auto it = std::lower_bound(slots_.begin(), slots_.end(), id,
                                   [](const Slot& slot, uint32_t bucket) { return slot.bucket < bucket; });
  if (it == slots_.end() || it->bucket != id) return {KYTESTORE_UNAVAILABLE, "bucket outside reader shard_ids"};
  std::lock_guard lock(mutex_);
  pin.slot = &*it;
  if (!pin.slot->ready || !Fresh(pin.slot->checked)) return {KYTESTORE_UNAVAILABLE, "no confirmed follower view"};
  pin.view = pin.slot->view;
  pin.head = pin.slot->head;
  pin.checked = pin.slot->checked;
  return {};
}

Status Follower::Read(uint32_t id, const Request& request, std::string& result) try {
  if (!request.ReadOnly()) return {KYTESTORE_UNSUPPORTED};
  Pin pin;
  auto s = Acquire(id, pin);
  if (!s.ok()) return s;
  std::string value;
  if (request.op == Operation::Exist) {
    bool found = false;
    if (pin.view) s = pin.view->Exist(request.key, found);
    if (s.ok()) value = found ? "1" : "0";
  } else {
    s = pin.view ? pin.view->Get(request.key, value) : Status{KYTESTORE_NOT_FOUND};
  }
  if (s.ok() || s.code == KYTESTORE_NOT_FOUND) {
    if (!Fresh(pin.checked)) return {KYTESTORE_UNAVAILABLE, "follower view expired during read"};
    if (s.ok()) result.swap(value);
    return s;
  }
  if (s.code == KYTESTORE_INVALID_ARGUMENT || s.code == KYTESTORE_OUT_OF_MEMORY || s.code == KYTESTORE_BUSY) return s;
  // Reclaimed files invalidate only this view. A racing replacement must stay readable.
  std::lock_guard lock(mutex_);
  if (pin.slot->view == pin.view && pin.head.high == pin.slot->head.high && pin.head.low == pin.slot->head.low) {
    pin.slot->view.reset();
    ++pin.slot->revision;
    pin.slot->ready = false;
  }
  return {KYTESTORE_UNAVAILABLE, "follower file read failed", s.code};
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

void Follower::Refresh(const std::atomic<bool>& stopping) {
  if (stopping || slots_.empty()) return;
  const size_t limit = std::min<size_t>(slots_.size(), KYTESTORE_LEASE_HEAD_BATCH_MAX);
  std::vector<uint64_t> ids, revisions;
  ids.reserve(limit);
  revisions.reserve(limit);
  for (size_t first = 0; first < slots_.size() && !stopping; first += limit) {
    const size_t count = std::min(limit, slots_.size() - first);
    ids.clear();
    revisions.clear();
    {
      std::lock_guard lock(mutex_);
      for (size_t i = first; i < first + count; ++i) {
        ids.push_back(slots_[i].bucket);
        revisions.push_back(slots_[i].revision);
      }
    }
    const auto started = now_();
    std::vector<BlobId> heads;
    auto code = Lookup(ids, heads, started);
    // Confirm unchanged and empty heads first. A slow replacement must not delay those confirmations.
    for (bool open : {false, true}) {
      for (size_t i = 0; i < ids.size(); ++i) {
        if (stopping) return;
        const auto head = code == KYTESTORE_OK ? heads[i] : BlobId{};
        auto& slot = slots_[first + i];
        {
          std::lock_guard lock(mutex_);
          // A foreground read can invalidate a file while the head lookup is in flight.
          if (slot.revision != revisions[i]) continue;
          const bool needs_open = head.low && (!slot.ready || slot.head.high != head.high || slot.head.low != head.low);
          if (open != needs_open) continue;
        }
        const auto status = open && !Fresh(started) ? KYTESTORE_DEADLINE_EXCEEDED : code;
        Install(slot, head, started, status);
      }
    }
  }
}

FollowerStats Follower::Stats() const {
  FollowerStats stats;
  metrics_.FollowerCounters(stats.changed, stats.unchanged, stats.errors, stats.fallbacks);
  std::lock_guard lock(mutex_);
  const auto now = now_();
  for (const auto& slot : slots_) {
    if (!slot.ready) continue;
    ++stats.views;
    if (now >= slot.checked) stats.oldest_check_age_ms = std::max(stats.oldest_check_age_ms, now - slot.checked);
  }
  return stats;
}
}  // namespace kytestore::kitecache
