#include "follower/follower.h"

#include <algorithm>
#include <utility>

namespace kytestore::kitecache {
Follower::Follower(const FollowerOptions& options, Metrics& metrics, Inspect inspect, Open open, Clock now)
    : options_(options),
      metrics_(metrics),
      inspect_(std::move(inspect)),
      open_(std::move(open)),
      now_(std::move(now)) {}

bool Follower::Fresh(uint64_t checked) const {
  const auto now = now_();
  return now != UINT64_MAX && now >= checked && now - checked < options_.max_staleness_ms;
}

// The head check is not a pin. A concurrent publication can retire this directory
// before RocksDB opens it. Retry once only if the pointer has actually moved.
kytestore_status_t Follower::OpenCurrent(uint32_t bucket, BlobId& head, uint64_t& started,
                                         std::shared_ptr<const View>& next) {
  auto code = open_(bucket, head, next).code;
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
// The old DB can serve concurrent callers only up to its own deadline. Swap a complete replacement at once.
void Follower::Install(uint32_t bucket, const Entry& slot, BlobId head, uint64_t started, kytestore_status_t code) {
  std::shared_ptr<const View> next, retired;
  if (code == KYTESTORE_OK && (head.low == 0) != (head.high == 0)) code = KYTESTORE_CORRUPTION;
  std::unique_lock lock(mutex_);
  const bool changed =
      code == KYTESTORE_OK && (!slot->ready || slot->head.high != head.high || slot->head.low != head.low);
  if (changed && head.low) {
    lock.unlock();
    try {
      code = OpenCurrent(bucket, head, started, next);
      if (code == KYTESTORE_OK && !next) code = KYTESTORE_PROTOCOL_ERROR;
    } catch (const std::bad_alloc&) {
      code = KYTESTORE_OUT_OF_MEMORY;
    } catch (...) {
      code = KYTESTORE_UNAVAILABLE;
    }
    lock.lock();
  }
  if (code == KYTESTORE_OK && !Fresh(started)) code = KYTESTORE_DEADLINE_EXCEEDED;
  if (code == KYTESTORE_OK) {
    if (changed) slot->view.swap(next);
    slot->head = head;
    slot->checked = started;
    slot->ready = true;

  } else {
    // A failed lookup leaves the previous confirmation intact. If the head actually changed,
    // do not fall back to the superseded files when the new view cannot be opened.
    if (changed) {
      slot->ready = false;
      retired.swap(slot->view);
    }
  }
  ++slot->revision;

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
  std::lock_guard lock(mutex_);
  const auto it = slots_.find(id);
  if (it == slots_.end()) {
    // Admission is a hint only. No lookup, open, peer RPC, or wait for the maintenance thread.
    if (wanted_.size() < options_.max_open_buckets) wanted_.insert(id);
    return {KYTESTORE_UNAVAILABLE, "follower bucket not resident"};
  }
  pin.slot = it->second;
  pin.slot->used = ++use_;
  if (!pin.slot->ready || !Fresh(pin.slot->checked)) return {KYTESTORE_UNAVAILABLE, "no confirmed follower view"};
  pin.view = pin.slot->view;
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
  if (s.code == KYTESTORE_INVALID_ARGUMENT || s.code == KYTESTORE_OUT_OF_MEMORY) return s;
  // Reclaimed files invalidate only this view. A racing replacement must stay readable.
  std::lock_guard lock(mutex_);
  if (pin.slot->view == pin.view) {
    pin.slot->view.reset();
    ++pin.slot->revision;
    pin.slot->ready = false;
  }
  return {KYTESTORE_UNAVAILABLE, "follower file read failed", s.code};
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

void Follower::Schedule(const std::atomic<bool>& stopping, uint32_t count, const Subscription& subscribed) {
  const auto limit = options_.max_open_buckets;
  std::vector<Entry> retired;  // Close old RocksDB instances after releasing the catalog lock.
  {
    std::lock_guard lock(mutex_);
    for (auto it = slots_.begin(); it != slots_.end();) {
      if (!subscribed || subscribed(it->first)) {
        ++it;
        continue;
      }
      retired.push_back(std::move(it->second));
      it = slots_.erase(it);
    }
    for (auto id : wanted_) {
      if ((subscribed && !subscribed(id)) || slots_.contains(id)) continue;
      if (slots_.size() >= limit) {
        auto oldest = slots_.end();
        for (auto it = slots_.begin(); it != slots_.end(); ++it) {
          if (it->second.use_count() == 1 && (oldest == slots_.end() || it->second->used < oldest->second->used))
            oldest = it;
        }
        if (oldest == slots_.end()) break;
        retired.push_back(std::move(oldest->second));
        slots_.erase(oldest);
      }
      auto slot = std::make_shared<Slot>();
      slot->used = ++use_;
      slots_.emplace(id, std::move(slot));
    }
    wanted_.clear();
    if (slots_.size() >= limit) return;
  }
  // Walk the assignment without holding the reader lock. A sparse subscription may span many buckets.
  for (uint32_t id = 0; id < count && !stopping; ++id) {
    if (subscribed && !subscribed(id)) continue;
    std::lock_guard lock(mutex_);
    if (!slots_.contains(id)) slots_.emplace(id, std::make_shared<Slot>());
    if (slots_.size() >= limit) break;
  }
}

void Follower::Refresh(const std::atomic<bool>& stopping, uint32_t count, const Subscription& subscribed) {
  if (stopping) return;
  Schedule(stopping, count, subscribed);
  struct Check {
    Entry slot;         // Resident throughout this maintenance pass.
    uint64_t revision;  // The response is usable only if this slot has not advanced during the lookup.
  };
  std::vector<uint64_t> ids;
  std::vector<Check> checks;
  const auto limit = std::min<uint32_t>(options_.max_open_buckets, KYTESTORE_LEASE_HEAD_BATCH_MAX);
  ids.reserve(limit);
  checks.reserve(limit);
  bool more = true;
  uint32_t after = 0;
  while (more && !stopping) {
    ids.clear();
    checks.clear();
    {
      std::lock_guard lock(mutex_);
      auto it = slots_.lower_bound(after);
      for (; it != slots_.end() && ids.size() < limit; ++it) {
        const auto& slot = it->second;

        ids.push_back(it->first);
        checks.push_back({slot, slot->revision});
      }
      more = it != slots_.end();
      if (more) after = it->first;
    }
    if (ids.empty()) continue;
    const auto started = now_();
    std::vector<BlobId> heads;
    auto code = Lookup(ids, heads, started);
    // Confirm unchanged and empty heads first. A slow replacement must not delay those confirmations.
    for (bool open : {false, true}) {
      for (size_t i = 0; i < ids.size(); ++i) {
        if (stopping) return;
        const auto head = code == KYTESTORE_OK ? heads[i] : BlobId{};
        const auto& slot = checks[i].slot;
        {
          std::lock_guard lock(mutex_);
          if (slot->revision != checks[i].revision) continue;
          const bool needs_open =
              head.low && (!slot->ready || slot->head.high != head.high || slot->head.low != head.low);
          if (open != needs_open) continue;
        }
        const auto status = open && !Fresh(started) ? KYTESTORE_DEADLINE_EXCEEDED : code;
        Install(static_cast<uint32_t>(ids[i]), slot, head, started, status);
      }
    }
  }
}

FollowerStats Follower::Stats() const {
  FollowerStats stats;
  metrics_.FollowerCounters(stats.changed, stats.unchanged, stats.errors, stats.fallbacks);
  std::lock_guard lock(mutex_);
  const auto now = now_();
  for (const auto& [id, slot] : slots_) {
    if (!slot->ready) continue;
    ++stats.views;
    if (now >= slot->checked) stats.oldest_check_age_ms = std::max(stats.oldest_check_age_ms, now - slot->checked);
  }
  return stats;
}
}  // namespace kytestore::kitecache
