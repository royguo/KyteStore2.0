#include "bucket/publisher.h"

#include <rocksdb/listener.h>

#include <atomic>

#include "bucket/recovery.h"

namespace kytestore::kitecache {
class Publisher::Events final : public engine::EventListener {
 public:
  explicit Events(const BucketResources& resources) : compactions_(resources.compactions) {}

  void OnFlushCompleted(engine::DB*, const engine::FlushJobInfo& info) override {
    if (info.flush_reason != engine::FlushReason::kManualFlush && info.flush_reason != engine::FlushReason::kShutDown)
      changed_ = true;
  }

  void OnCompactionCompleted(engine::DB*, const engine::CompactionJobInfo& info) override {
    if (!info.status.ok()) return;
    ++*compactions_;
    changed_ = true;
  }

  void OnBackgroundError(engine::BackgroundErrorReason reason, engine::Status* error) override {
    // Never destroy the engine from a RocksDB callback. The shard controller joins its background
    // jobs before checking the last published head. Compaction may have failed on a private output.
    if (reason == engine::BackgroundErrorReason::kCompaction && error) {
      if (error->IsCorruption()) recovery.CompactionFailed();
      // Multiple CF paths disable RocksDB's local free-space monitor. An unpublished output can
      // run out of remote space without losing its inputs. Leave only this soft error off the
      // DB-wide stop flag so the native picker can requeue the failed job with its normal backoff.
      if (error->IsNoSpace() && error->severity() == engine::Status::Severity::kSoftError) {
        *error = engine::Status::OK();
        return;
      }
    }
    RequestFlush();
  }

  BucketRecovery recovery;  // Shared by the listener, foreground operations and shard controller.

  void RequestFlush() { flush_ = true; }
  void Schedule() { changed_ = true; }
  bool Pending() const { return changed_ || flush_ || recovery.Pending(); }
  bool TakeChange() { return changed_.exchange(false); }
  bool TakeFlush() { return flush_.exchange(false); }

 private:
  const std::shared_ptr<std::atomic<uint64_t>> compactions_;  // Shared across this writer's grants.
  std::atomic<bool> changed_{false};  // Native file changes, independent of the logical KV revision.
  std::atomic<bool> flush_{false};    // An idle delete batch or failed native job needs a flush or recovery.
};

Publisher::Publisher(const Sdk& sdk, const KiteCacheOptions& o, const std::string& identity, uint32_t bucket,
                     Ownership& ownership, const BucketResources& resources, Metrics& metrics)
    : events_(std::make_shared<Events>(resources)),
      bucket_(bucket),
      ownership_(ownership),
      metrics_(metrics),
      files_(sdk, o, identity + "/" + std::to_string(bucket), bucket) {}

void Publisher::RequestFlush() { events_->RequestFlush(); }

bool Publisher::Pending() { return events_->Pending(); }
bool Publisher::RecoveryPending() const { return events_->recovery.Pending(); }
void Publisher::Quarantine(kytestore_status_t code) {
  events_->recovery.Quarantine();
  metrics_.Log(Metrics::Event::kQuarantined, code, Metrics::Clock::now(), bucket_);
}

bool Publisher::BeginRecovery() {
  // The old DB is gone. Discard only its notifications, before any new jobs can run.
  events_->TakeChange();
  events_->TakeFlush();
  if (events_->recovery.BeginRecheck()) {
    check_ = files_.LastFailure();
    // Even a bucket without its first head can have abandoned native output files.
    sweep_.requested = true;
  }
  return events_->recovery.Replacing();
}

void Publisher::Restored() {
  check_ = {};
  events_->recovery.Restored();
}

Status Publisher::Open(const KiteCacheOptions& options, const BucketResources& resources, bool clean,
                       std::unique_ptr<BucketStore>& out) {
  const auto head = ownership_.Head(bucket_);
  // With no committed head the first Put needs only an in-memory control directory and MemTables.
  auto fresh = std::make_unique<BucketStore>(options.capacity_bytes);
  bool restore = !clean && head.low;
  Status s;
  if (restore) {
    const bool verify_inputs = events_->recovery.Rechecking() && !check_.length;
    auto reopen = [&] {
      auto status = files_.Prepare(*fresh, head, check_);
      if (!status.ok()) return status;
      return fresh->Open(events_, true, options, &resources, verify_inputs);
    };
    s = reopen();
    if (ConfirmedFileLoss(s)) {
      // Reopen the head and resolve immutable objects again. A single bad placement response or
      // short read during recovery is insufficient evidence to replace a published directory.
      fresh = std::make_unique<BucketStore>(options.capacity_bytes);
      s = reopen();
    }
    if (ConfirmedFileLoss(s)) {
      // A transient IO failure must never erase a remote DB.
      metrics_.Log(Metrics::Event::kQuarantined, s.code, Metrics::Clock::now(), bucket_);
      fresh = std::make_unique<BucketStore>(options.capacity_bytes);
      restore = false;
    }
  }
  if (!restore) {
    s = files_.Prepare(*fresh);
    if (s.ok()) s = fresh->Open(events_, false, options, &resources);
    if (s.ok() && (clean || head.low)) s = files_.Publish(*fresh, ownership_, true);
  }
  if (!s.ok()) return s;
  if (!ownership_.Live(files_.BucketId())) return {KYTESTORE_CONFLICT};
  if (head.low || clean) sweep_.requested = true;
  if (!restore && !clean && head.low) {
    ++resources.rebuilds;
    metrics_.Log(Metrics::Event::kRebuilt, KYTESTORE_OK, Metrics::Clock::now(), bucket_);
  }
  out = std::move(fresh);
  return {};
}

Status Publisher::Publish(BucketStore& store, std::mutex& local, bool manual) {
  // Take notifications before the snapshot. A completion racing publication leaves another
  // notification even if an explicit Flush has already covered every logical revision.
  const bool changed = events_->TakeChange();
  const bool requested = events_->TakeFlush();
  bool barrier;
  uint64_t revision = 0;
  {
    std::lock_guard lock(local);
    if (!ownership_.Live(files_.BucketId())) return {KYTESTORE_CONFLICT};
    barrier = requested || (manual && store.Changed());
    if (!barrier && !changed) return {};
    if (barrier)
      revision = store.BeginFlush();
    else
      store.ReleaseCursor();
  }
  if (barrier) {
    auto s = store.Flush();
    if (!s.ok()) {
      RequestFlush();
      return s;
    }
  }
  if (RecoveryPending()) return {KYTESTORE_UNAVAILABLE, "bucket recovery pending"};
  auto s = files_.Publish(store, ownership_);
  if (!ownership_.Live(files_.BucketId())) return s.ok() ? Status{KYTESTORE_CONFLICT} : s;
  if (!s.ok()) events_->Schedule();
  if (s.ok() && barrier) {
    std::lock_guard lock(local);
    store.Published(revision);  // A newer Put, Delete or promotion still needs its own barrier.
  }
  sweep_.requested = true;
  return s;
}

void Publisher::Drain(HouseCleaner& cleaner) {
  // Complete a pending filtered scan before admission or release. A clean start has already
  // published its new directory here. Keep it and its inputs, and never retry a failed page inline.
  if (files_.Retired()) sweep_.requested = true;
  if (!sweep_.requested && sweep_.after.empty()) return;
  const auto now = HouseCleaner::Clock::now();
  while (ownership_.Live(files_.BucketId()) && !RecoveryPending() &&
         cleaner.Visit(sweep_, files_, ownership_, false, now)) {
    if (sweep_.after.empty() && !sweep_.requested) break;
  }
}

bool Publisher::Collect(HouseCleaner& cleaner, HouseCleaner::Time now, bool unopened) {
  if (RecoveryPending() || !ownership_.Live(files_.BucketId())) return false;
  if (files_.Retired()) sweep_.requested = true;
  return cleaner.Visit(sweep_, files_, ownership_, unopened, now);
}
}  // namespace kytestore::kitecache
