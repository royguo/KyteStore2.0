#include "house_cleaner/worker.h"

#include <algorithm>

#include "bucket/bucket.h"

namespace kytestore::kitecache {
using Milliseconds = std::chrono::milliseconds;

bool HouseCleaner::Sweep::Begin(Time now, Time follow_up) {
  if (due == Time::max()) due = follow_up;
  if (now < retry || (!requested && after.empty() && now < due)) return false;
  // A second event between pages may retire an object behind the cursor. Finish this scan first.
  if (after.empty()) requested = false;
  return true;
}

void HouseCleaner::Sweep::Finish(Time now, uint32_t interval_ms, bool success, std::string next) {
  if (!success) {
    requested = true;
    retry = now + Milliseconds(std::min(interval_ms, 1000u));
    return;
  }
  after = std::move(next);
  if (after.empty() && now >= due) due = now + Milliseconds(interval_ms);
}

static UnlinkOptions PageOptions(const HouseCleanerOptions& settings, const Ownership& ownership, uint32_t bucket,
                                 std::string_view after) {
  UnlinkOptions options;
  options.page_size = settings.page_size;
  options.concurrency = settings.unlink_concurrency;
  options.max_pages = 1;
  options.after_name = after;
  options.check_page = [&ownership, bucket] { return ownership.CheckGrant(bucket); };
  return options;
}

Status HouseCleaner::RecoverOrphans(RemoteFiles& files, const Ownership& ownership, const std::atomic<bool>& stopping,
                                    const BlobListPage* initial) {
  if (initial && !files.MayHaveFiles(*initial)) return {};
  ++scans_;
  std::string after;
  bool restarted = false;
  for (;;) {
    if (stopping || !ownership.Live(files.BucketId())) return {KYTESTORE_CONFLICT};
    UnlinkResult result;
    auto s = files.CollectPage(ownership, true, PageOptions(options_, ownership, files.BucketId(), after), result);
    unlinked_ += result.unlinked;
    if (s.ok()) {
      ++pages_;
      if (result.has_more) {
        after = std::move(result.next_after);
        continue;
      }
      // A fresh empty listing needs no extra RPC. Recheck the beginning after any real purge.
      if (!after.empty() || result.unlinked || result.missing) s = files.ConfirmEmpty();
    }
    if (s.code == KYTESTORE_OUTCOME_UNKNOWN && ownership.Live(files.BucketId())) {
      // The last name can already be gone while MS is still fencing the crashed Blob writer.
      // Resolve only this unlink by relisting under the grant. Never infer a head change from it.
      s = ownership.CheckGrant(files.BucketId());
      if (s.ok()) {
        s = files.ConfirmEmpty();
        if (s.code == KYTESTORE_BUSY && !restarted) {
          // Other names still exist. Discard the uncertain page and take one fresh pass on
          // this fence. Repeated ambiguity yields BUSY to the caller.
          restarted = true;
          after.clear();
          ++scans_;
          continue;
        }
      }
    }
    if (!s.ok()) ++failures_;
    return s;
  }
}

bool HouseCleaner::Visit(Sweep& sweep, RemoteFiles& files, const Ownership& ownership, bool unopened, Time now) {
  if (!Begin(sweep, now)) return false;
  UnlinkResult result;
  Status status;
  try {
    status =
        files.CollectPage(ownership, unopened, PageOptions(options_, ownership, files.BucketId(), sweep.after), result);
  } catch (const std::bad_alloc&) {
    status.code = KYTESTORE_OUT_OF_MEMORY;
  }
  if (status.ok())
    ++pages_;
  else
    ++failures_;
  unlinked_ += result.unlinked;
  sweep.Finish(Clock::now(), options_.interval_ms, status.ok(), std::move(result.next_after));
  return true;
}

void HouseCleaner::Round(const std::map<uint32_t, std::unique_ptr<Bucket>>& buckets, const Ownership& ownership,
                         const std::atomic<bool>& stopping) {
  auto it = buckets.lower_bound(next_);
  auto budget = options_.buckets_per_round;
  const auto now = Clock::now();
  for (size_t left = buckets.size(); left && budget && !stopping; --left) {
    if (it == buckets.end()) it = buckets.begin();
    if (ownership.Live(it->first) && it->second->Collect(*this, now)) --budget;
    next_ = it->first + 1;
    ++it;
  }
}
}  // namespace kytestore::kitecache
