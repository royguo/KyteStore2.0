#include <cassert>
#include <chrono>

#include "bucket/files.h"
#include "house_cleaner/worker.h"
#include "shard/ownership.h"
#include "suites.h"

namespace kytestore::kitecache::tests {
static void CleanerAdmission() {
  Sdk sdk;
  KiteCache cache;
  KiteCacheOptions options;
  options.capacity_bytes = 1024;
  options.shard_count = options.bucket_count = 1;
  options.shard_ids = {0};
  options.peer.advertise_ipv4 = 0x7f000001;
  auto& c = options.house_cleaner;
  assert(c.interval_ms == 300000 && c.startup_delay_ms == 10000 && c.buckets_per_round == 4 && c.page_size == 64 &&
         c.unlink_concurrency == 8);
  HouseCleanerStats stats{1, 2, 3, 4};
  assert(cache.GetHouseCleanerStats(stats).code == KYTESTORE_CLOSED);
  assert(stats.scans == 1 && stats.pages == 2 && stats.unlinked == 3 && stats.failures == 4);
  for (auto member : {&HouseCleanerOptions::interval_ms, &HouseCleanerOptions::startup_delay_ms,
                      &HouseCleanerOptions::buckets_per_round, &HouseCleanerOptions::page_size,
                      &HouseCleanerOptions::unlink_concurrency}) {
    c = {};
    c.*member = 0;
    assert(cache.Initialize(sdk, options).code == KYTESTORE_INVALID_ARGUMENT);
  }
  c.page_size = KYTESTORE_BLOB_NAME_PAGE_MAX;
  c.unlink_concurrency = KYTESTORE_BLOB_MAX_UNLINK_CONCURRENCY;
  assert(cache.Initialize(sdk, options).code == KYTESTORE_CLOSED);
  ++c.page_size;
  assert(cache.Initialize(sdk, options).code == KYTESTORE_INVALID_ARGUMENT);
  --c.page_size;
  ++c.unlink_concurrency;
  assert(cache.Initialize(sdk, options).code == KYTESTORE_INVALID_ARGUMENT);
}

static void ScanSchedule() {
  using namespace std::chrono_literals;
  const auto start = HouseCleaner::Time{};
  const auto first = start + 10s;
  HouseCleaner::Sweep sweep;
  assert(!sweep.Begin(start, first));
  // A publication before the delayed sweep must not cancel it.
  sweep.requested = true;
  assert(sweep.Begin(start, first));
  sweep.Finish(start, 300000, true, {});
  assert(!sweep.Begin(first - 1ms, first) && sweep.Begin(first, first));
  sweep.Finish(first, 300000, true, "a");
  sweep.requested = true;
  assert(sweep.Begin(first, first) && sweep.after == "a");
  sweep.Finish(first, 300000, false, "unconfirmed");
  assert(sweep.after == "a" && !sweep.Begin(first + 999ms, first));
  assert(sweep.Begin(first + 1s, first));
  sweep.Finish(first + 1s, 300000, true, "b");
  assert(sweep.after == "b" && sweep.Begin(first + 1s, first));
  sweep.Finish(first + 1s, 300000, true, {});
  // Work retired behind the cursor is revisited from the beginning, then the worker goes idle.
  assert(sweep.Begin(first + 1s, first) && sweep.after.empty());
  sweep.Finish(first + 1s, 300000, true, {});
  assert(!sweep.Begin(first + 300s, first) && sweep.Begin(first + 301s, first));
  sweep.Finish(first + 301s, 50, false, {});
  assert(!sweep.Begin(first + 301s + 49ms, first) && sweep.Begin(first + 301s + 50ms, first));
}

static void NewGrantAfterIdle() {
  using namespace std::chrono_literals;
  HouseCleaner cleaner({});
  const auto start = HouseCleaner::Time{};
  cleaner.Start(start);
  cleaner.Retire();
  // Directory restoration drains any old garbage before the next grant admits callers.
  HouseCleaner::Sweep sweep;
  sweep.requested = true;
  assert(cleaner.Begin(sweep, start + 1h));
  sweep.Finish(start + 1h, 300000, true, {});
  cleaner.Start(start + 2h);
  assert(!cleaner.Begin(sweep, start + 2h + 9999ms));
  assert(cleaner.Begin(sweep, start + 2h + 10s));
  assert(cleaner.Stats().scans == 2);
}

static void SparseRecoverOrphans() {
  Sdk sdk;
  PeerConnection peer;
  KiteCacheOptions options;
  options.bucket_count = 20;
  options.shard_count = 1;
  RemoteFiles one(sdk, options, "cache/1", 1), ten(sdk, options, "cache/10", 10), later(sdk, options, "cache/2", 2);
  const auto root = RemoteFiles::RootPrefix("cache");
  BlobListPage page{{{root + "0/directory/1", {1, 1}}, {root + "10/sst/data/1", {1, 2}}}, false};
  assert(!one.MayHaveFiles(page) && ten.MayHaveFiles(page) && !later.MayHaveFiles(page));
  page.has_more = true;
  assert(!one.MayHaveFiles(page) && ten.MayHaveFiles(page) && later.MayHaveFiles(page));
  Metrics metrics(nullptr);
  Ownership owner(sdk, peer, options, "cache", metrics);
  HouseCleaner cleaner(options.house_cleaner);
  std::atomic<bool> stopping{false};
  assert(cleaner.RecoverOrphans(one, owner, stopping, &page).ok());
  assert(!cleaner.Stats().scans);
  // A stale grant cannot start even the first List. A closed SDK would instead return CLOSED.
  assert(cleaner.RecoverOrphans(ten, owner, stopping, &page).code == KYTESTORE_CONFLICT);
  assert(!cleaner.Stats().pages && !cleaner.Stats().unlinked);
  assert(owner.CheckGrant(0).code == KYTESTORE_CONFLICT);
}

void HouseCleanerTests() {
  CleanerAdmission();
  ScanSchedule();
  NewGrantAfterIdle();
  SparseRecoverOrphans();
}
}  // namespace kytestore::kitecache::tests
