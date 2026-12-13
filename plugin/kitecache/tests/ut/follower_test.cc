#include "follower/follower.h"

#include <array>
#include <cassert>
#include <chrono>
#include <future>

#include "suites.h"

namespace kytestore::kitecache::tests {
using namespace std::chrono_literals;
using ViewPtr = std::shared_ptr<Follower::View>;
static constexpr Request kGet{Operation::Get, "key"};
static constexpr Request kMiss{Operation::Get, "missing"};

class Snapshot final : public Follower::View {
 public:
  explicit Snapshot(BlobId head, std::function<Status()> read = {})
      : value_(std::to_string(head.low)), read_(std::move(read)) {}
  Status CatchUp(BlobId) override { return {KYTESTORE_CONFLICT}; }
  Status Get(std::string_view key, std::string& value) const override {
    bool found = false;
    auto status = Exist(key, found);
    if (!status.ok()) return status;
    if (!found) return {KYTESTORE_NOT_FOUND};
    value = value_;
    return {};
  }
  Status Exist(std::string_view key, bool& found) const override {
    if (read_) {
      auto status = read_();
      if (!status.ok()) return status;
    }
    found = key == kGet.key;
    return {};
  }

 private:
  const std::string value_;             // Identifies the published snapshot a read observed.
  const std::function<Status()> read_;  // Optional fault or synchronization point inside the file read.
};

static void ExpectRead(Follower& follower, uint32_t bucket, const Request& request, kytestore_status_t code,
                       std::string_view expected = "preserved") {
  std::string value = "preserved";
  assert(follower.Read(bucket, request, value).code == code && value == expected);
}

static void PublishedHeads() {
  Metrics metrics(nullptr);
  uint64_t now = 100;
  std::atomic<bool> stopping{false};
  BlobId published{};
  bool offline = false;
  unsigned checks = 0, opens = 0;
  Follower follower(
      {10, 50, 1}, {4}, metrics,
      [&](const auto& ids, auto& heads) -> Status {
        assert(ids.size() == 1 && ids.front() == 4);
        ++checks;
        if (offline) return {KYTESTORE_IO_TIMEOUT};
        heads = {published};
        return {};
      },
      [&](uint32_t id, BlobId head, ViewPtr& out) -> Status {
        assert(id == 4 && head.low);
        ++opens;
        if (head.low == 90) return {KYTESTORE_NOT_FOUND};
        out = std::make_shared<Snapshot>(head);
        return {};
      },
      [&] { return now; });
  ExpectRead(follower, 4, {Operation::Put, "key", "value"}, KYTESTORE_UNSUPPORTED);
  ExpectRead(follower, 4, kGet, KYTESTORE_UNAVAILABLE);
  ExpectRead(follower, 4, {Operation::Exist, "key"}, KYTESTORE_UNAVAILABLE);
  assert(!checks && !opens);
  follower.Refresh(stopping);
  ExpectRead(follower, 4, kGet, KYTESTORE_NOT_FOUND);
  ExpectRead(follower, 4, {Operation::Exist, "key"}, KYTESTORE_OK, "0");
  assert(checks == 1 && !opens && follower.Stats().views == 1);
  published = {7, 81};
  now += 10;
  follower.Refresh(stopping);
  ExpectRead(follower, 4, kGet, KYTESTORE_OK, "81");
  ExpectRead(follower, 4, kMiss, KYTESTORE_NOT_FOUND);
  ExpectRead(follower, 4, {Operation::Exist, "missing"}, KYTESTORE_OK, "0");
  ExpectRead(follower, 4, {Operation::Exist, "key"}, KYTESTORE_OK, "1");
  assert(checks == 2 && opens == 1);
  now += 10;
  follower.Refresh(stopping);
  assert(follower.Stats().unchanged == 1 && opens == 1);

  // A failed refresh cannot move the last confirmation time, even when the old view is still readable.
  offline = true;
  now += 49;
  follower.Refresh(stopping);
  assert(follower.Stats().oldest_check_age_ms == 49);
  ExpectRead(follower, 4, kGet, KYTESTORE_OK, "81");
  ++now;
  ExpectRead(follower, 4, kMiss, KYTESTORE_UNAVAILABLE);
  ExpectRead(follower, 4, {Operation::Exist, "missing"}, KYTESTORE_UNAVAILABLE);
  assert(checks == 4 && follower.Stats().errors == 1);

  // A head is an identity. A smaller ID can be the newest publication.
  offline = false;
  published = {7, 3};
  now += 10;
  ExpectRead(follower, 4, kGet, KYTESTORE_UNAVAILABLE);
  assert(checks == 4);
  follower.Refresh(stopping);
  ExpectRead(follower, 4, kGet, KYTESTORE_OK, "3");
  published = {7, 90};
  follower.Refresh(stopping);
  ExpectRead(follower, 4, kGet, KYTESTORE_UNAVAILABLE);
  assert(!follower.Stats().views);
  published = {};
  now += 10;
  follower.Refresh(stopping);
  ExpectRead(follower, 4, kGet, KYTESTORE_NOT_FOUND);
  const auto stats = follower.Stats();
  assert(stats.views == 1 && stats.changed == 4 && stats.errors == 2 && !stats.fallbacks);
}

static void ReadDeadline() {
  enum class Delay { Inspection, Open, Read };
  for (auto delay : {Delay::Inspection, Delay::Open, Delay::Read}) {
    Metrics metrics(nullptr);
    uint64_t now = 100;
    Follower follower(
        {1, 10, 1}, {0}, metrics,
        [&](const auto&, auto& heads) -> Status {
          heads = {{7, 9}};
          if (delay == Delay::Inspection) now += 10;
          return {};
        },
        [&](uint32_t, BlobId head, ViewPtr& out) -> Status {
          if (delay == Delay::Open) now += 10;
          out = std::make_shared<Snapshot>(head, [&] {
            if (delay == Delay::Read) now += 10;
            return Status{};
          });
          return {};
        },
        [&] { return now; });
    for (const auto request : {kGet, kMiss, Request{Operation::Exist, "missing"}}) {
      follower.Refresh(false);
      ExpectRead(follower, 0, request, KYTESTORE_UNAVAILABLE);
      ++now;
    }
  }
}

static void LostFiles() {
  Metrics metrics(nullptr);
  uint64_t now = 100;
  unsigned opens = 0;
  bool lost = false;
  Follower follower(
      {5, 20, 1}, {0}, metrics,
      [](const auto&, auto& heads) -> Status {
        heads = {{7, 9}};
        return {};
      },
      [&](uint32_t, BlobId head, ViewPtr& out) -> Status {
        const auto generation = ++opens;
        out = std::make_shared<Snapshot>(
            head, [&, generation] { return generation == 1 || lost ? Status{KYTESTORE_IO_ERROR} : Status{}; });
        return {};
      },
      [&] { return now; });
  // A failed file read invalidates the slot without reopening it on the application thread.
  follower.Refresh(false);
  ExpectRead(follower, 0, kGet, KYTESTORE_UNAVAILABLE);
  ExpectRead(follower, 0, kGet, KYTESTORE_UNAVAILABLE);
  assert(opens == 1 && !follower.Stats().views);
  follower.Refresh(false);
  ExpectRead(follower, 0, kGet, KYTESTORE_OK, "9");
  lost = true;
  ExpectRead(follower, 0, {Operation::Exist, "key"}, KYTESTORE_UNAVAILABLE);
  ExpectRead(follower, 0, kMiss, KYTESTORE_UNAVAILABLE);
  assert(opens == 2 && !follower.Stats().views);
  lost = false;
  now += 5;
  follower.Refresh(false);
  ExpectRead(follower, 0, kGet, KYTESTORE_OK, "9");
  assert(opens == 3);
}

static void RetiredDuringOpen() {
  for (const auto next : {4U, 9U, 10U, 0U}) {
    Metrics metrics(nullptr);
    unsigned checks = 0, opens = 0;
    Follower follower(
        {10, 50, 1}, {17}, metrics,
        [&](const auto& ids, auto& heads) -> Status {
          assert(ids.size() == 1 && ids[0] == 17);
          heads = {{7, ++checks == 1 ? 9U : next}};
          return {};
        },
        [&](uint32_t, BlobId head, ViewPtr& out) -> Status {
          ++opens;
          if (head.low == 9) return {KYTESTORE_IO_ERROR};
          if (head.low == 10) return {KYTESTORE_NOT_FOUND};
          out = std::make_shared<Snapshot>(head);
          return {};
        },
        [] { return 100; });
    // Re-open a different valid head, even if its ID is smaller. A second loss,
    // a broken pointer or a failed file on an unchanged head is never a cache miss.
    follower.Refresh(false);
    if (next == 4) {
      ExpectRead(follower, 17, kGet, KYTESTORE_OK, "4");
      ExpectRead(follower, 17, kGet, KYTESTORE_OK, "4");
      assert(follower.Stats().changed == 1 && !follower.Stats().errors);
    } else {
      ExpectRead(follower, 17, kMiss, KYTESTORE_UNAVAILABLE);
      assert(!follower.Stats().views && follower.Stats().errors == 1);
    }
    assert(checks == 2 && opens == ((next == 9 || !next) ? 1 : 2));
  }
}

static void ConcurrentReads() {
  Metrics metrics(nullptr);
  std::promise<void> opening, release_open, reading, release_read;
  auto opened = release_open.get_future().share(), resume = release_read.get_future().share();
  std::atomic<unsigned> opens{0}, checks{0};
  std::atomic<bool> hold_read{false};
  Follower follower(
      {100, 10000, 1}, {1}, metrics,
      [&](const auto&, auto& heads) -> Status {
        heads = {{7, ++checks}};
        return {};
      },
      [&](uint32_t, BlobId head, ViewPtr& out) -> Status {
        if (++opens == 1) {
          opening.set_value();
          assert(opened.wait_for(10s) == std::future_status::ready);
        }
        out = std::make_shared<Snapshot>(head, [&] {
          if (!hold_read.exchange(false)) return Status{};
          reading.set_value();
          assert(resume.wait_for(10s) == std::future_status::ready);
          return Status{KYTESTORE_IO_ERROR};
        });
        return {};
      },
      [] { return 100; });
  auto first = std::async(std::launch::async, [&] { follower.Refresh(false); });
  assert(opening.get_future().wait_for(10s) == std::future_status::ready);
  // An application read must return before the blocked background opener can complete.
  for (int i = 0; i < 20; ++i) ExpectRead(follower, 1, kGet, KYTESTORE_UNAVAILABLE);
  release_open.set_value();
  first.get();
  ExpectRead(follower, 1, kGet, KYTESTORE_OK, "1");
  assert(opens == 1 && checks == 1);

  // A pinned but damaged snapshot must not evict the replacement published during its read.
  hold_read = true;
  auto pinned = std::async(std::launch::async, [&] { ExpectRead(follower, 1, kGet, KYTESTORE_UNAVAILABLE); });
  assert(reading.get_future().wait_for(10s) == std::future_status::ready);
  std::atomic<bool> stopping{false};
  follower.Refresh(stopping);
  ExpectRead(follower, 1, kGet, KYTESTORE_OK, "2");
  release_read.set_value();
  pinned.get();
  assert(opens == 2 && checks == 2);
}

// Exercise the same View pointer across different head IDs. A late error must invalidate only the
// exact head it read. A failure before the worker completes forces a fresh DB on the next check.
static void ConcurrentCatchUp() {
  class Secondary final : public Follower::View {
   public:
    Status Get(std::string_view, std::string& value) const override {
      if (read_fault) return read_fault();
      value = std::to_string(version.load());
      return {};
    }
    Status Exist(std::string_view, bool& found) const override {
      found = true;
      return {};
    }
    Status CatchUp(BlobId head) override {
      if (advance) advance();
      version = head.low;
      return {};
    }
    std::atomic<uint64_t> version{1};    // Current test head.
    std::function<Status()> read_fault;  // Optional blocked or failed foreground read.
    std::function<void()> advance;       // Pauses the worker after it sampled the new head.
  };

  for (bool fail_before_install : {true, false}) {
    Metrics metrics(nullptr);
    auto secondary = std::make_shared<Secondary>();
    unsigned opens = 0;
    BlobId head{7, 1};
    Follower follower(
        {1, 50, 1}, {0}, metrics,
        [&](const auto&, auto& heads) -> Status {
          heads = {head};
          return {};
        },
        [&](uint32_t, BlobId id, ViewPtr& out) -> Status {
          if (++opens == 1)
            out = secondary;
          else
            out = std::make_shared<Snapshot>(id);
          return {};
        },
        [] { return 100; });
    follower.Refresh(false);
    ExpectRead(follower, 0, kGet, KYTESTORE_OK, "1");
    secondary->read_fault = [] { return Status{KYTESTORE_BUSY}; };
    ExpectRead(follower, 0, kGet, KYTESTORE_BUSY);
    assert(follower.Stats().views == 1);
    std::promise<void> entered, release;
    auto resume = release.get_future().share();
    auto pause = [&] {
      entered.set_value();
      assert(resume.wait_for(10s) == std::future_status::ready);
    };
    head.low = 2;
    secondary->read_fault = [&] {
      if (!fail_before_install) pause();
      return Status{KYTESTORE_IO_ERROR};
    };
    if (fail_before_install) secondary->advance = pause;
    auto read = [&] { ExpectRead(follower, 0, kGet, KYTESTORE_UNAVAILABLE); };
    auto check = [&] { follower.Refresh(false); };
    auto blocked = std::async(std::launch::async, [&] {
      if (fail_before_install)
        check();
      else
        read();
    });
    assert(entered.get_future().wait_for(10s) == std::future_status::ready);
    if (fail_before_install)
      read();
    else
      check();
    release.set_value();
    blocked.get();
    secondary->read_fault = {};
    assert(opens == 1);
    if (fail_before_install) {
      ExpectRead(follower, 0, kGet, KYTESTORE_UNAVAILABLE);
      check();
      assert(opens == 2);
    }
    ExpectRead(follower, 0, kGet, KYTESTORE_OK, "2");
  }
}

static void SlowOpenIsolation() {
  Metrics metrics(nullptr);
  std::atomic<uint64_t> now{100};
  std::atomic<unsigned> checks{0};
  std::atomic<bool> stopping{false};
  std::promise<void> opening, resume;
  std::array<BlobId, 4> heads{{{7, 10}, {7, 20}, {}, {7, 30}}};
  Follower follower(
      {10, 50, 3}, {0, 1, 2}, metrics,
      [&](const auto& ids, auto& out) -> Status {
        ++checks;
        for (auto id : ids) out.push_back(heads.at(id));
        return {};
      },
      [&](uint32_t, BlobId head, ViewPtr& out) -> Status {
        if (head.low == 11) {
          opening.set_value();
          assert(resume.get_future().wait_for(10s) == std::future_status::ready);
        }
        out = std::make_shared<Snapshot>(head);
        return {};
      },
      [&] { return now.load(); });
  follower.Refresh(stopping);
  ExpectRead(follower, 2, kGet, KYTESTORE_NOT_FOUND);
  ExpectRead(follower, 0, kGet, KYTESTORE_OK, "10");
  ExpectRead(follower, 1, kGet, KYTESTORE_OK, "20");
  heads[0].low = 11;
  now = 140;
  auto refresh = std::async(std::launch::async, [&] { follower.Refresh(stopping); });
  assert(opening.get_future().wait_for(10s) == std::future_status::ready);

  // The original confirmation has expired. The batch already confirmed bucket one at time 140.
  now = 150;
  ExpectRead(follower, 1, kGet, KYTESTORE_OK, "20");
  assert(checks == 2);
  ExpectRead(follower, 3, kGet, KYTESTORE_UNAVAILABLE);
  resume.set_value();
  refresh.get();
  ExpectRead(follower, 0, kGet, KYTESTORE_OK, "11");
  follower.Refresh(stopping);
  ExpectRead(follower, 3, kGet, KYTESTORE_UNAVAILABLE);
  ExpectRead(follower, 1, kGet, KYTESTORE_OK, "20");
  assert(checks == 3 && follower.Stats().views == 3);
}

static void LateInspection() {
  Metrics metrics(nullptr);
  std::atomic<uint64_t> now{100};
  std::atomic<unsigned> checks{0};
  std::atomic<bool> stopping{false};
  std::promise<void> inspected, resume;
  Follower follower(
      {10, 50, 1}, {0}, metrics,
      [&](const auto&, auto& heads) -> Status {
        const auto attempt = ++checks;
        if (attempt == 2) {
          heads = {{7, 90}};
          inspected.set_value();
          assert(resume.get_future().wait_for(10s) == std::future_status::ready);
        } else {
          heads = {{7, attempt == 1 ? 10U : 3U}};
        }
        return {};
      },
      [](uint32_t, BlobId head, ViewPtr& out) -> Status {
        out = std::make_shared<Snapshot>(head);
        return {};
      },
      [&] { return now.load(); });
  follower.Refresh(stopping);
  ExpectRead(follower, 0, kGet, KYTESTORE_OK, "10");
  now = 140;
  auto refresh = std::async(std::launch::async, [&] { follower.Refresh(stopping); });
  assert(inspected.get_future().wait_for(10s) == std::future_status::ready);
  now = 150;
  ExpectRead(follower, 0, kGet, KYTESTORE_UNAVAILABLE);
  ExpectRead(follower, 0, kMiss, KYTESTORE_UNAVAILABLE);
  assert(checks == 2);
  // Too old even when the background response arrives. Only a new worker pass can admit reads.
  now = 190;
  resume.set_value();
  refresh.get();
  ExpectRead(follower, 0, kGet, KYTESTORE_UNAVAILABLE);
  follower.Refresh(stopping);
  ExpectRead(follower, 0, kGet, KYTESTORE_OK, "3");
  assert(checks == 3 && !follower.Stats().oldest_check_age_ms);
}

static void RefreshBatches() {
  Metrics metrics(nullptr);
  constexpr uint32_t limit = KYTESTORE_LEASE_HEAD_BATCH_MAX;
  std::vector<uint32_t> buckets;
  for (uint32_t i = 0; i <= limit; ++i) buckets.push_back(i);
  std::vector<std::vector<uint64_t>> batches;
  Follower follower(
      {10, 50, limit + 1}, std::move(buckets), metrics,
      [&](const auto& ids, auto& heads) -> Status {
        batches.push_back(ids);
        heads.resize(ids.size());
        return {};
      },
      {}, [] { return 100; });
  follower.Refresh(false);
  assert(batches.size() == 2);
  for (uint32_t i = 0; i <= limit; ++i) ExpectRead(follower, i, kGet, KYTESTORE_NOT_FOUND);
  ExpectRead(follower, 0, kGet, KYTESTORE_NOT_FOUND);
  ExpectRead(follower, UINT32_MAX, kGet, KYTESTORE_UNAVAILABLE);
  // An out-of-scope read must never add a bucket to the next inspection or drop an existing one.
  assert(batches.size() == 2 && follower.Stats().views == limit + 1);
  batches.clear();
  std::atomic<bool> stopping{false};
  follower.Refresh(stopping);
  assert(batches.size() == 2 && batches[0].size() == limit && batches[0].front() == 0);
  for (uint32_t i = 1; i < limit; ++i) assert(batches[0][i] == i);
  assert(batches[1] == std::vector<uint64_t>{limit} && follower.Stats().unchanged == limit + 1);
  stopping = true;
  follower.Refresh(stopping);
  assert(batches.size() == 2);
}

static void FixedBuckets() {
  Metrics metrics(nullptr);
  unsigned checks = 0, opens = 0;
  Follower follower(
      {10, 50, 4}, {1, 5, 3, 7}, metrics,
      [&](const auto& ids, auto& heads) -> Status {
        assert((ids == std::vector<uint64_t>{1, 3, 5, 7}));
        ++checks;
        for (auto id : ids) heads.push_back(BlobId{1, id});
        return {};
      },
      [&](uint32_t id, BlobId head, ViewPtr& out) -> Status {
        assert(id == head.low);
        ++opens;
        out = std::make_shared<Snapshot>(head);
        return {};
      },
      [] { return 100; });
  // No foreground request is needed to discover a bucket. Extra reads cannot rotate the set.
  for (unsigned round = 1; round <= 8; ++round) {
    follower.Refresh(false);
    for (uint32_t id = 0; id < 8; ++id) {
      if (id % 2)
        ExpectRead(follower, id, kGet, KYTESTORE_OK, std::to_string(id));
      else
        ExpectRead(follower, id, kGet, KYTESTORE_UNAVAILABLE);
    }
    assert(checks == round && opens == 4 && follower.Stats().views == 4);
  }

  // A valid shard can have no buckets when shard_count exceeds bucket_count.
  Follower empty({10, 50, 1}, {}, metrics, {}, {}, [] { return 100; });
  empty.Refresh(false);
  ExpectRead(empty, 0, kGet, KYTESTORE_UNAVAILABLE);
  assert(!empty.Stats().views);
}

void FollowerTests() {
  FixedBuckets();
  PublishedHeads();
  ReadDeadline();
  LostFiles();
  RetiredDuringOpen();
  ConcurrentReads();
  ConcurrentCatchUp();
  SlowOpenIsolation();
  LateInspection();
  RefreshBatches();
}
}  // namespace kytestore::kitecache::tests
