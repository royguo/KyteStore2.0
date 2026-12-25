// Fixed request mix and concurrency for comparing old and new SDKs against the same NM processes.
#include <algorithm>
#include <array>
#include <chrono>
#include <fstream>
#include <random>
#include <thread>

#include "../check.h"

namespace neofs::test {
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

struct Samples {
  std::vector<int64_t> times;                // Microseconds per user call, including all SDK attempts and failed calls.
  std::vector<int64_t> successes, failures;  // The same timings split by application outcome, in microseconds.
  int64_t gap = 0;                           // Longest interval without a verified result, in microseconds.
  unsigned sdk_errors = 0;                   // Failed SDK attempts, including lost reader pins.
  unsigned retries = 0;                      // New calls issued by the application after backoff.
  unsigned recovered = 0;                    // Logical reads that succeeded on a later attempt.
  unsigned closed = 0, reopened = 0;         // Explicit descriptor recovery in the handle lane only.
  void Print(int shard, const char* api) {
    CHECK(!times.empty());
    auto p99 = [](auto& v) -> int64_t {
      if (v.empty()) return 0;
      std::sort(v.begin(), v.end());
      return v[(v.size() * 99 - 1) / 100];
    };
    const auto all = p99(times);
    std::printf(R"({"event":"reads","sdk_errors":%u,"retries":%u,"recovered":%u,"closed":%u,"reopened":%u,)"
                "\"shard\":%d,\"api\":\"%s\",\"calls\":%zu,\"errors\":%u,"
                "\"p50_us\":%ld,\"p99_us\":%ld,\"max_us\":%ld,\"gap_us\":%ld,"
                "\"ok_p99_us\":%ld,\"error_p99_us\":%ld}\n",
                sdk_errors, retries, recovered, closed, reopened, shard, api, times.size(),
                static_cast<unsigned>(failures.size()), times[(times.size() - 1) / 2], all, times.back(), gap,
                p99(successes), p99(failures));
  }
};

// Application policy for these reads only, including explicit reopens
// of a fixed dataset. Never use this loop to replay an ambiguous write.
static Status CallerRead(auto read, bool retry, Samples& out, Clock::time_point start, std::mt19937& random) {
  auto s = read();
  if (s.ok()) return s;
  const auto until = start + 15s;
  for (unsigned cap = 50;; cap = std::min(500u, cap * 2)) {
    const auto code = s.code == KYTESTORE_OUTCOME_UNKNOWN ? s.cause_code : s.code;
    const bool lost_pin = s.code == KYTESTORE_CLOSED && out.closed > out.reopened;
    const bool transient =
        code == KYTESTORE_UNAVAILABLE || code == KYTESTORE_IO_TIMEOUT || code == KYTESTORE_DEADLINE_EXCEEDED;
    if (!lost_pin && !transient) OK(s);
    ++out.sdk_errors;
    if (!retry || Clock::now() >= until) return s;
    auto delay = std::chrono::milliseconds(std::uniform_int_distribution<unsigned>(cap / 2, cap)(random));
    std::this_thread::sleep_until(std::min(until, Clock::now() + delay));
    if (Clock::now() >= until) return s;
    ++out.retries;
    s = read();
    if (s.ok()) {
      ++out.recovered;
      return s;
    }
  }
}

static std::string Choose(Client& client, uint16_t target) {
  for (unsigned i = 0;; ++i) {
    auto name = "test-" + std::to_string(i);
    uint16_t id;
    OK(client.ShardFor("/", name, id));
    if (id == target) return name;
  }
}

// Keep the SDK alive before, during and after both grant changes.
// A batch counts as one submission even when the same name occurs twice.
static void Measure(Client& client, int shard, Clock::time_point start, Clock::time_point end, bool create,
                    bool retry) {
  const auto name = Choose(client, shard);
  const std::string value(4096, static_cast<char>('A' + shard));
  if (create) {
    Entry entry;
    OK(client.CreateFile("/", name, entry, value));
  }
  FileHandle file;
  OK(client.OpenFile("/", name, file, {.access = FileAccess::kReadOnly}));
  std::array<Samples, 3> rows;
  std::vector<std::string> names{name, name};
  auto sample = [&](int kind) -> Status {
    if (kind == 0) {
      std::string bytes;
      auto s = client.ReadFile("/", name, bytes);
      if (s.ok()) CHECK(bytes == value);
      return s;
    }
    if (kind == 1) {
      auto& counts = rows[kind];
      if (counts.closed > counts.reopened) {
        // This fixture never replaces the name. Check its original inode
        // before resuming, even when the preferred NM has returned.
        FileHandle fresh;
        auto s = client.OpenFile("/", name, fresh, {.access = FileAccess::kReadOnly});
        if (!s.ok()) {
          CHECK(s.code != KYTESTORE_CLOSED);
          return s;
        }
        CHECK(fresh.inode == file.inode && fresh.token != file.token);
        file = std::move(fresh);
        ++counts.reopened;
      }
      auto r = client.PReadAsync(file, 0, 4096).get();
      if (r.status.ok())
        CHECK(r.data == value);
      else
        CHECK(r.data.empty());
      if (r.status.code == KYTESTORE_CLOSED) {
        CHECK(shard == 1);
        ++counts.closed;
      }
      return r.status;
    }
    auto r = client.PReadAsync("/", names).get();
    if (r.status.ok()) {
      CHECK(r.rows.size() == names.size());
      for (auto& row : r.rows) {
        OK(row.status);
        CHECK(row.data == value);
      }
    }
    return r.status;
  };
  std::array<std::thread, 3> lanes;
  for (int i = 0; i < 3; ++i)
    lanes[i] = std::thread([&, i] {
      auto& out = rows[i];
      std::mt19937 random(8646 + shard * 16 + i);
      auto last = start;
      do {
        OK(sample(i));
      } while (Clock::now() < start);
      while (Clock::now() < end) {
        auto a = Clock::now();
        auto s = CallerRead([&] { return sample(i); }, retry && shard == 1, out, a, random);
        auto b = Clock::now();
        out.times.push_back(std::chrono::duration_cast<std::chrono::microseconds>(b - a).count());
        (s.ok() ? out.successes : out.failures).push_back(out.times.back());
        out.gap = std::max<int64_t>(out.gap, std::chrono::duration_cast<std::chrono::microseconds>(b - last).count());
        if (s.ok()) {
          last = b;
          continue;
        }
        CHECK(shard == 1);
        std::this_thread::sleep_for(25ms);
      }
      OK(sample(i));
    });
  for (auto& t : lanes) t.join();
  CHECK(rows[1].closed == rows[1].reopened);
  OK(client.CloseFile(file));
  rows[0].Print(shard, "ReadFile");
  rows[1].Print(shard, "PReadAsync");
  rows[2].Print(shard, "PReadBatchAsync");
}
static int Run(int argc, char** argv) {
  CHECK(argc == 5 || argc == 6);
  Options o;
  o.coordinator_endpoints = argv[1];
  o.resources = {2, 256ull << 20};
  const bool retry = std::string_view(argv[2]) == "retry";
  if (argc == 6) o.async_read_workers = std::stoul(argv[5]);
  Client c;
  OK(c.Open(o));
  bool create = std::string_view(argv[4]) == "create";
  const auto start = Clock::now() + 2s;
  const auto end = start + std::chrono::seconds(std::stoul(argv[3]));
  std::thread other(Measure, std::ref(c), 4, start, end, create, retry);
  std::ofstream("client-started") << "ok";
  Measure(c, 1, start, end, create, retry);
  other.join();
  auto stats = c.GetClientStats();
  std::printf(R"({"event":"client","peer_rpcs":%lu,"extent_hits":%lu,"workers":%u})"
              "\n",
              stats.peer_rpcs, stats.extent_cache_hits, stats.settings.async_read_workers);
  CHECK(stats.extent_cache_hits);
  return 0;
}
}  // namespace neofs::test
int main(int argc, char** argv) { return neofs::test::Run(argc, argv); }
