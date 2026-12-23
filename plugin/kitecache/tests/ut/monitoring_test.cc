#include <cassert>
#include <map>
#include <set>
#include <thread>

#include "monitoring/metrics.h"
#include "suites.h"

namespace kytestore::kitecache::tests {
using namespace std::chrono_literals;

static constexpr std::string_view kIdentity =
    "{namespace_id=\"65535\",sdk_id=\"18446744073709551615\",shard_id=\"65534\"";

// Strip the fixed identity only after checking it on every sample. Reject duplicate families and samples.
static std::map<std::string, std::string> Samples(std::string_view text) {
  constexpr std::string_view prefix = "kytestore_kitecache_";
  constexpr std::string_view eof = "# EOF\n";
  assert(text.ends_with(eof));
  text.remove_suffix(eof.size());
  std::set<std::string_view> types;
  std::map<std::string, std::string> samples;
  while (!text.empty()) {
    const auto end = text.find('\n');
    assert(end != text.npos);
    auto line = text.substr(0, end);
    text.remove_prefix(end + 1);
    const bool type = line.starts_with("# TYPE ");
    if (type) line.remove_prefix(7);
    assert(line.starts_with(prefix));
    line.remove_prefix(prefix.size());
    if (type) {
      const auto split = line.find(' ');
      assert(split != line.npos);
      auto kind = line.substr(split + 1);
      auto name = line.substr(0, split);
      assert(types.insert(name).second);
      if (kind == "counter") assert(!name.ends_with("_total"));
      if (name == "requests") assert(kind == "counter");
      if (name == "request_duration_seconds") assert(kind == "histogram");
      continue;
    }
    const auto name = line.find('{');
    const auto value = line.find("} ");
    assert(name != line.npos && value != line.npos && line.substr(name).starts_with(kIdentity));
    std::string key(line.substr(0, name));
    const auto labels = name + kIdentity.size();
    key += line.substr(labels, value - labels);
    assert(samples.emplace(key, line.substr(value + 2)).second);
  }
  assert(types.size() == 40);
  return samples;
}

static auto Scrape(const Metrics& m, Metrics::Gauges g = {}, EvictionStats eviction = {},
                   HouseCleanerStats cleaner = {}) {
  std::string out = "previous document";
  assert(m.Render(g, eviction, cleaner, out).ok());
  return Samples(out);
}

static void RequestHistogram() {
  Metrics m(nullptr);
  m.Identify(UINT16_MAX, UINT64_MAX, 65534);
  Metrics::Gauges gauges;
  gauges.plan.limits.cpu_cores = 7;
  gauges.plan.rocksdb_bytes = 128u << 20;
  gauges.cache_bytes = 2345;
  gauges.memtable_bytes = 1111;
  gauges.rejected = 19;
  const auto initial = Scrape(m, gauges);
  assert(initial.at("cpu_cores") == "7" && initial.at("rocksdb_memory_budget_bytes") == "134217728");
  assert(initial.at("rocksdb_cache_usage_bytes") == "2345" && initial.at("rocksdb_memtable_usage_bytes") == "1111");
  assert(initial.at("admission_rejections_total") == "19");
  for (auto op : {"get", "put", "delete", "touch", "exist"}) {
    const std::string label = std::string(",op=\"") + op + "\"";
    for (auto result : {"ok", "miss", "error"})
      assert(initial.at("requests_total" + label + ",result=\"" + result + "\"") == "0");
    assert(initial.at("request_duration_seconds_count" + label) == "0");
    assert(initial.at("request_duration_seconds_sum" + label) == "0");
    assert(initial.at("request_duration_seconds_bucket" + label + ",le=\"+Inf\"") == "0");
  }

  const Metrics::Clock::time_point start{};
  m.Complete(Operation::Get, KYTESTORE_OK, start, false, start + 1us);
  m.Complete(Operation::Get, KYTESTORE_NOT_FOUND, start, false, start + 1001ns);
  m.Complete(Operation::Get, KYTESTORE_BUSY, start, false, start + 11001ns);
  m.Complete(Operation::Get, KYTESTORE_OK, start, false, start + 11s);
  m.Complete(Operation::Exist, KYTESTORE_OK, start, true, start + 1us);
  m.Complete(Operation::Exist, KYTESTORE_UNAVAILABLE, start, true, start + 1us);
  const auto values = Scrape(m);
  assert(values.at("requests_total,op=\"get\",result=\"miss\"") == "1");
  assert(values.at("requests_total,op=\"get\",result=\"error\"") == "1");
  assert(values.at("requests_total,op=\"get\",result=\"ok\"") == "2");
  assert(values.at("requests_total,op=\"exist\",result=\"error\"") == "1");
  assert(values.at("requests_total,op=\"exist\",result=\"miss\"") == "1");
  assert(values.at("request_duration_seconds_bucket,op=\"get\",le=\"0.000001\"") == "1");
  assert(values.at("request_duration_seconds_bucket,op=\"get\",le=\"0.000005\"") == "2");
  assert(values.at("request_duration_seconds_bucket,op=\"get\",le=\"10\"") == "3");
  assert(values.at("request_duration_seconds_bucket,op=\"get\",le=\"+Inf\"") == "4");
  assert(values.at("request_duration_seconds_count,op=\"get\"") == "4");
  assert(values.at("request_duration_seconds_sum,op=\"get\"") == "11.000013002");
}

static void Placement() {
  Metrics m(nullptr);
  m.Identify(8, 42, 0);
  std::vector<uint16_t> ids{0, 1, 2, 4, 7, 8, 65534};
  Metrics::Gauges g;
  g.active_writer = true;
  g.shard_count = UINT16_MAX;
  g.bucket_count = UINT32_MAX;
  g.shard_ids = ids;
  const std::string labels = "{namespace_id=\"8\",sdk_id=\"42\",shard_id=\"0\"";
  const auto check = [&](std::string_view assignment) {
    g.shard_ids = ids;
    std::string text;
    assert(m.Render(g, {}, {}, text).ok());
    assert(text.find("shard_count" + labels + "} 65535\n") != text.npos);
    assert(text.find("bucket_count" + labels + "} 4294967295\n") != text.npos);
    assert(text.find("assigned_shards" + labels + "} " + std::to_string(ids.size()) + "\n") != text.npos);
    if (!assignment.empty())
      assert(text.find("shard_assignment" + labels + ",shard_ids=\"" + std::string(assignment) + "\"} " +
                       std::to_string(ids.size()) + "\n") != text.npos);
    assert(text.find("active_writer" + labels + (g.active_writer ? "} 1\n" : "} 0\n")) != text.npos);
    return text;
  };
  check("0-2,4,7-8,65534");
  g.active_writer = false;
  check("0-2,4,7-8,65534");
  g.follower = true;
  check("0-2,4,7-8,65534");
  ids.clear();
  for (uint32_t i = 0; i < UINT16_MAX; ++i) ids.push_back(i);
  check("0-65534");
  ids.clear();
  for (uint32_t i = 0; i < UINT16_MAX; i += 2) ids.push_back(i);
  const auto sparse = check({});
  size_t blocks = 0;
  for (size_t at = 0; (at = sparse.find("shard_assignment{", at)) != sparse.npos; ++at) ++blocks;
  assert(blocks == 256 && sparse.size() < 512 * 1024);
  assert(sparse.find(",65534\"} 128\n") != sparse.npos);
}

static void GrantTransitions() {
  Metrics m(nullptr);
  m.Identify(UINT16_MAX, UINT64_MAX, 65534);
  m.Acquired();
  EvictionStats ev{};
  ev.expired_keys = 2;
  ev.evicted_keys = 4;
  ev.compactions = 8;
  ev.bucket_rebuilds = 3;
  const auto writer = Scrape(m, {true, 11}, ev, {6, 7, 13, 5});
  assert(writer.at("active_writer") == "1" && writer.at("owned_buckets") == "11");
  assert(writer.at("expired_keys_total") == "2" && writer.at("evicted_keys_total") == "4");
  assert(writer.at("compactions_total") == "8" && writer.at("bucket_rebuilds_total") == "3");
  assert(writer.at("cleaner_scans_total") == "6" && writer.at("cleaner_unlinked_total") == "13");
  assert(writer.at("cleaner_failures_total") == "5");
  m.WriterStopped(3, 5, 1, "ms_renewal", {KYTESTORE_CONFLICT}, 9000, 50, "ms_renewal");
  const auto retired = Scrape(m, {false, 11});
  assert(retired.at("active_writer") == "0" && retired.at("owned_buckets") == "0");
  m.Acquired();
  const auto back = Scrape(m, {true, 2});
  assert(back.at("grant_losses_total") == "1" && back.at("grant_acquisitions_total") == "2");

  Metrics reopened(nullptr);
  reopened.Identify(UINT16_MAX, UINT64_MAX, 65534);
  reopened.Refreshed(true, KYTESTORE_OK);
  reopened.Refreshed(false, KYTESTORE_OK);
  reopened.Refreshed(true, KYTESTORE_OK);
  reopened.Refreshed(true, KYTESTORE_CRC_FAILED);
  reopened.Fallback();
  reopened.Forwarded();
  reopened.Forwarded();
  uint64_t changed, unchanged, errors, fallbacks;
  reopened.FollowerCounters(changed, unchanged, errors, fallbacks);
  assert(changed == 2 && unchanged == 1 && errors == 1 && fallbacks == 1);
  const auto views = Scrape(reopened, {false, 0, true, 5, 10002});
  assert(views.at("grant_losses_total") == "0" && views.at("grant_acquisitions_total") == "0");
  assert(views.at("follower") == "1" && views.at("follower_views") == "5");
  assert(views.at("read_only") == "1");
  assert(views.at("follower_oldest_check_age_seconds") == "10.002");
  assert(views.at("follower_refreshes_total,result=\"changed\"") == std::to_string(changed));
  assert(views.at("follower_refreshes_total,result=\"unchanged\"") == std::to_string(unchanged));
  assert(views.at("follower_refreshes_total,result=\"error\"") == std::to_string(errors));
  assert(views.at("follower_fallbacks_total") == std::to_string(fallbacks) && views.at("forwarded_total") == "2");
  assert(Scrape(reopened, {false, 0, true, 0, 10002}).at("follower_oldest_check_age_seconds") == "0");
}

static void ConcurrentScrapes() {
  Metrics m(nullptr);
  m.Identify(UINT16_MAX, UINT64_MAX, 65534);
  constexpr size_t rounds = 10000;
  std::array<std::thread, 4> writers;
  std::atomic<bool> start{false};
  for (auto& writer : writers) {
    writer = std::thread([&] {
      while (!start.load()) std::this_thread::yield();
      const Metrics::Clock::time_point t{};
      for (size_t i = 0; i < rounds; ++i) {
        m.Complete(Operation::Touch, KYTESTORE_OK, t, false, t + 3us);
        m.Complete(Operation::Touch, KYTESTORE_NOT_FOUND, t, false, t + 1ms);
        m.Complete(Operation::Touch, KYTESTORE_BUSY, t, false, t + 1s);
      }
    });
  }
  start = true;
  for (int i = 0; i < 10; ++i) {
    const auto sample = Scrape(m);
    const auto total = std::stoull(sample.at("requests_total,op=\"touch\",result=\"ok\"")) +
                       std::stoull(sample.at("requests_total,op=\"touch\",result=\"miss\"")) +
                       std::stoull(sample.at("requests_total,op=\"touch\",result=\"error\""));
    assert(sample.at("request_duration_seconds_count,op=\"touch\"") == std::to_string(total));
    assert(sample.at("request_duration_seconds_bucket,op=\"touch\",le=\"+Inf\"") == std::to_string(total));
  }
  for (auto& writer : writers) writer.join();
  assert(Scrape(m).at("request_duration_seconds_count,op=\"touch\"") == std::to_string(3 * rounds * writers.size()));
}

static void EventThrottle() {
  const auto stream = std::tmpfile();
  assert(stream);
  {
    Metrics m(stream);
    m.Identify(42, 99, 0);
    const Metrics::Clock::time_point t{};
    m.Log(Metrics::Event::kForwardFailed, KYTESTORE_BUSY, t);
    m.Log(Metrics::Event::kForwardFailed, KYTESTORE_UNAVAILABLE, t + 29999ms);
    m.Log(Metrics::Event::kCleanupFailed, KYTESTORE_IO_ERROR, t + 29999ms);
    m.Log(Metrics::Event::kForwardFailed, KYTESTORE_UNAVAILABLE, t + 30s);
    std::rewind(stream);
    std::string text;
    char line[256];
    while (std::fgets(line, sizeof(line), stream)) text += line;
    assert(text ==
           "event=kitecache_forward_failed namespace_id=42 sdk_id=99 shard_id=0 code=8\n"
           "event=kitecache_cleanup_failed namespace_id=42 sdk_id=99 shard_id=0 code=7\n"
           "event=kitecache_forward_failed namespace_id=42 sdk_id=99 shard_id=0 code=11\n");
  }
  std::fclose(stream);
}

void MonitoringTests() {
  RequestHistogram();
  Placement();
  GrantTransitions();
  ConcurrentScrapes();
  EventThrottle();
}
}  // namespace kytestore::kitecache::tests
