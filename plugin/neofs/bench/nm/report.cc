#include <sys/resource.h>

#include <algorithm>
#include <exception>
#include <iostream>
#include <latch>
#include <sstream>

#include "workload.h"

namespace neofs::bench {
using Counters = std::map<std::string, uint64_t>;
static uint64_t Micros(Clock::duration elapsed) {
  return std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count();
}
static rusage Usage() {
  rusage u{};
  Require(getrusage(RUSAGE_SELF, &u) == 0, "getrusage");
  return u;
}
static uint64_t Cpu(const rusage& u) {
  return (u.ru_utime.tv_sec + u.ru_stime.tv_sec) * 1000000ull + u.ru_utime.tv_usec + u.ru_stime.tv_usec;
}

static Counters Scheduling(const Node& node) {
  const auto& s = node.Scheduling();
  return {{"jobs", s.jobs},
          {"groups", s.groups},
          {"queue_us", s.wait_us},
          {"publishes", s.publishes},
          {"publish_groups", s.batches},
          {"apply_us", s.apply_us},
          {"wal_groups", s.wal_groups},
          {"overlap_groups", s.overlap_groups},
          {"overlap_jobs", s.overlap_jobs},
          {"discarded", s.discarded},
          {"commit_us", s.commit_us},
          {"failures", s.failures}};
}
static Counters Storage(const std::vector<Stats>& stats) {
  Counters totals;
  for (const auto& s : stats) {
    totals["appends"] += s.appends;
    totals["syncs"] += s.syncs;
    totals["journal_bytes"] += s.appended_bytes;
    totals["delta_records"] += s.delta_records;
    totals["delta_bytes"] += s.delta_bytes;
    totals["page_hits"] += s.page_hits;
    totals["page_reads"] += s.page_reads;
    totals["read_calls"] += s.read_calls;
    totals["read_ranges"] += s.read_ranges;
    totals["read_us"] += s.read_us;
    totals["append_us"] += s.append_us;
    totals["sync_us"] += s.sync_us;
    totals["rotations"] += s.collections;
    totals["rotation_us"] += s.cleaning_us;
    totals["copied_bytes"] += s.copied_bytes;
    totals["data_bytes"] += s.data_bytes;
    totals["mutations"] += s.mutations;
  }
  return totals;
}
static void Difference(Counters& row, const Counters& after, const Counters& before) {
  for (auto& [key, n] : after) {
    Require(n >= before.at(key), "counter reset during run: " + key);
    row[key] = n - before.at(key);
  }
}

static std::string Json(const Settings& o, std::string_view phase, const Counters& fields) {
  std::ostringstream out;
  out << "{\"nm_index\":\"kyte_tree\",\"phase\":\"" << phase << "\",\"backend\":\"" << o.backend << "\",\"workload\":\""
      << o.workload << '"';
  for (const auto& [key, n] : fields) out << ",\"" << key << "\":" << n;
  out << "}";
  return out.str();
}

static Counters Measure(Node& node, const Settings& o, std::vector<Stream>& streams, size_t from, size_t end) {
  Counters row{{"begin", from},
               {"end", end},
               {"operations", (end - from) * streams.size()},
               {"seed", o.seed},
               {"shards", o.config.options.shard_count},
               {"writers", streams.size()},
               {"batch_blocks", o.Writes() ? o.batch : 0},
               {"window_blocks", o.window},
               {"file_mib", o.FileIO() ? o.file_mib : 0},
               {"cache_pages_per_shard", o.config.cache_pages},
               {"deltas", o.config.deltas},
               {"cpu_budget", o.resources.cores},
               {"memory_budget", o.resources.bytes},
               {"injected_append_us", o.delays.append_us},
               {"injected_sync_us", o.delays.sync_us}};
  // Snapshot itself uses a FIFO job. Exclude both probes from scheduling
  // counters. No setup, frame generation or thread creation is timed.
  Counters storage;
  node.OnRuntime([&] { storage = Storage(node.Snapshot()); });
  auto scheduling = Scheduling(node);
  auto waits = node.Budget().Stats().waits;
  // Only the native driver waits on latches. Issuers park on the start
  // event so even one Photon worker can admit every stream before timing.
  std::latch ready(streams.size()), done(streams.size());
  kytestore::BlobSdkEvent start;
  std::vector<std::exception_ptr> errors(streams.size());
  for (size_t i = 0; i < streams.size(); ++i) {
    const auto posted = node.Runtime().Post([&, i](auto code) noexcept {
      ready.count_down();
      try {
        Check({code, {}}, "start issuer");
        Check(start.Wait(), "start gate");
        streams[i].Issue(from, end);
      } catch (...) {
        errors[i] = std::current_exception();
      }
      done.count_down();
    });
    if (!posted.ok()) {
      start.Signal();
      done.count_down(streams.size() - i);
      done.wait();
      Check(posted, "post issuer");
    }
  }
  ready.wait();
  node.Timing(o.delays);
  auto cpu = Cpu(Usage());
  auto t = Clock::now();
  start.Signal();
  done.wait();
  row["elapsed_us"] = std::max<uint64_t>(1, Micros(Clock::now() - t));
  const auto u = Usage();
  row["cpu_us"] = Cpu(u) - cpu;
  row["max_rss_kib"] = u.ru_maxrss;
  for (auto& error : errors)
    if (error) std::rethrow_exception(error);
  row["runtime_issuers"] = streams.size();
  node.Timing({});
  Difference(row, Scheduling(node), scheduling);
  auto budget = node.Budget().Stats();
  Require(!budget.used, "leaked WAL reservation");
  row["wal_queue_limit_bytes"] = node.Budget().Bytes();
  row["wal_queue_peak_bytes"] = budget.peak;
  row["wal_queue_waits"] = budget.waits - waits;
  std::vector<Stats> after;
  node.OnRuntime([&] { after = node.Snapshot(); });
  Difference(row, Storage(after), storage);
  row["meta_bytes"] = row["journal_bytes"] + row["copied_bytes"];
  std::vector<uint64_t> times;
  for (auto& stream : streams) {
    row["request_bytes"] += stream.request_bytes;
    times.insert(times.end(), stream.latency_ns.begin(), stream.latency_ns.end());
  }
  for (auto& s : after) {
    row["pages"] += s.pages;
    row["delta_pages"] += s.delta_pages;
    row["live_bytes"] += s.live_bytes;
    row["file_bytes"] += s.user_bytes;
    row["data_live_bytes"] += s.data_live_bytes;
  }
  if (o.Writes()) {
    Require(
        row["publishes"] == times.size() && !row["failures"] && row["data_bytes"] == row["operations"] * Batch::kStride,
        "publish accounting mismatch");
    Require(row["file_bytes"] == streams.size() * o.Blocks() * kMaxFileBytes, "overwrite changed logical length");
  }
  std::sort(times.begin(), times.end());
  const auto count = times.size();
  auto percentile = [&](uint64_t n) { return times.at((count * n + 99) / 100 - 1); };
  row["rpc_p50_ns"] = percentile(50);
  row["rpc_p95_ns"] = percentile(95);
  row["rpc_p99_ns"] = percentile(99);
  row["rpc_max_ns"] = times.back();
  row["requests"] = count;
  row["requests_per_s"] = count * 1000000 / row["elapsed_us"];
  row["ops_per_s"] = row["operations"] * 1000000 / row["elapsed_us"];
  row["ops_per_cpu_s"] = row["operations"] * 1000000 / std::max<uint64_t>(1, row["cpu_us"]);
  return row;
}

void Run(const Settings& o) {
  Node node(o);
  std::vector<Stream> streams;
  streams.reserve(o.writers);
  for (size_t i = 0; i < o.writers; ++i) streams.emplace_back(node, o, i);
  auto t = Clock::now();
  node.OnRuntime([&] {
    for (auto& stream : streams) stream.Prepare();
  });
  Counters check{{"setup_us", Micros(Clock::now() - t)}, {"restart", o.restart}};
  std::vector<std::string> rows;
  const auto step = o.interval ? o.interval : o.operations;
  for (size_t i = 0; i < o.operations; i += step) {
    auto end = std::min<size_t>(i + step, o.operations);
    rows.push_back(Json(o, "sample", Measure(node, o, streams, i, end)));
  }
  node.OnRuntime([&] {
    for (auto& stream : streams) stream.Finish();
    for (auto& stream : streams) check["verified"] += stream.Verify();
    if (o.restart) {
      t = Clock::now();
      node.Mount();
      check["remount_us"] = Micros(Clock::now() - t);
      for (auto& stats : node.Snapshot()) {
        check["replay_bytes"] += stats.replay_bytes;
        check["recovery_page_bytes"] += stats.recovery_page_bytes;
      }
      for (auto& stream : streams) check["verified_after_restart"] += stream.Verify();
    }
    if (o.probe_failures) {
      node.ProbeFailures();
      check["failure_probes"] = 2;
      for (auto& stream : streams) check["verified_after_faults"] += stream.Verify();
    }
  });
  if (o.tree != "off") streams.front().ReplayTree(rows);
  // A failed check must not leave a successful-looking throughput row.
  for (const auto& row : rows) std::cout << row << '\n';
  std::cout << Json(o, "verified", check) << '\n';
}
}  // namespace neofs::bench
