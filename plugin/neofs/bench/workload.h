#pragma once
#include <algorithm>
#include <barrier>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "boundary.h"
#include "data_metrics.h"
#include "neofs/sdk.h"

namespace neofs::sdk::bench {
using Clock = std::chrono::steady_clock;
inline uint32_t Number(std::string_view text, uint32_t min, uint32_t max) {
  uint32_t n = 0;
  auto [p, ec] = std::from_chars(text.data(), text.data() + text.size(), n);
  if (ec != std::errc{} || p != text.data() + text.size() || n < min || n > max) {
    std::fprintf(stderr, "argument must be an integer in [%u,%u]\n", min, max);
    std::exit(2);
  }
  return n;
}
inline void Require(bool ok, const char* op, int code = 0) {
  if (ok) return;
  std::fprintf(stderr, "verification failed op=%s status=%d\n", op, code);
  std::exit(1);
}
inline void Verify(const Status& s, const char* op) {
  if (s.ok()) return;
  std::fprintf(stderr, "operation failed op=%s status=%d cause=%d detail=%s\n", op, s.code, s.cause_code,
               s.message.c_str());
  std::exit(1);
}
struct Counters {
  Stats data;                     // Data Blob gauges and counters across owners.
  uint64_t peer_reads = 0;        // Read and lookup wire attempts across SDK instances.
  uint64_t async_peer_rpcs = 0;   // Read and lookup RPCs submitted to the native asynchronous transport.
  uint64_t grouped_reads = 0;     // Scalar submissions packed into shared SDK requests.
  uint64_t read_groups = 0;       // Multi-submission SDK groups before shard routing.
  uint64_t read_us = 0;           // Combined demand read service times, in microseconds.
  uint64_t append_us = 0;         // Combined normal append times, in microseconds.
  uint64_t sync_us = 0;           // Combined foreground publication times, in microseconds.
  uint64_t cleaning_us = 0;       // Combined time in segment rotation, in microseconds.
  uint64_t content_hits = 0;      // Files read completely from the immutable content cache.
  uint64_t reclaimed = 0;         // Reachable bytes retired by confirmed segment switches, net of replacements.
  uint64_t sparse = 0;            // Additional low-utilization segments evacuated.
  uint64_t relocation_reads = 0;  // Bytes read by the cleaner outside demand reads.
  uint64_t content = 0;           // Physical ranges used for file contents.
  uint64_t ranges = 0;            // Physical ranges submitted to the SDK.
  uint64_t gap_bytes = 0;         // Extra data read to merge ranges.
  uint64_t read_calls = 0;        // Demand SDK read submissions.
  uint64_t reads = 0;             // Demand page reads across all owners.
  uint64_t hits = 0;              // Decoded page cache hits.
  uint64_t writes = 0;            // Number of normal foreground append groups.
  uint64_t syncs = 0;             // Successful synchronization barriers on the normal commit path.
  uint64_t collections = 0;       // Segment rotations triggered by pressure.
  uint64_t gc_bytes = 0;          // Bytes written in replacement segments.
  uint64_t deltas = 0;            // Page deltas committed across owners.
  uint64_t appended = 0;          // Encoded foreground stripes.
  uint64_t relocated = 0;         // Live pages copied by the cleaner.
  uint64_t storage = 0;           // Reachable segment lengths before replication.
  uint64_t tail = 0;              // Sum of current append offsets.
  uint64_t live = 0;              // Size of latest page images.
  uint64_t pages = 0;             // Current pages across the namespace.
};
class Workload {
 public:
  Workload(Options options, uint32_t threads, uint32_t clients, uint32_t count, uint32_t bytes, uint32_t passes,
           uint32_t batch, bool api)
      : options_(options),
        threads_(threads),
        count_(count),
        passes_(passes),
        batch_(batch),
        value_(bytes, 'x'),
        replacement_(bytes, 'y'),
        ids_(count) {
    if (api) {
      options_.async_read_depth = ((threads + clients - 1) / clients) * batch;
      Boundary(true);
    }
    auto start = Clock::now();
    for (uint32_t i = 0; i < clients; i++) {
      auto& s = clients_.emplace_back(std::make_unique<Client>());
      Verify(s->Open(options_), "Open");
    }
    if (api) {
      auto seconds = std::chrono::duration<double>(Clock::now() - start).count();
      std::printf(
          "{\"phase\":\"Open\",\"round\":0,\"threads\":1,\"clients\":%u,\"shards\":%u,"
          "\"operations\":%u,\"seconds\":%.9f,\"ops_s\":%.2f,\"mean_us\":%.2f}\n",
          clients, options_.shard_count, clients, seconds, clients / seconds, 1e6 * seconds / clients);
      std::fflush(stdout);
      Boundary(false);
    }
    for (uint32_t i = 0; i < count; i++) {
      char buf[48];
      std::snprintf(buf, sizeof(buf), "record-%08u.dat", i);
      names_.emplace_back(buf);
    }
  }
  void Round(uint32_t round);
  void WorkerDirectories(uint32_t round, uint32_t stride);
  void ApiRound(uint32_t round);

 private:
  // Precompute placement outside the timed move, without assuming a hash implementation.
  std::string Target(DirectoryHandle dir, const std::string& name, bool cross = false) const {
    const auto& sdk = *clients_.front();
    uint16_t source = 0, dest = 0;
    Verify(sdk.ShardFor(dir, name, source), "source placement");
    auto target = "new-" + name;
    for (unsigned suffix = 0; suffix < 65536; ++suffix) {
      Verify(sdk.ShardFor(dir, target, dest), "target placement");
      if ((source != dest) == cross) return target;
      target = "new-" + name + "-" + std::to_string(suffix);
    }
    Require(false, "target placement");
    return {};
  }
  void Paths(const std::string& prefix);
  void FilesByName(DirectoryHandle dir);
  void FilesByHandle(DirectoryHandle dir);
  void Batches(DirectoryHandle dir, const std::string& path);
  void Lists(DirectoryHandle dir);
  void Moves(DirectoryHandle dir);
  uint64_t Attempts() const {
    uint64_t n = 0;
    for (const auto& client : clients_) n += client->GetClientStats().peer_rpcs;
    return n;
  }
  Counters Snapshot() const {
    Counters c;
    for (const auto& client : clients_) {
      const auto stats = client->GetClientStats();
      c.peer_reads += stats.read_rpcs;
      c.async_peer_rpcs += stats.async_peer_rpcs;
      c.grouped_reads += stats.grouped_reads;
      c.read_groups += stats.read_groups;
    }
    for (uint16_t i = 0; i < options_.shard_count; i++) {
      Stats s;
      Verify(clients_.front()->GetStats(i, s), "GetStats");
      c.read_us += s.read_us;
      c.append_us += s.append_us;
      c.sync_us += s.sync_us;
      c.cleaning_us += s.cleaning_us;
      c.ranges += s.read_ranges;
      c.content += s.content_ranges;
      c.content_hits += s.content_hits;
      c.reclaimed += s.reclaimed_bytes;
      c.sparse += s.sparse_segments;
      c.relocation_reads += s.relocation_read_bytes;
      c.gap_bytes += s.gap_bytes;
      c.read_calls += s.read_calls;
      c.reads += s.page_reads;
      c.hits += s.page_hits;
      c.writes += s.appends;
      c.syncs += s.syncs;
      c.deltas += s.delta_records;
      c.appended += s.appended_bytes;
      c.relocated += s.relocated_bytes;
      c.storage += s.storage_bytes;
      AddData(c.data, s);
      c.collections += s.collections;
      c.gc_bytes += s.copied_bytes;
      c.tail += s.tail_bytes;
      c.live += s.live_bytes;
      c.pages += s.pages;
    }
    return c;
  }
  template <typename F>
  void Phase(const char* name, uint32_t count, F op, uint32_t entries = 1, uint32_t workers = 0) {
    if (!workers) workers = threads_;
    auto a = Snapshot();
    auto attempts = Attempts();
    bench::Boundary(true);
    std::vector<uint64_t> latency(count);
    std::vector<std::thread> threads;
    Clock::time_point start;
    std::barrier go(workers, [&]() noexcept { start = Clock::now(); });
    for (uint32_t t = 0; t < workers; t++)
      threads.emplace_back([&, t] {
        auto& client = *clients_[t % clients_.size()];
        go.arrive_and_wait();
        for (uint32_t i = t; i < count; i += workers) {
          auto first = Clock::now();
          op(client, i % count_);
          latency[i] = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - first).count();
        }
      });
    for (auto& thread : threads) thread.join();
    const auto seconds = std::chrono::duration<double>(Clock::now() - start).count();
    attempts = Attempts() - attempts;
    auto b = Snapshot();
    std::sort(latency.begin(), latency.end());
    auto percentile = [&](size_t p) { return latency[(count * p + 99) / 100 - 1] / 1000.0; };
    std::printf(
        "{\"worker_directories\":%s,\"neighbor_stride\":%u,\"round\":%u,\"phase\":\"%s\",\"threads\":%u,\"clients\":%"
        "zu,\"shards\":%u,"
        "\"entries_per_call\":%u,\"files\":%u,\"bytes\":%zu,\"operations\":%u,\"seconds\":%.6f,\"ops_s\":%.1f,"
        "\"entries_s\":%.1f,\"peer_rpcs\":%lu,\"peer_reads\":%lu,\"async_peer_rpcs\":%lu,"
        "\"grouped_reads\":%lu,\"read_groups\":%lu,"
        "\"p50_us\":%.2f,\"p95_us\":%.2f,\"p99_us\":%.2f,\"max_us\":%.2f,"
        "\"read_us\":%lu,\"append_us\":%lu,\"sync_us\":%lu,\"cleaning_us\":%lu,"
        "\"content_hits\":%lu,\"reclaimed_bytes\":%lu,\"sparse_segments\":%lu,\"relocation_read_bytes\":%lu,"
        "\"content_ranges\":%lu,\"ranges\":%lu,\"gap_bytes\":%lu,\"read_calls\":%lu,\"reads\":%lu,\"hits\":%lu,"
        "\"appends\":%lu,\"syncs\":%lu,"
        "\"collections\":%lu,\"gc_bytes\":%"
        "lu,"
        "\"delta_records\":%lu,\"appended\":%lu,\"relocated\":%lu,\"storage\":%lu,"
        "\"tail_before\":%lu,\"tail_after\":%lu,\"live\":%lu,\"pages\":%lu%s}\n",
        stride_ ? "true" : "false", stride_, round_, name, workers, clients_.size(), options_.shard_count, entries,
        count_, value_.size(), count, seconds, count / seconds, double(count) * entries / seconds, attempts,
        b.peer_reads - a.peer_reads, b.async_peer_rpcs - a.async_peer_rpcs, b.grouped_reads - a.grouped_reads,
        b.read_groups - a.read_groups, percentile(50), percentile(95), percentile(99), percentile(100),
        b.read_us - a.read_us, b.append_us - a.append_us, b.sync_us - a.sync_us, b.cleaning_us - a.cleaning_us,
        b.content_hits - a.content_hits, b.reclaimed - a.reclaimed, b.sparse - a.sparse,
        b.relocation_reads - a.relocation_reads, b.content - a.content, b.ranges - a.ranges, b.gap_bytes - a.gap_bytes,
        b.read_calls - a.read_calls, b.reads - a.reads, b.hits - a.hits, b.writes - a.writes, b.syncs - a.syncs,
        b.collections - a.collections, b.gc_bytes - a.gc_bytes, b.deltas - a.deltas, b.appended - a.appended,
        b.relocated - a.relocated, b.storage, a.tail, b.tail, b.live, b.pages, DataFields(b.data, a.data).c_str());
    std::fflush(stdout);
    bench::Boundary(false);
  }
  Options options_;                               // Same topology passed to each independent client.
  uint32_t threads_;                              // Concurrent callers using all clients.
  uint32_t count_;                                // Total files in a round, shared or partitioned by worker.
  uint32_t passes_;                               // Repetitions of each read-only operation.
  uint32_t batch_;                                // Number of names per batch-capable call.
  uint32_t stride_ = 0;                           // Positive neighbor distance in the independent-directory workload.
  uint32_t round_ = 0;                            // Unique suffix for this run's directory.
  std::string value_;                             // First expected file contents.
  std::string replacement_;                       // Expected contents after overwrite.
  std::vector<Inode> ids_;                        // One identifier per generated filename.
  std::vector<std::string> names_;                // Immutable input names shared by callers.
  std::vector<std::unique_ptr<Client>> clients_;  // Own independent peer pools.
};
}  // namespace neofs::sdk::bench
