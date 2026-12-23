// One independent SDK process. A controller assigns a private directory and
// a common wall-clock start. Only completed operations enter the histogram.
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <bit>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <deque>
#include <future>
#include <numeric>
#include <random>
#include <thread>
#include <utility>

#include "budget.h"
#include "neofs/sdk.h"

namespace neofs::sdk::bench {
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
static constexpr unsigned stamp = 4096;
static constexpr unsigned large = 1 << 20;
static constexpr unsigned small = 16 << 10;
static uint64_t Us(Clock::time_point from) {
  return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - from).count();
}
static void Require(bool ok, const char* stage, int code = 0) {
  if (!ok) {
    std::fprintf(stderr, "trial failed stage=%s code=%d\n", stage, code);
    std::exit(1);
  }
}
static void Check(const Status& s, const char* stage) { Require(s.ok(), stage, s.code); }

// NM counters belong to the entire shard. Only the designated observer
// samples them, outside both the latency window and client RPC deltas.
static constexpr std::pair<const char*, uint64_t Stats::*> kOwnerCounters[] = {
    {"appends", &Stats::appends},
    {"syncs", &Stats::syncs},
    {"appended_bytes", &Stats::appended_bytes},
    {"append_us", &Stats::append_us},
    {"sync_us", &Stats::sync_us},
    {"read_us", &Stats::read_us},
    {"read_calls", &Stats::read_calls},
    {"page_hits", &Stats::page_hits},
    {"page_reads", &Stats::page_reads},
    {"delta_bytes", &Stats::delta_bytes},
    {"cleaning_us", &Stats::cleaning_us},
    {"data_gc_us", &Stats::data_gc_us},
    {"data_gc_steps", &Stats::data_gc_steps},
    {"data_gc_errors", &Stats::data_gc_errors},
    {"data_gc_read_bytes", &Stats::data_gc_read_bytes},
    {"data_gc_scanned", &Stats::data_gc_scanned},
    {"data_gc_bytes", &Stats::data_gc_bytes},
    {"data_gc_retired_bytes", &Stats::data_gc_retired_bytes}};
using OwnerSample = std::array<uint64_t, std::size(kOwnerCounters)>;
static OwnerSample ReadOwners(Client& sdk, uint16_t shards) {
  OwnerSample total{};
  for (uint16_t shard = 0; shard < shards; ++shard) {
    Stats current;
    Check(sdk.GetStats(shard, current), "nm-stats");
    for (size_t i = 0; i < total.size(); ++i) total[i] += current.*kOwnerCounters[i].second;
  }
  return total;
}

struct Sample {
  uint64_t ops = 0, bytes = 0, total_us = 0, calls = 0, max_us = 0;  // Logical completions, bytes and caller latency.
  std::array<uint64_t, 512> hist{};  // Lower 16 bins are exact microseconds, then 16 per power of two.
  void Add(Clock::time_point start, uint64_t n, uint64_t count = 1) {
    auto us = Us(start);
    auto shift = std::max<int>(std::bit_width(us), 5) - 5;
    auto i = std::min<uint64_t>(hist.size() - 1, (us >> shift) + shift * 16);
    ++hist[i];
    max_us = std::max(max_us, us);
    total_us += us;
    ops += count;
    bytes += n;
    ++calls;
  }
  void Merge(const Sample& row) {
    for (size_t i = 0; i < hist.size(); i++) hist[i] += row.hist[i];
    ops += row.ops;
    bytes += row.bytes;
    total_us += row.total_us;
    calls += row.calls;
    max_us = std::max(max_us, row.max_us);
  }
};
// Deterministic nonzero data with an address stamp in every block.
// Fixed traces can also identify which overwrite of a repeated offset won.
static void Fill(std::string& bytes, uint64_t file, uint64_t offset, uint32_t size, uint64_t generation) {
  bytes.assign(size, static_cast<char>(31 + (file + generation) % 193));
  for (uint32_t i = 0; i < size; i += stamp) {
    uint64_t tag[] = {file, offset + i, generation};
    std::memcpy(bytes.data() + i, tag, std::min<size_t>(sizeof(tag), size - i));
  }
}
static FileSource Source(uint64_t file, uint64_t size) {
  return {"part-" + std::to_string(file), size, [file](uint64_t offset, uint32_t n, std::string& bytes) {
            Fill(bytes, file, offset, n, 0);
            return Status{};
          }};
}
static int Trial(int argc, char** argv) {
  Require(argc == 10, "expected CO DIRECTORY PHASE JOBS DEPTH FILE_MIB SECONDS BATCH START_EPOCH_MS");
  std::string dir = argv[2], phase = argv[3];
  const auto jobs = std::stoul(argv[4]), depth = std::stoul(argv[5]), mib = std::stoul(argv[6]),
             seconds = std::stoul(argv[7]), batch = std::stoul(argv[8]);
  const auto epoch = std::stoll(argv[9]);
  const bool seed = phase == "seed", ingest = phase == "ingest", rw = phase == "randwrite", rr = phase == "randread";
  const bool queued = rw && EnvironmentNumber("NEOFS_BENCH_ASYNC_WRITES", 0);
  // Fix the overwrite trace across server variants, including repeated offsets.
  const auto writes = queued ? EnvironmentNumber("NEOFS_BENCH_WRITES_PER_FILE", 0) : 0;
  const auto reads = rr ? EnvironmentNumber("NEOFS_BENCH_READS_PER_FILE", 0) : 0;
  const auto after_writes = rr ? EnvironmentNumber("NEOFS_BENCH_AFTER_WRITES", 0) : 0;
  const bool ordered = (writes || after_writes) && EnvironmentNumber("NEOFS_BENCH_STAMP_WRITES", 0);
  const bool verify_all = rr && EnvironmentNumber("NEOFS_BENCH_VERIFY_ALL", 0);
  // Keep seed data and its verification stamps identical between IO sizes.
  const auto block = rr || rw ? EnvironmentNumber("NEOFS_BENCH_IO_BYTES", stamp) : stamp;
  Require(block == stamp || block == 65536, "io-bytes");
  const bool seqr = phase == "seqread", seqw = phase == "seqwrite";
  const unsigned max_depth = rr || queued ? 512 : 64;
  Require((seed || ingest || rw || rr || seqr || seqw) && jobs && jobs <= 64 && depth && depth <= max_depth &&
              (!(queued || rr) || jobs * depth <= kMaxReadBatch) && (rw || rr || depth == 1) && mib && mib <= 16384 &&
              seconds && seconds <= 900 && batch && batch <= 4096 && dir.starts_with("/trial-") &&
              dir.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_", 1) ==
                  std::string::npos,
          "geometry");
  Options o;
  ConfigureClient(o);
  o.coordinator_endpoints = argv[1];
  o.connections.blob_io_threads = EnvironmentNumber("NEOFS_BENCH_IO_THREADS", 0);
  o.connections.blob_max_inflight_rpcs = EnvironmentNumber("NEOFS_BENCH_INFLIGHT", 0);
  o.connections.blob_connections_per_disk = EnvironmentNumber("NEOFS_BENCH_DISK_CONNECTIONS", 0);
  // Separate the application's offered load from the queue capacity that
  // a normal SDK would derive from its CPU and memory budget.
  const auto auto_depth = EnvironmentNumber("NEOFS_BENCH_AUTO_DEPTH", 0);
  Require(auto_depth <= 1, "auto-depth");
  if (!auto_depth) {
    o.async_read_depth = std::max<uint32_t>(32, jobs * depth);
    o.async_write_depth = std::max<uint32_t>(32, jobs * depth);
  }
  o.async_read_workers = EnvironmentNumber("NEOFS_BENCH_READ_WORKERS", 0);
  o.async_write_workers = EnvironmentNumber("NEOFS_BENCH_WRITE_WORKERS", 0);
  o.batch_parallelism = EnvironmentNumber("NEOFS_BENCH_BATCH_PARALLELISM", 0);
  Client sdk;
  Check(sdk.Open(o), "open");
  FilesystemInfo fs;
  Check(sdk.GetFilesystemInfo(fs), "filesystem");
  Require(fs.shard_count == EnvironmentNumber("NEOFS_BENCH_SHARDS", fs.shard_count), "shard-count");
  const auto width = rw && !queued ? jobs * depth : jobs;
  const auto limits = sdk.GetClientStats();
  Require(rr || width <= limits.max_calls, "synchronous admission");
  Require(!rr || jobs * depth <= limits.settings.async_read_depth, "read queue depth");
  Require(!queued || jobs * depth <= limits.settings.async_write_depth, "write queue depth");
  uint64_t size = mib * large;
  Require(!rw || queued || size / block >= depth, "write-depth");
  // A second SDK can check random reads against both changed and untouched
  // blocks after an exclusive writer closes. Reconstruct the trace outside
  // the timed region. The read trace is independent of the write trace.
  const auto positions = size / block;
  // This permutation is just a verifier. Never compare its throughput with
  // the independent uniform random trace. The stride is coprime to all
  // supported file sizes, even when they are not a power of two.
  constexpr uint64_t stride = 104729;
  Require(!verify_all || (reads == positions && std::gcd(stride, positions) == 1), "full-readback");
  std::vector<std::vector<uint32_t>> overwritten(jobs);
  const auto trace_length = rr ? after_writes : (ordered ? writes : 0);
  if (trace_length) {
    for (size_t file = 0; file < jobs; ++file) {
      auto& marks = overwritten[file];
      marks.resize(positions);
      std::mt19937_64 rng(7289 + file);
      for (uint64_t i = 0; i < trace_length; ++i) marks[rng() % positions] = ordered ? i + 1 : 1;
    }
  }
  auto generation = [&](size_t file, uint64_t off) { return trace_length ? overwritten[file][off / block] : 0; };
  std::vector<FileHandle> handles(jobs);
  if (seed || ingest)
    Check(sdk.MkdirAll(dir, {.stripe_count = fs.shard_count}), "mkdir");
  else
    for (size_t i = 0; i < jobs; i++) {
      Check(sdk.OpenFile(dir + "/part-" + std::to_string(i), handles[i],
                         {.access = rw || seqw ? FileAccess::kReadWrite : FileAccess::kReadOnly,
                          .writer_mode = rw || seqw ? WriterMode::kExclusive : WriterMode::kShared}),
            "open-file");
    }
  auto read = [&](size_t id, uint64_t off, uint64_t gen) {
    std::string bytes, expected;
    Check(sdk.PRead(handles[id], off, block, bytes), "verify-pread");
    Fill(expected, ingest ? id * batch : id, off, block, gen);
    Require(expected == bytes, "verify-content");
  };
  if (rr || seqr) {
    // Warm immutable extent mappings. No content is retained by this SDK.
    for (size_t i = 0; i < jobs; i++)
      for (uint64_t pos = 0; pos < size; pos += 16 * large) read(i, pos, generation(i, pos));
  }
  std::vector<Sample> metrics(width);
  std::vector<std::vector<uint64_t>> verify(width);
  std::atomic<uint64_t> progress = 0;
  std::vector<std::thread> threads;
  std::barrier ready(width + 1);
  Clock::time_point start;
  for (size_t id = 0; id < width; ++id)
    threads.emplace_back([&, id] {
      auto& sample = metrics[id];
      const size_t file = rw && !queued ? id / depth : id;
      std::mt19937_64 random((after_writes ? 30937 : 7289) + id);
      std::string bytes, expected;
      ready.arrive_and_wait();
      const auto stop = start + std::chrono::seconds(seconds);
      if (rr || queued) {
        struct Pending {
          Clock::time_point tick;        // Includes submission and SDK queue delay.
          uint64_t offset;               // Byte address to verify.
          std::future<ReadResult> read;  // Set for a positioned read.
          std::future<Status> write;     // Set for a positioned write.
        };
        std::deque<Pending> queue;
        const auto operations = queued ? writes : reads;
        while (true) {
          while (queue.size() < depth && (operations ? sample.ops + queue.size() < operations : Clock::now() < stop)) {
            // Draining ready completions out of order does not change this
            // submission index. It includes all outstanding futures.
            const auto issued = sample.ops + queue.size();
            auto off = (verify_all ? issued * stride : random()) % positions * block;
            if (queued) {
              Fill(bytes, file, off, block, ordered ? issued + 1 : 1);
              queue.push_back({Clock::now(), off, {}, sdk.PWriteAsync(handles[file], off, bytes)});
            } else {
              queue.push_back({Clock::now(), off, sdk.PReadAsync(handles[file], off, block), {}});
            }
          }
          if (queue.empty()) break;
          // Keep one bounded window per job. An earlier slow request must
          // not leave already completed IO occupying all of its slots.
          // If none is ready, wait for the oldest once instead of spinning.
          if (queue.size() > 1) {
            auto ready = std::ranges::find_if(queue, [&](auto& p) {
              auto state = queued ? p.write.wait_for(0us) : p.read.wait_for(0us);
              return state == std::future_status::ready;
            });
            if (ready != queue.end() && ready != queue.begin()) std::iter_swap(ready, queue.begin());
          }
          auto& p = queue.front();
          if (queued) {
            Check(p.write.get(), "randwrite-async");
            sample.Add(p.tick, block);
            if (verify[id].size() < 128) verify[id].push_back(p.offset);
          } else {
            auto result = p.read.get();
            Check(result.status, "randread");
            sample.Add(p.tick, block);
            Fill(expected, file, p.offset, block, generation(file, p.offset));
            Require(result.data == expected, "random-content");
          }
          queue.pop_front();
          ++progress;
        }
        return;
      }
      for (uint64_t round = 0; seed || Clock::now() < stop; ++round) {
        if (seed || ingest) {
          std::vector<FileSource> sources;
          auto n = seed ? 1 : batch;
          for (size_t j = 0; j < n; j++)
            sources.push_back(Source(seed ? id : (round * jobs + id) * batch + j, seed ? size : small));
          std::vector<BatchResult> out;
          auto tick = Clock::now();
          auto s = sdk.IngestFiles(dir, sources, out);
          Check(s, "ingest");
          Require(out.size() == sources.size(), "ingest-count");
          for (const auto& row : out) Check(row.status, "ingest-row");
          sample.Add(tick, (seed ? size : small) * n, n);
          progress += n;
          if (seed) break;
        } else if (rw) {
          // Each writer lane uses a disjoint residue class in its job's file.
          auto off = (random() % (size / block / depth) * depth + id % depth) * block;
          Fill(bytes, file, off, block, 1);
          auto tick = Clock::now();
          Check(sdk.PWrite(handles[file], off, bytes), "randwrite");
          sample.Add(tick, block);
          if (verify[id].size() < 128) verify[id].push_back(off);
          ++progress;
        } else {
          auto off = round % mib * large;
          if (seqr) {
            auto tick = Clock::now();
            Check(sdk.PReadStream(handles[file], off, large, bytes), "seqread");
            sample.Add(tick, large);
            Fill(expected, file, off, large, 0);
            Require(bytes == expected, "sequential-content");
          } else {
            if (!off && round) {
              uint64_t at;
              Check(sdk.Seek(handles[file], 0, SeekWhence::kSet, at), "rewind");
            }
            Fill(bytes, file, off, large, 2);
            size_t n = 0;
            auto tick = Clock::now();
            Check(sdk.Write(handles[file], bytes, n), "seqwrite");
            Require(n == large, "short-write");
            sample.Add(tick, n);
          }
          ++progress;
        }
      }
    });
  const bool observe = EnvironmentNumber("NEOFS_BENCH_NM_STATS", 0) != 0;
  const auto nm_before = observe ? ReadOwners(sdk, fs.shard_count) : OwnerSample{};
  const auto before = sdk.GetClientStats();
  const auto now_ms = []() -> long {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
        .count();
  };
  if (epoch) {
    Require(now_ms() < epoch && epoch - now_ms() < 900000, "missed-start");
    std::this_thread::sleep_until(std::chrono::system_clock::time_point(std::chrono::milliseconds(epoch)));
  }
  auto wall = now_ms();
  auto cpu = std::clock();
  start = Clock::now();
  ready.arrive_and_wait();
  std::atomic<bool> finished = false;
  std::thread observer([&] {
    auto last = 0ull;
    while (!finished) {
      std::this_thread::sleep_for(100ms);
      auto elapsed = Us(start);
      if (elapsed < last + 1000000 || finished) continue;
      last = elapsed;
      // Cumulative process-local samples separate a cold file from repeated
      // mapping misses. Do not poll the NM while timing the data path.
      auto x = sdk.GetClientStats();
      std::fprintf(stderr,
                   "trial_sample phase=%s epoch_ms=%ld ops=%lu peer=%lu blob_reads=%lu direct_bytes=%lu publish=%lu "
                   "errors=%lu read_rpcs=%lu extent_hits=%lu extent_misses=%lu extent_bytes=%lu invalidations=%lu\n",
                   phase.c_str(), now_ms(), progress.load(), x.peer_rpcs - before.peer_rpcs,
                   x.data_blob_reads - before.data_blob_reads, x.direct_write_bytes - before.direct_write_bytes,
                   x.direct_publishes - before.direct_publishes, x.direct_errors - before.direct_errors,
                   x.read_rpcs - before.read_rpcs, x.extent_cache_hits - before.extent_cache_hits,
                   x.extent_cache_misses - before.extent_cache_misses, x.extent_cache_bytes,
                   x.extent_invalidations - before.extent_invalidations);
    }
  });
  for (auto& worker : threads) worker.join();
  // Include the final metadata barrier in end-to-end write throughput.
  const auto foreground = Us(start);
  if (rw || seqw)
    for (auto& h : handles) Check(sdk.FSync(h), "publish-writes");
  auto elapsed = Us(start);
  const auto cpu_us = static_cast<uint64_t>((std::clock() - cpu) * 1e6 / CLOCKS_PER_SEC);
  auto after = sdk.GetClientStats();
  if (queued) Require(after.async_writes - before.async_writes == progress.load(), "async-submissions");
  finished = true;
  const auto nm_after = observe ? ReadOwners(sdk, fs.shard_count) : OwnerSample{};
  observer.join();
  Sample sum;
  for (auto& x : metrics) sum.Merge(x);
  Require(sum.calls && sum.ops == progress, "empty-window");
  if (rw)
    for (size_t i = 0; i < width; i++)
      for (auto off : verify[i]) read(queued ? i : i / depth, off, ordered ? generation(i, off) : 1);
  if (seqw)
    for (size_t i = 0; i < jobs; i++) read(i, 0, 2);
  if (!seed && !ingest)
    for (auto& h : handles) Check(sdk.CloseFile(h), "close-file");
  if (seed || ingest)
    for (size_t i = 0; i < jobs; i++) {
      size_t index = seed ? i : i * batch;
      Check(sdk.OpenFile(dir + "/part-" + std::to_string(index), handles[i], {.access = FileAccess::kReadOnly}),
            "check-open");
      read(i, (seed ? size : small) - block, 0);
      Check(sdk.CloseFile(handles[i]), "check-close");
    }
  std::printf(
      "{\"phase\":\"%s\",\"start_ms\":%ld,\"elapsed_us\":%lu,\"jobs\":%lu,\"depth\":%lu,\"size_mib\":%lu,\"ops\":%lu,"
      "\"calls\":%lu,\"bytes\":%lu,\"total_us\":%lu,\"max_us\":%lu",
      phase.c_str(), wall, elapsed, jobs, depth, mib, sum.ops, sum.calls, sum.bytes, sum.total_us, sum.max_us);
  std::printf(",\"read_workers\":%u,\"write_workers\":%u,\"batch_parallelism\":%u", after.settings.async_read_workers,
              after.settings.async_write_workers, after.parallelism);
  std::printf(",\"async_read_depth\":%u,\"async_write_depth\":%u", after.settings.async_read_depth,
              after.settings.async_write_depth);
  if (rr || rw) std::printf(",\"io_bytes\":%u", block);
  std::printf(",\"blob_workers\":%u,\"blob_max_inflight_rpcs\":%u,\"publication_workers\":%u",
              after.settings.connections.blob_io_threads, after.settings.connections.blob_max_inflight_rpcs,
              after.settings.publication_workers);
  std::printf(",\"client_cpu_us\":%lu,\"ordered_stamps\":%d,\"full_readback\":%d", cpu_us, int(ordered),
              int(verify_all));
  if (rr) std::printf(",\"after_writes\":%u", after_writes);
  std::printf(",\"final_fsync_us\":%lu", rw || seqw ? elapsed - foreground : 0);
#define NEOFS_FIELD(name) std::printf(",\"" #name "\":%lu", after.name - before.name)
  NEOFS_FIELD(peer_rpcs);
  NEOFS_FIELD(read_rpcs);
  NEOFS_FIELD(grouped_reads);
  NEOFS_FIELD(read_groups);
  NEOFS_FIELD(extent_cache_hits);
  NEOFS_FIELD(extent_cache_misses);
  NEOFS_FIELD(extent_invalidations);
  std::printf(",\"extent_cache_bytes\":%lu", after.extent_cache_bytes);
  NEOFS_FIELD(data_blob_opens);
  NEOFS_FIELD(data_blob_retries);
  NEOFS_FIELD(data_blob_reads);
  NEOFS_FIELD(data_blob_bytes);
  NEOFS_FIELD(direct_write_bytes);
  NEOFS_FIELD(direct_metadata_bytes);
  NEOFS_FIELD(direct_prefetches);
  NEOFS_FIELD(direct_prefetch_hits);
  NEOFS_FIELD(direct_appends);
  NEOFS_FIELD(direct_syncs);
  NEOFS_FIELD(direct_publishes);
  NEOFS_FIELD(direct_errors);
  NEOFS_FIELD(direct_append_us);
  NEOFS_FIELD(direct_sync_us);
  NEOFS_FIELD(direct_publish_us);
  NEOFS_FIELD(queue_rejected);
  NEOFS_FIELD(async_writes);
  NEOFS_FIELD(write_groups);
  NEOFS_FIELD(write_rejected);
#undef NEOFS_FIELD
  if (observe) {
    for (size_t i = 0; i < nm_after.size(); ++i) {
      Require(nm_after[i] >= nm_before[i], "nm-counter-reset");
      std::printf(",\"nm_%s\":%lu", kOwnerCounters[i].first, nm_after[i] - nm_before[i]);
    }
  }
  std::printf(",\"hist\":[");
  for (size_t i = 0; i < sum.hist.size(); i++) std::printf("%s%lu", i ? "," : "", sum.hist[i]);
  std::puts("]}");
  return 0;
}
}  // namespace neofs::sdk::bench
int main(int argc, char** argv) { return neofs::sdk::bench::Trial(argc, argv); }
