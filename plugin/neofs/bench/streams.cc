// Checked file ingest and reads through the installed SDK, with a fresh NM and
// SDK between stages. Local and callback sources use the same names and contents.
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <numeric>
#include <random>
#include <thread>
#include <tuple>

#include "boundary.h"
#include "budget.h"
#include "data_metrics.h"
#include "neofs/sdk.h"

namespace neofs::sdk::bench {
namespace {
using Clock = std::chrono::steady_clock;
void Require(bool ok, const char* op, int code = 0) {
  if (!ok) {
    std::fprintf(stderr, "stream benchmark failed op=%s code=%d\n", op, code);
    std::exit(1);
  }
}
void Check(const Status& s, const char* op) { Require(s.ok(), op, s.code); }
std::string Name(uint64_t i) {
  static const std::string prefix = [] {
    const auto* raw = std::getenv("NEOFS_BENCH_STREAM_PREFIX");
    std::string_view name = raw ? raw : "stream";
    Require(!name.empty() && name.size() <= 100 &&
                name.find_first_not_of("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_-") ==
                    std::string_view::npos,
            "stream prefix");
    return std::string(name) + "-";
  }();
  return prefix + std::to_string(i);
}
uint64_t Hash(uint64_t n) {
  n = (n ^ (n >> 30)) * 0xbf58476d1ce4e5b9ull;
  n = (n ^ (n >> 27)) * 0x94d049bb133111ebull;
  return n ^ (n >> 31);
}
Status Generate(uint64_t id, uint64_t pos, uint32_t length, std::string& out) {
  out.resize(length);
  for (unsigned j = 0; j < length;) {
    auto word = Hash(((id + 1) * 0x9e3779b97f4a7c15ull) ^ (pos / 4096));
    auto n = std::min<uint32_t>(length - j, 4096 - pos % 4096);
    std::fill_n(out.data() + j, n, static_cast<char>(word));
    for (size_t i = 0; i < 8 && i < n; ++i) out[j + i] = static_cast<char>(word >> (i * 8));
    pos += n;
    j += n;
  }
  return {};
}
struct Histogram {
  std::array<uint64_t, 4096> bins{};  // Logarithmic microsecond buckets, 64 subdivisions per power of two.
  uint64_t count = 0;  // Completed tasks, one latency sample per submitted SDK operation or ingest window.
  void Record(Clock::duration elapsed) {
    auto us = std::max<uint64_t>(1, std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count());
    auto shift = std::bit_width(us) - 1;
    bins[shift * 64 + ((us << 6) >> shift) - 64]++;
    ++count;
  }
  uint64_t Percentile(unsigned pct) const {
    uint64_t seen = 0;
    for (unsigned i = 0; i < bins.size(); ++i)
      if ((seen += bins[i]) * 100 >= count * pct) return ((64ull + i % 64) << (i / 64)) / 64;
    return 0;
  }
};
struct Workload {
  Client sdk;                                   // One shared SDK across all user threads.
  uint16_t shards;                              // Fixed physical shard count.
  unsigned threads;                             // Concurrent callers in the timed loop.
  unsigned files;                               // Dataset cardinality.
  uint64_t size;                                // Bytes in each generated file.
  uint32_t rpc_merge_filesize_upper_limit = 0;  // Per-file RPC merge limit in bytes from the superblock.
  IngestOptions ingest;                         // Per-call packing bounds for creation.
  unsigned batch;                               // Files per ingest, blocks per write or async depth per job.
  unsigned passes;                              // Pass count, or duration in seconds for timed async reads.
  uint32_t stream_id = 0;                       // Independent random position sequence for each load generator.

  // Prepare local files outside the timed interval. Include lookup, open, reads
  // and close in the measured SDK call. Bound scratch space even for large files.
  std::string PrepareLocal() const {
    auto root = (std::filesystem::temp_directory_path() / "neofs-streams-XXXXXX").string();
    Require(mkdtemp(root.data()) != nullptr, "local directory");
    std::string buffer;
    for (unsigned i = 0; i < files; ++i) {
      std::ofstream file(root + "/" + Name(i), std::ios::binary);
      Require(file.good(), "local input");
      for (uint64_t offset = 0; offset < size; offset += buffer.size()) {
        Check(Generate(i, offset, std::min<uint64_t>(size - offset, kMaxRangeBytes), buffer), "generate local file");
        file.write(buffer.data(), buffer.size());
        Require(file.good(), "local input");
      }
      file.close();
      Require(file.good(), "local input");
    }
    return root;
  }

  Stats Snapshot() {
    Stats total;
    for (uint16_t i = 0; i < shards; ++i) {
      Stats current;
      Check(sdk.GetStats(i, current), "stats");
      AddData(total, current);
      total.appends += current.appends;
      total.syncs += current.syncs;
      total.read_calls += current.read_calls;
      total.content_ranges += current.content_ranges;
      total.content_hits += current.content_hits;
      total.page_hits += current.page_hits;
      total.page_reads += current.page_reads;
      total.read_us += current.read_us;
      total.appended_bytes += current.appended_bytes;
      total.append_us += current.append_us;
      total.sync_us += current.sync_us;
    }
    return total;
  }
  void Run(const char* phase, uint64_t operations, uint64_t bytes, auto work) {
    std::atomic<uint64_t> cursor{0};
    Measure(phase, operations, bytes, [&](unsigned, Histogram& sample, Clock::time_point) {
      while (true) {
        auto task = cursor.fetch_add(1, std::memory_order_relaxed);
        if (task >= operations) break;
        auto issued = Clock::now();
        work(task);
        sample.Record(Clock::now() - issued);
      }
    });
  }

  // Each job keeps its own FIFO of outstanding handle reads. Stop issuing
  // at the deadline, then verify and charge every completion, including
  // the drain. Time in the FIFO is part of the observed caller latency.
  void AsyncRandom(unsigned windows) {
    std::vector<FileHandle> handles(files);
    for (unsigned i = 0; i < files; ++i)
      Check(sdk.OpenFile("/", Name(i), handles[i], {.access = FileAccess::kReadOnly}), "open async");
    struct Pending {
      Clock::time_point issued;        // Start of submission, before SDK admission.
      uint64_t file;                   // Input ordinal for deterministic content checks.
      uint64_t offset;                 // Aligned byte position in this file.
      std::future<ReadResult> result;  // Owns the response until verification.
    };
    const auto blocks = size / kMaxFileBytes;
    // Keep the handles and each job's next random position across windows.
    // Replaying the same prefix would bias the second window towards cache hits.
    std::vector<uint64_t> cursors(threads);
    std::iota(cursors.begin(), cursors.end(), uint64_t{stream_id} << 32);
    for (unsigned window = 1; window <= windows; ++window) {
      Measure(
          "async-random-4k", 0, 0,
          [&](unsigned t, Histogram& sample, Clock::time_point start) {
            std::deque<Pending> queue;
            const auto stop = start + std::chrono::seconds(passes);
            uint64_t index = cursors[t];
            std::string expected;
            while (true) {
              while (queue.size() < batch && Clock::now() < stop) {
                const auto id = Hash(index + 991) % files;
                const auto offset = Hash(index + 17) % blocks * kMaxFileBytes;
                index += threads;
                queue.push_back({Clock::now(), id, offset, sdk.PReadAsync(handles[id], offset, kMaxFileBytes)});
              }
              if (queue.empty()) break;
              auto& pending = queue.front();
              auto result = pending.result.get();
              Check(result.status, "async read");
              Check(Generate(pending.file, pending.offset, kMaxFileBytes, expected), "generate");
              Require(result.data == expected, "async bytes");
              sample.Record(Clock::now() - pending.issued);
              queue.pop_front();
            }
            cursors[t] = index;
          },
          batch, window);
    }
    for (auto& handle : handles) Check(sdk.CloseFile(handle), "close async");
  }

  void Measure(const char* phase, uint64_t operations, uint64_t bytes, auto worker_body, unsigned depth = 0,
               unsigned window = 0) {
    auto before = Snapshot();
    auto sends = sdk.GetClientStats();
    std::vector<Histogram> samples(threads);
    std::vector<std::thread> workers;
    Boundary(true);
    auto start = Clock::now();
    for (unsigned t = 0; t < threads; ++t) workers.emplace_back([&, t] { worker_body(t, samples[t], start); });
    for (auto& worker : workers) worker.join();
    const double elapsed = std::chrono::duration<double>(Clock::now() - start).count();
    const auto completed = sdk.GetClientStats();
    const auto peer_calls = completed.peer_rpcs - sends.peer_rpcs;
    auto after = Snapshot();
    Histogram latency;
    for (auto& worker : samples) {
      for (size_t i = 0; i < worker.bins.size(); ++i) latency.bins[i] += worker.bins[i];
      latency.count += worker.count;
    }
    auto data = DataFields(after, before);
    data += ",\"extent_cache_enabled\":" + std::to_string(sends.settings.extent_cache_capacity_bytes != 0) +
            ",\"extent_cache_capacity_bytes\":" + std::to_string(sends.settings.extent_cache_capacity_bytes) +
            ",\"extent_cache_hits\":" + std::to_string(completed.extent_cache_hits - sends.extent_cache_hits) +
            ",\"extent_cache_misses\":" + std::to_string(completed.extent_cache_misses - sends.extent_cache_misses) +
            ",\"extent_cache_bytes\":" + std::to_string(completed.extent_cache_bytes) +
            ",\"extent_invalidations\":" + std::to_string(completed.extent_invalidations - sends.extent_invalidations) +
            ",\"token_heartbeats\":" + std::to_string(completed.token_heartbeats - sends.token_heartbeats) +
            ",\"token_failures\":" + std::to_string(completed.token_failures - sends.token_failures);
    if (depth) {
      Require(latency.count > 0, "empty timed read");
      operations = latency.count;
      bytes = operations * kMaxFileBytes;
      data += ",\"window\":" + std::to_string(window) + ",\"depth\":" + std::to_string(depth) +
              ",\"files\":" + std::to_string(files) + ",\"file_bytes\":" + std::to_string(size) +
              ",\"stream_id\":" + std::to_string(stream_id) +
              ",\"async_workers\":" + std::to_string(sends.settings.async_read_workers);
    }
    Require(latency.count == operations, "sample-count");
    data += ",\"peer_rpcs\":" + std::to_string(peer_calls);
    data += ",\"data_blob_opens\":" + std::to_string(completed.data_blob_opens - sends.data_blob_opens) +
            ",\"data_blob_reads\":" + std::to_string(completed.data_blob_reads - sends.data_blob_reads) +
            ",\"data_blob_bytes\":" + std::to_string(completed.data_blob_bytes - sends.data_blob_bytes) +
            ",\"data_blob_retries\":" + std::to_string(completed.data_blob_retries - sends.data_blob_retries);
    data += ",\"page_hits\":" + std::to_string(after.page_hits - before.page_hits) +
            ",\"read_us\":" + std::to_string(after.read_us - before.read_us);
    // Time spent in Meta Blob operations, cumulative across owners. Do not add
    // this to elapsed time, or attribute the data stream to the same timers.
    data += ",\"append_us\":" + std::to_string(after.append_us - before.append_us) +
            ",\"sync_us\":" + std::to_string(after.sync_us - before.sync_us);
    if (std::string_view(phase).ends_with("random-4k")) {
      data += ",\"read_rpc_items\":" + std::to_string(sends.settings.max_reads_per_rpc);
      data += ",\"blocks\":" + std::to_string(bytes / kMaxFileBytes) +
              ",\"blocks_s\":" + std::to_string((bytes / kMaxFileBytes) / elapsed);
    }
    if (std::string_view(phase).starts_with("ingest-files")) {
      data +=
          ",\"files\":" + std::to_string(files) + ",\"files_s\":" + std::to_string(files / elapsed) +
          ",\"file_bytes\":" + std::to_string(size) + ",\"files_per_call\":" + std::to_string(batch) +
          ",\"rpc_merge_filesize_upper_limit\":" + std::to_string(rpc_merge_filesize_upper_limit) +
          ",\"rpc_buffer_bytes\":" + std::to_string(ingest.rpc_buffer_bytes.value_or(sends.settings.ingest_rpc_bytes)) +
          ",\"max_files_per_rpc\":" +
          std::to_string(ingest.max_files_per_rpc.value_or(sends.settings.ingest_rpc_files));
    }
    std::printf(
        "{\"phase\":\"%s\",\"threads\":%u,\"bytes\":%lu,\"operations\":%lu,\"seconds\":%.6f,"
        "\"mib_s\":%.3f,\"ops_s\":%.3f,\"p50_us\":%lu,\"p99_us\":%lu,\"syncs\":%lu,"
        "\"meta_bytes\":%lu,\"read_calls\":%lu,\"content_ranges\":%lu,\"content_hits\":%lu,"
        "\"page_reads\":%lu,\"create_rpcs\":%lu,\"read_rpcs\":%lu%s}\n",
        phase, threads, bytes, operations, elapsed, bytes / 1048576.0 / elapsed, operations / elapsed,
        latency.Percentile(50), latency.Percentile(99), after.syncs - before.syncs,
        after.appended_bytes - before.appended_bytes, after.read_calls - before.read_calls,
        after.content_ranges - before.content_ranges, after.content_hits - before.content_hits,
        after.page_reads - before.page_reads, sdk.GetClientStats().create_rpcs - sends.create_rpcs,
        sdk.GetClientStats().read_rpcs - sends.read_rpcs, data.c_str());
    std::fflush(stdout);
    Boundary(false);
  }
  void AppendFiles() {
    Run("create-append", files, files * size, [&](auto i) {
      Entry entry;
      Check(sdk.CreateFile("/", Name(i), entry), "create");
      std::string data;
      for (uint64_t p = 0; p < size; p += kMaxRangeBytes) {
        Generate(i, p, std::min<uint64_t>(kMaxRangeBytes, size - p), data);
        uint64_t offset = 0;
        Check(sdk.Append("/", Name(i), data, offset), "append");
        Require(offset == p, "offset");
      }
    });
  }
  void Ingest(bool local) {
    const auto root = local ? PrepareLocal() : std::string{};
    Run(local ? "ingest-files-local" : "ingest-files", (files + batch - 1) / batch, files * size, [&](auto task) {
      const uint64_t first = task * batch, last = std::min<uint64_t>(files, first + batch);
      std::vector<BatchResult> results;
      if (local) {
        std::vector<std::string> paths;
        paths.reserve(last - first);
        for (auto i = first; i < last; ++i) paths.push_back(root + "/" + Name(i));
        Check(sdk.IngestFiles("/", paths, results, ingest), "ingest paths");
      } else {
        std::vector<FileSource> sources;
        sources.reserve(last - first);
        for (auto i = first; i < last; ++i)
          sources.push_back(
              {Name(i), size, [i](uint64_t p, uint32_t n, std::string& out) { return Generate(i, p, n, out); }});
        Check(sdk.IngestFiles("/", sources, results, ingest), "ingest callbacks");
      }
      Require(results.size() == last - first, "response size");
      for (size_t i = 0; i < results.size(); ++i) {
        Check(results[i].status, "item");
        Require(results[i].entry.name == Name(first + i) && results[i].entry.size == size, "ingest reply");
      }
    });
    if (local) std::filesystem::remove_all(root);
  }
  void Read(uint64_t id, uint64_t pos, uint32_t n) {
    std::string actual, expected;
    Check(sdk.PRead("/", Name(id), pos, n, actual), "pread");
    Generate(id, pos, n, expected);
    Require(actual == expected, "contents");
  }
  void Many(const char* phase, uint64_t count, uint64_t bytes, unsigned width, auto descriptor) {
    Run(phase, (count + width - 1) / width, bytes, [&](uint64_t task) {
      std::vector<RangeInput> inputs;
      std::vector<uint64_t> ids;
      for (uint64_t i = task * width; i < std::min(count, (task + 1) * width); ++i) {
        auto [id, p, n] = descriptor(i);
        ids.push_back(id);
        inputs.push_back({Name(id), p, n});
      }
      std::vector<BatchResult> ranges;
      Check(sdk.MultiPRead("/", inputs, ranges), "pread many");
      Require(ranges.size() == inputs.size(), "range count");
      std::string expected;
      for (size_t i = 0; i < inputs.size(); ++i) {
        Check(ranges[i].status, "range");
        Generate(ids[i], inputs[i].offset, inputs[i].length, expected);
        Require(ranges[i].data == expected && ranges[i].entry.size == size && ranges[i].entry.name == inputs[i].name,
                "range bytes");
      }
    });
  }
  // Each pass visits every block exactly once. All concurrent writers own
  // disjoint offsets. Expected contents depend on the pass and block only,
  // including during the independent cold verification after NM restart.
  void Random(bool reopen) {
    const uint64_t blocks = size / kMaxFileBytes;
    Require(batch <= kMaxBatch && size % kMaxFileBytes == 0 && blocks * files <= (1u << 22) && files <= 256,
            "random geometry");
    if (!reopen) Ingest(false);
    std::vector<FileHandle> handles(files);
    for (unsigned i = 0; i < files; ++i) Check(sdk.OpenFile("/", Name(i), handles[i]), "open random");
    std::vector<uint32_t> order(files * blocks);
    std::iota(order.begin(), order.end(), 0);
    std::mt19937_64 rng(917);
    auto sweep = [&](const char* phase, unsigned epoch, bool write) {
      std::shuffle(order.begin(), order.end(), rng);
      if (write && batch > 1) {
        // Group each file's shuffled offsets before starting the clock.
        // The file mix and number of overwritten blocks stay constant.
        std::vector<std::vector<uint64_t>> positions(files);
        for (auto block : order) positions[block / blocks].push_back(block % blocks * kMaxFileBytes);
        Run("multi-pwrite-random-4k", files * ((blocks + batch - 1) / batch), size * files, [&](uint64_t i) {
          const auto id = i % files;
          const auto first = i / files * batch;
          const auto n = std::min<uint64_t>(batch, blocks - first);
          std::vector<std::string> contents(n);
          std::vector<WriteRange> ranges(n);
          for (size_t j = 0; j < n; ++j) {
            const auto offset = positions[id][first + j];
            Generate(files * uint64_t(epoch) + id, offset, kMaxFileBytes, contents[j]);
            ranges[j] = {offset, contents[j]};
          }
          Check(sdk.MultiPWrite(handles[id], ranges), "grouped random overwrite");
        });
        return;
      }
      Run(phase, order.size(), size * files, [&](uint64_t i) {
        const auto id = order[i] / blocks;
        const auto offset = order[i] % blocks * kMaxFileBytes;
        std::string expected;
        Generate(files * uint64_t(epoch) + id, offset, kMaxFileBytes, expected);
        if (write) {
          Check(sdk.PWrite(handles[id], offset, expected), "random overwrite");
        } else {
          std::string actual;
          Check(sdk.PRead(handles[id], offset, kMaxFileBytes, actual), "random read");
          Require(actual == expected, "random block contents");
        }
      });
    };
    if (reopen) {
      sweep("reopen-random-4k", passes, false);
      // Read across physical discontinuities on the same handles. Count the
      // first scan separately so that a cold map cannot hide repeated misses.
      const auto scans = EnvironmentNumber("NEOFS_BENCH_RANDOM_RESCANS", 0);
      Require(scans <= 100, "random rescans");
      const auto chunks = (size + kMaxRangeBytes - 1) / kMaxRangeBytes;
      for (unsigned pass = 0; pass < scans; ++pass) {
        Run(pass ? "fragmented-rescan" : "fragmented-scan", files * chunks, files * size, [&](uint64_t task) {
          const auto id = task % files;
          const auto pos = task / files * kMaxRangeBytes;
          const auto n = std::min<uint64_t>(kMaxRangeBytes, size - pos);
          std::string actual, expected;
          Check(sdk.PRead(handles[id], pos, n, actual), "fragmented read");
          Generate(files * uint64_t(passes) + id, pos, n, expected);
          Require(actual == expected, "fragmented contents");
        });
      }
    } else {
      sweep("initial-random-4k", 0, false);
      for (unsigned pass = 1; pass <= passes; ++pass) {
        sweep("pwrite-random-4k", pass, true);
        sweep("pread-random-4k", pass, false);
      }
    }
    for (auto& h : handles) Check(sdk.CloseFile(h), "close random");
  }

  void VerifyStream() {
    const auto length = EnvironmentNumber("NEOFS_BENCH_STREAM_READ_BYTES", 0);
    if (!length) return;
    Require(length <= (4u << 20) && files <= 256, "stream read geometry");
    std::vector<FileHandle> handles(files);
    for (unsigned i = 0; i < files; ++i) Check(sdk.OpenFile("/", Name(i), handles[i]), "open stream");
    const auto chunks = (size + length - 1) / length;
    for (unsigned pass = 0; pass < passes; ++pass) {
      Run(pass ? "stream-rescan" : "stream-scan", files * chunks, files * size, [&](uint64_t task) {
        const auto id = task % files;
        const auto pos = task / files * length;
        const auto n = std::min<uint64_t>(length, size - pos);
        std::string actual, expected;
        Check(sdk.PReadStream(handles[id], pos, length, actual), "positioned stream read");
        Generate(id, pos, n, expected);
        Require(actual == expected, "stream contents");
      });
    }
    for (auto& h : handles) Check(sdk.CloseFile(h), "close stream");
  }
  void VerifyMany() {
    Require(batch <= kMaxBatch, "range width");
    const auto chunks = (size + kMaxRangeBytes - 1) / kMaxRangeBytes;
    Many("many-sequential", chunks * files * passes, size * files * passes, std::min(4u, batch), [&](auto task) {
      auto pos = task % chunks * kMaxRangeBytes;
      return std::tuple{task / chunks % files, pos,
                        static_cast<uint32_t>(std::min<uint64_t>(kMaxRangeBytes, size - pos))};
    });
    const auto length = static_cast<uint32_t>(std::min<uint64_t>(size, kMaxFileBytes));
    const uint64_t random_reads = std::max<uint64_t>(64, files * std::min<uint64_t>(1024, size / length)) * passes;
    Many(length == kMaxFileBytes ? "many-random-4k" : "many-random-whole", random_reads, random_reads * length, batch,
         [&](auto task) {
           return std::tuple{Hash(task + 971) % files, Hash(task + 17) % (size / length) * length, length};
         });
  }
  void Verify() {
    const auto chunks = (size + kMaxRangeBytes - 1) / kMaxRangeBytes;
    Run("verify-sequential", chunks * files * passes, size * files * passes, [&](auto task) {
      const auto offset = task % chunks * kMaxRangeBytes;
      Read(task / chunks % files, offset, std::min<uint64_t>(kMaxRangeBytes, size - offset));
    });
    const auto length = static_cast<uint32_t>(std::min<uint64_t>(size, kMaxFileBytes));
    const uint64_t random_reads = std::max<uint64_t>(64, files * std::min<uint64_t>(1024, size / length)) * passes;
    Run(length == kMaxFileBytes ? "verify-random-4k" : "verify-random-whole", random_reads, random_reads * length,
        [&](auto task) { Read(Hash(task + 971) % files, Hash(task + 17) % (size / length) * length, length); });
  }
};
}  // namespace
int StreamMain(int argc, char** argv) {
  Require(argc == 9 || argc == 11, "arguments");
  Workload w;
  w.shards = std::stoul(argv[2]);
  w.threads = std::stoul(argv[3]);
  w.files = std::stoul(argv[4]);
  w.size = std::stoull(argv[5]);
  w.batch = std::stoul(argv[6]);
  w.passes = std::stoul(argv[7]);
  const std::string_view mode = argv[8];
  const bool async = mode == "verify-async";
  if (!async && argc == 11) {
    auto bytes = std::stoul(argv[9]);
    auto files = std::stoul(argv[10]);
    Require((!bytes || bytes >= kMaxRangeBytes) && bytes <= kMaxIngestRpcBytes && files <= kMaxIngestRpcFiles,
            "ingest limits");
    if (bytes) w.ingest.rpc_buffer_bytes = bytes;
    if (files) w.ingest.max_files_per_rpc = files;
  }
  Require(w.shards && w.threads && w.threads <= (async ? 64 : 16) && w.files && w.files <= 1000000 && w.size > 0 &&
              w.size <= INT64_MAX / (uint64_t(w.files) * std::max(1u, w.passes)) && w.batch &&
              w.batch <= kMaxIngestBatch && w.passes && w.passes <= (async ? 3600 : 100),
          "geometry");
  Options opts;
  neofs::sdk::bench::ConfigureClient(opts);
  opts.coordinator_endpoints = argv[1];
  opts.shard_count = w.shards;
  unsigned windows = 1;
  if (async) {
    w.stream_id = EnvironmentNumber("NEOFS_BENCH_STREAM_ID", 0);
    Require(w.files <= 256 && w.size % kMaxFileBytes == 0 && w.batch <= 64 && w.threads * w.batch <= kMaxReadBatch,
            "async geometry");
    opts.async_read_depth = w.threads * w.batch;
    if (argc == 11) {
      const auto count = std::stoul(argv[9]);
      const auto workers = std::stoul(argv[10]);
      Require(count >= 1 && count <= 100 && workers <= 32, "async windows and workers");
      windows = count;
      opts.async_read_workers = workers;
    }
  }
  if (auto* value = std::getenv("NEOFS_BENCH_READ_RPC_ITEMS")) {
    auto* end = value + std::string_view(value).size();
    const auto parsed = std::from_chars(value, end, opts.max_reads_per_rpc.emplace());
    Require(parsed.ec == std::errc{} && parsed.ptr == end, "read RPC limit");
  }
  Check(w.sdk.Open(opts), "open");
  FilesystemInfo info;
  Check(w.sdk.GetFilesystemInfo(info), "superblock");
  w.rpc_merge_filesize_upper_limit = info.rpc_merge_filesize_upper_limit;
  if (mode == "verify-many" || mode == "verify") w.VerifyStream();
  if (async)
    w.AsyncRandom(windows);
  else if (mode == "append")
    w.AppendFiles();
  else if (mode == "ingest" || mode == "ingest-local")
    w.Ingest(mode == "ingest-local");
  else if (mode == "random" || mode == "verify-random")
    w.Random(mode == "verify-random");
  else if (mode == "verify-many")
    w.VerifyMany();
  else if (mode == "verify")
    w.Verify();
  else
    Require(false, "mode");
  return 0;
}
}  // namespace neofs::sdk::bench
int main(int argc, char** argv) { return neofs::sdk::bench::StreamMain(argc, argv); }
