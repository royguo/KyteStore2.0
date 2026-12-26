#include <fcntl.h>
#include <linux/magic.h>
#include <sys/stat.h>
#include <sys/vfs.h>
#include <unistd.h>

#include <atomic>
#include <iostream>
#include <latch>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <thread>

#include "../budget.h"
#include "registration.h"
#include "workload.h"

namespace neofs::training {
namespace cfg = kytestore::config;
using sdk::Client;
using sdk::Stats;
using sdk::bench::Fill;

static void Require(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}
static void Check(const sdk::Status& status, const char* op) {
  if (!status.ok())
    throw std::runtime_error(std::string(op) + ": " + kytestore_status_label(status.code) + " " + status.message);
}
static void System(bool ok, const char* op) {
  if (!ok) throw std::system_error(errno, std::generic_category(), op);
}

static std::string Name(uint32_t id) { return "sample-" + std::to_string(id); }

// Only data created in the private directory is touched. All engines read the same identities.
// Parent resolution and batched ingestion are deliberately outside the measured work.
class Dataset {
 public:
  Dataset(Client& client, const Workload& w) : client_(client), w_(w) {}
  Dataset(const Dataset&) = delete;
  ~Dataset() {
    if (fd_ >= 0) close(fd_);
  }
  void Prepare() {
    std::string path =
        "/neofs-training-" + std::to_string(getpid()) + "-" + std::to_string(Clock::now().time_since_epoch().count());
    sdk::Entry dir;
    Check(client_.Mkdir(path, dir, w_.striped ? sdk::DirectoryLayout::kStriped : sdk::DirectoryLayout::kLocal),
          "mkdir");
    path_ = path;
    inode_ = dir.inode;
    std::cerr << "Temporary NeoFS dataset " << path_ << " inode=" << inode_ << '\n';
    Check(client_.OpenDir(path_, parent_), "open parent");
    for (uint32_t i = 0; i < w_.files;) {
      std::vector<sdk::FileSource> inputs;
      const auto count = std::min(w_.files - i, sdk::kMaxIngestBatch);
      for (uint32_t end = i + count; i < end; ++i) {
        inputs.push_back({Name(i), w_.bytes, [id = i](uint64_t offset, uint32_t n, std::string& out) {
                            Fill(out, id, offset, n, 0);
                            return sdk::Status{};
                          }});
      }
      std::vector<sdk::BatchResult> results;
      Check(client_.IngestFiles(parent_, inputs, results), "ingest");
      Require(results.size() == count, "missing ingest receipts");
      for (const auto& result : results) Check(result.status, "ingest item");
    }
    // First access from an immutable mount must see the fully populated directory.
    if (w_.Mounted()) {
      fd_ = open((w_.mount + path_).c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
      System(fd_ >= 0, "open mounted parent");
      struct stat st {};
      struct statfs fs {};
      System(fstat(fd_, &st) == 0 && fstatfs(fd_, &fs) == 0, "stat mounted parent");
      Require(fs.f_type == FUSE_SUPER_MAGIC && st.st_ino == inode_, "mount and SDK must share the same NeoFS root");
    }
  }
  void Cleanup() {
    if (path_.empty()) return;
    if (fd_ >= 0) {
      const int fd = fd_;
      fd_ = -1;
      System(close(fd) == 0, "close mounted parent");
    }
    sdk::Entry dir;
    Check(client_.Stat(path_, dir), "check private dataset");
    Require(inode_ == dir.inode && dir.directory, "dataset replaced, refusing cleanup");
    Check(client_.RemoveTree(path_), "remove private dataset");
  }

  void Visit(std::string_view engine, uint32_t id, Timings& times, std::string& data, std::string& expected) const {
    const auto name = Name(id);
    const bool fuse = engine == "fuse";
    const auto begin = Clock::now();
    if (w_.lookup) {
      if (fuse) {
        struct stat s {};
        System(fstatat(fd_, name.c_str(), &s, AT_SYMLINK_NOFOLLOW) == 0, "fstatat");
        Require(S_ISREG(s.st_mode) && s.st_size == w_.bytes, "incorrect mounted attributes");
      } else {
        sdk::FileInfo s;
        Check(client_.Stat(parent_, name, s), "stat");
        Require(!s.directory && s.size == w_.bytes, "incorrect SDK attributes");
      }
      times[kLookup].Add(begin, 0);
    }
    if (engine == "named") {
      auto start = Clock::now();
      Check(client_.PRead(parent_, name, 0, w_.bytes, data), "named read");
      times[kRead].Add(start, data.size());
    } else if (fuse) {
      auto start = Clock::now();
      int fd = openat(fd_, name.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
      System(fd >= 0, "openat");
      times[kOpen].Add(start, 0);
      start = Clock::now();
      const auto n = pread(fd, data.data(), w_.bytes, 0);
      const int read_errno = errno;
      times[kRead].Add(start, w_.bytes);
      start = Clock::now();
      System(close(fd) == 0, "close");
      times[kClose].Add(start, 0);
      if (n < 0) throw std::system_error(read_errno, std::generic_category(), "pread");
      Require(n == w_.bytes, "short FUSE read");
    } else {
      sdk::FileHandle h;
      auto start = Clock::now();
      if (w_.stat_on_open) {
        sdk::FileInfo info;
        Check(client_.OpenRead(parent_, name, h, info), "open read");
        if (!w_.MatchesOpen(h.inode, info)) {
          Check(client_.CloseFile(h), "close file");
          throw std::runtime_error("incorrect SDK open attributes");
        }
      } else {
        Check(client_.OpenFile(parent_, name, h, {.access = sdk::FileAccess::kReadOnly}), "open file");
      }
      times[kOpen].Add(start, 0);
      start = Clock::now();
      auto s = client_.PRead(h, 0, w_.bytes, data);
      times[kRead].Add(start, data.size());
      start = Clock::now();
      Check(client_.CloseFile(h), "close file");
      times[kClose].Add(start, 0);
      Check(s, "pread");
    }
    times[kFile].Add(begin, w_.bytes);
    Fill(expected, id, 0, w_.bytes, 0);
    Require(data == expected, "sample verification failed");
  }

 private:
  Client& client_;               // One SDK for preparation, statistics and native workers.
  const Workload& w_;            // Immutable parameters shared by all engines.
  std::string path_;             // Generated only, never supplied by the caller.
  sdk::Inode inode_ = 0;         // Identity of the private directory before cleanup.
  sdk::DirectoryHandle parent_;  // Resolve the parent just once per dataset.
  int fd_ = -1;                  // Mounted parent, or -1 on SDK-only runs.
};

// Read each owner separately. Never let a reset on one shard disappear in another shard's total.
static constexpr std::pair<std::string_view, uint64_t Stats::*> kFields[]{
    {"appends", &Stats::appends},         {"syncs", &Stats::syncs},          {"bytes", &Stats::appended_bytes},
    {"append_us", &Stats::append_us},     {"sync_us", &Stats::sync_us},      {"mutations", &Stats::mutations},
    {"checkpoints", &Stats::collections}, {"page_reads", &Stats::page_reads}};
using Counters = std::array<uint64_t, std::size(kFields)>;
static std::vector<Counters> Snapshot(Client& client, uint16_t shards) {
  std::vector<Counters> result(shards);
  for (uint16_t i = 0; i < shards; ++i) {
    Stats stats;
    Check(client.GetStats(i, stats), "get owner statistics");
    for (size_t k = 0; k < result[i].size(); ++k) result[i][k] = stats.*kFields[k].second;
  }
  return result;
}

static void Barrier(bool start, std::string_view engine, uint32_t files, const sdk::FilesystemInfo& fs) {
  if (start) {
    std::cout << R"({"event":"start","engine":")" << engine << R"(","files":)" << files << R"(,"cluster_id":")"
              << fs.cluster_id << R"(","namespace_id":")" << fs.namespace_id << R"(","filesystem_id":")"
              << fs.filesystem_id << R"("})" << std::endl;
  } else {
    std::cout << R"({"event":"stop"})" << std::endl;
  }
  std::string ack;
  Require(std::getline(std::cin, ack) && ack == "go", "missing metrics acknowledgement");
}

static void Measure(Client& client, const sdk::FilesystemInfo& fs, const Dataset& data, const Workload& w,
                    std::string_view engine, uint32_t epoch, const std::vector<uint32_t>& order) {
  std::vector<Timings> timings(w.workers);
  std::vector<std::exception_ptr> errors(w.workers);
  std::vector<std::thread> threads;
  std::atomic<bool> cancel{false};
  std::latch ready(w.workers), start(1);
  const auto before = Snapshot(client, fs.shard_count);
  if (w.barrier) Barrier(true, engine, w.files, fs);
  const auto first = client.GetClientStats();
  // Each lane has a private buffer and histogram. A slow sample delays its batch, never a shared timer lock.
  try {
    for (uint32_t lane = 0; lane < w.workers; ++lane) {
      threads.emplace_back([&, lane] {
        ready.count_down();
        start.wait();
        try {
          std::string buffer(w.bytes, 0), reference;
          auto& t = timings[lane];
          w.Batches(lane, [&](uint32_t from, uint32_t to) {
            auto tick = Clock::now();
            for (auto n = from; n < to && !cancel.load(std::memory_order_relaxed); ++n)
              data.Visit(engine, order[n], t, buffer, reference);
            t[kBatch].Add(tick, 0);
          });
        } catch (...) {
          cancel.store(true);
          errors[lane] = std::current_exception();
        }
      });
    }
  } catch (...) {
    cancel.store(true);
    start.count_down();
    for (auto& thread : threads) thread.join();
    throw;
  }
  ready.wait();
  auto begin = Clock::now();
  start.count_down();
  for (auto& thread : threads) thread.join();
  auto seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  for (const auto& error : errors)
    if (error) std::rethrow_exception(error);
  auto last = client.GetClientStats();
  // The Linux RELEASE RPC can outlive close(2). The controller waits for close receipts here,
  // outside the caller timer and before the final per-shard WAL snapshot.
  if (w.barrier) Barrier(false, engine, w.files, fs);
  const auto after = Snapshot(client, fs.shard_count);
  Timings total{};
  for (const auto& t : timings)
    for (size_t i = 0; i < t.size(); ++i) total[i].Merge(t[i]);
  Require(total[kFile].calls == w.files && total[kRead].calls == w.files && seconds > 0, "incomplete epoch");

  std::ostringstream row;
  row << R"({"engine":")" << engine << R"(","files":)" << w.files << R"(,"file_bytes":)" << w.bytes << R"(,"workers":)"
      << w.workers << R"(,"batch_size":)" << w.batch << R"(,"epoch":)" << epoch << R"(,"seed":)" << w.seed
      << R"(,"lookup":)" << std::boolalpha << w.lookup << R"(,"stat_on_open":)" << w.stat_on_open << R"(,"striped":)"
      << w.striped << R"(,"elapsed_s":)" << seconds << R"(,"files_s":)" << w.files / seconds << R"(,"mib_s":)"
      << total[kFile].bytes / seconds / kMiB << R"(,"shards":)" << fs.shard_count;
  if (engine != "fuse") {
    row << R"(,"cache_extents":)" << (first.settings.extent_cache_capacity_bytes != 0) << R"(,"sdk_peer_rpcs":)"
        << last.peer_rpcs - first.peer_rpcs << R"(,"data_blob_reads":)" << last.data_blob_reads - first.data_blob_reads
        << R"(,"extent_hits":)" << last.extent_cache_hits - first.extent_cache_hits;
  }
  row << R"(,"wal":{)";
  for (size_t k = 0; k < std::size(kFields); ++k) {
    uint64_t sum = 0;
    for (size_t s = 0; s < before.size(); ++s) {
      Require(after[s][k] >= before[s][k], "owner counters reset during measurement");
      sum += after[s][k] - before[s][k];
    }
    row << (k ? "," : "") << '"' << kFields[k].first << "\":" << sum;
  }
  row << R"(},"latency_us":{)";
  constexpr const char* names[]{"lookup", "open", "read", "close", "file", "batch"};
  for (size_t i = 0; i < total.size(); ++i) {
    const auto& s = total[i];
    row << (i ? "," : "") << '"' << names[i] << "\":";
    if (!s.calls) {
      row << "null";
      continue;
    }
    row << R"({"count":)" << s.calls << R"(,"mean":)" << double(s.total_us) / s.calls << R"(,"p50":)"
        << Percentile(s, 50) << R"(,"p95":)" << Percentile(s, 95) << R"(,"p99":)" << Percentile(s, 99) << R"(,"max":)"
        << s.max_us << '}';
  }
  std::cout << row.str() << "}}" << std::endl;
}

static void Run(const sdk::Options& options, const Workload& w) {
  Client client;
  Check(client.Open(options), "connect");
  sdk::FilesystemInfo fs;
  Check(client.GetFilesystemInfo(fs), "filesystem");
  Dataset data(client, w);
  try {
    data.Prepare();
    for (uint32_t epoch = 1; epoch <= w.epochs; ++epoch) {
      auto order = w.Order(epoch);
      for (const auto& engine : w.Engines(epoch)) Measure(client, fs, data, w, engine, epoch, order);
    }
  } catch (...) {
    try {
      data.Cleanup();
    } catch (const std::exception& e) {
      std::cerr << "Cleanup failed: " << e.what() << '\n';
    }
    throw;
  }
  data.Cleanup();
}

static int Main(std::vector<std::string_view> args) {
  Workload w;
  sdk::Options options;
  Resources plan{};
  cfg::Registry r;
  registration::Common(r, options, plan);
  r.Bind("engine", w.engine, "training", "sdk, fuse, both, named (no handles), sdk-pair (sdk and named), or all.");
  r.Bind("mount-target", w.mount, "training", "Absolute path to the mounted NeoFS root.");
  r.Bind("files", w.files, "training", "Independent files per epoch.").Range(1, 10000000);
  r.Bind("file-bytes", w.bytes, "training", "Payload per file, one positioned read.")
      .Range(64, sdk::kMaxRangeBytes)
      .Unit("bytes");
  r.Bind("workers", w.workers, "training", "Concurrent application workers.").Range(1, 128);
  r.Bind("batch-size", w.batch, "training", "Samples assigned to one worker per batch.").Range(1, 65536);
  r.Bind("epochs", w.epochs, "training", "Complete shuffled passes, alternating SDK and FUSE.").Range(1, 128);
  r.Bind("striped", w.striped, "training", "Stripe the directory across all shards. False uses one shard.");
  r.Bind("cache-extents", options.cache_extents, "sdk", "Enable SDK extent caching. Mount settings are independent.");
  r.Bind("lookup", w.lookup, "training", "Time an explicit stat before each read.");
  r.Bind("stat-on-open", w.stat_on_open, "training",
         "Time FileInfo with OpenRead. Requires --engine=sdk --lookup=false.");
  r.Bind("seed", w.seed, "training", "Shuffle seed for the first epoch.");
  r.Bind("metrics-barrier", w.barrier, "training", "Wait for run.py to sample the NM counters.");
  auto action = cfg::Action::Run;
  if (!cfg::Actions(args, action)) return 2;
  if (action != cfg::Action::Help && action != cfg::Action::Generate) {
    cfg::Values flags;
    for (auto flag : args) {
      auto eq = flag.find('=');
      Require(flag.starts_with("--") && eq != flag.npos && eq > 2 && eq + 1 < flag.size() &&
                  flags.emplace(flag.substr(2, eq - 2), flag.substr(eq + 1)).second,
              "expected unique --name=value options");
    }
    if (auto error = r.Resolve({}, std::move(flags)); !error.empty()) throw std::invalid_argument(error);
    if (auto error = w.Validate(); !error.empty()) throw std::invalid_argument(error);
    Check(SizeResources(options, AvailableResources(), false, plan), "resource plan");
    if (w.engine != "fuse") sdk::bench::WarnSdkConcurrency("workers", w.workers, plan.max_calls);
  }
  if (action != cfg::Action::Run) {
    std::cout << cfg::Report(action, r.Rows());
    return 0;
  }
  std::cerr << cfg::Text(r.Rows());
  Run(options, w);
  return 0;
}
}  // namespace neofs::training

int main(int argc, char** argv) {
  try {
    return neofs::training::Main({argv + 1, argv + argc});
  } catch (const std::exception& e) {
    std::cerr << "neofs_training failed: " << e.what() << '\n';
    return 1;
  }
}
