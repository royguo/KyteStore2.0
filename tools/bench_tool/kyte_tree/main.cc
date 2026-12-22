#include <algorithm>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <numeric>

#include "disk_loop.h"
#include "kytestore/cpp/sdk.h"
#include "workload.h"

namespace kytestore::tree::bench {
namespace cfg = kytestore::config;
using Clock = std::chrono::steady_clock;
static uint64_t Elapsed(Clock::time_point from) {
  return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - from).count();
}
static bool Parse(int argc, char** argv, Settings& o) {
  cfg::Registry r;
  o.tree.Register(r);
  r.Bind("directory", o.directory, "bench", "Existing parent directory for a disposable disk run.");
  r.Bind("workload", o.workload, "bench", "Extent overwrite, sequential write or 16 KiB file metadata.")
      .Validate("overwrite|sequential|names",
                [](auto s) { return s == "overwrite" || s == "sequential" || s == "names"; });
  r.Bind("cpus", o.cpus, "bench", "SDK worker budget.").Range(1, 64);
  r.Bind("file-mib", o.file_mib, "bench", "Logical file size in MiB.").Range(1, 4096);
  r.Bind("operations", o.ops, "bench", "4 KiB updates or small files.").Range(1, 1u << 24);
  r.Bind("batch-blocks", o.batch, "bench", "Logical items per durable group.").Range(1, 4096);
  r.Bind("window-blocks", o.window, "bench", "Restrict random updates to the first N blocks. Zero uses all blocks.");
  r.Bind("seed", o.seed, "bench", "Initial random offset generator seed.");
  r.Bind("interval", o.interval, "bench", "Operations per report. Zero emits totals only.");
  std::vector<std::string_view> args(argv + 1, argv + argc);
  cfg::Action action = cfg::Action::Run;
  Require(cfg::Actions(args, action), "conflicting actions");
  if (action == cfg::Action::Help || action == cfg::Action::Generate) {
    std::cout << cfg::Report(action, r.Rows());
    return false;
  }
  cfg::Values flags;
  for (auto arg : args) {
    auto eq = arg.find('=');
    Require(arg.starts_with("--") && eq != arg.npos && eq + 1 < arg.size() &&
                flags.emplace(arg.substr(2, eq - 2), arg.substr(eq + 1)).second,
            "expected unique --name=value options");
  }
  auto error = r.Resolve({}, flags);
  Require(error.empty(), error);
  Require(o.window <= o.Blocks() && (!o.window || o.workload == "overwrite"), "invalid random window");
  Require(o.interval % o.batch == 0, "interval must end on a batch boundary");
  Require(o.tree.memory_bytes >= 8ull * o.tree.page_bytes, "reserve at least eight pages");
  if (action != cfg::Action::Run) {
    std::cout << cfg::Report(action, r.Rows());
    return false;
  }
  std::cerr << cfg::Report(cfg::Action::Json, r.Rows());
  return true;
}

static void Report(std::string_view phase, uint32_t n, uint64_t us, const Statistics& a, const Statistics& b,
                   std::vector<uint64_t> latencies, uint64_t checkpoint_us = 0) {
  std::sort(latencies.begin(), latencies.end());
  auto percentile = [&](int p) { return latencies[(latencies.size() * p - 1) / 100]; };
  auto wal = b.wal_bytes - a.wal_bytes, pages = b.page_bytes - a.page_bytes, head = b.manifest_bytes - a.manifest_bytes;
  std::cout << "{\"phase\":\"" << phase << "\",\"operations\":" << n << ",\"elapsed_us\":" << us
            << ",\"ops_per_s\":" << (1000000ull * n / std::max<uint64_t>(1, us)) << ",\"batches\":" << latencies.size()
            << ",\"batch_p50_us\":" << percentile(50) << ",\"batch_p99_us\":" << percentile(99)
            << ",\"batch_max_us\":" << latencies.back() << ",\"final_checkpoint_us\":" << checkpoint_us
            << ",\"wal_bytes\":" << wal << ",\"wal_suffix_bytes\":" << b.wal_suffix_bytes - a.wal_suffix_bytes
            << ",\"page_bytes\":" << pages << ",\"manifest_bytes\":" << head << ",\"pages\":" << b.pages
            << ",\"delta_fragments\":" << b.delta_fragments << ",\"dirty_bytes\":" << b.dirty_bytes
            << ",\"cache_bytes\":" << b.cache_bytes << ",\"base_reads\":" << b.base_reads - a.base_reads
            << ",\"delta_reads\":" << b.delta_reads - a.delta_reads
            << ",\"gathers\":" << b.read_batches - a.read_batches
            << ",\"checkpoints\":" << b.checkpoints - a.checkpoints
            << ",\"background\":" << b.background_runs - a.background_runs
            << ",\"throttles\":" << b.throttles - a.throttles << ",\"evictions\":" << b.evictions - a.evictions
            << "}\n";
}
template <class F>
static void Measure(const Settings& o, Tree& t, std::string_view phase, bool sync, F fn) {
  std::vector<uint64_t> latencies;
  auto start = t.Stats(), window = start;
  uint64_t total = 0;
  uint32_t last = 0;
  for (uint32_t i = 0; i < o.ops;) {
    auto n = std::min(o.batch, o.ops - i);
    auto begin = Clock::now();
    fn(i, n);
    auto us = Elapsed(begin);
    total += us;
    latencies.push_back(us);
    i += n;
    if (o.interval && i - last == o.interval && sync) {
      auto stop = t.Stats();
      std::vector<uint64_t> sample(latencies.end() - o.interval / o.batch, latencies.end());
      Report("window", i - last, std::accumulate(sample.begin(), sample.end(), uint64_t{}), window, stop, sample);
      last = i;
      window = stop;
    }
  }
  // Include the final drain in throughput, without counting it as a client call.
  uint64_t checkpoint_us = 0;
  if (sync) {
    auto begin = Clock::now();
    Check(t.Checkpoint());
    checkpoint_us = Elapsed(begin);
    total += checkpoint_us;
  }
  Report(phase, o.ops, total, start, t.Stats(), std::move(latencies), checkpoint_us);
}

static Status Trial(const Settings& o, const BlobSdkRuntime& runtime, const std::string& path, DiskDispatch dispatch) {
  std::shared_ptr<Storage> store;
  std::unique_ptr<Tree> t;
  auto open = [&] {
    Check(OpenLocalStorage(path, dispatch, store));
    Check(Tree::Open(runtime, store, o.tree, t));
  };
  auto close = [&] {
    Check(t->Close());
    t.reset();
    store.reset();
  };
  open();
  File file(o);
  const bool names = o.workload == "names";
  if (!names) file.Seed(*t);
  Measure(o, *t, names ? "create" : o.workload, true, [&](auto first, auto n) {
    if (names)
      Names(*t, first, n, "create");
    else
      file.Write(*t, first, n);
  });
  if (!names) file.Verify(t->Read());
  close();
  auto before = Clock::now();
  open();
  auto reopen = Elapsed(before);
  if (names) {
    for (auto action : {"lookup", "delete"})
      Measure(o, *t, action, std::string_view(action) == "delete", [&](auto i, auto n) { Names(*t, i, n, action); });
    close();
    open();
    std::vector<Record> rows;
    Check(t->Read().Scan("", "", 1, rows));
    Require(rows.empty(), "delete replay");
  } else {
    for (auto phase : {"floor_cold_start", "floor_second_pass"}) {
      file.random.seed(o.seed + 1);
      auto view = t->Read();
      Measure(o, *t, phase, false, [&](auto, auto n) { file.Read(view, n); });
    }
    file.Verify(t->Read());
  }
  close();
  std::cout << "{\"phase\":\"verified\",\"remount_us\":" << reopen << ",\"verified\":" << (names ? o.ops : o.Blocks())
            << "}\n";
  return {};
}
static int Main(int argc, char** argv) {
  Settings settings;
  if (!Parse(argc, argv, settings)) return 0;
  auto path = settings.directory + "/kyte-tree-XXXXXX";
  Require(mkdtemp(path.data()), "cannot create disposable directory");
  struct Cleanup {
    std::string path;  // Only the mkdtemp child created above.
    ~Cleanup() {
      std::error_code ec;
      std::filesystem::remove_all(path, ec);
    }
  } cleanup{path};
  Sdk sdk;
  SdkOptions opts{"127.0.0.1:1"};
  opts.cpu_budget = settings.cpus;
  opts.max_memory_bytes = 256ull << 20;
  BlobSdkRuntime rt;
  Check(sdk.Initialize(opts));
  Check(sdk.GetRuntime(rt));
  DiskLoop disk;
  Check(disk.Run(rt, [&] { return Trial(settings, rt, path, disk.Dispatcher()); }));
  return 0;
}
}  // namespace kytestore::tree::bench
int main(int argc, char** argv) {
  try {
    return kytestore::tree::bench::Main(argc, argv);
  } catch (const std::exception& error) {
    std::fprintf(stderr, "kyte_tree_bench %s\n", error.what());
    return 1;
  }
}
