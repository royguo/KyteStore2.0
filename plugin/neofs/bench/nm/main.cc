#include <cstdio>
#include <set>

#include "kytestore/config/registry.h"
#include "node.h"

namespace neofs::bench {
namespace cfg = kytestore::config;

static bool Parse(int argc, char** argv, Settings& o) {
  auto& c = o.config;
  auto& opt = c.options;
  opt.resources.cpu_cores = 2;
  opt.namespace_id = 0;
  cfg::Registry r;
  r.Bind("tree", o.tree, "replay", "Also replay the verified file publication trace using KyteTree.")
      .Validate("off|local|blob|both", [](auto s) { return s == "off" || s == "local" || s == "blob" || s == "both"; });
  r.Bind("tree-directory", o.directory, "replay", "Parent for the disposable local KyteTree.");
  o.index.Register(r);
  o.blob.Register(r);
  r.Bind("workload", o.workload, "replay", "Operation family. Read resolves mapped extents only.")
      .Validate("overwrite|sequential|read|stat|renew|create|lookup|list|rename|move|unlink", [](auto name) {
        static const std::set<std::string_view> names{"overwrite", "sequential", "read",   "stat", "renew", "create",
                                                      "lookup",    "list",       "rename", "move", "unlink"};
        return names.contains(name);
      });
  r.Bind("file-mib", o.file_mib, "replay", "Logical file size per stream, populated before timing.").Range(1, 4096);
  r.Bind("operations", o.operations, "replay", "Logical 4 KiB blocks or individual operations per stream.")
      .Range(1, 1 << 22);
  r.Bind("batch-blocks", o.batch, "replay", "Blocks in a PublishData frame. The final batch can be short.")
      .Range(1, Batch::kPublishBlocks);
  r.Bind("writers", o.writers, "replay", "Concurrent peers, each with a private file or set of names.").Range(1, 64);
  r.Bind("window-blocks", o.window, "replay",
         "Restrict random offsets to the first N blocks. Zero uses the whole file.");
  r.Bind("seed", o.seed, "replay", "Deterministic random offset seed.");
  r.Bind("interval", o.interval, "replay", "Report after this many operations per stream. Zero reports one interval.");
  r.Bind("verify", o.sample, "replay", "Mappings or names to check per stream before and after restart.")
      .Range(1, 1 << 20);
  r.Bind("probe-failures", o.probe_failures, "replay",
         "Check journal append failure and lost sync reply after timing.");
  r.Bind("restart", o.restart, "replay", "Reopen the published journal and check the results again.");
  r.Bind("backend", o.backend, "storage", "Persistence adapter.").Validate("memory|delay|blob", [](auto s) {
    return s == "memory" || s == "delay" || s == "blob";
  });
  r.Bind("append-us", o.delays.append_us, "storage", "Injected delay per measured journal append.").Range(0, 1000000);
  r.Bind("sync-us", o.delays.sync_us, "storage", "Injected delay per measured journal sync.").Range(0, 1000000);
  r.Bind("coordinator", opt.coordinator_endpoints, "storage", "Disposable Blob cluster endpoint on 127.0.0.1.");
  r.Bind("namespace", opt.namespace_id, "storage", "Unused namespace ID to create for a Blob run. Never reuse an ID.");
  r.Bind("cpus", opt.resources.cpu_cores, "server", "CPU input to the production NM resource planner.").Range(1, 1024);
  r.Bind("memory-mib", o.memory_mib, "server", "Memory input to the production NM resource planner.")
      .Range(512, 1 << 20);
  r.Bind("shards", opt.shard_count, "server", "Shards in one NM process. Peers use round-robin placement.")
      .Range(1, 64);
  r.Bind("deltas", c.deltas, "server", "Use production page deltas when eligible.");
  r.Bind("cache-pages", c.cache_pages, "server", "Process cache in 8 KiB pages, including all shards.")
      .Default("auto")
      .DependsOn({"memory-mib"});
  cfg::Values flags;
  std::vector<std::string_view> args(argv + 1, argv + argc);
  auto mode = cfg::Action::Run;
  Require(cfg::Actions(args, mode), "conflicting actions");
  if (mode == cfg::Action::Help || mode == cfg::Action::Generate) {
    std::fputs(cfg::Report(mode, r.Rows()).c_str(), stdout);
    return false;
  }
  for (auto arg : args) {
    auto eq = arg.find('=');
    Require(arg.starts_with("--") && eq != arg.npos && eq + 1 < arg.size() &&
                flags.emplace(arg.substr(2, eq - 2), arg.substr(eq + 1)).second,
            "expected unique --name=value arguments");
  }
  auto error = r.Resolve({}, flags);
  Require(error.empty(), error);
  Require((o.backend == "delay") == bool(o.delays.append_us || o.delays.sync_us),
          "only --backend=delay takes a positive --append-us or --sync-us");
  if (o.backend == "blob") {
    Require(!o.probe_failures, "failure injection requires memory or delay storage");
    constexpr std::string_view loopback = "127.0.0.1:";
    const std::string_view endpoint = opt.coordinator_endpoints;
    uint16_t port = 0;
    Require(endpoint.starts_with(loopback) && cfg::Parse(endpoint.substr(loopback.size()), port) && port &&
                opt.namespace_id > 1 && opt.namespace_id <= 255,
            "Blob requires --coordinator=127.0.0.1:PORT and a new --namespace=2..255");
  } else {
    Require(!flags.contains("coordinator") && !flags.contains("namespace"), "cluster flags require --backend=blob");
    opt.namespace_id = 1;
  }
  if (o.tree != "off") {
    Require(o.Writes() && o.writers == 1 && opt.shard_count == 1,
            "tree replay requires one writer and shard with overwrite or sequential workload");
    Require(o.tree == "local" || o.backend == "blob", "tree Blob replay requires --local-blob or --backend=blob");
    Require(o.index.memory_bytes >= 8ull * o.index.page_bytes, "tree requires at least eight pages");
  }
  Require(o.workload != "move" || (opt.shard_count > 1 && o.writers == 1),
          "move requires multiple shards and one writer");
  Require(!o.interval || (o.interval <= o.operations && (!o.Writes() || o.interval % o.batch == 0)),
          "interval must fit the run and end on a batch boundary");
  Require(o.window <= o.Blocks() && (!o.window || o.workload == "overwrite" || o.workload == "read"),
          "invalid random window");
  if (o.FileIO())
    Require(o.Blocks() <= c.capacity / Batch::kStride && (!o.Writes() || o.operations <= c.capacity / Batch::kStride),
            "each of the initial image and the overwrite log must fit one Data Blob including reverse headers");
  Require(uint64_t(o.writers) * o.operations <= (1u << 22), "replay exceeds 4M operations");
  opt.resources.memory_bytes = o.memory_mib * kMiB;
  ServerTuning tuning;
  if (flags.contains("cache-pages")) tuning.cache_pages = c.cache_pages;
  Check(SizeServer(c, tuning, AvailableResources(), o.resources), "server sizing");
  if (!tuning.cache_pages) r.At("cache-pages").Source("derived");
  if (mode != cfg::Action::Run) {
    std::fputs(cfg::Report(mode, r.Rows()).c_str(), stdout);
    return false;
  }
  std::fputs(cfg::Text(r.Rows()).c_str(), stderr);
  c.cache_pages /= opt.shard_count;
  return true;
}
}  // namespace neofs::bench

int main(int argc, char** argv) {
  try {
    neofs::bench::Settings settings;
    if (neofs::bench::Parse(argc, argv, settings)) neofs::bench::Run(settings);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "nm_bench failed: %s\n", e.what());
    return 1;
  }
}
