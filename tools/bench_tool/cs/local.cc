#include <unistd.h>

#include <bit>
#include <filesystem>
#include <iostream>

#include "aio.h"
#include "driver.h"
#include "kytestore/config/registry.h"
#include "protocol/chunk_format.h"
#include "protocol/rtc_route.h"
#include "service/partition/layout.h"
#include "service/partition/resources.h"
#include "workload.h"

namespace kytestore::bench::cs {
using namespace kyte::v2::local;

// A benchmark may start with an RTC count alone. Keep caller budgets
// separate from the inferred fixture so the registry reports both accurately.
struct Budgets {
  unsigned cpus = 0;        // Optional total CPU budget including the helper.
  unsigned memory = 0;      // Optional process budget in MiB.
  unsigned partitions = 0;  // Optional fixed number of hash partitions.
  unsigned Memory(unsigned workers) const { return memory ? memory : DiskResources::DefaultMemoryMiB(workers); }
  void Apply(Options& o) const {
    o.cpus = cpus ? cpus : o.rtc + 1;
    o.memory = Memory(o.rtc);
    o.partitions = partitions ? partitions : o.rtc;
  }
};

static void Register(config::Registry& r, Options& o, Budgets& b) {
  r.Bind("directory", o.directory, "storage", "Existing empty directory on the target disk").Required();
  r.Bind("operation", o.operation, "load", "Random reads or a single append pass").Validate("pread|append", [](auto s) {
    return s == "pread" || s == "append";
  });
  r.Bind("cpus", b.cpus, "placement", "CPU budget including one helper")
      .Range(2, 1024)
      .Default("auto")
      .Effective([&] { return std::to_string(o.cpus); }, "one helper in addition to the RTCs");
  r.Bind("memory-limit-mib", b.memory, "memory", "Managed process budget")
      .Unit("MiB")
      .Range(128, 1U << 20)
      .Default("auto")
      .Effective([&] { return std::to_string(o.memory); }, "RTC working set");
  r.Bind("partition-count", b.partitions, "storage", "Hash partitions on one disk, defaults to one per RTC")
      .Range(1, wire::RtcRoute::kMaxPartitions)
      .Default("auto")
      .Effective([&] { return std::to_string(o.partitions); }, "one partition per RTC");
  r.Bind("rtc-workers", o.rtc, "placement", "Independent RTC owners")
      .Range(1, wire::RtcRoute::kMaxWorkers)
      .Automatic({"cpus", "memory-limit-mib", "partition-count"}, [&] {
        return std::to_string(DiskResources::Workers(b.cpus, b.memory ? b.memory : UINT64_MAX, b.partitions));
      });
  r.Bind("chunks-per-partition", o.chunks, "load", "Chunks in each partition").Range(1, 1024);
  r.Bind("chunk-mib", o.chunk_mib, "load", "Logical size of each Chunk").Unit("MiB").Range(1, 1024);
  r.Bind("bytes", o.bytes, "load", "Power-of-two logical block size").Unit("bytes").Range(8, KYTESTORE_CHUNK_IO_LIMIT);
  r.Bind("seed", o.seed, "load", "Seed for the data pattern and random offsets");
  r.Bind("concurrency", o.concurrency, "load", "Total in-flight callers across all RTCs")
      .Alias("threads")
      .Range(1, 1024)
      .Automatic({"rtc-workers", "operation", "chunks-per-partition"},
                 [&] { return std::to_string(o.rtc * (o.operation == "append" ? std::min(4U, o.chunks) : 16U)); });
  r.Bind("iterations", o.iterations, "load", "Fixed reads per caller, zero uses duration").Range(0, 100000000);
  r.Bind("duration-ms", o.duration_ms, "load", "Random read window, defaults to 5 seconds")
      .Unit("ms")
      .Range(0, 3600000)
      .Automatic({"operation", "iterations"}, [&] { return o.operation == "pread" && !o.iterations ? "5000" : "0"; });
  r.Bind("warmup-ms", o.warmup_ms, "load", "Untimed reads before measurement")
      .Unit("ms")
      .Range(0, 600000)
      .Automatic({"operation"}, [&] { return o.operation == "pread" ? "1000" : "0"; });
  r.Bind("io-depth", o.depth, "storage", "Total device slots across all owners")
      .Range(1, SpdkChunkOptions::kMaxIoDepth)
      .Automatic({"rtc-workers", "spdk-memory-mib", "memory-limit-mib"}, [&] {
        return std::to_string(DiskResources::Depth(o.rtc, b.Memory(o.rtc), o.spdk, SpdkChunkOptions{}.batch_pages));
      });
  r.Bind("spdk-aio-interrupts", o.interrupts, "storage", "Use AIO completion events instead of polling")
      .Automatic({}, [] { return config::Format(DiskResources::UsesSpdkAio(ChunkIoEngine::SpdkAio)); });
  r.Bind("spdk-memory-mib", o.spdk, "memory", "Shared SPDK pool")
      .Unit("MiB")
      .Range(128, 4096)
      .Automatic({"rtc-workers", "memory-limit-mib"},
                 [&] { return std::to_string(DiskResources::SpdkMiB(o.rtc, b.Memory(o.rtc))); });
  r.Bind("request-dma-mib", o.dma, "memory", "Total request DMA allocation")
      .Unit("MiB")
      .Range(1, 4096)
      .Automatic({"spdk-memory-mib"}, [&] { return std::to_string(DiskResources::DmaMiB(o.spdk)); });
}

static uint64_t ImageSize(const Options& o) {
  constexpr uint64_t cluster = RuntimeDefaults::kSpdkClusterBytes;
  const auto reserved = (ChunkFormat::StorageBytes(o.Capacity()) + cluster - 1) / cluster * cluster;
  // Thin partition images share the same space budget. Count each Chunk once.
  return std::max<uint64_t>(256ULL << 20, ImageBytes(reserved * o.chunks * o.partitions, o.partitions));
}

static std::vector<std::string> Arguments(const Options& o, const fs::path& root) {
  return {"cs_bench",
          "0",
          "--disk-data-dir=" + (root / "data").string(),
          "--disk-meta-dir=" + (root / "meta").string(),
          "--node-config-dir=" + (root / "node").string(),
          "--format-spdk",
          "--admin-port=0",
          "--listen-address=127.0.0.1",
          "--listen-transports=tcp",
          "--partition-count=" + std::to_string(o.partitions),
          "--rtc-workers=" + std::to_string(o.rtc),
          "--cpus=" + std::to_string(o.cpus),
          "--io-depth=" + std::to_string(o.depth),
          "--spdk-memory-mib=" + std::to_string(o.spdk),
          "--request-dma-mib=" + std::to_string(o.dma),
          "--memory-limit-mib=" + std::to_string(o.memory),
          "--spdk-aio-interrupts=" + config::Format(o.interrupts)};
}

static void Validate(const Options& o) {
  if (o.cpus <= o.rtc) throw std::invalid_argument("cpus must cover rtc-workers and a separate helper");
  if (o.partitions < o.rtc || o.concurrency < o.rtc || o.depth < o.rtc)
    throw std::invalid_argument("partition-count, concurrency and io-depth must each cover all RTC workers");
  if (!std::has_single_bit(o.bytes) || o.Capacity() % o.bytes)
    throw std::invalid_argument("bytes must be a power of two dividing the Chunk size");
  if (o.WorkingSet() > (64ULL << 30)) throw std::invalid_argument("working set exceeds 64 GiB");
  if (o.operation == "append") {
    if (o.iterations || o.duration_ms || o.warmup_ms)
      throw std::invalid_argument("append measures one pass over the configured Chunks");
    for (unsigned i = 0; i < o.rtc; ++i)
      if (o.Callers(i) > o.Targets(i))
        throw std::invalid_argument("append requires at least one Chunk per caller on each RTC");
  } else if (bool(o.duration_ms) == bool(o.iterations)) {
    throw std::invalid_argument("select either a positive duration-ms or iterations");
  }
  if (o.dma > o.spdk || uint64_t(o.memory) <= uint64_t(o.dma) + o.spdk)
    throw std::invalid_argument("insufficient memory for SPDK and request DMA");
}

int Local(int argc, char** argv) {
  Options o;
  config::Registry r;
  Budgets budgets;
  Register(r, o, budgets);
  std::vector<std::string_view> args(argv + 1, argv + argc);
  config::Action mode = config::Action::Run;
  if (!config::Actions(args, mode)) throw std::invalid_argument("multiple diagnostic actions");
  if (mode == config::Action::Help || mode == config::Action::Generate) {
    std::cout << config::Report(mode, r.Rows());
    return 0;
  }
  config::Values flags;
  for (size_t i = 0; i < args.size(); ++i) {
    auto key = args[i];
    if (!key.starts_with("--")) throw std::invalid_argument("expected --option value");
    key.remove_prefix(2);
    const auto split = key.find('=');
    const auto name = key.substr(0, split);
    std::string_view value;
    if (split != key.npos)
      value = key.substr(split + 1);
    else if (name == "spdk-aio-interrupts" && (i + 1 == args.size() || args[i + 1].starts_with("--")))
      value = "true";
    else if (i + 1 < args.size() && !args[i + 1].starts_with("--"))
      value = args[++i];
    else
      throw std::invalid_argument("missing value for " + std::string(name));
    if (!flags.emplace(name, value).second) throw std::invalid_argument("duplicate option " + std::string(name));
  }
  if (auto error = r.Resolve({}, std::move(flags)); !error.empty()) throw std::invalid_argument(error);
  budgets.Apply(o);
  Validate(o);
  if (mode != config::Action::Run) {
    // Use the same per-RTC checks as startup. A fresh, explicitly partitioned
    // fixture needs no image or placement reservation to validate the split.
    const auto arguments = Arguments(o, o.directory);
    std::vector<std::string_view> values(arguments.begin() + 1, arguments.end());
    ChunkServerConfig c;
    auto result = ChunkServerConfigLoader::Parse(values, c, [](auto) { return std::nullopt; });
    if (result.ok()) result = DiskLayout::Inspect(c);
    if (!result.ok()) throw std::invalid_argument(result.message);
    std::cout << config::Report(mode, r.Rows());
    return 0;
  }
  std::cerr << config::Text(r.Rows());
  Scratch scratch(o.directory);
  auto size = ImageSize(o);
  if (fs::space(scratch.path).available < size) throw std::runtime_error("insufficient scratch space for local CS");
  const auto data = scratch.path / "data";
  fs::create_directory(data);
  auto image = data / ChunkServerConfig::kAioImageName;
  int fd = ::open(image.c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0600);
  if (fd < 0) throw std::system_error(errno, std::generic_category(), "create local CS image");
  int error = ftruncate(fd, size) ? errno : 0;
  if (::close(fd) && !error) error = errno;
  if (error) throw std::system_error(error, std::generic_category(), "size local CS image");
  auto arguments = Arguments(o, scratch.path);
  std::vector<char*> server;
  for (auto& arg : arguments) server.push_back(arg.data());
  std::string report;
  // Close every SPDK channel and journal before publishing a successful result.
  auto measure = [&](const ChunkServerConfig& c, const ChunkServerHost::Dispatch& dispatch) -> Result {
    try {
      for (unsigned p = 0; p < c.partitions; ++p) VerifyAioDirect(DiskLayout::Image(c.spdk.address, p));
      report = MeasureLocal(o, dispatch);
      return {};
    } catch (const std::exception& e) {
      // Return through the ordinary ordered shutdown path even on verification failure.
      return {Code::kInternal, e.what()};
    }
  };
  int status = ChunkServerHost::Main(server.size(), server.data(), ChunkFSFactory::Open, nullptr, nullptr, measure);
  if (!status && report.empty()) throw std::runtime_error("local run interrupted during startup");
  if (!status) std::cout << report << '\n';
  return status;
}
}  // namespace kytestore::bench::cs
