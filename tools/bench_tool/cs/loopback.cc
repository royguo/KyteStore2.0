#include <fcntl.h>
#include <photon/common/alog.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <pthread.h>
#include <sched.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstring>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <vector>

#include "aio.h"
#include "chunkserver/spdk_chunk.h"
#include "client/metrics.h"
#include "common/thread_placement.h"
#include "driver.h"
#include "kytestore/chunk_sdk.h"
#include "protocol/chunk_format.h"
#include "service/maintenance_scheduler.h"
#include "service/metrics.h"
#include "service/store_identity.h"
using namespace kyte::v2::local;
namespace kytestore::benchmarks {
class ChunkServerBenchmark {
 public:
  using Clock = std::chrono::steady_clock;
  template <class R>
  static void Check(const R& r) {
    if (!r.ok()) throw std::runtime_error(r.message);
  }
  static double Cpu() {
    rusage r{};
    getrusage(RUSAGE_SELF, &r);
    return r.ru_utime.tv_sec + r.ru_utime.tv_usec / 1e6 + r.ru_stime.tv_sec + r.ru_stime.tv_usec / 1e6;
  }
  static std::string PrepareAioImage(const std::filesystem::path& directory, uint64_t bytes) {
    constexpr uint64_t kMaxImageBytes = 8ULL << 30;
    if (bytes > kMaxImageBytes) throw std::runtime_error("benchmark AIO image exceeds 8 GiB");
    const auto image = (directory / "device.img").string();
    const int fd = ::open(image.c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "create benchmark AIO image");
    const int allocated = ::posix_fallocate(fd, 0, bytes);
    const int closed = ::close(fd);
    if (allocated) throw std::system_error(allocated, std::generic_category(), "preallocate benchmark AIO image");
    if (closed) throw std::system_error(errno, std::generic_category(), "close benchmark AIO image");
    return image;
  }
  class Lifecycle : public ChunkLifecycle {
    uint64_t chunk_journal_sn = 0;
    Result Persist(uint64_t, ChunkState& state) override {
      state.chunk_journal_sn = ++chunk_journal_sn;
      return {};
    }
  };
  struct Client {
    std::atomic<uint64_t> busy{0};  // Number of outstanding calls assigned to this client.
    template <class Function>
    void Accepted(Function fn) {
      const auto until = Clock::now() + std::chrono::seconds(10);
      for (;;) {
        const auto code = fn();
        if (!code) return;
        if (code != KYTESTORE_BUSY || Clock::now() >= until)
          throw std::runtime_error("API status=" + std::to_string(code));
        ++busy;
        std::this_thread::sleep_for(std::chrono::microseconds(100));
      }
    }
    kytestore::ChunkSdk sdk;  // Chunk SDK instance used by the benchmark.
    void Open(uint16_t port, unsigned channels, unsigned batch, uint64_t sample) {
      kytestore::ChunkSdkOptions o;
      o.port = port;
      o.max_connections = channels;
      o.max_append_batch = batch;
      o.metrics_sample_every = sample;
      o.max_inflight_bytes = 256ULL << 20;
      o.timeout_us = 10000000;
      Check(sdk.Open(o));
    }
    void Append(uint64_t id, uint64_t uid, uint64_t offset, const std::string& data) {
      Accepted([&] { return sdk.AppendChunk(id, uid, offset, data).code; });
    }
    void Read(uint64_t id, uint64_t offset, size_t bytes, std::string& out) {
      Accepted([&] { return sdk.ReadChunk(id, offset, bytes, out).code; });
    }
  };
  struct Sample {
    double seconds = 0;           // Elapsed wall-clock seconds.
    double cpu = 0;               // CPU measurement for this interval.
    std::vector<double> latency;  // Latency observations for the interval.
  };
  struct TraceOptions {
    uint64_t timeout_ms;  // Slow-trace threshold in milliseconds.
    uint64_t every;       // Trace every Nth request.
    bool one;             // Force a trace on one selected request.
    bool Force(unsigned producer, size_t iteration, size_t iterations) const {
      return producer == 0 && ((one && iteration == iterations / 2) || (every && (iteration + 1) % every == 0));
    }
  };
  static void PrintClientStages(const kytestore_client_operation_metrics_t& before,
                                const kytestore_client_operation_metrics_t& after) {
    // Only a single sampled request in a single RPC has attributable counter deltas.
    if (after.sampled_requests - before.sampled_requests != 1 || after.groups - before.groups != 1 ||
        after.sampled_groups - before.sampled_groups != 1)
      return;
    using Metrics = kytestore::client::ClientMetrics;
    for (size_t i = 0; i < Metrics::kRequestStages.size(); ++i)
      std::cout << " request_" << Metrics::kRequestStages[i]
                << "_us=" << after.request[i].sum_us - before.request[i].sum_us;
    for (size_t i = 0; i < Metrics::kGroupStages.size(); ++i)
      std::cout << " group_" << Metrics::kGroupStages[i] << "_us=" << after.group[i].sum_us - before.group[i].sum_us;
  }
  static void Run(const std::string& backend, const std::string& directory, const std::string& mode, unsigned channels,
                  unsigned batch, unsigned threads, size_t bytes, size_t iterations, const cpu_set_t& clients,
                  uint64_t sample_every, const std::string& metrics_output, uint64_t report_interval,
                  uint64_t client_sample, SpdkChunkOptions options, TraceOptions tracing) {
    const bool shared_chunk = mode == "shared", scale = mode == "scale";
    const size_t chunks = scale ? threads * iterations : shared_chunk ? 1 : threads;
    options.memory_mib = scale ? (threads > 8 ? 2048 : 256) : 512;
    const uint64_t logical = bytes * (scale ? 1 : iterations) * (shared_chunk ? threads : 1);
    const uint64_t physical = ChunkFormat::StorageBytes(logical);
    const uint64_t minimum = scale ? 1ULL << 20 : shared_chunk ? 128ULL << 20 : 4ULL << 20;
    options.chunk_bytes = std::max<uint64_t>(minimum, (physical + (1ULL << 20) - 1) / (1ULL << 20) * (1ULL << 20));
    options.device_bytes = kytestore::bench::cs::ImageBytes(chunks * options.chunk_bytes, 1);
    std::optional<kytestore::bench::cs::Scratch> scratch;
    DiskMetadataDirectory metadata;
    if (backend == "spdk-aio") {
      options.device = SpdkChunkOptions::Device::Aio;
      const auto& root = scratch.emplace(directory).path;
      options.address = PrepareAioImage(root, options.device_bytes);
      options.format = true;
      const auto metadata_directory = (root / "meta").string();
      std::filesystem::create_directory(metadata_directory);
      Check(metadata.Open(metadata_directory, {}, true));
      options.disk_id = metadata.disk_id();
      options.node_id = metadata.node_id();
    }
    PhotonSpdkChunkFS disk;
    Check(disk.Initialize(options));
    if (backend == "spdk-aio") kytestore::bench::cs::VerifyAioDirect(options.address);
    auto stats = [&] { return disk.stats(); };
    MemoryLocalKV kv;
    LocalChunkStore store(kv, disk, disk.LogicalCapacity());
    Lifecycle lifecycle;
    store.SetLifecycle(&lifecycle);
    std::vector<uint64_t> uids(chunks);
    for (size_t i = 0; i < chunks; ++i) {
      auto created = store.Create(1 + i);
      if (!created.ok()) throw std::runtime_error("create chunk " + std::to_string(1 + i) + ": " + created.message);
      kyte::v2::local::ChunkInfo info;
      Check(store.GetInfo(1 + i, info));
      uids[i] = info.unique_id;
    }
    PhotonChunkServerOptions rpc_options;
    rpc_options.metrics_sample_every = sample_every;
    PhotonChunkServer server(store, rpc_options);
    Check(server.StartListener());
    std::unique_ptr<ChunkServerMetricsReporter> reporter;
    MaintenanceScheduler scheduler;
    if (report_interval) {
      std::vector<unsigned> helpers;
      for (unsigned cpu = 0; cpu < CPU_SETSIZE; ++cpu)
        if (CPU_ISSET(cpu, &clients)) helpers.push_back(cpu);
      kytestore::ThreadPlacement::Configure(helpers);
      MetricsOptions m;
      m.node = "benchmark";
      m.interval_seconds = report_interval;
      reporter = std::make_unique<ChunkServerMetricsReporter>(server, m);
      Check(reporter->Start(&scheduler));
    }
    Check(scheduler.Start(
        {{MaintenanceTask::RpcWatchdog, MaintenanceSchedule::kWatchdogUs,
          [&](const auto&) { return server.InspectRequests(); }},
         {MaintenanceTask::Metrics, report_interval * 1000000ULL, [&](const auto&) { return reporter->Collect(); }}}));
    const auto tick = [] { photon::thread_usleep(100); };
    RpcMetricsSnapshot metrics_before[2], metrics_after[2];
    kytestore::ChunkSdkMetrics client_before[2], client_after[2];
    auto admission = server.GetAdmissionConfig();
    admission.max_inflight_bytes = 256ULL << 20;
    Check(server.UpdateAdmissionConfig(admission));
    std::atomic<unsigned> ready{0}, go{0}, done{0};
    std::atomic<bool> finished{false};
    std::exception_ptr error;
    Sample samples[2];
    SpdkIoStats before[2], after[2];
    uint64_t rpc_count[2]{}, busy_retries[2]{};
    const auto port = server.port();
    std::thread worker([&] {
      try {
        // Undo inherited EAL affinity BEFORE creating ClientCore and producers.
        if (pthread_setaffinity_np(pthread_self(), sizeof(clients), &clients))
          throw std::runtime_error("client affinity");
        Client client;
        client.Open(port, channels, batch, client_sample);
        std::vector<std::vector<uint64_t>> offsets(threads, std::vector<uint64_t>(iterations));
        std::mutex shared_writer;
        uint64_t shared_eof = 0;
        for (unsigned op = 0; op < 2; ++op) {
          std::barrier start(threads + 1);
          std::atomic<unsigned> waiting{0};
          std::vector<std::thread> producers;
          std::vector<std::exception_ptr> failures(threads);
          std::vector<std::vector<double>> latencies(threads);
          for (unsigned t = 0; t < threads; ++t)
            producers.emplace_back([&, t] {
              ++waiting;
              start.arrive_and_wait();
              try {
                auto& lat = latencies[t];
                lat.reserve(iterations);
                kytestore::ChunkSdkMetrics trace_before, trace_after;
                for (size_t i = 0; i < iterations; ++i) {
                  std::string input(bytes, char(1 + (t * 37 + i) % 251));
                  const uint64_t id = scale ? 1 + t * iterations + i : shared_chunk ? 1 : 1 + t;
                  const uint64_t sequence = t * iterations + i;
                  if (bytes >= 16) {
                    std::memcpy(input.data(), &id, 8);
                    std::memcpy(input.data() + 8, &sequence, 8);
                  }
                  std::optional<kytestore::RpcTraceScope> trace;
                  const bool force = tracing.Force(t, i, iterations);
                  const bool client_stages = force && threads == 1 && client_sample == 1;
                  const auto trace_id = 1 + sequence + op * threads * iterations;
                  if (tracing.timeout_ms || force)
                    trace.emplace(kytestore_trace_options_t{trace_id, tracing.timeout_ms, force});
                  if (client_stages) Check(client.sdk.GetMetrics(trace_before));
                  const auto begin = Clock::now();
                  if (!op && shared_chunk) {
                    std::lock_guard guard(shared_writer);
                    offsets[t][i] = shared_eof;
                    client.Append(id, uids[id - 1], shared_eof, input);
                    shared_eof += input.size();
                  } else if (!op) {
                    offsets[t][i] = scale ? 0 : i * bytes;
                    client.Append(id, uids[id - 1], offsets[t][i], input);
                  } else {
                    std::string out;
                    client.Read(id, offsets[t][i], bytes, out);
                    if (out != input) throw std::runtime_error("payload mismatch");
                  }
                  lat.push_back(std::chrono::duration<double, std::micro>(Clock::now() - begin).count());
                  if (force) {
                    if (client_stages) Check(client.sdk.GetMetrics(trace_after));
                    std::cout << "trace_client trace_id=" << trace_id << " operation=" << (op ? "read" : "append")
                              << " start_mono_us="
                              << std::chrono::duration_cast<std::chrono::microseconds>(begin.time_since_epoch()).count()
                              << " call_us=" << lat.back();
                    if (client_stages) PrintClientStages(trace_before.operations[op], trace_after.operations[op]);
                    std::cout << '\n';
                  }
                }
              } catch (...) {
                failures[t] = std::current_exception();
              }
            });
          while (waiting.load() < threads) std::this_thread::yield();
          ready.store(op + 1, std::memory_order_release);
          while (go.load(std::memory_order_acquire) < op + 1) std::this_thread::yield();
          Check(client.sdk.GetMetrics(client_before[op]));
          const auto retries = client.busy.load();
          const auto cpu = Cpu();
          const auto begin = Clock::now();
          start.arrive_and_wait();
          for (auto& producer : producers) producer.join();
          samples[op].seconds = std::chrono::duration<double>(Clock::now() - begin).count();
          samples[op].cpu = Cpu() - cpu;
          Check(client.sdk.GetMetrics(client_after[op]));
          busy_retries[op] = client.busy.load() - retries;
          for (const auto& failure : failures)
            if (failure) std::rethrow_exception(failure);
          for (auto& lat : latencies) samples[op].latency.insert(samples[op].latency.end(), lat.begin(), lat.end());
          std::sort(samples[op].latency.begin(), samples[op].latency.end());
          if (!op && shared_chunk) {
            std::vector<uint64_t> sorted;
            for (const auto& v : offsets) sorted.insert(sorted.end(), v.begin(), v.end());
            std::sort(sorted.begin(), sorted.end());
            for (size_t i = 0; i < sorted.size(); ++i)
              if (sorted[i] != i * bytes) throw std::runtime_error("overlapping/gapped append offsets");
          }
          done.store(op + 1, std::memory_order_release);
        }
      } catch (...) {
        error = std::current_exception();
      }
      finished.store(true, std::memory_order_release);
    });
    for (unsigned op = 0; op < 2; ++op) {
      while (ready.load(std::memory_order_acquire) < op + 1 && !finished.load(std::memory_order_acquire)) tick();
      if (finished.load()) break;
      metrics_before[op] = server.GetMetricsSnapshot();
      before[op] = stats();
      const auto rpc = server.GetRpcAdmissionStats().sdk_requests;
      go.store(op + 1, std::memory_order_release);
      while (done.load(std::memory_order_acquire) < op + 1 && !finished.load(std::memory_order_acquire)) tick();
      metrics_after[op] = server.GetMetricsSnapshot();
      after[op] = stats();
      rpc_count[op] = server.GetRpcAdmissionStats().sdk_requests - rpc;
    }
    while (!finished.load(std::memory_order_acquire)) tick();
    worker.join();
    if (error) std::rethrow_exception(error);
    std::cout << "backend,mode,op,channels,batch,threads,chunks,payload_bytes,operations,mib_s,p50_us,p99_us,cpu_s,rss_"
                 "kib,rpc_requests,submissions,dma_allocations,dma_waits,dma_peak,busy_retries\n";
    for (unsigned op = 0; op < 2; ++op) {
      const auto& s = samples[op];
      rusage r{};
      getrusage(RUSAGE_SELF, &r);
      const auto n = threads * iterations;
      std::cout << backend << ',' << mode << ',' << (op ? "read" : "append") << ',' << channels << ',' << batch << ','
                << threads << ',' << chunks << ',' << bytes << ',' << n << ',' << n * bytes / s.seconds / (1 << 20)
                << ',' << s.latency[n / 2] << ',' << s.latency[std::min(n - 1, size_t(n * .99))] << ',' << s.cpu << ','
                << r.ru_maxrss << ',' << rpc_count[op] << ',' << after[op].submissions - before[op].submissions << ','
                << after[op].dma_allocations - before[op].dma_allocations << ','
                << after[op].dma_waits - before[op].dma_waits << ',' << after[op].dma_peak << ',' << busy_retries[op]
                << '\n';
    }
    if (!metrics_output.empty()) {
      std::ofstream out(metrics_output);
      if (!out) throw std::runtime_error("metrics output");
      out << "op,kind,name,count,sum_us,value\n";
      for (size_t op = 0; op < 2; ++op) {
        const auto& c = client_after[op].operations[op];
        const auto& d = client_before[op].operations[op];
        using CM = kytestore::client::ClientMetrics;
        for (size_t i = 0; i < CM::kRequestStages.size(); ++i)
          out << CM::kOperations[op] << ",client_request," << CM::kRequestStages[i] << ','
              << c.request[i].count - d.request[i].count << ',' << c.request[i].sum_us - d.request[i].sum_us << ",0\n";
        for (size_t i = 0; i < CM::kGroupStages.size(); ++i)
          out << CM::kOperations[op] << ",client_group," << CM::kGroupStages[i] << ','
              << c.group[i].count - d.group[i].count << ',' << c.group[i].sum_us - d.group[i].sum_us << ",0\n";
        const auto gauge = [&](const char* name, uint64_t v) {
          out << CM::kOperations[op] << ",queue," << name << ",0,0," << v << '\n';
        };
        gauge("client_queue_peak", client_after[op].queue_peak);
        gauge("client_inflight_peak", client_after[op].inflight_peak);
        gauge("handle_peak", metrics_after[op].resources.handles.peak);
        gauge("handle_misses",
              metrics_after[op].resources.handles.misses - metrics_before[op].resources.handles.misses);
        gauge("handle_evictions",
              metrics_after[op].resources.handles.evictions - metrics_before[op].resources.handles.evictions);
        gauge("client_peak_channels", client_after[op].peak_channels);
        gauge("client_groups", c.groups - d.groups);
        gauge("client_fragments", c.fragments - d.fragments);
        gauge("writer_wait_peak", metrics_after[op].writer_wait.peak);
        gauge("dma_wait_peak", metrics_after[op].resources.dma_wait.peak);
        gauge("io_wait_peak", metrics_after[op].resources.io_wait.peak);
        gauge("request_dma_peak_bytes", metrics_after[op].resources.request_dma_peak_bytes);
        gauge("request_dma_resident_bytes", metrics_after[op].resources.request_dma_resident_bytes);
        gauge("request_dma_rejected",
              metrics_after[op].resources.request_dma_rejected - metrics_before[op].resources.request_dma_rejected);
        gauge("io_pending_peak", metrics_after[op].resources.io_pending.peak);
        gauge("io_resume_peak", metrics_after[op].resources.io_resume.peak);
        const auto& a = metrics_after[op].io[op];
        const auto& b = metrics_before[op].io[op];
        for (size_t i = 0; i < a.stages.size(); ++i)
          out << IoOperationMetrics::kOperations[op] << ",stage," << IoOperationMetrics::kStages[i] << ','
              << a.stages[i].count - b.stages[i].count << ',' << a.stages[i].sum_us - b.stages[i].sum_us << ",0\n";
        for (size_t i = 0; i < a.counters.size(); ++i)
          out << IoOperationMetrics::kOperations[op] << ",counter," << IoOperationMetrics::kCounters[i] << ",0,0,"
              << a.counters[i] - b.counters[i] << '\n';
      }
    }
    if (reporter) {
      reporter->Stop();
      kytestore::ThreadPlacement::Reset();
    }
    server.Stop();
    Check(disk.Close());
  }
};
}  // namespace kytestore::benchmarks
int kytestore::bench::cs::Loopback(int argc, char** argv) {
  using kytestore::benchmarks::ChunkServerBenchmark;
  if (argc == 2 && std::string(argv[1]) == "--help") {
    std::cout << "cs_bench loopback --backend spdk-aio|spdk-malloc --directory PATH --mode chunks|shared|scale "
                 "--channels N --batch N --threads N --bytes N --iterations N --sample-every N --client-sample-every N "
                 "--metrics-output PATH --report-interval N --batch-pages N --max-open-handles N --force-trace-one 0|1 "
                 "--force-trace-every N --spdk-aio-interrupts 0|1\n";
    return 0;
  }
  const SpdkChunkOptions defaults;
  std::map<std::string, std::string> args = {{"--backend", "spdk-aio"},
                                             {"--mode", "chunks"},
                                             {"--channels", "2"},
                                             {"--batch", "64"},
                                             {"--threads", "4"},
                                             {"--bytes", "65536"},
                                             {"--iterations", "32"},
                                             {"--directory", ""},
                                             {"--sample-every", "64"},
                                             {"--client-sample-every", "64"},
                                             {"--metrics-output", ""},
                                             {"--report-interval", "0"},
                                             {"--batch-pages", "64"},
                                             {"--io-depth", std::to_string(defaults.max_inflight_io)},
                                             {"--max-open-handles", std::to_string(defaults.handles.max_open_handles)},
                                             {"--trace-timeout-ms", "0"},
                                             {"--force-trace-one", "0"},
                                             {"--force-trace-every", "0"},
                                             {"--spdk-aio-interrupts", "0"}};
  if ((argc - 1) % 2) return 2;
  for (int i = 1; i < argc; i += 2) {
    if (!args.contains(argv[i])) {
      std::cerr << "unknown option: " << argv[i] << '\n';
      return 2;
    }
    args[argv[i]] = argv[i + 1];
  }
  set_log_output_level(ALOG_ERROR);
  cpu_set_t allowed;
  if (sched_getaffinity(0, sizeof(allowed), &allowed)) return 3;
  int owner = -1;
  for (int i = 0; i < CPU_SETSIZE; ++i)
    if (CPU_ISSET(i, &allowed)) {
      owner = i;
      break;
    }
  if (owner < 0) return 3;
  cpu_set_t server;
  CPU_ZERO(&server);
  CPU_SET(owner, &server);
  if (sched_setaffinity(0, sizeof(server), &server)) return 3;
  cpu_set_t clients = allowed;
  if (CPU_COUNT(&clients) > 1) CPU_CLR(owner, &clients);
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE)) return 3;
  int rc = 0;
  try {
    unsigned channels = std::stoul(args["--channels"]), batch = std::stoul(args["--batch"]),
             threads = std::stoul(args["--threads"]);
    size_t bytes = std::stoull(args["--bytes"]), iterations = std::stoull(args["--iterations"]);
    constexpr auto max_clients = kytestore::ChunkSdkOptions::kMaxConnections;
    if (!channels || channels > max_clients || !batch || batch > 64 || !threads || threads > max_clients || !bytes ||
        bytes > KYTESTORE_IO_HARD_LIMIT || !iterations || iterations > 65536 ||
        uint64_t(bytes) * iterations * threads > (4ULL << 30))
      throw std::runtime_error("parameter range or >4 GiB workload");
    const auto& mode = args["--mode"];
    const auto& backend = args["--backend"];
    if (mode != "chunks" && mode != "shared" && mode != "scale") throw std::runtime_error("mode");
    if (backend != "spdk-malloc" && backend != "spdk-aio") throw std::runtime_error("backend");
    if (backend != "spdk-malloc" && args["--directory"].empty())
      throw std::runtime_error("AIO backend requires fresh directory");
    const uint64_t client_sample = std::stoull(args["--client-sample-every"]),
                   sample_every = std::stoull(args["--sample-every"]),
                   report_interval = std::stoull(args["--report-interval"]),
                   batch_pages = std::stoull(args["--batch-pages"]);
    const auto depth = std::stoull(args["--io-depth"]);
    if (!depth || depth > SpdkChunkOptions::kMaxIoDepth) throw std::runtime_error("IO depth range");
    const uint64_t open_handles = std::stoull(args["--max-open-handles"]);
    if (!open_handles || open_handles > HandleCacheOptions::kMaxOpenHandles)
      throw std::runtime_error("handle cache limit");
    if (client_sample > 1000000 || sample_every > 1000000 || report_interval > 86400 || !batch_pages ||
        batch_pages > 256)
      throw std::runtime_error("metrics or IO batch range");
    const auto& interrupts = args["--spdk-aio-interrupts"];
    if (interrupts != "0" && (interrupts != "1" || backend != "spdk-aio"))
      throw std::runtime_error("AIO interrupts require --backend spdk-aio");
    SpdkChunkOptions storage;
    storage.handles.max_open_handles = open_handles;
    storage.batch_pages = batch_pages;
    storage.max_inflight_io = depth;
    storage.aio_interrupts = interrupts == "1";
    ChunkServerBenchmark::TraceOptions tracing{std::stoull(args["--trace-timeout-ms"]),
                                               std::stoull(args["--force-trace-every"]),
                                               args["--force-trace-one"] == "1"};
    ChunkServerBenchmark::Run(backend, args["--directory"], mode, channels, batch, threads, bytes, iterations, clients,
                              sample_every, args["--metrics-output"], report_interval, client_sample, storage, tracing);
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    rc = 1;
  }
  photon::fini();
  return rc;
}
