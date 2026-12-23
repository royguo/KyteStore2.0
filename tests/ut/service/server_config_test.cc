#include <cassert>
#include <iostream>
#include <map>

#include "service/chunkserver_config.h"
#include "service/partition/layout.h"

namespace kytestore::tests::server_config {
using namespace kyte::v2::local;
class ConfigTest {
 public:
  using Variables = std::map<std::string, std::string, std::less<>>;
  static Result Parse(std::vector<std::string_view> args, ChunkServerConfig& config, Variables variables = {}) {
    variables.try_emplace("KYTE_DISK_DATA_DIR", "/disk");
    variables.try_emplace("KYTE_DISK_META_DIR", "/meta");
    return ChunkServerConfigLoader::Parse(args, config, [&](std::string_view key) -> std::optional<std::string> {
      const auto found = variables.find(key);
      return found == variables.end() ? std::nullopt : std::optional(found->second);
    });
  }
  static void Run() {
    ChunkServerConfig c;
    {
      assert(Parse({"0"}, c).ok() && !c.placement.rtc_smt && c.placement.owner_cpu == -1);
      assert(Parse({"0", "--cpu=auto", "--helper-cpus=auto", "--numa-node=auto", "--rtc-smt",
                    "--cpu-lock-file=/tmp/local.cpu"},
                   c, {{"KYTE_CPU_LOCK_FILE", "/run/lock/global"}, {"KYTE_RTC_SMT", "false"}})
                 .ok());
      assert(c.placement.rtc_smt && c.placement.cpu_lock_file == "/tmp/local.cpu" && c.placement.helper_cpus.empty());
      assert(!ChunkServerConfigLoader::AssignOnline(c, "rtc-smt", "false", true, true).ok());
      assert(!Parse({"0", "--rtc-smt=2"}, c).ok());
      assert(Parse({"0"}, c).ok() && c.placement.rtc_workers == 1);
      const auto control = c.memory_plan.control_stack_bytes;
      assert(Parse({"0", "--rtc-workers=3"}, c, {{"KYTE_RTC_WORKERS", "2"}}).ok());
      assert(c.placement.rtc_workers == 3 && c.origins.at("rtc-workers") == ConfigOrigin::CommandLine);
      assert(c.memory_plan.control_stack_bytes == control + 2 * RuntimeDefaults::kFiberStackBytes);
      assert(!ChunkServerConfigLoader::AssignOnline(c, "rtc-workers", "1", true, true).ok());
      assert(Parse({"0", "--memory-limit-mib=4096"}, c, {{"KYTE_RTC_WORKERS", "64"}}).ok());
      assert(c.placement.rtc_workers == 64);
      for (auto value : {"0", "-1", "65", "18446744073709551616", "1.5"})
        assert(!Parse({"0"}, c, {{"KYTE_RTC_WORKERS", value}}).ok());
      assert(!Parse({"0", "--rtc-workers=2", "--listen-transports=rdma"}, c).ok());
      assert(!Parse({"0", "--rtc-workers=2", "--listen-transports=tcp,rdma", "--rdma-port=19001"}, c).ok());
      assert(!Parse({"0", "--rtc-workers=3", "--partition-count=2"}, c).ok());
      assert(!Parse({"0", "--partition-target-gib=256", "--partition-count=3"}, c).ok());
      assert(!Parse({"0", "--partition-target-gib=255"}, c).ok());
      assert(!Parse({"0", "--partition-target-gib=65537"}, c).ok());
      assert(Parse({"0", "--rtc-workers=3", "--partition-target-gib=256"}, c).ok());
      assert(!Parse({"0", "--partition-count=257"}, c).ok());
      assert(!Parse({"0", "--rtc-workers=3", "--max-connections=2"}, c).ok());
      assert(!Parse({"0", "--rtc-workers=3", "--cpus=3"}, c).ok());
      assert(Parse({"0", "--rtc-workers=3", "--cpus=4"}, c).ok());
      assert(!Parse({"0", "--cpu-lock-file=relative"}, c).ok());
      assert(!Parse({"0", "--cpu-lock-file="}, c).ok());
    }
    {
      using kytestore::admission::Mode;
      assert(Parse({"0", "--memory-limit-mib=4096", "--cpus=2"}, c).ok());
      assert(c.rpc.admission.backpressure == Mode::Auto && c.spdk.max_inflight_io == 64);
      assert(c.rpc.admission.max_inflight == 512 && c.rpc.admission.read.max_qps == 0);
      assert(c.origins.at("io-depth") == ConfigOrigin::Derived &&
             c.origins.at("backpressure") == ConfigOrigin::Derived);
      assert(Parse({"0", "--cpus=3", "--memory-limit-mib=4096", "--spdk-memory-mib=128"}, c).ok());
      assert(c.spdk.max_inflight_io == 32 && c.spdk.request_dma_mib == 128);
      // All limits are per disk. An explicit RTC, transport, helper mask or
      // partition count constrains only the settings that depend on it.
      assert(Parse({"0", "--cpus=4", "--memory-limit-mib=4096"}, c).ok());
      assert(c.placement.rtc_workers == 3 && c.spdk.memory_mib == 768 && c.spdk.request_dma_mib == 384);
      assert(c.spdk.max_inflight_io == 96 && c.rpc.admission.max_inflight == 768 && c.spdk.aio_interrupts);
      assert(c.origins.at("rtc-workers") == ConfigOrigin::Derived);
      assert(Parse({"0", "--cpus=7", "--memory-limit-mib=8192", "--partition-count=12"}, c).ok());
      assert(c.placement.rtc_workers == 6 && c.spdk.memory_mib == 1536 && c.spdk.request_dma_mib == 768);
      assert(c.spdk.max_inflight_io == 120);
      c.spdk.format = true;
      assert(DiskLayout::Inspect(c, 3).ok() && c.partitions == 12);
      assert(c.placement.rtc_workers == 3 && c.spdk.memory_mib == 768 && c.spdk.request_dma_mib == 384);
      assert(c.spdk.max_inflight_io == 96 && c.rpc.admission.max_inflight == 768);
      assert(Parse({"0", "--cpus=8", "--memory-limit-mib=8192", "--partition-count=12", "--io-depth=120",
                    "--spdk-memory-mib=1024", "--request-dma-mib=512", "--max-inflight=1024"},
                   c)
                 .ok());
      c.spdk.format = true;
      assert(DiskLayout::Inspect(c, 3).ok() && c.placement.rtc_workers == 3);
      assert(c.spdk.memory_mib == 1024 && c.spdk.request_dma_mib == 512 && c.spdk.max_inflight_io == 120);
      assert(c.rpc.admission.max_inflight == 1024);
      assert(DiskLayout::Inspect(c, 0).code == Code::kBusy);
      assert(Parse({"0", "--cpus=13", "--memory-limit-mib=16384"}, c).ok());
      assert(c.placement.rtc_workers == 6 && c.spdk.memory_mib == 1536 && c.spdk.request_dma_mib == 768);
      assert(c.spdk.max_inflight_io == 120);
      c.spdk.format = true;
      c.spdk.device_bytes = 8ULL << 40;
      assert(DiskLayout::Inspect(c).ok() && c.partitions == 12 && c.placement.rtc_workers == 6);
      assert(c.origins.at("partition-count") == ConfigOrigin::Derived);
      // A larger sizing unit reduces both the number of owners and their derived budgets.
      assert(Parse({"0", "--cpus=13", "--memory-limit-mib=16384", "--partition-target-gib=512"}, c).ok());
      c.spdk.format = true;
      c.spdk.device_bytes = 2ULL << 40;
      assert(DiskLayout::Inspect(c).ok() && c.partitions == 4 && c.placement.rtc_workers == 4);
      assert(c.spdk.memory_mib == 1024 && c.spdk.max_inflight_io == 96);
      // Preflight must preserve an explicit worker count when the disk is one byte short of two partitions.
      assert(Parse({"0", "--cpus=3", "--memory-limit-mib=4096", "--rtc-workers=2"}, c).ok());
      c.spdk.format = true;
      c.spdk.device_bytes = (uint64_t{2} * c.partition_gib << 30) - 1;
      assert(DiskLayout::Inspect(c).code == Code::kInvalidArgument && c.placement.rtc_workers == 2);
      ++c.spdk.device_bytes;
      assert(DiskLayout::Inspect(c).ok() && c.partitions == 2 && c.placement.rtc_workers == 2);
      // Explicit overrides are independent of each other and of the automatic caps.
      assert(Parse({"0", "--cpus=13", "--memory-limit-mib=16384", "--partition-count=24"}, c).ok());
      assert(c.partitions == 24 && c.placement.rtc_workers == 6);
      assert(
          Parse({"0", "--cpus=13", "--memory-limit-mib=16384", "--rtc-workers=12"}, c, {{"KYTE_PARTITION_COUNT", "24"}})
              .ok());
      assert(c.placement.rtc_workers == 12 && c.spdk.memory_mib == 3072 && c.spdk.request_dma_mib == 1536);
      assert(c.spdk.max_inflight_io == 240);
      c.spdk.format = true;
      c.spdk.device_bytes = 1ULL << 40;
      assert(DiskLayout::Inspect(c).ok() && c.partitions == 24 && c.placement.rtc_workers == 12);
      assert(c.origins.at("partition-count") == ConfigOrigin::Environment);
      assert(c.origins.at("rtc-workers") == ConfigOrigin::CommandLine);
      assert(Parse({"0", "--cpus=7", "--memory-limit-mib=2048"}, c).ok() && c.placement.rtc_workers == 2);
      assert(Parse({"0", "--cpus=4", "--helper-cpus=4,5", "--memory-limit-mib=4096"}, c).ok());
      assert(c.placement.rtc_workers == 2);
      assert(Parse({"0", "--cpus=7", "--memory-limit-mib=8192", "--partition-count=3"}, c).ok());
      assert(c.placement.rtc_workers == 3 && c.spdk.max_inflight_io == 96);
      assert(Parse({"0", "--cpus=4", "--memory-limit-mib=4096", "--listen-transports=tcp,rdma", "--rdma-port=19001"}, c)
                 .ok() &&
             c.placement.rtc_workers == 1);
      assert(Parse({"0", "--cpus=13", "--memory-limit-mib=16384", "--rtc-workers=2", "--io-depth=12",
                    "--spdk-aio-interrupts=false"},
                   c, {{"KYTE_RTC_WORKERS", "4"}})
                 .ok());
      assert(c.placement.rtc_workers == 2 && !c.spdk.aio_interrupts && c.spdk.max_inflight_io == 12);
      assert(c.rpc.admission.max_inflight == 96 && c.spdk.memory_mib == 512);
      assert(Parse({"0", "--cpus=4", "--memory-limit-mib=4096", "--batch-pages=256"}, c).ok());
      assert(c.spdk.max_inflight_io == 48 && c.spdk.memory_mib == 768);
      assert(Parse({"0", "--backpressure=observe", "--max-read-qps=42", "--io-depth=12", "--cpus=2"}, c).ok());
      assert(c.rpc.admission.backpressure == Mode::Observe && c.rpc.admission.read.max_qps == 42);
      assert(c.rpc.admission.max_inflight == 96 && c.spdk.max_inflight_io == 12);
      assert(ChunkServerConfigLoader::AssignOnline(c, "backpressure", "auto", true, true).ok());
      assert(c.rpc.admission.backpressure == Mode::Auto);
      assert(!ChunkServerConfigLoader::AssignOnline(c, "cpus", "1", true, true).ok());
      assert(!Parse({"0", "--backpressure=slow"}, c).ok());
      assert(!Parse({"0", "--cpus=1025"}, c).ok());
      assert(Parse({"0", "--backpressure=auto"}, c).ok() && c.rpc.admission.backpressure == Mode::Auto);
      assert(Parse({"0"}, c).ok() && c.rpc.admission.backpressure == Mode::Off);
    }
    {
      ChunkServerConfig engine;
      assert(Parse({"0", "--io-engine=spdk-aio"}, engine).ok());
      assert(ChunkServerConfigLoader::BackendName(engine) == "spdk-aio");
      assert(engine.spdk.handles.max_open_handles == 131072 && engine.spdk.handle_cache_bytes == (300ULL << 20));
      assert(Parse({"0", "--max-open-handles=131072", "--spdk-handle-cache-mib=32"}, engine).ok());
      assert(engine.spdk.handle_cache_bytes == (32ULL << 20));
      assert(!Parse({"0", "--io-engine=bogus"}, engine).ok());
      assert(Parse({"0", "--disk-data-dir=nvme://0000:01:00.0/1"}, engine).code == Code::kUnsupported);
#ifdef KYTE_HAS_IO_ENGINES
      assert(Parse({"0", "--io-engine=photon-uring"}, engine).ok());
      assert(engine.handles.max_open_handles == 256);
      assert(!Parse({"0", "--io-engine=photon-uring", "--max-open-handles=65537"}, engine).ok());
      assert(engine.disk_meta_dir == "/meta" && ChunkServerConfigLoader::BackendName(engine) == "photon-uring");
      engine.disk_data_dir = "/another";
      assert(ChunkServerConfigLoader::Validate(engine).ok() && engine.disk_meta_dir == "/meta");
      assert(Parse({"0", "--io-engine=photon-uring", "--disk-meta-dir=/other"}, engine).ok());
      assert(!Parse({"0", "--io-engine=spdk-uring", "--spdk-aio-interrupts"}, engine).ok());
#else
      assert(Parse({"0", "--io-engine=photon-uring"}, engine).code == Code::kUnsupported);
#endif
    }
    assert(Parse({"0"}, c).ok());
    assert(!c.rpc.admission.read.mib_per_second && !c.rpc.admission.write.mib_per_second);
    {
      ChunkServerConfig limited;
      assert(Parse({"0", "--read-mib-per-second=1536", "--write-mib-per-second=2048"}, limited).ok());
      assert(limited.rpc.admission.read.mib_per_second == 1536 && limited.rpc.admission.write.mib_per_second == 2048);
      assert(ChunkServerConfigLoader::AssignOnline(limited, "read_mib_per_second", "0", true, true).ok());
      assert(!limited.rpc.admission.read.mib_per_second && limited.rpc.admission.write.mib_per_second == 2048);
      assert(ChunkServerConfigLoader::AssignOnline(limited, "write_mib_per_second", "-1", true, true).ok());
      assert(!limited.rpc.admission.write.mib_per_second);
    }
    assert(c.Maintenance()[MaintenanceTask::ChunkMetaCheckpoint] == 60'000'000);
    assert(c.repair.io_mib_per_second == 128 && c.Maintenance()[MaintenanceTask::RepairScrub] == 10000);
    assert(c.store.stop_writing_capacity_rate == 90);
    assert(ChunkServerConfigLoader::AssignOnline(c, "stop_writing_capacity_rate", "100", true, true).ok());
    assert(c.store.stop_writing_capacity_rate == 100);
    assert(!ChunkServerConfigLoader::AssignOnline(c, "stop_writing_capacity_rate", "0", true, true).ok());
    assert(!ChunkServerConfigLoader::AssignOnline(c, "stop_writing_capacity_rate", "18446744073709551615", true, true)
                .ok());
    assert(!ChunkServerConfigLoader::AssignOnline(c, "stop_writing_capacity_rate", "80", false, true).ok());
    assert(c.spdk.device == SpdkChunkOptions::Device::Aio && c.disk_meta_dir == "/meta" &&
           c.spdk.address == "/disk/device.img" && c.admin_port == 0);
    assert(c.memory_plan.fixed_bytes <= c.memory.limit_bytes);
    assert(c.rpc.connections.max_connections == 200000 && c.rpc.connections.stack_bytes == (1ULL << 20));
    assert(c.rpc.admission.max_inflight == kyte::AdmissionConfig{}.max_inflight);
    assert(c.rpc.admission_byte_ceiling == c.rpc.admission.max_inflight_bytes);
    assert(c.metrics.interval_seconds == 30 && c.metrics.remote_write_url.empty());
    assert(Parse({"0", "--metrics-interval-seconds=2", "--metrics-remote-write-url=http://127.0.0.1:9090/api/v1/write",
                  "--metrics-sample-every=1", "--metrics-node=node-1", "--metrics-cluster=test",
                  "--metrics-timeout-ms=100"},
                 c, {{"KYTE_METRICS_INTERVAL_SECONDS", "invalid"}})
               .ok());
    assert(c.metrics.interval_seconds == 2 && c.metrics.node == "node-1");
    assert(ChunkServerConfigLoader::Describe(c).find("127.0.0.1:9090") == std::string::npos);
    assert(Parse({"0"}, c, {{"KYTE_METRICS_INTERVAL_SECONDS", "5"}}).ok());
    assert(c.metrics.interval_seconds == 5);
    assert(Parse({"0", "--max-open-handles=7"}, c, {{"KYTE_MAX_OPEN_HANDLES", "4"}}).ok());
    assert(c.handles.max_open_handles == 7);
    assert(
        Parse({"0", "--metadata-max-records=123", "--metadata-memory-mib=8"}, c, {{"KYTE_METADATA_MAX_RECORDS", "99"}})
            .ok());
    assert(c.metadata.max_records == 123 && c.metadata.max_bytes == (8ULL << 20));
    assert(Parse({"0"}, c, {{"KYTE_METADATA_MAX_RECORDS", "99"}, {"KYTE_METADATA_MEMORY_MIB", "4"}}).ok());
    assert(c.metadata.max_records == 99 && c.metadata.max_bytes == (4ULL << 20));
    assert(Parse({"0"}, c, {{"KYTE_MAX_OPEN_HANDLES", "4"}}).ok() && c.handles.max_open_handles == 4);
    using Mode = kytestore::ChunkListenerMode;
    assert(c.rpc.listen_mode == Mode::Tcp && !c.rpc.rdma_port);
    const auto tcp_memory = c.memory_plan;
    assert(Parse({"2010", "--listen-transports=tcp,rdma", "--rdma-port=2011", "--rdma-buffer-budget-mib=16"}, c).ok());
    assert(c.memory_plan.external_bytes == tcp_memory.external_bytes + (16ULL << 20));
    assert(c.memory_plan.control_stack_bytes == tcp_memory.control_stack_bytes + c.fiber_stack_bytes);
    assert(c.rpc.listen_mode == Mode::Both && c.rpc.rdma_port == 2011);
    assert(Parse({"2010", "--listen-transports=rdma"}, c).ok() && c.rpc.listen_mode == Mode::Rdma);
    assert(!Parse({"2010", "--listen-transports=tcp,rdma", "--rdma-port=2010"}, c).ok());
    assert(!Parse({"2010", "--rdma-port=2011"}, c).ok());
    assert(!Parse({"2010", "--listen-transports=tcp,tcp"}, c).ok());
    assert(!Parse({"2010", "--listen-transports=rdma", "--rdma-port=65536"}, c).ok());
    assert(!Parse({"2010", "--listen-transports=rdma", "--rdma-buffer-budget-mib=0"}, c).ok());
    assert(!Parse({"2010", "--listen-transports=rdma", "--rdma-buffer-budget-mib=999999"}, c).ok());
    assert(Parse({"0"}, c).ok());
    assert(ChunkServerConfigLoader::Describe(c).find("rdma-max-sge=auto") != std::string::npos);
    assert(ChunkServerConfigLoader::Describe(c).find("rdma-direct-depth=auto") != std::string::npos);
    assert(Parse({"0", "--rdma-max-sge=128"}, c, {{"KYTE_RDMA_MAX_SGE", "4"}, {"KYTE_RDMA_DIRECT_DEPTH", "12"}}).ok());
    assert(c.rpc.rdma_qp.max_sge == 128 && c.rpc.rdma_qp.direct_depth == 12);
    assert(ChunkServerConfigLoader::Describe(c).find("rdma-direct-depth=12 source=environment") != std::string::npos);
    assert(ChunkServerConfigLoader::Describe(c).find("rdma-max-sge=128 source=command-line") != std::string::npos);
    assert(Parse({"0", "--rdma-direct-depth=auto"}, c, {{"KYTE_RDMA_DIRECT_DEPTH", "8"}}).ok());
    assert(!c.rpc.rdma_qp.max_sge && !c.rpc.rdma_qp.direct_depth);
    for (auto invalid :
         {"--rdma-max-sge=0", "--rdma-direct-depth=-1", "--rdma-max-sge=4294967296", "--rdma-direct-depth=automatic"})
      assert(Parse({"0", invalid}, c).code == Code::kInvalidArgument);
    assert(Parse({"0"}, c).ok());
    const auto defaults = ChunkServerConfigLoader::Describe(c);
    assert(defaults.find("config max-connections=200000") != defaults.npos &&
           defaults.find("config connection-stack-kib=1024") != defaults.npos);
    assert(defaults.find("spdk-memory-mib=") != defaults.npos);
    assert(Parse({"10"}, c, {{"KYTE_ADMIN_PORT", "11"}, {"KYTE_CHUNK_META_CHECKPOINT_INTERVAL_US", "0"}}).ok());
    assert(c.admin_port == 11 && c.chunk_meta_checkpoint.interval_us == 0 &&
           c.origins.at("admin-port") == ConfigOrigin::Environment);
    assert(Parse({"0", "--chunk-meta-checkpoint-interval-us=30000000"}, c,
                 {{"KYTE_CHUNK_META_CHECKPOINT_INTERVAL_US", "15000000"}})
               .ok());
    assert(c.Maintenance()[MaintenanceTask::ChunkMetaCheckpoint] == 30'000'000);
    assert(Parse({"10", "--admin-port=12"}, c, {{"KYTE_ADMIN_PORT", "bad"}}).ok());
    assert(c.admin_port == 12 && c.origins.at("admin-port") == ConfigOrigin::CommandLine);
    assert(!Parse({"10"}, c, {{"KYTE_ADMIN_PORT", "bad"}}).ok());
    assert(!Parse({"10"}, c, {{"KYTE_ADMIN_PORT", ""}}).ok());
    const std::vector<std::vector<std::string_view>> bad = {
        {"0", "--metaserver-endpoints=bad"},
        {"0", "--metaserver-endpoints=ms:9910"},
        {"0", "--node-config-dir="},
        {"0", "--heartbeat-interval-seconds=0"},
        {"0", "--heartbeat-interval-seconds=86401"},
        {"0", "--listen-address=0.0.0.0"},
        {"0", "--advertise-address=0.0.0.0"},
        {"0", "--advertise-address=bad"},
        {"0", "--scrub-interval-us=999"},
        {"0", "--scrub-pages=65"},
        {"0", "--repair-source-attempts=0"},
        {"0", "--repair-source-attempts=9"},
        {"0", "--repair-retry-interval-us=0"},
        {"0", "--repair-io-mib-per-second=0"},
        {"0", "--metadata-max-records=0"},
        {"0", "--metadata-max-records=10000001"},
        {"0", "--metadata-memory-mib=0"},
        {"0", "--metadata-memory-mib=1024"},
        {"0", "--max-open-handles=0"},
        {"0", "--max-open-handles=131073"},
        {"0", "--spdk-handle-cache-mib=0"},
        {},
        {"/disk"},
        {"", "0"},
        {"-1"},
        {"65536"},
        {"0", "--metrics-sample-every=1000001"},
        {"0", "--metrics-interval-seconds=0"},
        {"0", "--metrics-interval-seconds=86401"},
        {"0", "--metrics-timeout-ms=0"},
        {"0", "--metrics-timeout-ms=5001"},
        {"0", "--metrics-remote-write-url=ftp://example/x"},
        {"0", "--metrics-remote-write-url=http://example"},
        {"0", "--metrics-remote-write-url=http://a:b@example/x"},
        {"0", "--metrics-remote-write-url=http://example:65536/x"},
        {"0", "--metrics-remote-write-url=http://:123/x"},
        {"0", "--metrics-remote-write-url=http://[bad]/x"},
        {"0", "--metrics-remote-write-url=http://bad?host/x"},
        {"0", "--metrics-bearer-token-file=/secret"},
        {"0", "--metrics-ca-file=/ca", "--metrics-remote-write-url=http://example/x"},
        {"0", "--metrics-cluster="},
        {"0", "--metrics-node=bad\nnode"},
        {"0", "garbage"},
        {"0", "--unknown=1"},
        {"0", "--admin-port"},
        {"0", "--admin-port=1", "--admin-port=2"},
        {"1", "--admin-port=1"},
        {"0", "--backend=bad"},
        {"0", "--max-control-qps=18446744073709551616"},
        {"0", "--memory-limit-mib=18446744073709551615"},
        {"0", "--check-config=maybe"},
        {"0", "--helper-cpus="},
        {"0", "--helper-cpus=1,1"},
        {"0", "--helper-cpus=1,"},
        {"0", "--cpu=1024"},
        {"0", "--numa-node=1024"},
        {"0", "--avg-target-us=10000"},
        {"0", "--jitter-ratio=5"},
        {"0", "--max-control-qps=-2"},
        {"0", "--max-inflight=0"},
        {"0", "--max-inflight-bytes=0"},
        {"0", "--request-timeout-us=0"},
        {"0", "--chunk-meta-checkpoint-batch-records=0"},
        {"0", "--chunk-meta-checkpoint-interval-us=86400000001"},
        {"0", "--journal-segment-records=0"},
        {"0", "--memory-limit-mib=127"},
        {"0", "--memory-limit-mib=128"},
        {"0", "--runtime-reserve-mib=0"},
        {"0", "--deployment-memory-mib=1024"},
        {"0", "--tail-cache-mib=1024"},
        {"0", "--max-connections=0"},
        {"0", "--max-connections=4294967296"},
        {"0", "--connection-stack-kib=255"},
        {"0", "--connection-stack-kib=257"},
        {"0", "--connection-stack-kib=8196"},
        {"0", "--fiber-stack-kib=255"},
        {"0", "--fiber-stack-kib=257"},
        {"0", "--fd-reserve=15"},
        {"0", "--namespace=1"},
        {"0", "--device-mib=64"},
        {"0", "--backend=file"},
        {"0", "--meta-dir="},
        {"0", "--spdk-memory-mib=4294967296"},
        {"0", "--read-merge-max-bytes=8193"},
        {"0", "--read-merge-max-bytes=1052672"},
        {"0", "--read-merge-max-hole-percent=51"},
        {"0", "--read-merge-io-cost-pages=257"},
        {"0", "--batch-pages=257"},
        {"0", "--disk-data-dir="},
        {"0", "--disk-meta-dir="},
        {"0", "--disk-data-dir=uring://disk"},
        {"0", "--disk-meta-dir=nvme://0000:01:00.0/2"},
        {"0", "--disk-data-dir=/a", "--disk-data-dir=/b"},
        {"/legacy-device.img", "0"}};
    for (const auto& args : bad) {
      const auto before = c.disk_data_dir;
      const auto result = Parse(args, c);
      if (result.ok()) {
        for (auto arg : args) std::cerr << arg << ' ';
        std::abort();
      }
      assert(c.disk_data_dir == before);  // Rejected parse cannot partially publish configuration.
    }
    {
      ChunkServerConfig disk;
      const Variables old{{"KYTE_ROOTSERVER_ENDPOINTS", "127.0.0.1:9700"}};
      const auto rejected = Parse({"0"}, disk, old);
      assert(rejected.code == Code::kInvalidArgument &&
             rejected.message.find("KYTE_COORDINATOR_ENDPOINTS") != std::string::npos);
      assert(Parse({"0"}, disk, {{"KYTE_COORDINATOR_ENDPOINTS", "127.0.0.1:9701"}}).ok());
      assert(disk.membership.coordinator_endpoints.size() == 1 &&
             disk.membership.coordinator_endpoints[0].port == 9701);
      assert(Parse({"0", "--coordinator-endpoints=127.0.0.1:9702"}, disk,
                   {{"KYTE_COORDINATOR_ENDPOINTS", "127.0.0.1:9701"}})
                 .ok());
      assert(disk.membership.coordinator_endpoints.size() == 1 &&
             disk.membership.coordinator_endpoints[0].port == 9702);
      assert(Parse({"0", "--coordinator-endpoints=127.0.0.1:9703"}, disk, old).ok());
      assert(disk.membership.coordinator_endpoints.size() == 1 &&
             disk.membership.coordinator_endpoints[0].port == 9703);
      assert(Parse({"0"}, disk, old).code == Code::kInvalidArgument);
      assert(disk.membership.coordinator_endpoints.size() == 1 &&
             disk.membership.coordinator_endpoints[0].port == 9703);
      assert(Parse({"0"}, disk).ok() && disk.membership.coordinator_endpoints.empty());
    }
    assert(!Parse({"0"}, c, {{"KYTE_BACKEND", "file"}}).ok());
    assert(!Parse({"0"}, c, {{"KYTE_NAMESPACE", "2"}}).ok());
    assert(Parse({"0"}, c, {{"KYTE_DISK_DATA_DIR", "nvme://0000:01:00.0/1"}}).code == Code::kUnsupported);
    assert(Parse({"--disk-data-dir=/chosen", "0", "--format-spdk", "--check-config"}, c).ok());
    assert(c.spdk.address == "/chosen/device.img" && c.disk_meta_dir == "/meta" && c.spdk.format && c.check_only &&
           c.spdk.no_huge);
    assert(c.memory_plan.external_bytes == c.memory.runtime_reserve_bytes + MetricsOptions::kExternalReserveBytes +
                                               SpdkOptionsValidator::ReservationBytes(c.spdk));
    assert(c.recovery_io_timeout_us == 5'000'000);
    assert(ChunkServerConfigLoader::BackendName(c) == "spdk-aio");
    c.disk_data_dir = "/other";
    assert(ChunkServerConfigLoader::Validate(c).ok() && c.spdk.address == "/other/device.img" &&
           c.disk_meta_dir == "/meta");
    assert(Parse({"0", "--disk-meta-dir=/chosen-meta"}, c).ok());
    assert(c.disk_meta_dir == "/chosen-meta" && c.origins.at("disk-meta-dir") == ConfigOrigin::CommandLine &&
           c.origins.at("disk-data-dir") == ConfigOrigin::Environment);
    assert(!ChunkServerConfigLoader::AssignOnline(c, "disk_data_dir", "/other", true, true).ok());
    assert(!ChunkServerConfigLoader::AssignOnline(c, "disk_meta_dir", "/other", true, true).ok());
    assert(Parse({"0", "--request-dma-mib=96"}, c, {{"KYTE_REQUEST_DMA_MIB", "64"}}).ok());
    assert(c.spdk.request_dma_mib == 96 &&
           ChunkServerConfigLoader::Describe(c).find("request-dma-mib=96 source=command-line") != std::string::npos);
    const auto too_small = Parse({"0"}, c, {{"KYTE_REQUEST_DMA_MIB", "8"}});
    assert(too_small.code == Code::kInvalidArgument && too_small.message.find("minimum=9 MiB") != std::string::npos);
    assert(Parse({"0"}, c, {{"KYTE_REQUEST_DMA_MIB", "9"}}).ok());
    assert(c.spdk.request_dma_mib == 9);
    assert(c.spdk.aio_interrupts);
    static_assert(kytestore::client::ChunkCreateProfile::kDefaultCapacityBytes == 64ULL << 20);
    assert(SpdkOptionsValidator::LogicalCapacity(c.spdk) ==
           kytestore::client::ChunkCreateProfile::kDefaultCapacityBytes);
    assert(Parse({"0", "--spdk-aio-interrupts"}, c).ok() && c.spdk.aio_interrupts);
    assert(!ChunkServerConfigLoader::AssignOnline(c, "spdk_aio_interrupts", "false", true, true).ok());
    assert(Parse({"0", "--spdk-aio-interrupts"}, c).ok());
    assert(Parse({"0", "--recovery-io-timeout-us=150000"}, c).ok());
    assert(c.recovery_io_timeout_us == 150000);
    assert(!ChunkServerConfigLoader::AssignOnline(c, "recovery_io_timeout_us", "10", true, true).ok());
    assert(Parse({"0", "--recovery-io-timeout-us=1000"}, c).ok());
    assert(!Parse({"0", "--recovery-io-timeout-us=0"}, c).ok());
    assert(!Parse({"0", "--recovery-io-timeout-us=60000001"}, c).ok());
    assert(c.rpc.read_merge.max_bytes == 256 * 1024 && c.rpc.read_merge.max_hole_percent == 20 &&
           c.rpc.read_merge.io_cost_pages == 2);
    assert(Parse({"0", "--read-merge-max-bytes=524288", "--read-merge-max-hole-percent=10",
                  "--read-merge-io-cost-pages=3", "--batch-pages=128"},
                 c)
               .ok());
    assert(c.rpc.read_merge.max_bytes == 512 * 1024 && c.rpc.read_merge.max_hole_percent == 10 &&
           c.rpc.read_merge.io_cost_pages == 3);
    assert(Parse({"0", "--read-merge-max-bytes=0"}, c).ok() && c.rpc.read_merge.max_bytes == 0);
    assert(!Parse({"0", "--request-dma-mib=0"}, c).ok());
    assert(!Parse({"0", "--request-dma-mib=257"}, c).ok());
    assert(!Parse({"0", "--request-dma-mib=4294967296"}, c).ok());
    assert(!Parse({"0", "--request-dma-mib=8"}, c).ok());
    assert(!Parse({"0", "--spdk-chunk-mib=96", "--request-dma-mib=8"}, c).ok());
    assert(Parse({"0", "--spdk-chunk-mib=96", "--request-dma-mib=65"}, c).ok());
    assert(Parse({"1234",
                  "--disk-meta-dir=/metadata",
                  "--hugepages=true",
                  "--format-spdk=false",
                  "--no-dma-cache=1",
                  "--batch-pages=8",
                  "--io-depth=16",
                  "--idle-poll-us=1",
                  "--spdk-memory-mib=128",
                  "--spdk-chunk-mib=16",
                  "--memory-limit-mib=2048",
                  "--max-open-handles=3",
                  "--runtime-reserve-mib=32",
                  "--working-headroom-mib=32",
                  "--rss-headroom-mib=128",
                  "--deployment-memory-mib=4096",
                  "--tail-cache-mib=8",
                  "--max-inflight=8",
                  "--max-inflight-bytes=134225920",
                  "--max-control-qps=1000",
                  "--sample-window-us=100000",
                  "--request-timeout-us=123456",
                  "--rejected-drain-timeout-us=23456",
                  "--admin-max-connections=2",
                  "--connection-stack-kib=768",
                  "--max-connections=123456",
                  "--chunk-meta-checkpoint-batch-records=8",
                  "--journal-segment-records=4",
                  "--fiber-stack-kib=512",
                  "--fd-reserve=32",
                  "--cpu=0",
                  "--helper-cpus=1,2",
                  "--numa-node=0",
                  "--check-config=false"},
                 c)
               .ok());
    assert(c.handles.max_open_handles == 3 && c.spdk.handles.max_open_handles == 3);
    assert(c.spdk.numa_node == 0 && !c.spdk.cache_dma_buffers && !c.spdk.no_huge && !c.spdk.format);
    assert(c.rpc.connections.max_connections == 123456 && c.rpc.connections.stack_bytes == (768ULL << 10));
    assert(c.rpc.admission.max_inflight == 8 && c.fiber_stack_bytes == (512ULL << 10));
    assert(c.placement.helper_cpus == std::vector<unsigned>({1, 2}));
    assert(ChunkServerConfigLoader::Describe(c).find("helper-cpus=1,2 source=command-line") != std::string::npos);
    assert(Parse({"0", "--spdk-chunk-mib=32", "--check-config=1"}, c).ok());
    assert(c.spdk.chunk_bytes == (32ULL << 20));
    assert(Parse({"0", "--metrics-sample-every=0"}, c).ok() && c.rpc.metrics_sample_every == 0);
    assert(Parse({"0", "--metrics-remote-write-url=http://[::1]:9090/api/v1/write"}, c).ok());
    assert(Parse({"0", "--metrics-remote-write-url=https://example/api/v1/write", "--metrics-ca-file=/ca",
                  "--metrics-bearer-token-file=/token"},
                 c)
               .ok());
    assert(ChunkServerConfigLoader::Usage().find("--admin-port=VALUE") != std::string::npos);
    SpdkChunkOptions invalid;
    invalid.device = SpdkChunkOptions::Device::Aio;
    invalid.address = "/image";
    assert(SpdkOptionsValidator::Validate(invalid).code == Code::kInvalidArgument);
    invalid.disk_id = std::string(32, 'a');
    assert(SpdkOptionsValidator::Validate(invalid).ok());
    auto raw = invalid;
    raw.device = SpdkChunkOptions::Device::Nvme;
    raw.no_huge = false;
    assert(SpdkOptionsValidator::Validate(raw).code == Code::kUnsupported);
    invalid.numa_node = -2;
    assert(!SpdkOptionsValidator::Validate(invalid).ok());
    invalid = {};
    invalid.device_bytes = uint64_t(INT64_MAX);
    assert(!SpdkOptionsValidator::Validate(invalid).ok());
  }
};
int Entry(int, char**) {
  ConfigTest::Run();
  std::cout
      << "PASS unified configuration, precedence, transactional rejection, resource relationships and backend scope\n";
  return 0;
}
}  // namespace kytestore::tests::server_config
