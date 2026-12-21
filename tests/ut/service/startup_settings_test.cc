#include <cassert>
#include <filesystem>
#include <fstream>

#include "coordinator/consul.h"
#include "kytestore/cpp/sdk.h"
#include "service/chunkserver_config.h"

namespace kytestore::tests::startup_settings {
int Entry(int argc, char** argv) {
  assert(argc == 2);
  const std::string path = (std::filesystem::path(argv[1]) / "options.yml").string();
  std::filesystem::create_directories(argv[1]);
  Sdk sdk;
  assert(sdk.InitializeFromFile(path).code == KYTESTORE_NOT_FOUND);
  for (const auto invalid : {"unknown: 3",
                             "coordinator-endpoints: []",
                             "coordinator-endpoints: [bad-address]",
                             "coordinator-endpoints: coordinator:9\ncpu-budget: 2\nio-threads: 2",
                             "coordinator-endpoints: coordinator:9\ncpu-budget: 2\nio-threads: 3",
                             "coordinator-endpoints: coordinator:9\ncpu-budget: 1\nmax-memory-bytes: 128",
                             "coordinator-endpoints: coordinator:9\ncpu-budget: -1",
                             "coordinator-endpoints: coordinator:9\nio-threads: 999",
                             "io-threads: 1\nio-threads: 2",
                             "coordinator-endpoints: coordinator:9\n---\n{}",
                             "io-threads: [1]",
                             "- not-a-mapping",
                             "coordinator-endpoints: 'coordinator:9'\nconnections-per-disk: -1",
                             "coordinator-endpoints: 'coordinator:9'\ntransport-protocol: UDP",
                             "coordinator-endpoints: 'coordinator:9'\nconnection-idle-timeout-ms: -1",
                             "coordinator-endpoints: 'coordinator:9'\nconnection-idle-timeout-ms: 4294967296",
                             "coordinator-endpoints: 'coordinator:9'\nread-timeout-ms: 4294967296",
                             "coordinator-endpoints: 'coordinator:9'\nrdma-max-sge: -1",
                             "coordinator-endpoints: 'coordinator:9'\nrdma-direct-depth: 4294967296",
                             "coordinator-endpoints: 'coordinator:9'\nrdma-direct-depth: many"}) {
    std::ofstream(path) << invalid;
    assert(sdk.InitializeFromFile(path).code == KYTESTORE_INVALID_ARGUMENT);
  }
  std::ofstream(path)
      << "coordinator-endpoints: [coordinator-a:9700, 'coordinator-b:9700']\nmax-memory-bytes: 16777216\n"
         "request-timeout-ms: 444\nread-timeout-ms: 120\nwrite-timeout-ms: 231\n"
         "transport-protocol: RDMA\nrdma-max-sge: auto\nrdma-direct-depth: 8\n"
         "read-source-timeout-ms: 150\nread-source-cooldown-ms: 300\nio-threads: 2\n"
         "max-inflight-rpcs: 8\nconnections-per-disk: 256\nmax-ec-append-batch-bytes: 131072\n";
  assert(sdk.InitializeFromFile(path).ok());
  std::string json;
  assert(sdk.GetConfigJson(json).ok());
  assert(json.find(R"("name":"connections-per-disk","value":"8","source":"file")") != json.npos);
  assert(json.find(R"("requested":"256")") != json.npos);
  assert(json.find(R"("name":"read-batch-limit","value":"4")") != json.npos);
  std::string metrics;
  assert(sdk.GetMetricsText(metrics).ok() &&
         metrics.find("kytestore_sdk_blob_memory_limit_bytes 16777216") != metrics.npos);
  kytestore_blob_client_t* c = nullptr;
  assert(kytestore_blob_client_init_from_file({path.data(), path.size()}, &c).code == KYTESTORE_OK && c);
  assert(kytestore_blob_client_init_from_file({path.data(), path.size()}, &c).code == KYTESTORE_INVALID_ARGUMENT);
  size_t required = 0;
  assert(kytestore_blob_config_json(c, nullptr, 0, &required).code == KYTESTORE_OK && required == json.size() + 1);
  char too_small[1];
  assert(kytestore_blob_config_json(c, too_small, sizeof(too_small), &required).code == KYTESTORE_INVALID_ARGUMENT);
  kytestore_blob_client_release(c);

  std::ofstream(path) << "coordinator-endpoints: '127.0.0.1:1'\ntransport-protocol: TCP\n";
  Sdk defaults;
  assert(defaults.InitializeFromFile(path).ok());
  assert(defaults.GetConfigJson(json).ok() && json.find(R"("name":"io-threads","value":"2")") != json.npos);
  assert(json.find(R"("name":"io-workers-per-disk","value":"1")") != json.npos);
  assert(json.find(R"("name":"connections-per-disk","value":"8")") != json.npos);
  assert(json.find(R"("name":"connection-idle-timeout-ms","value":"1000")") != json.npos);
  std::ofstream(path, std::ios::app) << "cpu-budget: 4\nconnection-idle-timeout-ms: 0\n";
  Sdk budget;
  assert(budget.InitializeFromFile(path).ok());
  assert(budget.GetConfigJson(json).ok());
  assert(json.find(R"("name":"control-threads","value":"1")") != json.npos);
  assert(json.find(R"("name":"worker-limit","value":"4")") != json.npos);
  assert(json.find(R"("name":"connections-per-disk","value":"18")") != json.npos);
  assert(json.find(R"("name":"connection-idle-timeout-ms","value":"1000")") != json.npos);
  std::ofstream(path) << "coordinator-endpoints: '127.0.0.1:1'\nconnection-idle-timeout-ms: 4567\n"
                      << "cpu-budget: 6\nmax-memory-bytes: 536870912\nmax-inflight-rpcs: 3\nconnections-per-disk: 2\n";
  Sdk automatic;
  assert(automatic.InitializeFromFile(path).ok());
  assert(automatic.GetConfigJson(json).ok());
  assert(json.find(R"("name":"connection-idle-timeout-ms","value":"4567","source":"file")") != json.npos);
  assert(json.find(R"("name":"io-threads","value":"3")") != json.npos);
  assert(json.find(R"("name":"io-workers-per-disk","value":"2")") != json.npos);
  assert(automatic.GetMetricsText(metrics).ok() && metrics.find("kytestore_sdk_blob_io_threads 0\n") != metrics.npos);
  std::ofstream(path, std::ios::app) << "io-threads: 1\n";
  Sdk tcp;
  assert(tcp.InitializeFromFile(path).ok());
  assert(tcp.GetConfigJson(json).ok() && json.find(R"("name":"io-threads","value":"1","source":"file")") != json.npos);
  RdmaQpInfo effective{1, 1, 1, 1};
  const auto probe = tcp.ProbeAndSetParams(&effective);
#ifdef KYTE_ENABLE_RDMA
  assert(probe.code == KYTESTORE_INVALID_ARGUMENT);
#else
  assert(probe.code == KYTESTORE_UNSUPPORTED);
  assert(sdk.ProbeAndSetParams().code == KYTESTORE_UNSUPPORTED);
#endif
  assert(!effective.read_sge && !effective.write_sge && !effective.read_depth && !effective.write_depth);

  using namespace kyte::v2::local;
  std::ofstream(path)
      << "port: 19000\ndisk-data-dir: /data\ndisk-meta-dir: /meta\nnode-config-dir: /node\n"
         "coordinator-endpoints:\n  - \"coordinator-a:9700\"\n  - coordinator-b:9701\nadmin-port: 9132\n"
         "rdma-max-sge: auto\nrdma-direct-depth: 8\n";
  ChunkServerConfig config;
  auto environment = [](std::string_view key) -> std::optional<std::string> {
    if (key == "KYTE_ADMIN_PORT") return "9133";
    return {};
  };
  auto parse = [&](std::initializer_list<std::string_view> args) {
    return ChunkServerConfigLoader::Parse({args.begin(), args.size()}, config, environment);
  };
  assert(parse({"--config", path}).ok() && config.port == 19000 && config.admin_port == 9133);
  assert(!config.rpc.rdma_qp.max_sge && config.rpc.rdma_qp.direct_depth == 8);
  assert(config.origins.at("rdma-direct-depth") == ConfigOrigin::File);
  assert(config.membership.coordinator_endpoints.size() == 2 &&
         config.membership.coordinator_endpoints[1].port == 9701);
  assert(config.origins.at("port") == ConfigOrigin::File &&
         config.origins.at("admin-port") == ConfigOrigin::Environment);
  assert(parse({"123", "--admin-port=9134", "--config", path}).ok() && config.port == 123 && config.admin_port == 9134);
  assert(!parse({"--config", path, "--config", path}).ok());
  std::ofstream(path) << "unknown-option: 7\n";
  assert(!parse({"--config", path}).ok() && config.port == 123);

  kyte::coordinator::ConsulRegistration registration;
  assert(registration.url.empty() && registration.Validate("0.0.0.0").ok());
  assert(registration.ServiceName(7401) == "kytestore-coordinator-7401" &&
         registration.ServiceName(7402) != registration.ServiceName(7401));
  registration.url = "http://127.0.0.1:8500";
  assert(!registration.Validate("0.0.0.0").ok());
  registration.advertise_address = "127.0.0.1";
  assert(registration.Validate("0.0.0.0").ok());
  registration.url += "?invalid";
  assert(!registration.Validate("0.0.0.0").ok());
  return 0;
}
}  // namespace kytestore::tests::startup_settings

namespace kytestore::tests::configured_sdk_probe {
int Entry(int argc, char** argv) {
  assert(argc == 2);
  Sdk sdk;
  assert(sdk.InitializeFromFile(argv[1]).ok());
  BlobId id{};
  assert(sdk.LookupBlobId("unbound-configuration-probe", id).code == KYTESTORE_NOT_FOUND);
  return 0;
}
}  // namespace kytestore::tests::configured_sdk_probe
