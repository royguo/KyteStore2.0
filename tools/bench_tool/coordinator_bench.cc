#include "client/coordinator_client.h"
#include "common/system_util.h"
#include "driver.h"

int main(int argc, char** argv) try {
  using namespace kytestore::bench;
  using namespace kyte::coordinator;
  if (argc < 2 || std::string_view(argv[1]) == "--help") {
    std::cout
        << "coordinator_bench discover|disks|resolve|heartbeat --coordinator IP:PORT [--node ID --disk ID] [--limit N] "
           "[--test-endpoint IP:FIRST_PORT] "
        << kLoadUsage << '\n';
    return argc < 2 ? 2 : 0;
  }
  Arguments a(argc, argv);
  Load load(a);
  a.Only({"--workers", "--operations", "--fault-ppm", "--delay-ppm", "--delay-us", "--seed", "--node", "--disk",
          "--limit", "--test-endpoint"});
  std::vector<ChunkServerEndpoint> seeds;
  Check(MembershipPolicy::ParseEndpoints(a.Coordinators(), seeds));
  CoordinatorClient client(seeds);
  std::string_view mode = argv[1];
  DiskPage page{"", a.Number<uint64_t>("--limit", 64)};
  Check(MembershipPolicy::Validate(page));
  if (mode != "discover" && mode != "disks" && mode != "resolve" && mode != "heartbeat")
    throw std::invalid_argument("unknown Coordinator workload");
  if (mode == "resolve") {
    a.Required("--node");
    a.Required("--disk");
  }
  std::vector<ChunkServerReport> reports(load.workers);
  std::vector<uint64_t> sessions(load.workers);
  if (mode == "heartbeat") {
    std::vector<ChunkServerEndpoint> addresses;
    Check(MembershipPolicy::ParseEndpoints(a.Required("--test-endpoint"), addresses));
    if (addresses.size() != 1 || unsigned(addresses.front().port) + load.workers - 1 > UINT16_MAX)
      throw std::invalid_argument("reserve one test CS port per worker on a dedicated Coordinator");
    for (unsigned w = 0; w < load.workers; ++w) {
      auto& report = reports[w];
      if (!kytestore::SystemUtil::RandomStorageId(report.node_id) ||
          !kytestore::SystemUtil::RandomStorageId(report.disk_ids.front()) ||
          !kytestore::SystemUtil::RandomStorageId(report.attempt_id))
        throw std::runtime_error("random identity");
      report.endpoint = {addresses.front().ip, uint16_t(addresses.front().port + w)};
      report.accepts_new_groups = false;
      report.interval_seconds = 5;
      auto reply = client.Report(report, 0);
      Check(reply.status);
      sessions[w] = reply.session;
    }
  }
  Measure(load, mode, [&](unsigned w, unsigned) -> size_t {
    if (mode == "discover") {
      ServiceDirectory view;
      Check(client.Discover(view));
      if (!view.cluster_id) throw std::runtime_error("missing cluster");
    } else if (mode == "disks") {
      std::vector<LiveDisk> out;
      Check(client.ListDisks(page, out));
    } else if (mode == "heartbeat") {
      auto& report = reports[w];
      ++report.heartbeat_sn;
      auto reply = client.Report(report, sessions[w]);
      Check(reply.status);
      if (reply.session != sessions[w]) throw std::runtime_error("heartbeat changed disk session");
    } else {
      ChunkServerEndpoint endpoint;
      Check(client.Resolve(a.Required("--node"), a.Required("--disk"), endpoint));
    }
    return 0;
  });
  return 0;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
