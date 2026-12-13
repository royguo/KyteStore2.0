#include "coordinator/coordinator.h"

#include <pthread.h>

#include <csignal>
#include <cstdlib>
#include <iostream>

#include "common/system_util.h"
#include "dashboard_settings.h"
#include "metastore/provider.h"
#include "server_arguments.h"
#include "version.h"

int main(int argc, char** argv) {
  if (kytestore::tools::PrintVersion(argc, argv, "kytestore_coordinator")) return 0;
  using namespace kyte;
  if (argc == 2 && std::string_view(argv[1]) == "--help") {
    std::cout << "Usage: kytestore_coordinator [serve | schema {apply|check}] [--config FILE.yml] "
                 "[--cluster-id=N] [--listen=IPv4] [--port=N] [--workers=N] [--disk-admin-token-file=PATH] "
                 "[--metastore-OP=value] [--dashboard-port=N] [--dashboard-address=IPv4] [--dashboard-log-file=PATH]\n"
                 "Optional Consul publication: --discovery-consul-url=HTTP_ORIGIN --discovery-service-name=NAME "
                 "[--advertise-address=IPv4] [--discovery-refresh-seconds=N] [--discovery-token-file=PATH] "
                 "[--discovery-ca-file=PATH]\n";
    return 0;
  }
  kytestore::tools::ServerArguments args;
  auto status = args.Parse("coordinator", argc, argv);
  if (!status.ok()) {
    std::cerr << status.message << '\n';
    return 2;
  }
  const auto command = args.command;
  if (command != "serve" && command != "schema") return 2;
  v2::CoordinatorOptions options;
  if (const auto path = args.settings.Find("disk-admin-token-file", "KYTE_COORDINATOR_DISK_ADMIN_TOKEN_FILE"))
    options.disk_admin_token_file = *path;
  const auto id = args.settings.Find("cluster-id", "KYTE_COORDINATOR_CLUSTER_ID");
  if (!id || !kytestore::SystemUtil::ParseUnsigned(*id, options.cluster_id) || !options.cluster_id) {
    std::cerr << "Coordinator requires a nonzero cluster-id\n";
    return 2;
  }
  auto& discovery = options.discovery;
  for (const auto& [key, value] : args.Options()) {
    if (dashboard::Options::Owns(key)) {
      if (!options.dashboard.Assign(key, value)) {
        std::cerr << "invalid " << key << '\n';
        return 2;
      }
      continue;
    }
    uint64_t n;
    if (key == "cluster-id" || key == "disk-admin-token-file" || key.starts_with("metastore-")) continue;
    if (key == "listen")
      options.listen_address = value;
    else if (key == "advertise-address")
      discovery.advertise_address = value;
    else if (key == "discovery-consul-url")
      discovery.url = value;
    else if (key == "discovery-service-name")
      discovery.service_name = value;
    else if (key == "discovery-token-file")
      discovery.token_file = value;
    else if (key == "discovery-ca-file")
      discovery.ca_file = value;
    else if (key == "port" && kytestore::SystemUtil::ParseUnsigned(value, n) && n <= UINT16_MAX)
      options.port = n;
    else if (key == "workers" && kytestore::SystemUtil::ParseUnsigned(value, n) && n && n <= options.kMaxWorkers)
      options.workers = n;
    else if (key == "discovery-refresh-seconds" && kytestore::SystemUtil::ParseUnsigned(value, n) && n && n <= 86400)
      discovery.refresh_seconds = n;
    else {
      std::cerr << "invalid Coordinator option: " << key << '\n';
      return 2;
    }
  }
  status = metastore::MetaStoreOptions::FromSettings(args.settings, options.metastore);
  if (!status.ok()) {
    std::cerr << status.message << '\n';
    return 2;
  }
  if (command == "schema") {
    const auto action = args.action;
    std::unique_ptr<coordinator::CoordinatorStore> store;
    status = kyte::metastore::Provider::Open(options.metastore, options.cluster_id, store);
    if (status.ok())
      status = store->Schema(action == "apply" ? coordinator::CoordinatorStore::SchemaAction::Apply
                                               : coordinator::CoordinatorStore::SchemaAction::Check);
    if (!status.ok()) std::cerr << kytestore::client::CodeName(status.code) << " " << status.message << '\n';
    return status.ok() ? 0 : 1;
  }
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  if (pthread_sigmask(SIG_BLOCK, &signals, nullptr) != 0) return 1;
  v2::Coordinator server;
  auto result = server.Initialize(options);
  if (result.ok()) result = server.Start();
  if (!result.ok()) {
    std::cerr << result.message << '\n';
    return 1;
  }
  dashboard::ProcessDashboard monitor;
  if (options.dashboard.port) {
    kytestore::tools::DashboardSettings rows(args.settings, options.metastore, options.dashboard, server.port());
    rows.Add("cluster-id", options.cluster_id, "KYTE_COORDINATOR_CLUSTER_ID");
    rows.Add("port", options.port);
    rows.Add("workers", options.workers);
    rows.Add("listen", options.listen_address);
    rows.Add("disk-admin-token-file", rows.Secret(options.disk_admin_token_file),
             "KYTE_COORDINATOR_DISK_ADMIN_TOKEN_FILE");
    rows.Add("advertise-address",
             discovery.advertise_address.empty() ? options.listen_address : discovery.advertise_address);
    rows.Add("discovery-service-name", discovery.ServiceName(options.cluster_id));
    rows.Add("discovery-refresh-seconds", discovery.refresh_seconds);
    rows.Add("discovery-consul-url", discovery.url);
    rows.Add("discovery-token-file", rows.Secret(discovery.token_file));
    rows.Add("discovery-ca-file", rows.Secret(discovery.ca_file));
    auto started =
        monitor.Start(options.dashboard, "Coordinator", rows.Take(),
                      [&](auto& sample, auto& phase, auto& metrics) { server.Observe(sample, phase, metrics); });
    if (!started.ok()) {
      std::cerr << started.message << '\n';
      return 1;
    }
    server.SetDashboardRoute(monitor.Advertisement(discovery.advertise_address.empty() ? options.listen_address
                                                                                       : discovery.advertise_address));
  }
  std::cout << "listening " << options.listen_address << ' ' << server.port() << std::endl;
  int received = 0;
  const int wait_error = sigwait(&signals, &received);
  monitor.Stop();
  server.Close();
  return wait_error ? 1 : 0;
}
