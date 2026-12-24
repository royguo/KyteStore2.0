#include "metaserver/metaserver.h"

#include <csignal>
#include <iostream>

#include "../src/metaserver/blob_rpc.h"
#include "../src/metaserver/chunk_control.h"
#include "common/log.h"
#include "dashboard_settings.h"
#include "metaserver/registration.h"
#include "metastore/provider.h"
#include "metastore/registration.h"
#include "protocol/blob_inspection.h"
#include "server_arguments.h"
#include "version.h"

// Only the optional management listener accepts this request. Stop the listener
// before destroying the service. Keep store-specific diagnostics in the MS log.
static int Inspect(kyte::v2::MetaServer& server, std::string_view target, std::string& body) {
  kyte::protocol::BlobInspection query;
  if (!kyte::protocol::BlobInspection::Parse(target, query)) return 400;
  auto* service = server.Api();
  if (!service) return 503;
  const auto s = service->InspectBlob(query, body);
  switch (s.code) {
    case KYTESTORE_OK:
      return 200;
    case KYTESTORE_NOT_FOUND:
      body = R"({"error":"not_found"})";
      return 404;
    case KYTESTORE_INVALID_ARGUMENT:
      return 400;
    case KYTESTORE_CONFLICT:
      return 409;
    case KYTESTORE_BUSY:
      return 429;
    default:
      LOG_EVERY_N_SECONDS(WARNING, 10, "event=blob_inspection_failed cluster=%llu code=%s",
                          static_cast<unsigned long long>(query.cluster), kytestore_status_label(s.code));
      if (s.code == KYTESTORE_CORRUPTION) body = R"({"error":"inconsistent_catalog"})";
      return 503;
  }
}

int main(int argc, char** argv) {
  if (kytestore::tools::PrintVersion(argc, argv, "kytestore_metaserver")) return 0;
  using namespace kyte;
  using v2::MetaServerNetworkOptions;
  // A disconnected process log collector must leave catalog decisions and service availability intact.
  if (std::signal(SIGPIPE, SIG_IGN) == SIG_ERR) return 1;
  using kytestore::config::Action;
  kytestore::tools::ServerArguments args;
  auto status = args.Parse("metaserver", argc, argv);
  if (!status.ok()) {
    std::cerr << status.message << '\n';
    return 2;
  }
  const auto command = args.command;
  kytestore::config::Registry registry;
  if (command != "serve" && command != "schema" && command != "metrics") return 2;
  MetaServerNetworkOptions network;
  meta::ServiceOptions options;
  v2::ControlPlaneOptions db;
  std::string seeds, endpoint;
  std::vector<coordinator::ChunkServerEndpoint> metric_targets;
  meta::RegisterOptions(registry, network, options, seeds);
  if (command == "metrics") registry.Bind("endpoint", endpoint, "metrics", "Single MS target");
  kytestore::tools::RegisterDashboard(registry, network.dashboard);
  metastore::RegisterOptions(registry, db, args.settings, args.Documenting());
  if (args.Documenting()) {
    if (args.mode == Action::Help)
      std::cout << "Usage: kytestore_metaserver [serve | schema {apply|check} | metrics --endpoint=IPv4:port] "
                   "[--config FILE.yml] [options]\n";
    std::cout << kytestore::config::Report(args.mode, registry.Rows());
    return 0;
  }
  auto error = registry.Resolve(args.settings.file, args.settings.flags);
  if (!error.empty()) {
    std::cerr << error << '\n';
    return 2;
  }
  if (command != "metrics") {
    status = db.Validate();
    if (!status.ok()) {
      std::cerr << status.message << '\n';
      return 2;
    }
  }
  if (!coordinator::MembershipPolicy::ParseEndpoints(seeds, network.coordinator_endpoints).ok() ||
      network.coordinator_endpoints.empty()) {
    std::cerr << "metaserver requires valid coordinator-endpoints\n";
    return 2;
  }
  if (!endpoint.empty() &&
      (!coordinator::MembershipPolicy::ParseEndpoints(endpoint, metric_targets).ok() || metric_targets.size() != 1))
    return 2;
  if (command == "serve" &&
      (!options.Valid() ||
       (network.address != "0.0.0.0" && !coordinator::MembershipPolicy::ValidEndpoint({network.address, 1})) ||
       !coordinator::MembershipPolicy::ValidEndpoint(
           {network.advertise_address.empty() ? network.address : network.advertise_address, 1}))) {
    std::cerr << "invalid MetaServer discovery or service limits\n";
    return 2;
  }
  if (args.mode != Action::Run) {
    std::cout << kytestore::config::Report(args.mode, registry.Rows());
    return 0;
  }
  coordinator::CoordinatorClient coordinators(network.coordinator_endpoints);
  if (command == "metrics") {
    coordinator::ServiceDirectory view;
    auto discovery = coordinators.Discover(view);
    if (!discovery.ok()) {
      std::cerr << discovery.message << '\n';
      return 1;
    }
    if (metric_targets.empty()) metric_targets = view.metaservers;
    if (metric_targets.size() != 1) {
      std::cerr << "Select one registered MS with --endpoint\n";
      return 2;
    }
    std::string text;
    auto status = meta::BlobRpc::ReadWorkMetrics(view.cluster_id, metric_targets.front(), text);
    if (!status.ok()) {
      std::cerr << status.message << '\n';
      return 1;
    }
    std::cout << text;
    return 0;
  }
  if (command == "schema") {
    const auto action = args.action;
    coordinator::ServiceDirectory view;
    auto r = coordinators.Discover(view);
    if (!r.ok()) {
      std::cerr << r.message << '\n';
      return 1;
    }
    std::unique_ptr<meta::MetadataStore> store;
    auto opened = metastore::Provider::Open(db, view.cluster_id, options.ClaimWorkers(), store);
    if (!opened.ok()) {
      std::cerr << opened.message << '\n';
      return 1;
    }
    auto s = action == "apply" ? store->ApplySchema() : store->CheckSchema();
    if (!s.ok()) std::cerr << s.message << '\n';
    return s.ok() ? 0 : 1;
  }
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  if (pthread_sigmask(SIG_BLOCK, &signals, nullptr)) return 1;
  meta::ChunkControl chunks(coordinators, seeds, options.PhysicalDepth());
  v2::MetaServer server;
  auto s = server.Initialize(db, network, chunks, options);
  if (s.ok()) s = server.Start();
  if (!s.ok()) {
    std::cerr << s.message << '\n';
    return 1;
  }
  auto rows = kytestore::tools::Startup(registry, server.port());
  dashboard::ProcessDashboard monitor;
  if (network.dashboard.port) {
    auto started = monitor.Start(
        network.dashboard, "MetaServer", std::move(rows),
        [&](auto& sample, auto& phase, auto& metrics) { server.Observe(sample, phase, metrics); },
        [&](std::string_view path, std::string& body) { return Inspect(server, path, body); });
    if (!started.ok()) {
      std::cerr << started.message << '\n';
      return 1;
    }
    server.SetDashboardRoute(
        monitor.Advertisement(network.advertise_address.empty() ? network.address : network.advertise_address));
  }
  std::cout << "listening " << network.address << ' ' << server.port() << std::endl;
  int received = 0;
  if (sigwait(&signals, &received)) return 1;
  monitor.Stop();
  server.Close();
  return 0;
}
