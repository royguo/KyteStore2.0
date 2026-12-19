#include "coordinator/coordinator.h"

#include <pthread.h>

#include <csignal>
#include <cstdlib>
#include <iostream>

#include "common/system_util.h"
#include "coordinator/registration.h"
#include "dashboard_settings.h"
#include "metastore/provider.h"
#include "metastore/registration.h"
#include "server_arguments.h"
#include "version.h"

int main(int argc, char** argv) {
  if (kytestore::tools::PrintVersion(argc, argv, "kytestore_coordinator")) return 0;
  using namespace kyte;
  using kytestore::config::Action;
  kytestore::tools::ServerArguments args;
  auto status = args.Parse("coordinator", argc, argv);
  if (!status.ok()) {
    std::cerr << status.message << '\n';
    return 2;
  }
  const auto command = args.command;
  kytestore::config::Registry registry;
  if (command != "serve" && command != "schema") return 2;
  v2::CoordinatorOptions options;
  auto& discovery = options.discovery;
  coordinator::RegisterOptions(registry, options);
  kytestore::tools::RegisterDashboard(registry, options.dashboard);
  metastore::RegisterOptions(registry, options.metastore, args.settings, args.Documenting());
  if (args.Documenting()) {
    if (args.mode == Action::Help)
      std::cout << "Usage: kytestore_coordinator [serve | schema {apply|check}] [--config FILE.yml] [options]\n";
    std::cout << kytestore::config::Report(args.mode, registry.Rows());
    return 0;
  }
  auto error = registry.Resolve(args.settings.file, args.settings.flags);
  if (!error.empty()) {
    std::cerr << error << '\n';
    return 2;
  }
  status = options.metastore.Validate();
  if (!status.ok()) {
    std::cerr << status.message << '\n';
    return 2;
  }
  if (command == "serve" && args.mode != Action::Run) {
    v2::Coordinator validator;
    auto valid = validator.Initialize(options);
    if (!valid.ok()) {
      std::cerr << valid.message << '\n';
      return 2;
    }
  }
  if (args.mode != Action::Run) {
    std::cout << kytestore::config::Report(args.mode, registry.Rows());
    return 0;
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
  auto rows = kytestore::tools::Startup(registry, server.port());
  dashboard::ProcessDashboard monitor;
  if (options.dashboard.port) {
    auto started =
        monitor.Start(options.dashboard, "Coordinator", std::move(rows),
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
