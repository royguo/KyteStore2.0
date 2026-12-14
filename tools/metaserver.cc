#include "metaserver/metaserver.h"

#include <csignal>
#include <iostream>

#include "../src/metaserver/blob_rpc.h"
#include "../src/metaserver/chunk_control.h"
#include "common/log.h"
#include "dashboard_settings.h"
#include "metastore/provider.h"
#include "server_arguments.h"
#include "version.h"

int main(int argc, char** argv) {
  if (kytestore::tools::PrintVersion(argc, argv, "kytestore_metaserver")) return 0;
  using namespace kyte;
  using v2::MetaServerNetworkOptions;
  // A disconnected process log collector must leave catalog decisions and service availability intact.
  if (std::signal(SIGPIPE, SIG_IGN) == SIG_ERR) return 1;
  if (argc == 2 && std::string_view(argv[1]) == "--help") {
    std::cout << "Usage: kytestore_metaserver [serve | schema {apply|check}] [--config FILE.yml] "
                 "--coordinator-endpoints=host:port[,..] "
                 "[--listen=IPv4] [--advertise-address=IPv4] [--port=N] [--heartbeat-interval-seconds=N] "
                 "[--dashboard-port=N] [--dashboard-address=IPv4] [--dashboard-log-file=PATH] [--metastore-OP=value] "
                 "[--rpc-workers=N] [--metrics-log-interval-seconds=N] "
                 "[--read-map-cache-bytes=N] [--unit-capacity-bytes=N] [--redo-capacity-bytes=N] "
                 "[--session-lease-ms=N] [--placement-refresh-ms=N] [--missing-chunk-grace-ms=N] "
                 "[--writer-group-window=0..64] [--writer-group-disk-reuse=0|1] [--placement-preferred-percent=1..75] "
                 "[--placement-candidates-per-slot=2..16] "
                 "[--physical-max-inflight=N] [--physical-claim-workers=N] "
                 "[--physical-claim-lease-ms=N] [--creation-probe-max-attempts=N] "
                 "[--id-batch-size=N] [--id-low-watermark=N] "
                 "[--metadata-gc-interval-seconds=N] [--inventory-interval-seconds=N]\n       "
                 "kytestore_metaserver metrics --coordinator-endpoints=IPv4:port [--endpoint=IPv4:port]\n"
                 "Physical depth is in RPC packets per MS (default "
              << meta::ServiceOptions::kDefaultPhysicalInflight << ", range 1.."
              << meta::ServiceOptions::kMaxPhysicalInflight << "). Physical SQL claim workers default to "
              << meta::GroupClaimPolicy::kDefaultWorkers << " (range 1.." << meta::GroupClaimPolicy::kBuckets
              << ", capped by depth). Both settings take effect at startup.\nForeground RPC workers default to "
              << MetaServerNetworkOptions::kDefaultRpcWorkers << " (range 1.."
              << MetaServerNetworkOptions::kMaxRpcWorkers << ").\nPerformance summaries default to every "
              << MetaServerNetworkOptions::kDefaultMetricsLogIntervalSeconds << " seconds (range 0.."
              << MetaServerNetworkOptions::kMaxMetricsLogIntervalSeconds << ", 0 disables periodic logging).\n";
    return 0;
  }
  kytestore::tools::ServerArguments args;
  auto parsed = args.Parse("metaserver", argc, argv);
  if (!parsed.ok()) {
    std::cerr << parsed.message << '\n';
    return 2;
  }
  const auto command = args.command;
  if (command != "serve" && command != "schema" && command != "metrics") return 2;
  MetaServerNetworkOptions network;
  meta::ServiceOptions options;
  auto coordinator_seeds = args.settings.Find("coordinator-endpoints", "KYTE_COORDINATOR_ENDPOINTS");
  if (!coordinator_seeds ||
      !coordinator::MembershipPolicy::ParseEndpoints(*coordinator_seeds, network.coordinator_endpoints).ok() ||
      network.coordinator_endpoints.empty()) {
    std::cerr << "metaserver requires valid coordinator-endpoints\n";
    return 2;
  }
  // Resolve the historical alias within its source before command-line values override YAML.
  for (auto* values : {&args.settings.file, &args.settings.flags}) {
    auto alias = values->extract("physical-workers");
    if (alias.empty()) continue;
    alias.key() = "physical-max-inflight";
    if (!values->insert(std::move(alias)).inserted) {
      std::cerr << "duplicate physical-max-inflight setting\n";
      return 2;
    }
  }
  std::vector<coordinator::ChunkServerEndpoint> metric_targets;
  for (const auto& [key, value] : args.Options()) {
    if (dashboard::Options::Owns(key)) {
      if (!network.dashboard.Assign(key, value)) {
        std::cerr << "invalid " << key << '\n';
        return 2;
      }
      continue;
    }
    uint64_t n = 0;
    if (key == "coordinator-endpoints" || key.starts_with("metastore-")) continue;
    if (command == "metrics" && key == "endpoint" &&
        coordinator::MembershipPolicy::ParseEndpoints(value, metric_targets).ok() && metric_targets.size() == 1)
      continue;
    if (key == "listen")
      network.address = value;
    else if (key == "advertise-address")
      network.advertise_address = value;
    else if (!kytestore::SystemUtil::ParseUnsigned(value, n)) {
      std::cerr << "invalid MetaServer option: " << key << '\n';
      return 2;
    } else if (key == "port" && n <= UINT16_MAX)
      network.port = n;
    else if (key == "heartbeat-interval-seconds" && n && n <= coordinator::LeasePolicy::kMaxIntervalSeconds)
      network.heartbeat_interval_seconds = n;
    else if (key == "rpc-workers") {
      if (!MetaServerNetworkOptions::ValidRpcWorkers(n)) {
        std::cerr << "rpc-workers must be between 1 and " << MetaServerNetworkOptions::kMaxRpcWorkers << '\n';
        return 2;
      }
      network.workers = n;
    } else if (key == "metrics-log-interval-seconds") {
      if (n > MetaServerNetworkOptions::kMaxMetricsLogIntervalSeconds) {
        std::cerr << "metrics-log-interval-seconds must be between 0 and "
                  << MetaServerNetworkOptions::kMaxMetricsLogIntervalSeconds << '\n';
        return 2;
      }
      network.metrics_log_interval_seconds = n;
    } else if (key == "metadata-gc-interval-seconds" && n && n <= meta::MetadataGc::kMaxIntervalSeconds)
      network.metadata_gc_interval_seconds = n;
    else if (key == "physical-claim-lease-ms" && n && n <= 86'400'000)
      options.claim_lease_us = n * 1000;
    else if (key == "inventory-interval-seconds" && n <= UINT32_MAX)
      options.inventory_interval_seconds = n;
    else if (key == "creation-probe-max-attempts" && n && n <= UINT32_MAX)
      options.creation_probe_max_attempts = n;
    else if (key == "read-map-cache-bytes")
      options.read_map_cache_bytes = n;
    else if (key == "writer-group-window" && n <= meta::GroupGrant::kMaxWindow)
      options.writer_group_window = n;
    else if (key == "writer-group-disk-reuse" && n <= 1)
      options.grant_placement.reuse_disks = n != 0;
    else if (key == "placement-preferred-percent" && n >= 1 && n <= 75)
      options.grant_placement.preferred_percent = n;
    else if (key == "placement-candidates-per-slot" && n >= 2 && n <= 16)
      options.grant_placement.candidates_per_slot = n;
    else if (key == "physical-claim-workers") {
      if (!n || n > meta::GroupClaimPolicy::kBuckets) {
        std::cerr << "physical-claim-workers must be between 1 and " << meta::GroupClaimPolicy::kBuckets << '\n';
        return 2;
      }
      options.physical_claim_workers = n;
    } else if (key == "physical-max-inflight") {
      if (!n || n > meta::ServiceOptions::kMaxPhysicalInflight) {
        std::cerr << "physical-max-inflight must be between 1 and " << meta::ServiceOptions::kMaxPhysicalInflight
                  << '\n';
        return 2;
      }
      options.physical_max_inflight = n;
    } else if (key == "id-batch-size" && n)
      options.id_batch_size = n;
    else if (key == "id-low-watermark")
      options.id_low_watermark = n;
    else if (key == "unit-capacity-bytes")
      options.unit_capacity = n;
    else if (key == "session-lease-ms" && n >= 3000 && n <= 86400000)
      options.session_lease_us = n * 1000;
    else if (key == "placement-refresh-ms" && n && n <= meta::ServiceOptions::kMaxPlacementRefreshUs / 1000)
      options.placement_refresh_us = n * 1000;
    else if (key == "missing-chunk-grace-ms" && n && n <= UINT64_MAX / 1000)
      options.missing_chunk_grace_us = n * 1000;
    else if (key == "redo-capacity-bytes")
      options.redo_capacity = n;
    else {
      std::cerr << "invalid MetaServer option: " << key << '\n';
      return 2;
    }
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
  v2::ControlPlaneOptions db;
  auto config = metastore::MetaStoreOptions::FromSettings(args.settings, db);
  if (!config.ok()) {
    std::cerr << config.message << '\n';
    return 2;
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
  meta::ChunkControl chunks(coordinators, std::string(*coordinator_seeds), options.PhysicalDepth());
  v2::MetaServer server;
  auto s = server.Initialize(db, network, chunks, options);
  if (s.ok()) s = server.Start();
  if (!s.ok()) {
    std::cerr << s.message << '\n';
    return 1;
  }
  dashboard::ProcessDashboard monitor;
  if (network.dashboard.port) {
    kytestore::tools::DashboardSettings rows(args.settings, db, network.dashboard, server.port());
    rows.Add("coordinator-endpoints", *coordinator_seeds, "KYTE_COORDINATOR_ENDPOINTS");
    rows.Add("port", network.port);
    rows.Add("listen", network.address);
    rows.Add("advertise-address", network.advertise_address.empty() ? network.address : network.advertise_address);
    rows.Add("rpc-workers", network.workers);
    rows.Add("heartbeat-interval-seconds", network.heartbeat_interval_seconds);
    rows.Add("metrics-log-interval-seconds", network.metrics_log_interval_seconds);
    rows.Add("metadata-gc-interval-seconds", network.metadata_gc_interval_seconds);
    rows.Add("physical-claim-lease-ms", options.claim_lease_us / 1000);
    rows.Add("inventory-interval-seconds", options.inventory_interval_seconds);
    rows.Add("creation-probe-max-attempts", options.creation_probe_max_attempts);
    rows.Add("read-map-cache-bytes", options.read_map_cache_bytes);
    rows.Add("writer-group-window", options.writer_group_window);
    rows.Add("writer-group-disk-reuse", options.grant_placement.reuse_disks);
    rows.Add("placement-preferred-percent", options.grant_placement.preferred_percent);
    rows.Add("placement-candidates-per-slot", options.grant_placement.candidates_per_slot);
    rows.Add("physical-claim-workers", options.physical_claim_workers);
    rows.Add("physical-max-inflight", options.physical_max_inflight);
    rows.Add("id-batch-size", options.id_batch_size);
    rows.Add("id-low-watermark", options.id_low_watermark);
    rows.Add("unit-capacity-bytes", options.unit_capacity);
    rows.Add("redo-capacity-bytes", options.redo_capacity);
    rows.Add("session-lease-ms", options.session_lease_us / 1000);
    rows.Add("placement-refresh-ms", options.placement_refresh_us / 1000);
    rows.Add("missing-chunk-grace-ms", options.missing_chunk_grace_us / 1000);
    auto started =
        monitor.Start(network.dashboard, "MetaServer", rows.Take(),
                      [&](auto& sample, auto& phase, auto& metrics) { server.Observe(sample, phase, metrics); });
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
