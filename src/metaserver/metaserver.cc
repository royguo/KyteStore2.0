#include "metaserver/metaserver.h"

#include <cinttypes>

#include "background/physical_worker.h"
#include "common/control_dashboard.h"
#include "common/log.h"
#include "common/system_util.h"
#include "metastore/provider.h"

namespace kyte::v2 {
MetaServer::~MetaServer() { Close(); }
Status MetaServer::Initialize(const ControlPlaneOptions& options,
                              std::vector<coordinator::ChunkServerEndpoint> coordinators) {
  auto status = lifecycle_.CheckCanInitialize();
  if (!status.ok()) return status;
  status = Validate(options);
  if (!status.ok()) return status;
  auto valid = coordinator::MembershipPolicy::ValidateEndpoints(coordinators);
  if (!valid.ok()) return Status::InvalidConfig(std::move(valid.message));
  coordinator_ = std::make_unique<coordinator::CoordinatorClient>(std::move(coordinators));
  membership_ = coordinator_.get();
  lifecycle_.MarkInitialized();
  return {};
}
Status MetaServer::Configure(const ControlPlaneOptions& options, coordinator::CoordinatorService& coordinators,
                             meta::ChunkControlClient& chunks, meta::ServiceOptions settings,
                             meta::MetadataStore* store) {
  auto status = lifecycle_.CheckCanInitialize();
  if (!status.ok()) return status;
  status = Validate(options);
  if (!status.ok()) return status;
  if (!settings.Valid()) return Status::InvalidConfig("invalid metadata service options");
  LOG(INFO, "MS physical worker configured_depth=%u effective_depth=%u claim_workers=%u per_disk_limit=%u",
      settings.physical_max_inflight, settings.PhysicalDepth(), settings.ClaimWorkers(),
      meta::ServiceOptions::kPhysicalPerDisk);
  config_ = options;
  membership_ = &coordinators;
  chunks_ = &chunks;
  settings_ = settings;
  storage_ = store;
  return {};
}
coordinator::Result MetaServer::Bind() {
  coordinator::ServiceDirectory view;
  auto result = membership_->Discover(view);
  if (!result.ok()) return result;
  if (!view.cluster_id) return {coordinator::Code::kProtocolError, "Coordinator returned a zero cluster ID"};
  if (cluster_id_ && cluster_id_ != view.cluster_id)
    return {coordinator::Code::kClusterMismatch, "discovered Coordinator changed physical cluster"};
  cluster_id_ = view.cluster_id;
  if (!storage_) {
    std::unique_ptr<meta::MetadataStore> store;
    auto opened = metastore::Provider::Open(config_, view.cluster_id, settings_.ClaimWorkers(), store);
    if (!opened.ok()) return opened;
    auto schema = store->CheckSchema();
    if (!schema.ok()) return {static_cast<coordinator::Code>(schema.code), std::move(schema.message)};
    store_ = std::move(store);
    storage_ = store_.get();
  }

  auto candidate = std::make_unique<meta::Service>(cluster_id_, *storage_, *membership_, *chunks_, settings_);
  auto authority = candidate->LoadCreationAuthority({cluster_id_, 1'500'000});
  if (!authority.ok()) return {static_cast<coordinator::Code>(authority.code), authority.message};
  api_ = std::move(candidate);
  LOG(INFO, "MetaServer bound cluster_id=%llu", static_cast<unsigned long long>(cluster_id_));
  return {};
}
Status MetaServer::Initialize(const ControlPlaneOptions& options, meta::MetadataStore& store,
                              coordinator::CoordinatorService& coordinators, meta::ChunkControlClient& chunks,
                              meta::ServiceOptions settings) {
  auto status = Configure(options, coordinators, chunks, settings, &store);
  if (!status.ok()) return status;
  auto bound = Bind();
  if (!bound.ok()) return {ErrorCode::kStartupFailed, std::move(bound.message)};
  lifecycle_.MarkInitialized();
  return {};
}
Status MetaServer::Initialize(const ControlPlaneOptions& options, coordinator::CoordinatorService& coordinators,
                              meta::ChunkControlClient& chunks, meta::ServiceOptions settings) {
  auto status = Configure(options, coordinators, chunks, settings, nullptr);
  if (!status.ok()) return status;
  auto bound = Bind();
  if (!bound.ok()) return {ErrorCode::kStartupFailed, std::move(bound.message)};
  lifecycle_.MarkInitialized();
  return {};
}
Status MetaServer::Initialize(const ControlPlaneOptions& options, const MetaServerNetworkOptions& network,
                              meta::ChunkControlClient& chunks, meta::ServiceOptions settings,
                              meta::MetadataStore* store) {
  auto valid = coordinator::MembershipPolicy::ValidateEndpoints(network.coordinator_endpoints);
  if (!valid.ok() || network.coordinator_endpoints.empty() ||
      !MetaServerNetworkOptions::ValidRpcWorkers(network.workers) || !network.heartbeat_interval_seconds ||
      network.heartbeat_interval_seconds > coordinator::LeasePolicy::kMaxIntervalSeconds ||
      (network.address != "0.0.0.0" && !coordinator::MembershipPolicy::ValidEndpoint({network.address, 1})) ||
      !coordinator::MembershipPolicy::ValidEndpoint(
          {network.advertise_address.empty() ? network.address : network.advertise_address, 1}))
    return Status::InvalidConfig("invalid MetaServer discovery or listener settings");
  if (network.metrics_log_interval_seconds > MetaServerNetworkOptions::kMaxMetricsLogIntervalSeconds)
    return Status::InvalidConfig("invalid MetaServer metrics log interval");
  if (!store && !options.DriverAvailable()) return Status::InvalidConfig("configured metastore driver is not built");
  auto coordinators = std::make_unique<coordinator::CoordinatorClient>(network.coordinator_endpoints);
  auto status = Configure(options, *coordinators, chunks, settings, store);
  if (!status.ok()) return status;
  if (!network.metadata_gc_interval_seconds ||
      network.metadata_gc_interval_seconds > meta::MetadataGc::kMaxIntervalSeconds)
    return Status::InvalidConfig("invalid metadata GC settings");
  coordinator_ = std::move(coordinators);
  network_ = network;
  lifecycle_.MarkInitialized();
  return {};
}
Status MetaServer::Start() {
  if (state() != ModuleState::kInitialized) return Status::InvalidState("start requires successful initialization");
  if (network_) {
    if (!kytestore::SystemUtil::RandomStorageId(report_.instance_id))
      return {ErrorCode::kStartupFailed, "cannot generate MetaServer instance ID"};
    auto status = listener_.Start(
        network_->address, network_->port, network_->workers, [this](int fd, unsigned) { Handle(fd); },
        network_->dashboard.port ? protocol::ControlListener::Mode::ObservedRpc : protocol::ControlListener::Mode::Rpc);
    if (!status.ok()) return status;
    report_.endpoint = {network_->advertise_address.empty() ? network_->address : network_->advertise_address,
                        listener_.port()};
    report_.interval_seconds = network_->heartbeat_interval_seconds;
    try {
      membership_thread_ = std::thread(&MetaServer::RunMembershipLoop, this);
      scheduler_ = std::thread(&MetaServer::RunCatalogLoop, this);
      physical_worker_ = std::thread(&MetaServer::RunPhysicalLoop, this);
      gc_worker_ = std::thread(&MetaServer::RunGcLoop, this);
      if (settings_.inventory_interval_seconds) inventory_worker_ = std::thread(&MetaServer::RunInventoryLoop, this);
    } catch (const std::exception& e) {
      Stop();
      return {ErrorCode::kStartupFailed, e.what()};
    }
  } else {
    ready_.store(api_.get());
  }
  return lifecycle_.Start();
}
void MetaServer::RunMembershipLoop() {
  unsigned delay_ms = 100;
  for (;;) {
    {
      std::lock_guard lock(stop_mutex_);
      report_.dashboard = dashboard_route_;
    }
    coordinator::Result status;
    try {
      if (!api_) status = Bind();
      if (status.ok()) {
        // Only announce an endpoint whose cluster and store are available.
        const auto health = storage_->Run({cluster_id_, coordinator::LeasePolicy::kRpcTimeoutUs}, false,
                                          [](meta::Transaction&) -> meta::Status { return {}; });
        status = {static_cast<coordinator::Code>(health.code), health.message};
        if (status.ok()) {
          ready_.store(api_.get());
          ++report_.heartbeat_sn;
          status = membership_->PublishMeta(report_);
        } else {
          ready_.store(nullptr);
        }
      }
    } catch (const std::exception& e) {
      status = {coordinator::Code::kInternal, e.what()};
    }
    if (!status.ok())
      LOG_EVERY_N_SECONDS(WARNING, 5, "MetaServer discovery or lease failed code=%s detail=%s",
                          kytestore::client::CodeName(status.code), status.message.c_str());
    const auto wait =
        status.ok() ? std::chrono::milliseconds(1000 * report_.interval_seconds) : std::chrono::milliseconds(delay_ms);
    delay_ms = status.ok() ? 100 : std::min(3000u, 2 * delay_ms);
    // Refresh placement on the discovery thread, independently of lease closer and physical work.
    const auto next_heartbeat = std::chrono::steady_clock::now() + wait;
    do {
      const auto remaining =
          std::chrono::duration_cast<std::chrono::microseconds>(next_heartbeat - std::chrono::steady_clock::now())
              .count();
      if (auto* service = Api(); service && remaining > 0) {
        // A directory walk can span many independently bounded Coordinator calls. Leave
        // the next heartbeat on schedule even if a large cluster is slow.
        const auto budget = std::min<uint64_t>(remaining, settings_.PlacementWalkBudgetUs());
        const auto s = service->RefreshPlacement({cluster_id_, budget});
        if (!s.ok())
          LOG_EVERY_N_SECONDS(WARNING, 10, "MS placement discovery code=%s detail=%s", kytestore_status_label(s.code),
                              s.message.c_str());
      }
      const auto wake = std::min(
          next_heartbeat, std::chrono::steady_clock::now() + std::chrono::microseconds(settings_.placement_refresh_us));
      std::unique_lock lock(stop_mutex_);
      stop_cv_.wait_until(lock, wake, [this] { return stopping_.load() || dashboard_route_ != report_.dashboard; });
      if (stopping_.load()) return;
      if (dashboard_route_ != report_.dashboard) break;
    } while (std::chrono::steady_clock::now() < next_heartbeat);
  }
}
bool MetaServer::WaitForMaintenanceTick(std::chrono::milliseconds delay) {
  std::unique_lock lock(stop_mutex_);
  return !stop_cv_.wait_for(lock, delay, [this] { return stopping_.load(); });
}

void MetaServer::RunCatalogLoop() {
  const uint64_t interval_us = uint64_t(network_->metrics_log_interval_seconds) * 1'000'000;
  auto last_us = kytestore::SystemUtil::MonotonicMicros();
  meta::ForegroundRpcMetrics::TotalsSnapshot last_rpc;
  meta::PhysicalWorkSnapshot last_work;
  meta::OfflineScanPoll offline;
  auto next_expiry = std::chrono::steady_clock::now();
  std::chrono::milliseconds delay;
  do {
    delay = std::chrono::seconds(1);
    auto* service = Api();
    if (service) {
      try {
        const auto now = std::chrono::steady_clock::now();
        const bool expiry_due = now >= next_expiry;
        // Expiring writers must not wait for the reclamation timer.
        meta::Status s;
        if (expiry_due) {
          s = service->ExpireWriterSessions({cluster_id_, 1'000'000}, 16);
          if (s.ok()) next_expiry = now + std::chrono::seconds(1);
        }
        if (s.ok())
          delay =
              std::max(std::chrono::milliseconds(1),
                       std::chrono::ceil<std::chrono::milliseconds>(next_expiry - std::chrono::steady_clock::now()));
        if (s.ok() && !service->YieldToForeground()) {
          bool more = false;
          s = service->ReconcileOffline({cluster_id_, 1'000'000}, offline, more);
          if (more)
            delay = std::min(delay, std::chrono::milliseconds(meta::ServiceOptions::kOfflineScanPagePauseUs / 1000));
        }
        if (!s.ok())
          LOG_EVERY_N_SECONDS(WARNING, 10, "MS catalog maintenance code=%s detail=%s", kytestore_status_label(s.code),
                              s.message.c_str());
      } catch (const std::exception& e) {
        LOG_EVERY_N_SECONDS(WARNING, 10, "MS catalog maintenance error=%s", e.what());
      }
    }
    if (!interval_us) continue;
    const auto now = kytestore::SystemUtil::MonotonicMicros();
    if (now - last_us < interval_us) continue;
    const auto rpc = rpc_metrics_.Totals();
    // A failed store health check temporarily clears readiness. Keep the last counters as our baseline
    // until this same service is ready again. Sampling never checks out a database connection.
    const auto work = service ? service->PhysicalSnapshot() : last_work;
    LOG(INFO,
        "event=ms_performance instance_id=%s cluster_id=%" PRIu64 " ready=%u rpc_workers=%u window_ms=%" PRIu64
        " rpc_requests=%" PRIu64 " rpc_failures=%" PRIu64 " rpc_conflicts=%" PRIu64 " rpc_processing_us=%" PRIu64
        " claimed_tickets=%" PRIu64 " seal_receipts=%" PRIu64 " seal_rpc_batches=%" PRIu64
        " seal_batched_slots=%" PRIu64 " foreground_yields=%" PRIu64 " claim_us=%" PRIu64 " execute_us=%" PRIu64
        " report_us=%" PRIu64 " inflight_packets=%u last_due_page_age_us=%" PRIu64,
        report_.instance_id.c_str(), service ? cluster_id_ : uint64_t{0}, unsigned(service != nullptr),
        network_->workers, (now - last_us) / 1000, rpc.requests - last_rpc.requests, rpc.failures - last_rpc.failures,
        rpc.conflicts - last_rpc.conflicts, rpc.elapsed_us - last_rpc.elapsed_us, work.claimed - last_work.claimed,
        work.seal_receipts - last_work.seal_receipts, work.seal_packets - last_work.seal_packets,
        work.seal_slots - last_work.seal_slots, work.foreground_yields - last_work.foreground_yields,
        work.claim_us - last_work.claim_us, work.execute_us - last_work.execute_us,
        work.report_us - last_work.report_us, work.inflight, work.last_due_age_us);
    last_us = now;
    last_rpc = rpc;
    last_work = work;
  } while (WaitForMaintenanceTick(delay));
}

void MetaServer::RunPhysicalLoop() {
  const auto attempt_us = std::min<uint64_t>(4'000'000, settings_.claim_lease_us / 2 + 1);
  do {
    if (auto* service = Api()) {
      try {
        meta::PhysicalWorker worker(*service, service->Executor(), {cluster_id_, attempt_us}, report_.instance_id,
                                    settings_);
        worker.Run(stopping_);
        return;
      } catch (const std::exception& e) {
        LOG_EVERY_N_SECONDS(WARNING, 10, "MS physical worker error=%s", e.what());
      }
    }
  } while (WaitForMaintenanceTick());
}
void MetaServer::RunInventoryLoop() {
  using namespace std::chrono_literals;
  // Walk the Coordinator directory in bounded pages, including full disks that decline new placements.
  // A disk gets at most one network request in flight. Yield between pages and advance past outages.
  coordinator::DiskPage listing;
  using Clock = std::chrono::steady_clock;
  auto next_due = Clock::time_point::max();
  while (!stopping_) {
    auto wait = 50ms;
    if (auto* service = Api()) {
      std::vector<coordinator::LiveDisk> disks;
      auto listed = membership_->ListDisks(listing, disks, 1'500'000);
      if (listed.ok()) {
        for (const auto& disk : disks) {
          if (disk.access == coordinator::DiskAccess::Offline) continue;
          bool more = true;
          while (more && !stopping_) {
            if (!service->YieldToForeground()) {
              uint64_t retry_us = 0;
              auto s = service->ReconcileDisk({cluster_id_, 2'000'000}, {{disk.node_id, disk.disk_id}, disk.session},
                                              more, &retry_us);
              if (!s.ok() && !retry_us) retry_us = 1'000'000;
              if (retry_us) next_due = std::min(next_due, Clock::now() + std::chrono::microseconds(retry_us));
              if (!s.ok()) {
                LOG_EVERY_N_SECONDS(WARNING, 30, (kytestore::logging::Fields{0, disk.node_id, disk.disk_id}),
                                    "MS inventory cluster_id=%llu code=%s detail=%s", (unsigned long long)cluster_id_,
                                    kytestore_status_label(s.code), s.message.c_str());
              }
            }
            if (more) {
              std::unique_lock lock(stop_mutex_);
              if (stop_cv_.wait_for(lock, 50ms, [this] { return stopping_.load(); })) return;
            }
          }
        }
        if (disks.size() >= listing.limit)
          listing.after_disk_id = disks.back().disk_id;
        else {
          listing.after_disk_id.clear();
          wait =
              next_due == Clock::time_point::max()
                  ? std::chrono::milliseconds(std::chrono::seconds(std::min(settings_.inventory_interval_seconds, 60U)))
                  : std::max(50ms, std::chrono::duration_cast<std::chrono::milliseconds>(next_due - Clock::now()));
          next_due = Clock::time_point::max();
        }
      } else
        wait = 5s;
    } else
      wait = 1s;
    std::unique_lock lock(stop_mutex_);
    if (stop_cv_.wait_for(lock, wait, [this] { return stopping_.load(); })) return;
  }
}
void MetaServer::RunGcLoop() {
  using namespace std::chrono;
  using Clock = steady_clock;
  meta::GcTimer reclaim(Clock::now()), metadata(Clock::now());
  meta::ReclaimTurn turn;
  while (!stopping_.load()) {
    milliseconds wait{1000};  // Sample local pressure once per second without polling the catalog.
    if (auto* service = Api()) {
      const seconds idle(service->Pressure().Interval(network_->metadata_gc_interval_seconds,
                                                      kytestore::SystemUtil::MonotonicMicros()));
      if (!reclaim.Remaining(Clock::now(), idle).count()) {
        const auto started = Clock::now();
        auto s = service->Maintain({cluster_id_, 1'000'000}, 16, turn, false);
        const auto now = Clock::now();
        milliseconds resume{};
        if (!s.ok()) {
          LOG_EVERY_N_SECONDS(WARNING, 30, "MS reclaim code=%s detail=%s", kytestore_status_label(s.code),
                              s.message.c_str());
          resume = seconds(1);
        } else if (turn.progressed) {
          // One normal slice is always available. Bound follow-up work under DB load.
          resume = service->YieldToForeground() ? milliseconds(1000)
                                                : std::max(milliseconds(5), ceil<milliseconds>(now - started));
        }
        reclaim.Finish(now, resume);
      }
      if (!metadata.Remaining(Clock::now(), idle).count()) {
        const auto started = Clock::now();
        meta::GcRound round;
        const auto s = service->Collector().Run({cluster_id_, 1'500'000}, report_.instance_id, round);
        if (!s.ok())
          LOG_EVERY_N_SECONDS(WARNING, 30, "MS metadata GC cluster_id=%llu code=%s detail=%s",
                              static_cast<unsigned long long>(cluster_id_), kytestore_status_label(s.code),
                              s.message.c_str());
        else if (round.examined)
          LOG_EVERY_N_SECONDS(INFO, 60, "MS metadata GC cluster_id=%llu examined=%u collected=%u deferred=%u",
                              static_cast<unsigned long long>(cluster_id_), round.examined, round.collected,
                              round.deferred);
        const auto now = Clock::now();
        auto resume = meta::MetadataGc::NextDelay(s, round, duration_cast<microseconds>(now - started), idle,
                                                  round.busy && service->YieldToForeground());
        metadata.Finish(now, resume == idle ? milliseconds(0) : resume);
      }
      const auto now = Clock::now();
      wait = std::min({wait, reclaim.Remaining(now, idle), metadata.Remaining(now, idle)});
    }
    std::unique_lock lock(stop_mutex_);
    stop_cv_.wait_for(lock, wait, [&] { return stopping_.load(); });
  }
}
void MetaServer::SetDashboardRoute(std::string route) {
  {
    std::lock_guard lock(stop_mutex_);
    dashboard_route_ = std::move(route);
  }
  stop_cv_.notify_all();
}
void MetaServer::Observe(dashboard::Sample& s, std::string& phase, std::string& metrics) const {
  auto* service = ready_.load(std::memory_order_acquire);
  phase = service ? "serving" : "waiting for Coordinator or metastore schema";
  protocol::OpenMetricsCounters out;
  const auto port = std::to_string(listener_.port());
  out.GaugeFamily("kytestore_metaserver_identity_info");
  out.Sample(1, {{"process_instance", report_.instance_id}, {"rpc_address", network_->address}, {"rpc_port", port}});
  out.Gauge("kytestore_metaserver_ready", service != nullptr);
  dashboard::ControlQueues::Listener(listener_.Stats(), s, out, "kytestore_metaserver");
  rpc_metrics_.Metrics(out);
  if (service) {
    const auto physical = service->PhysicalSnapshot();
    s.queues[2] = {"Physical RPC", "Background Chunk lifecycle executor", physical.inflight, settings_.PhysicalDepth()};
    {
      const auto pools = storage_->PoolStats();
      constexpr std::array names{"Foreground connections", "Physical connections", "Catalog connections"};
      constexpr std::array waits{"Foreground waiters", "Physical waiters", "Catalog waiters"};
      for (size_t i = 0; i < names.size(); ++i)
        if (pools[i].capacity)
          dashboard::ControlQueues::Pool(s, 3 + 2 * i, pools[i], names[i], waits[i], "Metadata store connection pool");
    }
    service->WorkMetrics(out);
  }
  metrics = out.Finish();
}
meta::Service* MetaServer::Api() noexcept { return ready_.load(); }
coordinator::Result MetaServer::ListLiveDisks(const coordinator::DiskPage& page,
                                              std::vector<coordinator::LiveDisk>& disks, uint64_t timeout_us) const {
  if (state() != ModuleState::kRunning) return {coordinator::Code::kUnavailable, "MetaServer is not running"};
  return membership_->ListDisks(page, disks, timeout_us);
}
void MetaServer::Stop() noexcept {
  {
    std::lock_guard lock(stop_mutex_);
    stopping_ = true;
  }
  stop_cv_.notify_all();
  for (auto* t : {&membership_thread_, &scheduler_, &physical_worker_, &gc_worker_, &inventory_worker_})
    if (t->joinable()) t->join();
  if (api_) api_->StopIdAllocator();
  listener_.Stop();
  ready_.store(nullptr);
  lifecycle_.Stop();
}
void MetaServer::Close() noexcept {
  Stop();
  lifecycle_.Close();
}
ModuleState MetaServer::state() const noexcept { return lifecycle_.state(); }
}  // namespace kyte::v2
