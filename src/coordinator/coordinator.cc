#include "coordinator/coordinator.h"

#include <arpa/inet.h>
#include <openssl/crypto.h>

#include "common/control_dashboard.h"
#include "common/io_deadline.h"
#include "common/log.h"
#include "common/system_util.h"
#include "coordinator/topology/rpc.h"
#include "metastore/provider.h"
#include "protocol/control_socket.h"
#include "protocol/coordinator_rpc.h"

namespace kyte::v2 {
Coordinator::~Coordinator() { Close(); }
Status Coordinator::Initialize(const CoordinatorOptions& options) {
  auto status = lifecycle_.CheckCanInitialize();
  if (!status.ok()) return status;
  status = Validate(options.metastore);
  if (!status.ok()) return status;
  if (!options.cluster_id) return Status::InvalidConfig("Coordinator requires a nonzero cluster ID");
  in_addr addr{};
  if (inet_pton(AF_INET, options.listen_address.c_str(), &addr) != 1 ||
      options.listen_address.find('\0') != std::string::npos || !options.workers ||
      options.workers > CoordinatorOptions::kMaxWorkers)
    return Status::InvalidConfig("invalid Coordinator IPv4 listen address or worker count");
  const auto& advertise = options.discovery.advertise_address;
  if (!coordinator::MembershipPolicy::ValidEndpoint({advertise.empty() ? options.listen_address : advertise, 1}))
    return Status::InvalidConfig("Coordinator requires a reachable IPv4 advertise-address for cluster discovery");
  auto registry = options.discovery.Validate(options.listen_address);
  if (!registry.ok()) return Status::InvalidConfig(std::move(registry.message));
  std::string token;
  if (!options.disk_admin_token_file.empty()) {
    const auto s = coordinator::DiskPolicy::ReadToken(options.disk_admin_token_file, token);
    if (!s.ok()) return Status::InvalidConfig(s.message);
  }
  disk_admin_token_ = std::move(token);
  options_ = options;
  lifecycle_.MarkInitialized();
  return {};
}
Status Coordinator::Start() { return Start(nullptr); }
Status Coordinator::Start(std::unique_ptr<coordinator::CoordinatorStore> store) {
  if (state() != ModuleState::kInitialized) return Status::InvalidState("start requires successful initialization");
  if (!store) {
    auto opened = kyte::metastore::Provider::Open(options_.metastore, options_.cluster_id, store);
    if (!opened.ok()) return {ErrorCode::kStartupFailed, opened.message};
  }
  if (store->cluster_id() != options_.cluster_id)
    return Status::InvalidConfig("membership store belongs to another cluster");
  store_ = std::move(store);
  ready_.store(false, std::memory_order_relaxed);
  stopping_ = false;
  if (options_.dashboard.port) counters_ = std::make_unique<WorkerCounters[]>(options_.workers);
  auto bound = listener_.Start(
      options_.listen_address, options_.port, options_.workers, [this](int fd, unsigned worker) { Handle(fd, worker); },
      options_.dashboard.port ? protocol::ControlListener::Mode::ObservedRpc : protocol::ControlListener::Mode::Rpc);
  if (!bound.ok()) return bound;
  try {
    readiness_ = std::thread(&Coordinator::AwaitStore, this);
  } catch (const std::exception& error) {
    StopListener();
    return {ErrorCode::kStartupFailed, error.what()};
  }
  return lifecycle_.Start();
}
void Coordinator::AwaitStore() {
  unsigned delay_ms = 100;
  for (;;) {
    try {
      auto status = store_->Schema(coordinator::CoordinatorStore::SchemaAction::Check);
      if (status.ok()) {
        ready_.store(true, std::memory_order_release);
        LOG(INFO, "Coordinator membership ready cluster_id=%llu", static_cast<unsigned long long>(options_.cluster_id));
        break;
      }
      LOG_EVERY_N_SECONDS(WARNING, 5, "Coordinator waiting for metastore schema code=%s detail=%s",
                          kytestore::client::CodeName(status.code), status.message.c_str());
    } catch (const std::exception& error) {
      LOG_EVERY_N_SECONDS(ERROR, 5, "Coordinator schema probe failed detail=%s", error.what());
    }
    std::unique_lock lock(stop_mutex_);
    if (stop_cv_.wait_for(lock, std::chrono::milliseconds(delay_ms), [this] { return stopping_; })) return;
    delay_ms = std::min(2 * delay_ms, CoordinatorOptions::kDependencyRetryMaxMs);
  }
  PublishRegistration();
}
void Coordinator::PublishRegistration() {
  const auto& discovery = options_.discovery;
  const auto port = listener_.port();
  const auto name = discovery.ServiceName(options_.cluster_id);
  std::unique_lock lock(stop_mutex_);
  bool attempted = false, published = false;
  coordinator::ControlServiceReport report;
  report.endpoint = {discovery.advertise_address.empty() ? options_.listen_address : discovery.advertise_address, port};
  using Clock = std::chrono::steady_clock;
  auto next_lease = Clock::now();
  auto next_consul = discovery.url.empty() ? Clock::time_point::max() : next_lease;
  // One supervisor drives two independent deadlines. A Consul refresh never changes the Coordinator directory lease.
  while (!stopping_) {
    const auto now = Clock::now();
    const bool renew = now >= next_lease || report.dashboard != dashboard_route_;
    report.dashboard = dashboard_route_;
    lock.unlock();
    if (renew) {
      next_lease = now + std::chrono::milliseconds(CoordinatorOptions::kDependencyRetryMaxMs);
      try {
        if (report.instance_id.empty() && !kytestore::SystemUtil::RandomStorageId(report.instance_id)) {
          LOG_EVERY_N_SECONDS(WARNING, 30, "coordinator_inventory_identity_unavailable");
        } else {
          ++report.heartbeat_sn;
          const auto result = store_->PublishService(coordinator::kCoordinatorRole, report);
          if (result.ok())
            next_lease = now + std::chrono::seconds(report.interval_seconds);
          else
            LOG_EVERY_N_SECONDS(WARNING, 30, "coordinator_inventory_heartbeat code=%s detail=%s",
                                kytestore::client::CodeName(result.code), result.message.c_str());
        }
      } catch (const std::exception& e) {
        LOG_EVERY_N_SECONDS(WARNING, 30, "coordinator_inventory_heartbeat_failed detail=%s", e.what());
      }
    }
    if (now >= next_consul) {
      next_consul = now + std::chrono::seconds(discovery.refresh_seconds);
      attempted = true;
      try {
        auto result = discovery.Update(options_.cluster_id, options_.listen_address, port, false);
        if (result.ok() && !published) LOG(INFO, "consul_registered service=%s port=%u", name.c_str(), unsigned(port));
        if (!result.ok())
          LOG_EVERY_N_SECONDS(WARNING, 30, "consul_registration_failed service=%s detail=%s", name.c_str(),
                              result.message.c_str());
        published = result.ok();
      } catch (const std::exception&) {
        LOG_EVERY_N_SECONDS(WARNING, 30, "consul_registration_failed service=%s", name.c_str());
        published = false;
      }
    }
    lock.lock();
    stop_cv_.wait_until(lock, std::min(next_lease, next_consul),
                        [&] { return stopping_ || dashboard_route_ != report.dashboard; });
  }
  lock.unlock();
  if (attempted) {
    try {
      auto result = discovery.Update(options_.cluster_id, options_.listen_address, port, true);
      if (!result.ok())
        LOG(WARNING, "consul_deregister_failed service=%s detail=%s", name.c_str(), result.message.c_str());
    } catch (const std::exception&) {
      LOG(WARNING, "consul_deregister_failed service=%s", name.c_str());
    }
  }
}
void Coordinator::SetDashboardRoute(std::string route) {
  {
    std::lock_guard lock(stop_mutex_);
    dashboard_route_ = std::move(route);
  }
  stop_cv_.notify_all();
}
void Coordinator::Observe(dashboard::Sample& s, std::string& phase, std::string& metrics) const {
  const bool ready = ready_.load(std::memory_order_acquire);
  phase = ready ? "serving" : "waiting for metastore schema";
  protocol::OpenMetricsCounters out;
  const auto cluster = std::to_string(options_.cluster_id), port = std::to_string(listener_.port());
  out.GaugeFamily("kytestore_coordinator_identity_info");
  out.Sample(1, {{"cluster_id", cluster}, {"rpc_address", options_.listen_address}, {"rpc_port", port}});
  out.Gauge("kytestore_coordinator_ready", ready);
  dashboard::ControlQueues::Listener(listener_.Stats(), s, out, "kytestore_coordinator");
  const auto pool = store_->PoolStats();
  if (pool.capacity) {
    dashboard::ControlQueues::Pool(s, 2, pool, "Metadata connections", "Metadata waiters", "Coordinator metadata pool");
    out.Gauge("kytestore_coordinator_metastore_pool_waiters", pool.waiting);
    out.Gauge("kytestore_coordinator_metastore_pool_in_use", pool.active);
    out.Gauge("kytestore_coordinator_metastore_pool_capacity", pool.capacity);
    out.Family("kytestore_coordinator_metastore_pool_timeouts");
    out.Sample(pool.timeouts);
  }
  constexpr std::array names{"report", "resolve", "list", "discover", "publish_meta", "disk_policy", "inventory"};
  std::array<uint64_t, names.size()> calls{}, errors{};
  for (size_t w = 0; counters_ && w < options_.workers; ++w)
    for (size_t i = 0; i < names.size(); ++i) {
      calls[i] += counters_[w].calls[i].load(std::memory_order_relaxed);
      errors[i] += counters_[w].errors[i].load(std::memory_order_relaxed);
    }
  out.Family("kytestore_coordinator_rpc_decisions");
  for (size_t i = 0; i < names.size(); ++i) out.Sample(calls[i], {{"operation", names[i]}});
  out.Family("kytestore_coordinator_rpc_errors");
  for (size_t i = 0; i < names.size(); ++i) out.Sample(errors[i], {{"operation", names[i]}});
  metrics = out.Finish();
}
void Coordinator::Handle(int fd, unsigned worker) {
  coordinator::CoordinatorWire::Frame frame{};
  local::IoDeadline deadline(CoordinatorOptions::kFrameTimeoutUs);
  if (!protocol::ControlSocket::Transfer(fd, frame, false, deadline)) return;
  if (coordinator::resources::Wire::Matches(frame)) {
    coordinator::resources::Serve(fd, frame, ready_.load(std::memory_order_acquire) ? store_.get() : nullptr,
                                  options_.cluster_id, deadline);
    return;
  }
  if (coordinator::topology::Wire::Matches(frame)) {
    coordinator::topology::Serve(fd, frame, ready_.load(std::memory_order_acquire) ? store_.get() : nullptr,
                                 options_.cluster_id, deadline);
    return;
  }
  coordinator::CoordinatorWire::Request req{};
  coordinator::CoordinatorWire::Reply reply{};
  reply.heartbeat.status = coordinator::CoordinatorWire::Decode(frame, req);
  const bool decoded = reply.heartbeat.status.ok();
  if (reply.heartbeat.status.ok() && !ready_.load(std::memory_order_acquire)) {
    reply.heartbeat.status = {coordinator::Code::kUnavailable,
                              "waiting for writable metastore and verified Coordinator schema"};
    reply.heartbeat.status.control_hint.scope = control::FailureScope::Endpoint;
  }
  if (reply.heartbeat.status.ok()) {
    reply.cluster_id = options_.cluster_id;
    if (req.cluster_id && req.cluster_id != reply.cluster_id)
      reply.heartbeat.status = {coordinator::Code::kClusterMismatch, "Coordinator belongs to a different cluster"};
  }
  std::vector<coordinator::ChunkServerEndpoint> metas;
  std::vector<coordinator::LiveDisk> disks;
  std::vector<coordinator::InventoryEntry> inventory;
  if (reply.heartbeat.status.ok()) {
    if (req.op == coordinator::CoordinatorWire::Request::Report)
      reply.heartbeat = store_->Report(req.report, req.session);
    else if (req.op == coordinator::CoordinatorWire::Request::Policy) {
      if (disk_admin_token_.empty() || req.disk_policy.token.size() != disk_admin_token_.size() ||
          CRYPTO_memcmp(req.disk_policy.token.data(), disk_admin_token_.data(), disk_admin_token_.size()) != 0)
        reply.heartbeat.status = {coordinator::Code::kInvalidArgument,
                                  "disk administration is disabled or credential rejected"};
      else
        reply.heartbeat = store_->ManageDisk(req.disk_policy);
    } else if (req.op == coordinator::CoordinatorWire::Request::PublishMeta)
      reply.heartbeat.status = store_->PublishMeta(req.meta);
    else if (req.op == coordinator::CoordinatorWire::Request::Discover) {
      reply.heartbeat.status = store_->ListMeta(req.after, req.page.limit, metas);
      reply.count = metas.size();
    } else if (req.op == coordinator::CoordinatorWire::Request::Inventory) {
      reply.heartbeat.status = store_->Inventory(req.inventory, inventory);
      reply.count = inventory.size();
    } else if (req.op == coordinator::CoordinatorWire::Request::List) {
      reply.heartbeat.status = store_->ListDisks(req.page, disks, deadline.Remaining());
      reply.count = disks.size();
    } else
      reply.heartbeat.status = store_->Resolve(req.report.node_id, req.report.disk_ids[0], reply.endpoint,
                                               deadline.Remaining(), &reply.heartbeat.session);
  }
  if (options_.dashboard.port && decoded) {
    counters_[worker].calls[req.op].fetch_add(1, std::memory_order_relaxed);
    if (!reply.heartbeat.status.ok()) counters_[worker].errors[req.op].fetch_add(1, std::memory_order_relaxed);
  }
  if (decoded && req.op == coordinator::CoordinatorWire::Request::Inventory)
    coordinator::CoordinatorWire::EncodeInventoryReply(reply.heartbeat.status, options_.cluster_id, inventory.size(),
                                                       frame);
  else
    coordinator::CoordinatorWire::Encode(reply, frame);
  if (!protocol::ControlSocket::Transfer(fd, frame, true, deadline)) return;
  for (const auto& endpoint : metas) {
    coordinator::CoordinatorWire::Encode(endpoint, frame);
    if (!protocol::ControlSocket::Transfer(fd, frame, true, deadline)) return;
  }
  if (!inventory.empty()) {
    std::vector<coordinator::CoordinatorWire::Frame> records(inventory.size());
    for (size_t i = 0; i < records.size(); ++i) coordinator::CoordinatorWire::Encode(inventory[i], records[i]);
    protocol::ControlSocket::Transfer(fd, coordinator::CoordinatorWire::PageBytes(records), true, deadline);
  }
  if (!disks.empty()) {
    std::vector<coordinator::CoordinatorWire::Frame> records(disks.size());
    for (size_t i = 0; i < disks.size(); ++i) coordinator::CoordinatorWire::Encode(disks[i], records[i]);
    protocol::ControlSocket::Transfer(fd, coordinator::CoordinatorWire::PageBytes(records), true, deadline);
  }
}
void Coordinator::StopListener() noexcept {
  {
    std::lock_guard lock(stop_mutex_);
    stopping_ = true;
  }
  stop_cv_.notify_all();
  // Finish the bounded deregistration while this process still owns the advertised port.
  if (readiness_.joinable()) readiness_.join();
  listener_.Stop();
  store_.reset();
}
void Coordinator::Stop() noexcept {
  StopListener();
  lifecycle_.Stop();
}
void Coordinator::Close() noexcept {
  Stop();
  lifecycle_.Close();
}
}  // namespace kyte::v2
