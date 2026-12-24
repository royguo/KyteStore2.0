#include <photon/photon.h>

#include <atomic>
#include <csignal>
#include <cstring>
#include <filesystem>
#include <iostream>

#include "../client/meta_repair_topology.h"
#include "chunkserver/chunk_recovery.h"
#include "chunkserver/chunk_scrubber.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "client/coordinator_client.h"
#include "common/log.h"
#include "common/memory_budget.h"
#include "common/photon_log.h"
#include "common/photon_memory.h"
#include "common/system_util.h"
#include "common/text.h"
#include "mock_repair_topology.h"
#include "protocol/metadata_format.h"
#include "service/chunkserver_admin.h"
#include "service/chunkserver_membership.h"
#include "service/chunkserver_runner.h"
#include "service/maintenance_scheduler.h"
#include "service/metrics.h"
#include "service/partition/runtime.h"
#include "service/process_resources.h"
#include "service/store_identity.h"

namespace kyte::v2::local {
class ChunkServerSignals {
 public:
  ChunkServerSignals() {
    stopped_ = 0;
    struct sigaction action {};
    action.sa_handler = &Stop;
    ::sigemptyset(&action.sa_mask);
    if (::sigaction(SIGTERM, &action, &old_term_) != 0) throw std::runtime_error("install SIGTERM handler");
    if (::sigaction(SIGINT, &action, &old_int_) != 0) {
      ::sigaction(SIGTERM, &old_term_, nullptr);
      throw std::runtime_error("install SIGINT handler");
    }
  }
  ~ChunkServerSignals() {
    ::sigaction(SIGINT, &old_int_, nullptr);
    ::sigaction(SIGTERM, &old_term_, nullptr);
  }
  static bool Stopped() noexcept { return stopped_ != 0; }

 private:
  static void Stop(int) noexcept { stopped_ = 1; }
  static_assert(std::atomic<std::sig_atomic_t>::is_always_lock_free);
  static std::atomic<std::sig_atomic_t> stopped_;
  struct sigaction old_term_ {
  }, old_int_{};
};
std::atomic<std::sig_atomic_t> ChunkServerSignals::stopped_{0};
bool ChunkServerHost::StopRequested() noexcept { return ChunkServerSignals::Stopped(); }

class PhotonRuntime {
 public:
  Result Start(ChunkIoEngine engine, bool aio) {
    kytestore::logging::PhotonLog::Install();
    if (photon::init(engine == ChunkIoEngine::PhotonUring ? photon::INIT_EVENT_IOURING : photon::INIT_EVENT_EPOLL,
                     aio ? photon::INIT_IO_LIBAIO : photon::INIT_IO_NONE) != 0)
      return {Code::kIoError, "initialize Photon"};
    initialized_ = true;
    return {};
  }
  ~PhotonRuntime() {
    if (initialized_) photon::fini();
  }

 private:
  bool initialized_ = false;
};

int ChunkServerHost::Report(const Result& result) {
  if (result.ok()) return 0;
  LOG(ERROR, "%s: %s", kytestore::client::CodeName(result.code), result.message.c_str());
  return result.code == Code::kInvalidArgument || result.code == Code::kUnsupported ? 2 : 1;
}
int ChunkServerHost::Main(int argc, char** argv, BackendFactory& factory, RepairTopologyClient* topology,
                          MembershipClients* membership, const Offline& offline) {
  (void)kytestore::SystemUtil::ProcessStartUnixNanos();
  try {
    std::vector<std::string_view> args;
    for (int i = 1; i < argc; ++i) args.emplace_back(argv[i]);
    using kytestore::config::Action;
    Action mode = Action::Run;
    if (!kytestore::config::Actions(args, mode)) return Report({Code::kInvalidArgument, "multiple diagnostic actions"});
    if (mode == Action::Help || mode == Action::Generate) {
      std::cout << (mode == Action::Help ? ChunkServerConfigLoader::Usage()
                                         : kytestore::config::Report(mode, ChunkServerConfigLoader::Settings({})));
      return 0;
    }
    if (mode == Action::Check) args.push_back("--check-config");
    ChunkServerConfig config;
    // An embedded job owns its scratch configuration. Never inherit a live
    // server's directories, network endpoints or dashboard from the shell.
    auto result = offline ? ChunkServerConfigLoader::Parse(args, config, [](std::string_view) { return std::nullopt; })
                          : ChunkServerConfigLoader::Parse(args, config);
    if (!result.ok()) return Report(result);
    if (offline && (!config.membership.coordinator_endpoints.empty() || config.dashboard.port))
      return Report({Code::kInvalidArgument, "offline storage requires standalone mode"});
    ProcessResourceReport resources;
    result = ProcessResources::Inspect(config, resources);
    if (!result.ok()) return Report(result);
    const bool dump = mode == Action::Dump || mode == Action::Json;
    ProcessResources placement;
    if (!dump && !config.check_only) {
      result = placement.Apply(config, resources);
      if (!result.ok()) return Report(result);
    }
    // Only the reservation winner knows its final CPUs. Publish those exact values
    // to startup logs and the dashboard, preserving the requested registry snapshot.
    auto& policy = config.placement;
    if (policy.owner_cpu < 0) config.origins["cpu"] = ConfigOrigin::Derived;
    if (policy.helper_cpus.empty()) config.origins["helper-cpus"] = ConfigOrigin::Derived;
    if (policy.numa_node != resources.numa_node) config.origins["numa-node"] = ConfigOrigin::Derived;
    if (policy.numa_node >= 0) config.spdk.numa_node = resources.numa_node;
    config.rpc.rtc_cpus = resources.rtc_cpus;
    policy.owner_cpu = resources.owner_cpu;
    policy.numa_node = resources.numa_node;
    policy.helper_cpus = resources.helper_cpus;
    if (dump) {
      auto rows = ChunkServerConfigLoader::Settings(config);
      rows.push_back({"owner-cpu", std::to_string(resources.owner_cpu), "derived"});
      rows.push_back(
          {"required-deployment-bytes", std::to_string(config.memory_plan.required_deployment_bytes), "derived"});
      std::cout << kytestore::config::Report(mode, rows);
      return 0;
    }
    const auto settings = ChunkServerConfigLoader::Describe(config) + ProcessResources::Describe(resources);
    if (config.check_only)
      std::cout << settings << std::flush;
    else {
      std::string_view lines = settings;
      while (!lines.empty()) {
        const auto end = lines.find('\n');
        const auto line = lines.substr(0, end);
        if (!line.empty()) LOG(INFO, "%.*s", int(line.size()), line.data());
        if (end == lines.npos) break;
        lines.remove_prefix(end + 1);
      }
    }
    MockRepairTopologyClient mock;
    if (!config.mock_repair_topology.empty()) {
      if (topology) return Report({Code::kInvalidArgument, "two repair topology clients configured"});
      result = mock.Load(config.mock_repair_topology);
      if (!result.ok()) return Report(result);
      topology = &mock;
    }
    if (config.check_only) return 0;
    if (!kytestore::memory::SetBudgetLimit(config.memory.limit_bytes)) return Report({Code::kOutOfMemory, {}});
    kytestore::memory::Reservation runtime;
    if (!runtime.Acquire(config.memory.runtime_reserve_bytes)) return Report({Code::kOutOfMemory, {}});
    PhotonMemory::Install(config.fiber_stack_bytes);
    ChunkServerSignals signals;
    // Photon must finish before the stack budget/reservations and CPU policy unwind.
    PhotonRuntime photon_runtime;
    result = photon_runtime.Start(config.io_engine, config.partitions > 1);
    if (!result.ok()) return Report(result);
    MockCoordinatorClient coordinator;
    MockMetaServerClient meta;
    coordinator::CoordinatorClient network(config.membership.coordinator_endpoints,
                                           coordinator::PhotonCoordinatorTransport);
    const bool standalone = config.membership.coordinator_endpoints.empty();
    NetworkMetaServerClient network_meta(network);
    MembershipClients local_clients{standalone ? static_cast<coordinator::Membership&>(coordinator) : network,
                                    standalone ? static_cast<MetaServerClient&>(meta) : network_meta};
    if (!membership)
      LOG(INFO, "membership_coordinator=%s membership_meta=%s", standalone ? "standalone" : "network",
          standalone ? "in_process_mock" : "discovered");
    dashboard::ProcessDashboard dashboard;
    if (config.dashboard.port) {
      const auto status = dashboard.Start(config.dashboard, "ChunkServer", ChunkServerConfigLoader::Settings(config));
      if (!status.ok()) return Report({Code::kIoError, status.message});
    }
    return Report(Run(config, factory, topology, membership ? *membership : local_clients, dashboard, offline));
  } catch (const MetadataBudget::Limit&) {
    return Report({Code::kMetadataLimitExceeded, {}});
  } catch (const std::bad_alloc&) {
    return Report({Code::kOutOfMemory, {}});
  } catch (const std::exception& error) {
    LOG(ERROR, "startup: %s", error.what());
    return 1;
  }
}
Result ChunkServerHost::Run(const ChunkServerConfig& config, BackendFactory& factory, RepairTopologyClient* topology,
                            MembershipClients& clients, dashboard::ProcessDashboard& dashboard,
                            const Offline& offline) {
  const auto start_us = kytestore::SystemUtil::MonotonicMicros();
  DiskLayout layout;
  MetadataBudget metadata_budget(config.metadata, config.partitions > 1 ? &layout.metadata : nullptr);
  namespace fsys = std::filesystem;
  const fsys::path directory_path = config.disk_meta_dir;
  const bool has_identity = fsys::exists(directory_path / DiskIdentityFormat::kName);
  if (!config.spdk.format && !has_identity)
    return {Code::kCorruption, "existing storage requires matching disk.conf in the metadata directory"};
  fsys::create_directories(directory_path);
  bool allow_new_node = !has_identity;
  if (allow_new_node) {
    for (const auto& entry : fsys::directory_iterator(directory_path)) {
      auto name = entry.path().filename();
      if (name != ".kyte.lock" && name != DiskIdentityFormat::kTemporary) {
        allow_new_node = false;
        break;
      }
    }
  }
  std::string node_id;
  auto result = StoreIdentity::LoadNode(config.membership.node_config_dir, allow_new_node, node_id);
  if (!result.ok()) return result;
  kytestore::logging::SetProcessIdentity(node_id, {});
  DiskMetadataDirectory metadata;
  result = metadata.Open(config.disk_meta_dir, node_id, config.spdk.format);
  if (!result.ok()) return result;
  kytestore::logging::SetProcessIdentity(node_id, metadata.disk_id());
  dashboard.SetIdentity(node_id, metadata.disk_id());
  dashboard.SetPhase("recovering");
  if (config.spdk.format && !metadata.created())
    return {Code::kConflict, "refuse format: metadata directory already has a disk.conf"};
  // Bind the journal and storage backend to the verified disk identity. Replay lifecycle metadata and inspect
  // physical objects before accepting foreground requests on this disk.
  const auto identity_ready = kytestore::SystemUtil::MonotonicMicros();
  DiskMetadataDirectory first;
  auto local = config;
  const bool partitioned = config.partitions > 1;
  if (partitioned) {
    result = layout.Mount(config, metadata);
    if (result.ok()) result = layout.Open(0, local, first);
    if (!result.ok()) return result;
  }
  auto& identity = partitioned ? first : metadata;
  PhotonChunkJournal journal(local.disk_meta_dir, identity.disk_id(), local.journal, identity.created());
  result = journal.Ready();
  if (!result.ok()) return result;
  const auto journal_ready = kytestore::SystemUtil::MonotonicMicros();
  std::unique_ptr<ChunkFS> backend;
  result = factory(local, identity, metadata_budget, backend);
  if (!result.ok()) return result;
  const auto backend_ready = kytestore::SystemUtil::MonotonicMicros();
  ChunkFS& fs = *backend;
  fs.SetRecoveryIoTimeout(config.recovery_io_timeout_us);
  MemoryLocalKV directory(0, &metadata_budget);
  RecoveryStats recovery;
  uint64_t generation = 0;
  result = RecoverChunks(local.disk_meta_dir, identity.disk_id(), fs, journal, directory, recovery, generation);
  if (result.ok()) {
    const auto u = [](uint64_t n) { return static_cast<unsigned long long>(n); };
    LOG(INFO,
        "recovery candidates=%llu pages=%llu damaged=%llu empty_fast_paths=%llu missing=%llu rollback=%llu "
        "recovered_seals=%llu io_retries=%llu deferred=%llu scan_us=%llu peak_concurrency=%llu reclaim_pending=%llu "
        "identity_us=%llu journal_open_us=%llu backend_open_us=%llu recovery_us=%llu",
        u(recovery.files), u(recovery.pages), u(recovery.damaged_files), u(recovery.empty_fast_paths),
        u(recovery.missing_files), u(recovery.rolled_back_chunks), u(recovery.recovered_seals), u(recovery.io_retries),
        u(recovery.deferred_chunks), u(recovery.scan_us), u(recovery.peak_concurrency),
        u(directory.Metadata().reclaim_pending), u(identity_ready - start_us), u(journal_ready - identity_ready),
        u(backend_ready - journal_ready), u(kytestore::SystemUtil::MonotonicMicros() - backend_ready));
    if (!ChunkServerSignals::Stopped()) {
      std::optional<PartitionRuntime> partitions;
      if (partitioned) partitions.emplace(config, layout, factory);
      result = Serve(config, fs, journal, directory, node_id, metadata.disk_id(), generation, topology, clients,
                     dashboard, partitions ? &*partitions : nullptr, identity, offline);
      if (offline && result.ok() && partitions && !partitions->Healthy())
        result = {Code::kIoError, "offline partition maintenance or close failed"};
    }
  }
  const auto closed = fs.Close();
  return closed.ok() ? result : closed;
}
Result ChunkServerHost::Serve(const ChunkServerConfig& config, ChunkFS& fs, PhotonChunkJournal& journal,
                              MemoryLocalKV& directory, const std::string& node_id, const std::string& disk_id,
                              uint64_t recovered_generation, RepairTopologyClient* topology, MembershipClients& clients,
                              dashboard::ProcessDashboard& dashboard, PartitionRuntime* partitions,
                              const DiskMetadataDirectory& identity, const Offline& offline) {
  const uint64_t capacity = SpdkOptionsValidator::LogicalCapacity(config.spdk);
  directory.RecordPhysicalUsage(fs.PhysicalUsedBytes());
  LocalChunkStore store(directory, fs, capacity, config.store.tail_cache_bytes / std::max(1U, config.partitions));
  store.SetLifecycle(&journal);
  store.SetStopWritingCapacityRate(config.store.stop_writing_capacity_rate);
  PhotonChunkMetaCheckpoint chunk_meta_checkpoint(partitions ? config.disk_meta_dir + "/part-0" : config.disk_meta_dir,
                                                  identity.disk_id());
  chunk_meta_checkpoint.BindJournal(journal, directory);
  const auto generation = kytestore::SystemUtil::UnixMicros();
  if (recovered_generation == UINT64_MAX) return {Code::kOutOfRange, "chunk_meta_checkpoint generation exhausted"};
  const auto first_generation = std::max(generation, recovered_generation + 1);
  MaintenanceScheduler scheduler;
  RecoveryWorkStats recovery;
  RecoverySchedule retry_schedule;
  BlobAuditStats audit;
  const auto periods = config.Maintenance();
  auto metrics_options = config.metrics;
  if (metrics_options.node.empty()) {
    char hostname[KYTESTORE_NODE_ID_MAX + 1]{};
    if (::gethostname(hostname, sizeof(hostname)) != 0 || !hostname[0])
      return {Code::kInvalidArgument, "cannot determine node identity"};
    metrics_options.node = hostname;
  }
  const auto metrics_instance = metrics_options.node;
  auto rpc = DiskLayout::Rpc(config.rpc, 0);
  rpc.node_id = node_id;
  rpc.disk_id = disk_id;
  std::optional<MetaRepairTopologyClient> ms_topology;
  if (!topology && !config.membership.coordinator_endpoints.empty()) {
    if (auto* coordinators = dynamic_cast<coordinator::CoordinatorService*>(&clients.coordinator))
      topology = &ms_topology.emplace(*coordinators, kytestore::ChunkServerTarget{node_id, disk_id});
  }
  TcpReplicaClient repair_peers(&clients.coordinator);
  std::optional<ChunkRepairer> repairer;
  ChunkServerReport report{
      node_id, {config.membership.advertise_address, 0}, {disk_id}, config.membership.interval_seconds};
  report.dashboard = dashboard.Advertisement(config.membership.advertise_address);
  ChunkServerMembership membership(clients, std::move(report));
  PhotonChunkServer server(store, std::move(rpc));
  server.SetMembership(&membership);
  store.ConfigureRepair(config.repair);
  if (topology) server.SetRepairer(&repairer.emplace(store, *topology, repair_peers));
  ChunkScrubber scrubber(store, directory, repairer ? &*repairer : nullptr);
  struct RuntimeGuard {
    PartitionRuntime* runtime;
    PhotonChunkServer& server;
    ~RuntimeGuard() {
      if (runtime) {
        server.Stop();
        runtime->Stop();
      }
    }
  } runtime_guard{partitions, server};
  if (partitions) {
    auto opened = partitions->Start(server, store, repairer ? &*repairer : nullptr, membership);
    if (!opened.ok()) return opened;
  }
  if (offline) {
    return offline(config, [&](unsigned owner, const OwnerTask& task) {
      if (partitions) return partitions->Invoke(owner, task);
      if (owner) return Result{Code::kInvalidArgument, "invalid RTC owner"};
      LocalChunkStore* first = &store;
      return task({&first, 1});
    });
  }
  std::optional<DiskAllocationSpace> reported_space;
  // Snapshot counters include every RTC. Publish their configured disk-wide
  // ceiling, even when the primary owns only a fraction of the admission slots.
  auto disk_admission = config.rpc.admission;
  ChunkServerMetricsReporter metrics(server, std::move(metrics_options), [&](MetricsSnapshot& snapshot) {
    snapshot.admission_config = disk_admission;
    kytestore::text::CopyCString(snapshot.node_id, {node_id});
    kytestore::text::CopyCString(snapshot.disk_id, {disk_id});
    reported_space = snapshot.rpc.resources.disk_allocation;
    directory.RecordPhysicalUsage(fs.PhysicalUsedBytes());
    if (!partitions) snapshot.rpc.resources.metadata = directory.Metadata();
    snapshot.metadata_records = snapshot.rpc.resources.metadata.records;
    snapshot.cached_tail_bytes = store.CachedTailBytes();
    snapshot.chunk_journal_sn = journal.LastChunkJournalSn();
    snapshot.chunk_meta_checkpoint_code = scheduler.LastResult(MaintenanceTask::ChunkMetaCheckpoint).code;
    snapshot.maintenance = scheduler.Stats();
    snapshot.recovery = recovery;
    snapshot.recovery.reclaim.Add(snapshot.rpc.mounted_reclaim);
    snapshot.recovery.scrub = scrubber.Stats();
    snapshot.recovery.traffic = store.RepairBudget().Stats();
    if (repairer) snapshot.recovery.replicas = repairer->Stats();
    snapshot.blob_audit = audit;
    snapshot.journal = journal.Maintenance();
  });
  ChunkServerAdminEndpoint admin(server, config.admin, &metrics);
  auto publish_settings = [&](const ChunkServerConfig& applied) {
    disk_admission = applied.rpc.admission;
    if (!config.dashboard.port) return;
    auto rows = ChunkServerConfigLoader::Settings(applied);
    for (auto& row : rows)
      if (row.name == "metrics-node" && applied.metrics.node.empty()) {
        row.value = metrics_instance;
        row.source = "derived";
      }
    rows.push_back({"rdma-bound-port", std::to_string(server.rdma_port()), "runtime"});
    rows.push_back({"rpc-bound-port", std::to_string(server.port()), "runtime"});
    rows.push_back({"admin-bound-port", std::to_string(admin.port()), "runtime"});
    dashboard.SetSettings(std::move(rows));
  };
  auto batch_records = config.chunk_meta_checkpoint.batch_records;
  admin.BindHost(
      config,
      [&](const ChunkServerConfig& old, const ChunkServerConfig& next) -> Result {
        using Task = MaintenanceTask;
        const auto before = old.Maintenance(), after = next.Maintenance();
        constexpr std::array editable = {Task::ChunkMetaCheckpoint, Task::RepairScrub, Task::CoordinatorHeartbeat,
                                         Task::MetaHeartbeat};
        for (size_t i = 0; i < editable.size(); ++i) {
          const auto task = editable[i];
          if (before[task] == after[task]) continue;
          auto changed = scheduler.SetInterval(task, after[task]);
          if (!changed.ok()) {
            for (size_t j = 0; j < i; ++j)
              if (before[editable[j]] != after[editable[j]]) scheduler.SetInterval(editable[j], before[editable[j]]);
            return changed;
          }
        }
        if (old.membership.interval_seconds != next.membership.interval_seconds) {
          membership.SetInterval(next.membership.interval_seconds);
          scheduler.Notify(Task::CoordinatorHeartbeat);
          scheduler.Notify(Task::MetaHeartbeat);
        }
        batch_records = next.chunk_meta_checkpoint.batch_records;
        if (old.journal.max_segment_records != next.journal.max_segment_records) {
          journal.SetSegmentRecords(next.journal.max_segment_records);
          if (journal.NeedsCheckpoint()) scheduler.Notify(Task::ChunkMetaCheckpoint);
        }
        if (old.spdk.idle_poll_us != next.spdk.idle_poll_us) fs.SetIdlePollUs(next.spdk.idle_poll_us);
        store.SetStopWritingCapacityRate(next.store.stop_writing_capacity_rate);
        if (old.store.stop_writing_capacity_rate != next.store.stop_writing_capacity_rate)
          scheduler.Notify(Task::CoordinatorHeartbeat);
        store.ConfigureRepair(next.repair);
        if (partitions) return partitions->Update(next);
        return {};
      },
      publish_settings);
  // Drain all callbacks before destroying the modules they borrow, including on startup failure.
  struct MaintenanceGuard {
    MaintenanceScheduler& scheduler;  // Scheduler stopped when this guard exits.
    PhotonChunkJournal& journal;      // Journal whose maintenance notification is detached.
    RepairBandwidth& budget;          // Repair limiter whose waits must be stopped.
    ~MaintenanceGuard() {
      budget.Stop();
      journal.OnMaintenance({}, {});
      scheduler.Stop();
    }
  } guard{scheduler, journal, store.RepairBudget()};
  auto result = server.StartListener(config.port);
  if (!result.ok()) return result;
  membership.SetBoundPort(server.port(), server.rdma_port());
  using Task = MaintenanceTask;
  result = scheduler.Start(
      {{Task::ChunkMetaCheckpoint, periods[Task::ChunkMetaCheckpoint],
        [&](const auto&) {
          directory.RecordPhysicalUsage(fs.PhysicalUsedBytes());
          return chunk_meta_checkpoint.Dump(directory, first_generation, batch_records);
        },
        true},
       {Task::Recovery, periods[Task::Recovery],
        [&](const auto& stopping) {
          if (!retry_schedule.FullSweepDue(kytestore::SystemUtil::MonotonicMicros()))
            return ChunkRecovery::ReclaimRecent(store, directory, stopping, recovery);
          auto retry = ChunkRecovery::RetryPending(store, directory, stopping, &recovery);
          auto reclaim = store.ReclaimRepairObjects();
          if (partitions) {
            store.RefreshDisk();
            const auto sample = partitions->RefreshBacking();
            if (!sample.ok())
              LOG_EVERY_N_SECONDS(ERROR, 10, "partition_space_unavailable growth_blocked=1 detail=%s",
                                  sample.message.c_str());
          }
          return retry.ok() ? reclaim : retry;
        }},
       {Task::Metrics, periods[Task::Metrics], [&](const auto&) { return metrics.Collect(); }},
       {Task::RpcWatchdog, periods[Task::RpcWatchdog], [&](const auto&) { return server.InspectRequests(); }},
       {Task::CoordinatorHeartbeat, periods[Task::CoordinatorHeartbeat],
        [&](const auto&) {
          store.RefreshDisk();
          const bool registered = membership.HasLease(kytestore::SystemUtil::MonotonicMicros());
          auto r = membership.CoordinatorHeartbeat(store.AcceptsNewGroups());
          const auto delay = membership.NextCoordinatorDelayUs();
          if (delay != scheduler.Stats().tasks[size_t(Task::CoordinatorHeartbeat)].interval_us) {
            auto reset = scheduler.SetInterval(Task::CoordinatorHeartbeat, delay);
            if (!reset.ok()) return reset;
          }
          if (r.ok() && !registered) scheduler.Notify(Task::MetaHeartbeat);
          return r;
        }},
       {Task::MetaHeartbeat, periods[Task::MetaHeartbeat],
        [&](const auto&) {
          auto r = membership.MetaHeartbeat(store.FreeSpacePercent());
          const auto period = membership.IntervalUs();
          const auto delay = r.ok() ? period : std::min(period, MembershipOptions::kDependencyRetryUs);
          if (delay != scheduler.Stats().tasks[size_t(Task::MetaHeartbeat)].interval_us) {
            auto reset = scheduler.SetInterval(Task::MetaHeartbeat, delay);
            if (!reset.ok()) return reset;
          }
          return r;
        }},
       {Task::Retention, periods[Task::Retention],
        [&](const auto& stopping) { return journal.PruneObsolete(stopping); }},
       {Task::BlobAudit, periods[Task::BlobAudit],
        [&](const auto& stopping) { return fs.AuditMappings(directory, stopping, audit); }},
       {Task::RepairScrub, periods[Task::RepairScrub],
        [&](const auto& stopping) {
          if (stopping.load(std::memory_order_relaxed) ||
              !membership.MayServe(kytestore::SystemUtil::MonotonicMicros()))
            return Result{};
          if (repairer && repairer->HasScheduledInstall()) return repairer->RunScheduledInstall();
          return scrubber.Tick();
        },
        true}});
  if (!result.ok()) return result;
  scheduler.Notify(Task::CoordinatorHeartbeat);
  if (repairer) repairer->OnInstall([&] { scheduler.Notify(Task::RepairScrub); });
  store.OnRepairGarbage([&] {
    retry_schedule.next_us = 0;
    scheduler.Notify(Task::Recovery);
  });
  if (!fs.repair_garbage.empty() || (partitions && directory.HasPendingRecovery())) scheduler.Notify(Task::Recovery);
  journal.OnMaintenance([&] { scheduler.Notify(Task::ChunkMetaCheckpoint); },
                        [&] { scheduler.Notify(Task::Retention); });
  if (journal.NeedsCheckpoint()) scheduler.Notify(Task::ChunkMetaCheckpoint);
  if (journal.Maintenance().retention_pending) scheduler.Notify(Task::Retention);
  result = metrics.Start(&scheduler);
  if (!result.ok()) return result;
  result = admin.Start(config.admin_port);
  if (!result.ok()) return result;
  if (periods[Task::BlobAudit]) scheduler.Notify(Task::BlobAudit);
  LOG(INFO, "admin 127.0.0.1:%u (loopback only; runtime settings are volatile)", unsigned(admin.port()));
  const auto backend = ChunkServerConfigLoader::BackendName(config);
  LOG(INFO, "listening %s:%u backend=%.*s rdma_port=%u (Append IO-completion ACK; lifecycle recovery)",
      config.rpc.listen_address.c_str(), unsigned(server.port()), int(backend.size()), backend.data(),
      unsigned(server.rdma_port()));
  publish_settings(config);
  dashboard.SetPhase("serving");
  uint64_t next_sample = 0;
  while (!ChunkServerSignals::Stopped() && !scheduler.SystemError() && (!partitions || partitions->Healthy())) {
    if (config.dashboard.port && photon::now >= next_sample) {
      // Only the RTC owner may read these counters. Dashboard readers consume a fixed-size copy on helper CPUs.
      const auto m = server.GetMetricsSnapshot(false);
      const auto& r = m.resources;
      const auto a = server.GetAdmissionSnapshot();
      dashboard::Sample s;
      s.writes_fenced = m.store_fenced;
      s.timestamp_ms = kytestore::SystemUtil::UnixMillis();
      s.queues[0] = {
          "Admitted RPC", "RPC admission controller", a.inflight, disk_admission.max_inflight, {}, a.inflight_bytes,
          a.oldest_age_us};
      s.queues[1] = dashboard::Queue::Tracked("Chunk writers", "Per-Chunk write ownership", m.writer_wait);
      s.queues[2] = dashboard::Queue::Tracked("Tail page", "Tail cache ownership", r.tail_wait);
      if (r.queue_coverage == IoResourceMetrics::QueueCoverage::Spdk) {
        s.queues[3] = dashboard::Queue::Tracked("DMA wait", "Storage DMA buffer pool", r.dma_wait);
        s.queues[4] = dashboard::Queue::Tracked("I/O submission wait", "Backend submission admission", r.io_wait);
        s.queues[6] = dashboard::Queue::Tracked("Coroutine resume", "Completion to storage coroutine", r.io_resume);
      }
      if (r.queue_coverage != IoResourceMetrics::QueueCoverage::None)
        s.queues[5] = dashboard::Queue::Tracked("I/O outstanding", "Submitted data I/O awaiting completion",
                                                r.io_pending, config.spdk.max_inflight_io);
      s.queues[7] = dashboard::Queue::Tracked("Repair RPC", "Internal repair requests", m.repair_rpc);
      s.queues[8] = {"RPC connections",
                     "Open data sockets and reserved handler stacks",
                     m.connections.active,
                     m.connections.limit,
                     {},
                     m.connections.stack_bytes};
      s.logical_bytes = r.metadata.logical_used_bytes;
      s.reclaim_pending = r.metadata.reclaim_pending;
      s.reclaim_bytes = r.metadata.reclaim_bytes;
      if (const auto& disk = reported_space; disk && disk->free_units <= disk->total_units && disk->unit_bytes &&
                                             disk->total_units <= UINT64_MAX / disk->unit_bytes) {
        s.usable_bytes = disk->total_units * disk->unit_bytes;
        s.free_bytes = disk->free_units * disk->unit_bytes;
        // A filesystem can share its mount with other services. Physical use must be attributable to this disk.
        if (!config.StoresChunksInFiles()) {
          s.used_bytes = *s.usable_bytes - *s.free_bytes;
          s.allocation_bytes = disk->unit_bytes;
        }
      }
      dashboard.Offer(s);
      dashboard.PublishMetrics(metrics.OpenMetrics());
      next_sample = photon::now + dashboard::ProcessDashboard::kIntervalSeconds * 1000000ULL;
    }
    photon::thread_usleep(10000);
  }
  dashboard.SetPhase("draining");
  store.RepairBudget().Stop();
  server.CloseConnections();
  const int timer_error = scheduler.SystemError();
  scheduler.Stop();
  admin.Stop();
  server.Stop();
  metrics.Stop();
  if (partitions) {
    partitions->Stop();
    if (!partitions->Healthy()) return {Code::kIoError, "partition worker failed"};
  }
  if (timer_error)
    return {kytestore::client::IoCode(timer_error),
            std::string("maintenance scheduler: ") + std::strerror(timer_error)};
  return scheduler.LastResult(MaintenanceTask::ChunkMetaCheckpoint);
}
}  // namespace kyte::v2::local
