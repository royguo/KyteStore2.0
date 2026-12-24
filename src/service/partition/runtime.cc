#include "service/partition/runtime.h"

#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <sys/stat.h>
#include <sys/statvfs.h>

#include <deque>
#include <mutex>
#include <thread>

#include "chunkserver/chunk_recovery.h"
#include "chunkserver/chunk_scrubber.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "client/meta_repair_topology.h"
#include "common/log.h"
#include "common/photon_memory.h"
#include "service/chunkserver_membership.h"
#include "service/mock_repair_topology.h"
#include "service/partition/metrics.h"

namespace kyte::v2::local {
namespace {
using Server = PhotonChunkServer;
using Cursor = kytestore::protocol::InventoryCursor;
using PageList = kytestore::protocol::ChunkInventoryPage;
using Task = MaintenanceTask;
using Clock = kytestore::SystemUtil;
struct MountedPartition {
  DiskMetadataDirectory identity;
  MetadataBudget budget;
  MemoryLocalKV directory{0, &budget};
  std::unique_ptr<PhotonChunkJournal> journal;
  std::optional<PhotonChunkMetaCheckpoint> checkpoint;
  std::unique_ptr<ChunkFS> fs;
  std::unique_ptr<LocalChunkStore> store;
  std::optional<ChunkRepairer> repair;
  std::optional<ChunkScrubber> scrub;
  std::string path;
  uint64_t generation = 0;
  RecoveryWorkStats recovery;
  RecoverySchedule retry_schedule;
  BlobAuditStats audit;
  MountedPartition(const MetadataOptions& opts, MetadataBudget::Shared& shared) : budget(opts, &shared) {}
  Result Open(unsigned p, ChunkServerConfig config, const DiskLayout& layout, ChunkServerHost::BackendFactory& factory,
              DiskSpace& space, RepairTopologyClient* topology, TcpReplicaClient& peers) {
    auto status = layout.Open(p, config, identity);
    if (!status.ok()) return status;
    path = config.disk_meta_dir;
    journal = std::make_unique<PhotonChunkJournal>(path, identity.disk_id(), config.journal, identity.created());
    status = journal->Ready();
    if (!status.ok()) return status;
    status = factory(config, identity, budget, fs);
    if (!status.ok()) return status;
    fs->SetRecoveryIoTimeout(config.recovery_io_timeout_us);
    RecoveryStats stats;
    status = RecoverChunks(path, identity.disk_id(), *fs, *journal, directory, stats, generation);
    if (!status.ok()) return status;
    if (generation == UINT64_MAX) return {Code::kOutOfRange, "checkpoint generation exhausted"};
    generation = std::max(generation + 1, Clock::UnixMicros());
    store = std::make_unique<LocalChunkStore>(directory, *fs, SpdkOptionsValidator::LogicalCapacity(config.spdk),
                                              config.store.tail_cache_bytes);
    checkpoint.emplace(path, identity.disk_id()).BindJournal(*journal, directory);
    store->SetLifecycle(journal.get());
    store->SetStopWritingCapacityRate(config.store.stop_writing_capacity_rate);
    store->ConfigureRepair(config.repair);
    status = store->AttachDisk(space, config.spdk.device_bytes);
    if (!status.ok()) return status;
    if (topology) repair.emplace(*store, *topology, peers);
    scrub.emplace(*store, directory, repair ? &*repair : nullptr);
    LOG(INFO, "partition_ready partition=%u rtc=%u recovered=%llu damaged=%llu", p, p % config.placement.rtc_workers,
        (unsigned long long)stats.files, (unsigned long long)stats.damaged_files);
    return {};
  }
  Result Maintain(Task t, const std::atomic<bool>& stop, const ChunkServerConfig& c) {
    switch (t) {
      case Task::ChunkMetaCheckpoint: {
        // Only allocate a checkpoint writer while dumping. A disk with many
        // partitions has at most one extra active checkpoint per worker.
        directory.RecordPhysicalUsage(fs->PhysicalUsedBytes());
        return checkpoint->Dump(directory, generation, c.chunk_meta_checkpoint.batch_records);
      }
      case Task::Recovery: {
        if (!retry_schedule.FullSweepDue(Clock::MonotonicMicros()))
          return ChunkRecovery::ReclaimRecent(*store, directory, stop, recovery);
        auto r = ChunkRecovery::RetryPending(*store, directory, stop, &recovery);
        auto reclaimed = store->ReclaimRepairObjects();
        store->RefreshDisk();
        return r.ok() ? reclaimed : r;
      }
      case Task::Retention:
        return journal->PruneObsolete(stop);
      case Task::BlobAudit:
        return fs->AuditMappings(directory, stop, audit);
      case Task::RepairScrub:
        if (repair && repair->HasScheduledInstall()) return repair->RunScheduledInstall();
        return scrub->Tick();
      default:
        return {};
    }
  }
};
}  // namespace
struct PartitionRuntime::Impl {
  const ChunkServerConfig& config;
  const DiskLayout& layout;
  ChunkServerHost::BackendFactory& factory;
  DiskSpace disk;
  std::optional<uint64_t> allocated;  // Sum of image blocks in bytes. Only RTC zero samples and exports these fields.
  std::optional<uint64_t> available;  // Unprivileged free bytes on the image filesystem.
  ChunkServerMembership* membership = nullptr;
  kytestore::ChunkServerTarget target;
  uint64_t incarnation = 0;
  std::atomic<bool> draining{false}, healthy{true}, serving{false};
  const unsigned workers;
  Impl(const ChunkServerConfig& c, const DiskLayout& l, ChunkServerHost::BackendFactory& f)
      : config(c), layout(l), factory(f), workers(c.placement.rtc_workers) {}
  // Mounted and destroyed on one VCPU. Only handshakes, inventory and
  // published counter copies can cross this boundary.
  struct Worker {
    Impl& host;
    const unsigned index;
    std::thread thread;
    std::atomic<bool> ready{false}, exited{false};
    Result status;
    std::mutex mailbox;
    std::deque<Server::PendingBind> sockets;
    std::deque<std::function<void()>> control;
    RpcMetricsSnapshot published;
    kyte::AdmissionSnapshot admission;
    RpcAdmissionStats rpc;
    photon::semaphore wake;
    Result Invoke(std::function<Result()> invoke) {
      if (!index) return invoke();
      std::atomic<bool> done{false};
      Result r;
      {
        std::lock_guard guard(mailbox);
        control.emplace_back([&] {
          try {
            r = invoke();
          } catch (...) {
            r = {Code::kOutOfMemory, {}};
          }
          done.store(true, std::memory_order_release);
        });
      }
      wake.signal(1);
      // Inventory borrows the caller's page, so cancellation cannot shorten
      // this wait. The listener drains before worker shutdown.
      while (!done.load(std::memory_order_acquire)) photon::thread_usleep(50);
      return r;
    }
    struct Local {
      Worker& worker;
      Impl& host;
      ChunkServerConfig config;
      const unsigned index;
      coordinator::CoordinatorClient network;
      MetaRepairTopologyClient topology;
      MockRepairTopologyClient mock;
      TcpReplicaClient peers;
      std::vector<std::unique_ptr<MountedPartition>> mounts;
      std::optional<Server> secondary;
      Server* server = nullptr;
      Server::Routing routing;
      photon::join_handle* background = nullptr;
      explicit Local(Worker& w)
          : worker(w),
            host(w.host),
            config(host.config),
            index(w.index),
            network(config.membership.coordinator_endpoints, coordinator::PhotonCoordinatorTransport),
            topology(network, host.target),
            peers(&network) {}
      ~Local() {
        if (secondary) secondary->CloseConnections();
        for (auto& part : mounts)
          if (part->store) part->store->RepairBudget().Stop();
        if (background) photon::thread_join(background);
        if (secondary) {
          secondary->Stop();
          secondary.reset();
        }
        // Poller and DMA resources belong to the first mounted store.
        while (!mounts.empty()) {
          auto& p = *mounts.back();
          if (p.fs) {
            auto r = p.fs->Close();
            if (!r.ok()) {
              LOG(ERROR, "partition close: %s", r.message.c_str());
              host.healthy = false;
            }
          }
          mounts.pop_back();
        }
      }
      Result Open(Server* primary = nullptr, LocalChunkStore* first = nullptr, ChunkRepairer* repair = nullptr) {
        auto& r = routing;
        r.route = {host.workers, index, config.partitions};
        r.local.resize(config.partitions);
        if (!index) r.local[0] = {first, repair};
        RepairTopologyClient* authority = config.membership.coordinator_endpoints.empty() ? nullptr : &topology;
        if (!config.mock_repair_topology.empty()) {
          auto s = mock.Load(config.mock_repair_topology);
          if (!s.ok()) return s;
          authority = &mock;
        }
        for (unsigned p = index ? index : host.workers; p < config.partitions; p += host.workers) {
          auto& v = *mounts.emplace_back(std::make_unique<MountedPartition>(config.metadata, host.layout.metadata));
          auto status = v.Open(p, config, host.layout, host.factory, host.disk, authority, peers);
          if (!status.ok()) return status;
          r.local[p] = {v.store.get(), v.repair ? &*v.repair : nullptr};
        }
        if (!index) {
          r.bind = [this](unsigned id, Server::PendingBind s) { host.all[id]->Enqueue(std::move(s)); };
          r.inventory = [this](const Cursor& cur, uint32_t n, PageList& out) { return host.Inventory(cur, n, out); };
          r.account = [this](kyte::AdmissionSnapshot* a, RpcAdmissionStats* b) {
            for (unsigned i = 1; i < host.workers; ++i) {
              auto& other = *host.all[i];
              std::lock_guard lock(other.mailbox);
              if (a) partition::AddAdmission(*a, other.admission);
              if (b) partition::AddRpc(*b, other.rpc);
            }
          };
          r.aggregate = [this](RpcMetricsSnapshot& s) {
            IncludeMounts(s);
            for (unsigned i = 1; i < host.workers; ++i) {
              auto& other = *host.all[i];
              std::lock_guard lock(other.mailbox);
              partition::AddWorker(s, other.published, i);
            }
            if (s.resources.disk_allocation) {
              const auto& space = *s.resources.disk_allocation;
              s.resources.metadata.physical_used_bytes = (space.total_units - space.free_units) * space.unit_bytes;
              s.resources.image_allocated_bytes = host.allocated;
              s.resources.filesystem_available_bytes = host.available;
              s.resources.disk_admission_bytes = host.disk.Admission().total_units * space.unit_bytes;
            }
          };
          server = primary;
        } else {
          auto opts = DiskLayout::Rpc(config.rpc, index);
          opts.node_id = host.target.node_id;
          opts.disk_id = host.target.disk_id;
          server = &secondary.emplace(*r.local[index].store, opts);
          server->SetMembership(host.membership);
        }
        auto s = server->Configure(r);
        if (s.ok() && index) s = server->StartListener(0);
        if (!s.ok()) return s;
        auto* bg = PhotonMemory::Create([this] { Maintain(); }, RuntimeDefaults::kSchedulerStackBytes);
        if (!bg) return {Code::kOutOfMemory, "RTC maintenance fiber"};
        background = photon::thread_enable_join(bg);
        return {};
      }
      void IncludeMounts(RpcMetricsSnapshot& s) {
        for (auto& p : mounts) {
          s.store_fenced |= p->store->IsFenced();
          s.mounted_reclaim.Add(p->recovery.reclaim);
          if (!index || p != mounts.front()) {
            partition::AddStore(s.resources, p->store->GetIoResources(false));
            partition::AddTrimReads(s.trim_reads, p->store->GetTrimReadMetrics());
          }
        }
      }
      void Maintain() noexcept try {
        auto periods = config.Maintenance();
        std::array<uint64_t, size_t(Task::Count)> due{};
        for (size_t i = 0; i < due.size(); ++i) due[i] = photon::now + periods.intervals[i];
        // Replay can leave tombstones awaiting physical deletion. Run the initial
        // sweep before waiting a full retry period to make these IDs reusable.
        due[size_t(Task::Recovery)] = 0;
        while (!host.draining.load()) {
          photon::thread_usleep(10000);
          if (!host.serving.load()) continue;
          auto updated = config.Maintenance();
          for (size_t i = 0; i < due.size(); ++i)
            if (periods.intervals[i] != updated.intervals[i]) due[i] = photon::now + updated.intervals[i];
          periods = updated;
          if (index && photon::now >= due[size_t(Task::RpcWatchdog)]) {
            server->InspectRequests();
            auto snapshot = server->GetMetricsSnapshot(false);
            IncludeMounts(snapshot);
            const auto state = server->GetAdmissionSnapshot();
            const auto rpc = server->GetRpcAdmissionStats();
            {
              std::lock_guard lock(worker.mailbox);
              worker.published = snapshot;
              worker.admission = state;
              worker.rpc = rpc;
            }
            due[size_t(Task::RpcWatchdog)] = photon::now + periods[Task::RpcWatchdog];
          }
          for (auto t :
               {Task::Recovery, Task::RepairScrub, Task::ChunkMetaCheckpoint, Task::Retention, Task::BlobAudit}) {
            auto& next = due[size_t(t)];
            const bool periodic = periods[t] && photon::now >= next;
            if (periodic) next = photon::now + periods[t];
            for (auto& p : mounts) {
              if (host.draining) return;
              if (!periodic && !(t == Task::ChunkMetaCheckpoint && p->journal->NeedsCheckpoint()) &&
                  !(t == Task::RepairScrub && p->repair && p->repair->HasScheduledInstall()))
                continue;
              if (t == Task::RepairScrub && !host.membership->MayServe(Clock::MonotonicMicros())) continue;
              auto status = p->Maintain(t, host.draining, config);
              if (!status.ok())
                LOG_EVERY_N_SECONDS(ERROR, 5, "rtc=%u task=%u path=%s error=%s", index, unsigned(t), p->path.c_str(),
                                    status.message.c_str());
            }
          }
        }
      } catch (...) {
        host.healthy = false;
        LOG(ERROR, "RTC maintenance terminated rtc=%u", index);
      }
      Result Scan(const Cursor& from, uint32_t limit, PageList& page, uint64_t& ceiling) {
        // Stable interleaving of local directory slots; tombstones and short
        // partitions consume slots just as they do in a single directory.
        const uint64_t n = config.partitions;
        for (unsigned p = index; p < n; p += host.workers) {
          auto& store = *routing.local[p].store;
          auto start = (from.position + n - 1 - p) / n;
          auto end = (from.position + limit + n - 1 - p) / n;
          if (from.incarnation && start == end) continue;
          PageList first;
          auto s = store.Inventory({}, 1, first);
          if (!s.ok()) return s;
          auto cursor = first.cursor;
          ceiling = std::max(ceiling, cursor.ceiling * n);
          if (start >= cursor.ceiling || start == end) continue;
          cursor.position = start;
          PageList local;
          s = store.Inventory(cursor, end - start, local);
          if (!s.ok()) return s;
          page.units.insert(page.units.end(), local.units.begin(), local.units.end());
        }
        return {};
      }
    };
    std::unique_ptr<Local> local;
    Worker(Impl& h, unsigned w) : host(h), index(w) {}
    void Enqueue(Server::PendingBind socket) {
      std::lock_guard lock(mailbox);
      if (sockets.size() < host.config.rpc.connections.max_connections) {
        sockets.push_back(std::move(socket));
        if (sockets.size() == 1) wake.signal(1);
      }
    }
    void Loop() {
      std::deque<Server::PendingBind> streams;
      std::deque<std::function<void()>> calls;
      while (!host.draining) {
        if (wake.wait(1) != 0) continue;
        {
          std::lock_guard lock(mailbox);
          streams.swap(sockets);
          calls.swap(control);
        }
        while (!streams.empty()) {
          local->server->AcceptBound(std::move(streams.front()));
          streams.pop_front();
        }
        while (!calls.empty()) {
          calls.front()();
          calls.pop_front();
        }
      }
    }
    void Main() noexcept {
      char name[16];
      std::snprintf(name, sizeof(name), "kyte-rtc-%u", index);
      pthread_setname_np(pthread_self(), name);
      cpu_set_t mask{};
      CPU_SET(host.config.rpc.rtc_cpus[index], &mask);
      if (sched_setaffinity(0, sizeof(mask), &mask) ||
          photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_LIBAIO) != 0) {
        status = {Code::kIoError, "RTC affinity/Photon initialization"};
        ready = true;
        exited = true;
        return;
      }
      try {
        local = std::make_unique<Local>(*this);
        status = local->Open();
        ready = true;
        if (status.ok()) Loop();
      } catch (...) {
        host.healthy = false;
        status = {Code::kInternal, "partition worker startup failed"};
        ready = true;
      }
      local.reset();
      photon::fini();
      exited = true;
    }
  };
  std::vector<std::unique_ptr<Worker>> all;
  Result Inventory(const Cursor& cur, uint32_t limit, PageList& out) {
    if (cur.incarnation && (cur.incarnation != incarnation || cur.ceiling > UINT64_MAX / 2))
      return {Code::kConflict, "stale disk inventory cursor"};
    if (cur.incarnation) limit = std::min<uint64_t>(limit, cur.ceiling - cur.position);
    uint64_t ceiling = 0;
    for (auto& w : all) {
      auto status = w->Invoke([&] { return w->local->Scan(cur, limit, out, ceiling); });
      if (!status.ok()) return status;
    }
    if (cur.incarnation) ceiling = cur.ceiling;
    out.cursor = {incarnation, std::min(cur.position + limit, ceiling), ceiling};
    return {};
  }
  void Stop() {
    draining = true;
    for (auto& w : all)
      if (w->thread.joinable()) w->wake.signal(1);
    for (auto& w : all)
      if (w->thread.joinable()) {
        // Main poller must keep running until the last SPDK thread exits.
        while (!w->exited) photon::thread_usleep(500);
        w->thread.join();
      }
    if (!all.empty()) all[0]->local.reset();
  }
};
PartitionRuntime::PartitionRuntime(const ChunkServerConfig& c, const DiskLayout& l, ChunkServerHost::BackendFactory& f)
    : impl_(std::make_unique<Impl>(c, l, f)) {}
PartitionRuntime::~PartitionRuntime() { Stop(); }
Result PartitionRuntime::Invoke(unsigned owner, const ChunkServerHost::OwnerTask& task) {
  if (!impl_->serving || impl_->draining || owner >= impl_->workers)
    return {Code::kInvalidArgument, "inactive RTC owner"};
  auto& worker = *impl_->all[owner];
  return worker.Invoke([&] {
    std::vector<LocalChunkStore*> stores;
    for (const auto& partition : worker.local->routing.local) stores.push_back(partition.store);
    return task(stores);
  });
}
Result PartitionRuntime::Update(const ChunkServerConfig& c) {
  for (auto& w : impl_->all) {
    auto status = w->Invoke([&]() -> Result {
      auto& l = *w->local;
      if (w->index) {
        auto tuning = DiskLayout::Rpc(c.rpc, w->index);
        if (l.config.rpc.admission != c.rpc.admission) {
          auto r = l.server->UpdateAdmissionConfig(tuning.admission);
          if (!r.ok()) return r;
          l.config.rpc.admission = c.rpc.admission;
        }
        l.server->UpdateRpcTuning(tuning);
      }
      for (auto& p : l.mounts) {
        p->journal->SetSegmentRecords(c.journal.max_segment_records);
        p->store->SetStopWritingCapacityRate(c.store.stop_writing_capacity_rate);
        p->store->ConfigureRepair(c.repair);
        p->fs->SetIdlePollUs(c.spdk.idle_poll_us);
      }
      l.config.chunk_meta_checkpoint = c.chunk_meta_checkpoint;
      l.config.repair = c.repair;
      return {};
    });
    if (!status.ok()) return status;
  }
  return {};
}
bool PartitionRuntime::Healthy() const { return impl_->healthy.load(); }
void PartitionRuntime::Stop() { impl_->Stop(); }
Result PartitionRuntime::RefreshBacking() {
  auto& h = *impl_;
  const auto& c = h.config;
  auto fail = [&](const char* reason) {
    h.disk.BlockGrowth();
    h.allocated.reset();
    h.available.reset();
    return Result{Code::kIoError, reason};
  };
  struct statvfs mount {};
  if (::statvfs(c.disk_data_dir.c_str(), &mount) || !mount.f_frsize) return fail("cannot sample partition filesystem");
  uint64_t allocated = 0;
  for (unsigned i = 0; i < c.partitions; ++i) {
    struct stat st {};
    const auto image = DiskLayout::Image(c.spdk.address, i);
    if (::lstat(image.c_str(), &st) || !S_ISREG(st.st_mode) || uint64_t(st.st_size) != c.spdk.device_bytes ||
        st.st_blocks < 0 || uint64_t(st.st_blocks) > (UINT64_MAX - allocated) / 512)
      return fail("cannot account for partition image");
    allocated += uint64_t(st.st_blocks) * 512;
  }
  h.allocated = allocated;
  h.available = std::min<uint64_t>(mount.f_bavail, UINT64_MAX / mount.f_frsize) * mount.f_frsize;
  h.disk.ObserveBacking(c.spdk.device_bytes, allocated, *h.available);
  return {};
}
Result PartitionRuntime::Start(Server& primary, LocalChunkStore& first, ChunkRepairer* repair,
                               ChunkServerMembership& membership) {
  auto& h = *impl_;
  h.membership = &membership;
  h.target = {primary.Options().node_id, primary.Options().disk_id};
  if (getentropy(&h.incarnation, sizeof(h.incarnation)) || !h.incarnation)
    return IoUtil::Error("inventory incarnation");
  auto status = first.AttachDisk(h.disk, h.config.spdk.device_bytes);
  if (!status.ok()) return status;
  // Serialized mount, concurrent steady state. No lease or socket is
  // published until recovery has succeeded on every single partition.
  for (unsigned i = 0; i < h.workers; ++i) {
    auto& w = *h.all.emplace_back(std::make_unique<Impl::Worker>(h, i));
    if (!i) {
      w.local = std::make_unique<Impl::Worker::Local>(w);
      status = w.local->Open(&primary, &first, repair);
    } else {
      w.thread = std::thread([&w] { w.Main(); });
      while (!w.ready) photon::thread_usleep(500);
      status = w.status;
    }
    if (!status.ok()) return status;
  }
  status = RefreshBacking();
  if (!status.ok()) return status;
  h.serving = true;
  LOG(INFO, "partition_runtime_ready workers=%u partitions=%u", h.workers, h.config.partitions);
  return {};
}
}  // namespace kyte::v2::local
