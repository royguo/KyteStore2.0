#pragma once
#include <sys/uio.h>

#include <algorithm>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <vector>

#ifdef KYTE_BLOB_DATA_CLIENT
#include "client/chunk_cache.h"
#endif
#include "blob_directory.h"
#include "blob_disk_health.h"
#include "blob_metrics.h"
#include "blob_read_health.h"
#include "blob_rpc_slots.h"
#include "kytestore/chunk_sdk.h"
#include "protocol/disk_seal.h"
#include "sdk/runtime/blob_condition.h"
#include "sdk/runtime/blob_io_plan.h"
#include "sdk/runtime/blob_scheduler.h"

namespace kytestore::blob {
struct BlobRuntime;
class BlobConnections {
 public:
  BlobConnections(BlobRuntime& owner, BlobDirectory& directory, BlobMetrics& metrics, memory::InstanceBudget& memory,
                  BlobScheduler& scheduler, uint32_t timeout_ms, uint32_t cooldown_ms, BlobIoPlan::Disk disk,
                  TransportProtocol transport_protocol, kytestore_rdma_params_t rdma)
      : owner_(owner),
        directory_(directory),
        metrics_(metrics),
        memory_(memory),
        timeout_us_(uint64_t(timeout_ms) * 1000),
        health_(uint64_t(cooldown_ms) * 1000, memory::InstanceBudget::Lease(memory)),
        disk_health_(uint64_t(cooldown_ms) * 1000, memory),
        threads_(scheduler.Threads()),
        depth_(scheduler.Depth()),
        lanes_(disk.lanes),
        workers_per_disk_(disk.Dispatchers(threads_, depth_)),
        transport_protocol_(transport_protocol),
        rdma_(rdma),
        scheduler_(scheduler) {}
  struct NetworkStats {
    uint32_t control = 0;                         // Running synchronous control workers.
    uint32_t worker_limit = 0;                    // Effective per-instance native worker limit.
    uint64_t requests = 0, units = 0, local = 0;  // Accepted jobs and worker-local unit subset.
    uint32_t threads = 0;                         // Running Photon workers.
    uint32_t active = 0;                          // Physical requests currently active.
    uint32_t peak = 0;                            // Peak physical request concurrency.
    uint32_t limit = 0;                           // SDK-wide in-flight RPC cap.
    uint32_t lanes = 0;                           // Live physical data stream handlers across this SDK.
    uint32_t per_disk_limit = 0;                  // Maximum simultaneous data connections to one disk for this SDK.
    bool cache_enabled = false;                   // This SDK has a local SSD cache.
    uint64_t cache_used = 0;                      // SSD bytes reserved for data and checksum pages.
    uint64_t cache_files = 0;                     // Block files indexed by this SDK.
    uint64_t cache_hits = 0;                      // Bytes supplied to the planner by fully verified local runs.
    uint64_t cache_evictions = 0;                 // Block files evicted for capacity or memory.
    uint64_t cache_errors = 0;                    // Local cache I/O or integrity failures.
    uint32_t worker_sockets = 0;                  // Extra TCP sockets held by the live stream handlers.
    uint64_t idle_closed = 0;                     // Idle stream handlers released since network startup.
    uint32_t cache_inflight = 0;                  // Admitted local read and fill windows that have not finished.
  };
  NetworkStats Stats() const {
#ifdef KYTE_BLOB_DATA_CLIENT
    auto* pool = scheduler_.Pool();
    const auto jobs = kytestore_io_pool_workers(pool);
    auto stats = kytestore_io_pool_stats(pool);
    const auto lanes = kytestore_io_pool_lane_stats(pool);
    const auto cache = cache_ ? kytestore_chunk_cache_stats(cache_.get()) : client::CacheStats{};
    return {jobs.control,
            scheduler_.Limit(),
            jobs.requests,
            jobs.units,
            jobs.local,
            stats.threads,
            stats.active,
            stats.peak,
            depth_,
            lanes.live,
            lanes_,
            bool(cache_),
            cache.used,
            cache.files,
            cache.hits,
            cache.evictions,
            cache.errors,
            lanes.worker_sockets,
            lanes.idle_closed,
            cache_ ? kytestore_chunk_cache_inflight(cache_.get()) : 0u};
#else
    return {.limit = depth_, .per_disk_limit = lanes_};
#endif
  }
#ifdef KYTE_BLOB_DATA_CLIENT
  kytestore_status_t InitCache(kytestore_blob_cache_options_t options) {
    kytestore_chunk_cache* cache = nullptr;
    if (auto status = scheduler_.Ensure(true)) return status;
    const auto code = kytestore_chunk_cache_create_on(scheduler_.Pool(), options, memory_, &cache);
    cache_.reset(cache);
    return code;
  }
#endif
  Status Read(BlobId, const kyte::meta::ReadSlice::Unit&, uint64_t offset, char* output, size_t length, bool probe,
              bool& skipped, BlobRpcSlots* slots = nullptr, uint64_t revision = 0);
  Status Read(BlobId, const kyte::meta::ReadSlice::Unit&, uint64_t offset, std::span<const iovec> output, size_t length,
              bool probe, bool& skipped, BlobRpcSlots* slots, bool localize_range_fault = false, uint64_t revision = 0);
#ifdef KYTE_BLOB_DATA_CLIENT
  // Cached spans still use the cache's block planner. A sparse request must never skip a local hit.
  bool CanMultiReadChunk() const { return !cache_; }
  Status MultiReadChunk(BlobId, const kyte::meta::ReadSlice::Unit&, std::span<kytestore_chunk_read_range_t>,
                        bool& skipped, BlobRpcSlots*);
#endif
  bool HasCoolingDisks() const noexcept { return disk_health_.Cooling(); }
  using Unit = kyte::meta::ReadSlice::Unit;
  Status CheckDisk(BlobId, const Unit&, const std::shared_ptr<ChunkSdk>& bound = {}, bool last_read_source = false);
  void ObserveDiskFailure(BlobId, const Unit&, kytestore_status_t cause) noexcept;
  uint32_t PerDiskLimit() const { return lanes_; }
  uint32_t WorkersPerDisk() const { return workers_per_disk_; }
  size_t RpcLimit() const { return depth_; }
  static constexpr size_t kMaxReadBatches = 16;
  // Allow a second batch per network thread while the first waits for a reply. The disk
  // stream limit already includes the SDK-wide RPC limit, which also applies to inner fan-out.
  size_t ReadBatchLimit() const { return std::min<size_t>({kMaxReadBatches, 2 * threads_, lanes_}); }
  void RejectRedoRange(const kyte::meta::ReadSlice::Unit& source, uint64_t at, size_t length) {
    health_.Finish({}, source, at, length, KYTESTORE_CRC_FAILED);
  }
  Status Get(const ChunkServerTarget&, const ChunkServerEndpoint&, BlobId, std::shared_ptr<ChunkSdk>&,
             bool* dialed = nullptr, bool read = false);
  Status ProbeAndSetParams(kytestore_rdma_qp_info_t* applied);
  Status NotifySeals(BlobId, const ChunkServerTarget&, const ChunkServerEndpoint&, std::span<const protocol::DiskSeal>);
  Status NotifyDelete(BlobId, const kyte::meta::DetachedUnit&);
  unsigned Prefer(const kyte::meta::ReadSlice&, uint64_t candidates);
  uint64_t ReadAffinity() const { return affinity_; }

 private:
  struct Binding {
    std::shared_ptr<ChunkSdk> client;  // One dispatcher and its event-loop-local sockets.
    Status status;                     // Result shared by all waiters for this particular dial.
    BlobCondition ready;               // Wakes concurrent callers after binding the target.
    bool connecting = true;            // Only the inserting caller opens the client.
  };
  struct Entry {
    using Slot = std::shared_ptr<Binding>;
    static uint32_t RequestLimit(uint32_t lanes);
    static size_t Reservation(const ChunkServerTarget& target, uint32_t count) {
      return sizeof(Entry) + target.node_id.size() + target.disk_id.size() + 192 +
             count * (sizeof(Slot) + sizeof(Binding) + 32);
    }
    Entry(std::string node, uint64_t score, memory::InstanceBudget::Lease credit, uint32_t count)
        : charge(std::move(credit)), node_id(std::move(node)), rank(score), workers(count) {}
    uint32_t Select(uint64_t blob, bool read, uint32_t lanes, uint32_t depth) const;
    bool Idle() const;
    memory::InstanceBudget::Lease charge;  // Cache entry and binding metadata for this disk.
    std::string node_id;                   // Expected owner of the disk.
    uint64_t rank;                         // SDK-local preference among equivalent sources.
    std::shared_ptr<std::atomic<uint32_t>> warm =
        std::make_shared<std::atomic<uint32_t>>(0);  // Workers with a live lane.
    std::vector<Slot> workers;  // Fixed lane partitions. A null slot consumes no socket or dispatcher.
    uint32_t first_worker = 0;  // Start of the disk circular range of Photon workers.
    uint32_t bound = 0;         // Successfully connected dispatchers in this disk generation.
  };
  void RequestCheck(BlobId, const Unit&, uint64_t read_end) noexcept;
  std::shared_ptr<Entry> RetireIdle();  // Caller holds mutex_; destroy the result outside the lock.
  Status ProbeDisk(const kyte::coordinator::LiveDisk&, kytestore_rdma_qp_info_t&);
  Status Connect(const ChunkServerTarget&, ChunkServerEndpoint, BlobId, const Entry&, uint32_t index,
                 std::shared_ptr<ChunkSdk>&, bool*, kytestore_rdma_qp_info_t* applied = nullptr);
  BlobRuntime& owner_;
  BlobDirectory& directory_;
  BlobMetrics& metrics_;
  memory::InstanceBudget& memory_;
  const uint64_t timeout_us_;
  BlobReadHealth health_;
  BlobDiskHealth disk_health_;
  const uint32_t threads_, depth_, lanes_;
  const uint32_t workers_per_disk_;             // Legacy clients keep a single event loop per disk.
  const TransportProtocol transport_protocol_;  // Startup protocol shared by this instance's lanes.
  const kytestore_rdma_params_t rdma_;          // Immutable hints for this SDK, including later reconnects.
  BlobScheduler& scheduler_;                    // Outlives the disk clients and cache.
#ifdef KYTE_BLOB_DATA_CLIENT
  Status ReadRemote(BlobId, const Unit&, uint64_t, std::span<const iovec>, size_t, bool, bool&, BlobRpcSlots*, bool,
                    std::span<kytestore_chunk_read_range_t> sparse = {});
  std::unique_ptr<kytestore_chunk_cache, decltype(&kytestore_chunk_cache_destroy)> cache_{
      nullptr, kytestore_chunk_cache_destroy};
#endif
  const uint64_t affinity_ = kyte::protocol::ReadSources::Start();
  std::mutex mutex_;
  std::map<std::string, std::shared_ptr<Entry>> clients_;
  // Allocate adjacent ranges on first bind. This evens out the number of dispatchers
  // per loop when many disks open at once. The caller holds mutex_.
  uint32_t AllocateWorkers() {
    const auto first = next_worker_;
    next_worker_ = (next_worker_ + workers_per_disk_) % threads_;
    return first;
  }
  uint32_t next_worker_ = 0;  // First loop in the next disk's range.
};

}  // namespace kytestore::blob
