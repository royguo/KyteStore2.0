#include "chunkserver/spdk_chunk.h"

#include <photon/common/utility.h>
#include <photon/io/fd-events.h>
#include <photon/thread/thread.h>
#include <spdk/accel.h>
#include <spdk/bdev.h>
#include <spdk/blob.h>
#include <spdk/blob_bdev.h>
#include <spdk/env.h>
#include <spdk/log.h>
#include <spdk/module/bdev/nvme.h>
#include <spdk/nvme.h>
#include <spdk/thread.h>

#include <exception>

#include "chunkserver/chunk_recovery.h"
#include "chunkserver/spdk_channel_budget.h"
#include "common/fault_injection.h"
#include "common/log.h"
#include "common/memory/dma_pool.h"
#include "common/memory_budget.h"
#include "common/photon_memory.h"
#include "common/system_util.h"
#include "common/thread_placement.h"
#include "protocol/chunk_format.h"
#include "protocol/spdk_mapping.h"
#include "service/chunkserver_config.h"
#include "service/store_identity.h"
#include "spdk_benchmark_access.h"
extern "C" {
#include <module/bdev/aio/bdev_aio.h>
#include <module/bdev/malloc/bdev_malloc.h>
}
#include <fcntl.h>
#include <sched.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <cstring>
#include <limits>
#include <map>
#include <utility>

namespace kyte::v2::local {
class SpdkRuntime {
 public:
  static bool SupportsThreadOperation(spdk_thread_op op) { return op == SPDK_THREAD_OP_RESCHED; }
  static int ThreadOperation(spdk_thread* thread, spdk_thread_op op) {
    // Interrupt-mode exit notifies its scheduler. The owner drains and joins
    // the poller itself. Live storage threads are pinned to that owner.
    return op == SPDK_THREAD_OP_RESCHED && spdk_thread_is_exited(thread) ? 0 : -ENOTSUP;
  }
  static void Log(int severity, const char* file, int line, const char*, const char* format, va_list args) {
    using kytestore::logging::Level;
    const auto level = severity <= SPDK_LOG_ERROR  ? Level::ERROR
                       : severity == SPDK_LOG_WARN ? Level::WARNING
                                                   : Level::INFO;
    if (severity <= spdk_log_get_print_level() && kytestore::logging::Enabled(level))
      kytestore::logging::WriteV(level, file ? file : "spdk", line, {}, format, args);
  }
  inline static std::atomic<bool> claimed{false};
  inline static thread_local int dma_node = -1;
  static Result Error(const char* operation, int rc) {
    return {kytestore::client::IoCode(rc), std::string(operation) + ": " + std::strerror(rc < 0 ? -rc : rc)};
  }
  static void* AllocateDma(size_t bytes) {
#ifdef KYTE_ENABLE_FAULT_INJECTION
    Code code;
    if (kytestore::fault::Inject("memory.dma", code)) return nullptr;
#endif
    return spdk_malloc(bytes, kPageBytes, nullptr, dma_node < 0 ? SPDK_ENV_NUMA_ID_ANY : dma_node, SPDK_MALLOC_DMA);
  }
};

// All access runs on one Photon owner. Only callers opening the same handle
// sleep on this operation. Re-look up the locator after every wake.
class SpdkBlobOperation {
 public:
  enum class Kind { Create, Open, Evict, Delete };
  SpdkBlobOperation(SpdkBlobLocator& locator, Kind kind, size_t& active)
      : locator_(locator), kind_(kind), active_(active) {
    assert(!locator_.operation);
    locator_.operation = this;
    ++active_;
  }
  ~SpdkBlobOperation() {
    locator_.operation = nullptr;
    --active_;
    finished_.notify_all();
  }
  bool ChangesMapping() const { return kind_ == Kind::Create || kind_ == Kind::Delete; }
  void Wait(uint64_t timeout_us) { finished_.wait_no_lock(timeout_us); }

 private:
  SpdkBlobLocator& locator_;
  Kind kind_;
  size_t& active_;
  photon::condition_variable finished_;
};

struct PhotonSpdkChunkFS::Impl {
  long owner = kytestore::SystemUtil::ThreadId();  // RTC thread owning the storage backend.
  // One poller, submission budget and DMA pool per RTC. Only the process
  // runtime and bdev registry are global. A sibling never crosses threads.
  inline static thread_local Impl* local_engine = nullptr;
  inline static spdk_thread* app_thread = nullptr;
  Impl* engine = this;
  bool claimed = false;  // Process has claimed the SPDK runtime.
  bool env = false;      // SPDK environment initialization succeeded.
  bool threads = false;  // SPDK thread library has started.
  bool iobuf = false;    // I/O buffer library has started.
  bool accel = false;    // Acceleration subsystem has started.
  bool bdev = false;     // Block-device subsystem has started.
  bool running = false;  // Backend polling loop should continue.
  bool ready = false;    // Blobstore is initialized for I/O.
  bool removed = false;  // Underlying block device reported removal.
  bool closing = false;  // Backend shutdown has begun.
  uint64_t ClustersFor(uint64_t length) const {
    return 1 + (ChunkFormat::StorageBytes(length) - 1) / spdk_bs_get_cluster_size(bs);
  }
  uint32_t io_unit = 0;                                                   // SPDK I/O unit size in bytes.
  size_t pending = 0;                                                     // Backend operations awaiting callbacks.
  spdk_thread* thread = nullptr;                                          // Owner SPDK thread.
  photon::join_handle* poller = nullptr;                                  // Join handle for the poller coroutine.
  photon::thread* poller_thread = nullptr;                                // Photon poller to wake on new work.
  bool sleeping = false;                                                  // Poller is waiting for a wakeup.
  int interrupt_fd = -1;                                                  // Descriptor for completion interrupts.
  SpdkChunkOptions options;                                               // Backend configuration and resource limits.
  SpdkIoStats io_stats;                                                   // Storage submission and polling counters.
  IoResourceMetrics resources;                                            // Current queue and capacity measurements.
  kytestore::metrics::QueueTracker data_pending;                          // Submitted operations awaiting callback.
  kytestore::metrics::QueueTracker data_resume;                           // Completed operations waiting to resume.
  kytestore::metrics::QueueTracker io_waiters;                            // Operations awaiting backend I/O slots.
  photon::semaphore io_slots;                                             // Semaphore enforcing the I/O depth cap.
  uint64_t sampled_pending = 0;                                           // Outstanding sampled requests.
  uint64_t last_sampled_poll = 0;                                         // Timestamp of the latest sampled poll.
  spdk_blob_store* bs = nullptr;                                          // Opened spdk blobstore.
  spdk_io_channel* channel = nullptr;                                     // Owner's blobstore data I/O channel.
  spdk_bdev_desc* device_desc = nullptr;                                  // Opened backing-device descriptor.
  spdk_io_channel* device_channel = nullptr;                              // Raw block-device I/O channel.
  kytestore::memory::UniquePtr<kytestore::memory::DmaPool> pool;          // DMA buffers for backend work.
  kytestore::memory::UniquePtr<kytestore::memory::DmaPool> request_pool;  // DMA buffers reserved for RPC requests.
  kytestore::memory::Reservation runtime_memory;                          // Process memory charged to this backend.
  HandleCache<spdk_blob*, nullptr, ChunkObjectKey> blobs{
      options.handles.max_open_handles};  // Open blob cache indexed by physical object.
  using BlobPin = HandleCache<spdk_blob*, nullptr, ChunkObjectKey>::Pin;
  MetadataBudget local_metadata;  // Fallback metadata budget owned by the backend.
  MetadataBudget* metadata;       // Shared budget used for locator allocations.
  std::map<ChunkObjectKey, SpdkBlobLocator, std::less<ChunkObjectKey>,
           MetadataAllocator<std::pair<const ChunkObjectKey, SpdkBlobLocator>>>
      records;                  // Physical locators indexed by Chunk ID and generation.
  size_t logical_locators = 0;  // Number of logical object locators.
  bool HasLogicalLocator(uint64_t id) const {
    const auto it = records.lower_bound(ChunkObjectKey{id});
    return it != records.end() && it->first.id == id;
  }
  void RemoveLocator(decltype(records)::iterator it) {
    const auto id = it->first.id;
    records.erase(it);
    if (!HasLogicalLocator(id)) --logical_locators;
    metadata->SetLocators(records.size());
  }
  explicit Impl(MetadataBudget* budget)
      : metadata(budget ? budget : &local_metadata),
        records(std::less<ChunkObjectKey>{},
                MetadataAllocator<std::pair<const ChunkObjectKey, SpdkBlobLocator>>(metadata)) {}
  spdk_blob_id identity_blob = SPDK_BLOBID_INVALID;  // Blob holding persistent disk identity.
  spdk_blob* iteration_blob = nullptr;               // Blob currently being visited during iteration.
  bool recovered = false;                            // Initial physical inventory completed.
  uint64_t unindexed_blobs = 0;                      // Objects not yet represented in the locator table.
  int image_lock_fd = -1;                            // Descriptor holding the backing image lock.
  RtcEventRecorder events;                           // RTC thread observations.
  size_t metadata_operations = 0;                    // Number of active blob metadata operations.

  void Wake() {
    if (engine != this) return engine->Wake();
    if (sleeping && poller_thread) {
      ++io_stats.wakeups;
      photon::thread_interrupt(poller_thread);
    }
  }

  struct Completion {
    Impl* self;                                              // Owning SPDK backend.
    photon::semaphore signal;                                // Wakes the submitting Photon coroutine.
    bool done = false;                                       // Completion callback has run.
    int rc = 0;                                              // SPDK completion return code.
    spdk_blob_store* store = nullptr;                        // Blobstore returned by an open callback.
    spdk_blob* blob = nullptr;                               // Blob handle returned by the operation.
    spdk_blob_id id = SPDK_BLOBID_INVALID;                   // Blob identifier returned by a creation callback.
    const char* stage;                                       // Diagnostic name of this I/O stage.
    IoTrace* trace = nullptr;                                // Optional sampled request trace.
    uint64_t submitted_ns = 0;                               // Time of submission in nanoseconds.
    uint64_t completed_us = 0;                               // Time of callback in microseconds.
    uint64_t blob_id = SPDK_BLOBID_INVALID;                  // Physical object used for diagnostics.
    uint64_t page_index = 0;                                 // Physical page index used for diagnostics.
    kytestore::metrics::QueueTracker::Ticket io_ticket;      // Queue ticket for the device operation.
    kytestore::metrics::QueueTracker::Ticket resume_ticket;  // Queue ticket for post-callback resumption.
    explicit Completion(Impl* p, const char* s = "spdk_metadata_callback", IoTrace* context = nullptr)
        : self(p), stage(s), trace(context) {
      if (trace && trace->metrics_sampled()) ++self->engine->sampled_pending;
      ++self->pending;
      if (self->engine != self) ++self->engine->pending;
      // AIO submissions signal the SPDK fd group when there is a completion to run.
      if (self->interrupt_fd < 0) self->Wake();
    }
    ~Completion() {
      assert(done);
      --self->pending;
      if (self->engine != self) --self->engine->pending;
    }
    void Finish(int result) {
      assert(kytestore::SystemUtil::ThreadId() == self->owner);
      if (trace && trace->sampled()) {
        const auto completed_ns = kytestore::SystemUtil::MonotonicNanos();
        completed_us = completed_ns / 1000;
        trace->Elapsed(IoStage::BackendIo, submitted_ns / 1000, completed_us);
        if (auto* detail = trace->detail()) detail->BackendCompletion(submitted_ns, completed_ns);
        if (trace->metrics_sampled() && !--self->engine->sampled_pending) self->engine->last_sampled_poll = 0;
      }
      if (io_ticket.active()) {
        const auto bytes = io_ticket.bytes();
        io_ticket.Reset();
        resume_ticket.Enter(self->engine->data_resume, bytes);
      }
      self->events.Record(stage);
      rc = result;
      done = true;
      signal.signal(1);
    }
    int Wait() {
      if (trace) {
        KYTE_FAULT_DELAY("spdk.resume", photon::thread_usleep);
      }
      // A cancellation must not destroy callback context or DMA memory while IO is outstanding.
      while (!done) {
        if (signal.wait(1, 1000000) != 0) {
          if (!done)
            LOG_EVERY_N_SECONDS(ERROR, 5, "spdk_completion_pending stage=%s blob=%llu page=%llu pending=%zu", stage,
                                (unsigned long long)blob_id, (unsigned long long)page_index, self->pending);
          photon::thread_yield();
        }
      }
      if (trace && trace->sampled()) trace->Elapsed(IoStage::IoResume, completed_us, IoTrace::Now(trace));
      resume_ticket.Reset();
      return rc;
    }
    static void Done(void* arg, int rc) { static_cast<Completion*>(arg)->Finish(rc); }
    static void VoidDone(void* arg) { Done(arg, 0); }
    static void Store(void* arg, spdk_blob_store* bs, int rc) {
      auto* c = static_cast<Completion*>(arg);
      c->store = bs;
      c->Finish(rc);
    }
    static void Blob(void* arg, spdk_blob* blob, int rc) {
      auto* c = static_cast<Completion*>(arg);
      c->blob = blob;
      c->Finish(rc);
    }
    static void Id(void* arg, spdk_blob_id id, int rc) {
      auto* c = static_cast<Completion*>(arg);
      c->id = id;
      c->Finish(rc);
    }
    static void Nvme(void* arg, size_t, int rc) { Done(arg, rc); }
    static void Bdev(spdk_bdev_io* io, bool success, void* arg) {
      int status = 0;
      if (!success) spdk_bdev_io_get_aio_status(io, &status);
      spdk_bdev_free_io(io);
      Done(arg, status);
    }
  };
  RecoveryInspections inspections;  // Startup inspections still in flight.
  int CloseBlob(spdk_blob* blob) {
    Completion done(this);
    spdk_blob_close(blob, Completion::Done, &done);
    return done.Wait();
  }
  int UnloadStore(spdk_blob_store* store) {
    Completion done(this);
    spdk_bs_unload(store, Completion::Done, &done);
    return done.Wait();
  }
  static void* Poll(void* arg) {
    auto* self = static_cast<Impl*>(arg);
    while (self->running) {
      assert(kytestore::SystemUtil::ThreadId() == self->owner);
      if (self->pending) {
        KYTE_FAULT_DELAY("spdk.poll", photon::thread_usleep);
      }
      if (self->sampled_pending) {
        const auto now = kytestore::SystemUtil::MonotonicMicros();
        if (self->last_sampled_poll) {
          const auto gap = now - self->last_sampled_poll;
          auto& r = self->resources;
          ++r.poll_gap_count;
          r.poll_gap_sum_us += gap;
          r.poll_gap_max_us = std::max(r.poll_gap_max_us, gap);
        }
        self->last_sampled_poll = now;
      }
      spdk_set_thread(self->thread);
      const int work = spdk_thread_poll(self->thread, 0, 0);
      ++self->io_stats.polls;
      // The SPDK AIO fd group signals both device completions and thread messages.
      // Keep dispatch on the disk owner and let other fibers run during device waits.
      if (self->interrupt_fd >= 0 && !work && self->options.idle_poll_us) {
        ++self->io_stats.idle_sleeps;
        self->sleeping = true;
        photon::wait_for_fd_readable(self->interrupt_fd);
        self->sleeping = false;
      } else if (work > 0 || self->pending)
        photon::thread_yield();
      else if (self->options.idle_poll_us) {
        ++self->io_stats.idle_sleeps;
        self->sleeping = true;
        photon::thread_usleep(self->options.idle_poll_us);
        self->sleeping = false;
      } else
        photon::thread_yield();
    }
    return nullptr;
  }
  static void ExitThread(void* arg) { spdk_thread_exit(static_cast<spdk_thread*>(arg)); }
  static void DeviceEvent(spdk_bdev_event_type type, spdk_bdev*, void* arg) {
    auto* self = static_cast<Impl*>(arg);
    if (type == SPDK_BDEV_EVENT_REMOVE) self->removed = true;
  }
  Result Owner() const {
    if (kytestore::SystemUtil::ThreadId() != owner) return {Code::kInvalidArgument, "wrong SPDK owner thread"};
    return {};
  }
  Result Available() const {
    auto result = Owner();
    if (!result.ok()) return result;
    if (!ready || removed) return {Code::kIoError, "SPDK backend is not available"};
    return {};
  }
  DiskIdentityFormat::Record StoreIdentityRecord(uint64_t upper) const {
    DiskIdentityFormat::Record record;
    DiskIdentityFormat::Encode(record.data(), options.disk_id, options.node_id, upper);
    return record;
  }
  Result Identity(bool fresh, uint64_t& upper) {
    int rc = 0;
    if (fresh) {
      spdk_blob_opts opts{};
      spdk_blob_opts_init(&opts, sizeof(opts));
      opts.num_clusters = 0;
      char* names[] = {const_cast<char*>(SpdkMappingFormat::kIdentityAttr)};
      auto identity = StoreIdentityRecord(0);
      opts.xattrs.count = 1;
      opts.xattrs.names = names;
      opts.xattrs.ctx = &identity;
      opts.xattrs.get_value = [](void* arg, const char*, const void** value, size_t* bytes) {
        auto& id = *static_cast<DiskIdentityFormat::Record*>(arg);
        *value = id.data();
        *bytes = id.size();
      };
      Completion made(this);
      spdk_bs_create_blob_ext(bs, &opts, Completion::Id, &made);
      rc = made.Wait();
      if (rc) return SpdkRuntime::Error("create store identity", rc);
      identity_blob = made.id;
      Completion super(this);
      spdk_bs_set_super(bs, identity_blob, Completion::Done, &super);
      rc = super.Wait();
      if (rc) return SpdkRuntime::Error("set store identity", rc);
      return Flush();
    }
    Completion super(this);
    spdk_bs_get_super(bs, Completion::Id, &super);
    rc = super.Wait();
    if (rc) return SpdkRuntime::Error("load store identity", rc);
    identity_blob = super.id;
    Completion opened(this);
    spdk_bs_open_blob(bs, identity_blob, Completion::Blob, &opened);
    rc = opened.Wait();
    if (rc) return SpdkRuntime::Error("open store identity", rc);
    const void* value = nullptr;
    size_t bytes = 0;
    rc = spdk_blob_get_xattr_value(opened.blob, SpdkMappingFormat::kIdentityAttr, &value, &bytes);
    std::string disk, node;
    const bool valid = !rc && DiskIdentityFormat::Decode({static_cast<const char*>(value), bytes}, disk, node, upper);
    const int closed = CloseBlob(opened.blob);
    if (closed) return SpdkRuntime::Error("close store identity", closed);
    if (!valid || disk != options.disk_id)
      return {Code::kCorruption, "Blobstore disk identity or write sequence invalid: expected disk_id=" +
                                     options.disk_id + " found=" + disk};
    if (!options.node_id.empty() && options.node_id != node)
      return {Code::kConflict, "disk owner mismatch: device=" + options.address + " disk_id=" + disk +
                                   " owner_node_id=" + node + " local_node_id=" + options.node_id};
    options.node_id = std::move(node);
    return {};
  }
  Result LoadRecords() try {
    // Only compact physical locators survive iteration; no resident spdk blob handles.
    Completion first(this);
    spdk_bs_iter_first(bs, Completion::Blob, &first);
    int rc = first.Wait();
    auto* current = first.blob;
    iteration_blob = current;
    while (rc == 0) {
      const void* value = nullptr;
      size_t bytes = 0;
      uint64_t id = 0, unique_id = 0;
      bool indexed = false;
      const bool staged = spdk_blob_get_xattr_value(current, SpdkMappingFormat::kRepairAttr, &value, &bytes) == 0;
      if (spdk_blob_get_id(current) != identity_blob &&
          (staged || spdk_blob_get_xattr_value(current, SpdkMappingFormat::kRecordAttr, &value, &bytes) == 0) &&
          bytes == sizeof(SpdkMappingFormat::Record)) {
        if (SpdkMappingFormat::Decode(static_cast<const char*>(value), id, unique_id)) {
          indexed = true;
          const ChunkObjectKey key{id, staged ? unique_id : 0};
          const bool new_chunk = !HasLogicalLocator(id);
          if (new_chunk && !metadata->AllowRecords(logical_locators + 1)) return {Code::kMetadataLimitExceeded, {}};
          auto [slot, inserted] =
              records.try_emplace(key, SpdkBlobLocator{.blob_id = spdk_blob_get_id(current), .unique_id = unique_id});
          logical_locators += new_chunk;
          slot->second.clusters = spdk_blob_get_num_clusters(current);
          slot->second.thin = spdk_blob_is_thin_provisioned(current);
          metadata->SetLocators(records.size());
          if (!inserted) {
            slot->second.duplicate = true;
            LOG_EVERY_N_SECONDS(ERROR, 5, kytestore::logging::Fields{unique_id},
                                "blob_duplicate chunk=%llu existing_blob=%llu additional_blob=%llu",
                                (unsigned long long)id, (unsigned long long)slot->second.blob_id,
                                (unsigned long long)spdk_blob_get_id(current));
          }
          if (slot->second.clusters * spdk_bs_get_cluster_size(bs) / kPageBytes < 3)
            slot->second.invalid_geometry = true;
        }
      }
      if (!indexed && spdk_blob_get_id(current) != identity_blob) {
        ++unindexed_blobs;
        LOG_EVERY_N_SECONDS(ERROR, 5, "blob_mapping_invalid blob=%llu", (unsigned long long)spdk_blob_get_id(current));
      }
      Completion next(this);
      spdk_bs_iter_next(bs, current, Completion::Blob, &next);
      iteration_blob = nullptr;
      rc = next.Wait();
      current = next.blob;
      iteration_blob = current;
    }
    return rc == -ENOENT ? Result{} : SpdkRuntime::Error("iterate Blobstore", rc);
  } catch (const MetadataBudget::Limit&) {
    return {Code::kMetadataLimitExceeded, {}};
  } catch (const std::bad_alloc&) {
    return {Code::kOutOfMemory, {}};
  }
  Result CloseCached(spdk_blob* blob) {
    KYTE_FAULT_DELAY("spdk.handle_close_delay", photon::thread_usleep);
    KYTE_FAULT_RETURN("spdk.handle_close");
    const int rc = CloseBlob(blob);
    return rc ? SpdkRuntime::Error("close cached spdk blob", rc) : Result{};
  }
  static size_t EstimateHandleBytes(uint64_t clusters) {
    // SPDK keeps active and clean uint64_t cluster maps even for thin blobs. Include allocator
    // rounding and the blob, inline extent metadata and KyteStore mapping xattr. DMA is budgeted separately.
    constexpr size_t fixed_bytes = 768;
    constexpr size_t bytes_per_cluster = 2 * sizeof(uint64_t) * 5 / 4;
    if (clusters > (SIZE_MAX - fixed_bytes) / bytes_per_cluster) return SIZE_MAX;
    return fixed_bytes + clusters * bytes_per_cluster;
  }
  Result EvictHandle(ChunkObjectKey victim, spdk_blob* blob) {
    SpdkBlobOperation eviction(records.at(victim), SpdkBlobOperation::Kind::Evict, metadata_operations);
    auto result = CloseCached(blob);
    if (!result.ok()) {
      result.failed_eviction = victim.id;
      result.eviction_generation = victim.generation;
    }
    return result;
  }
  Result ReserveHandle(ChunkObjectKey id, uint64_t clusters, BlobPin& pin) try {
    return blobs.Reserve(
        id, pin, [this](auto key, auto* blob) { return EvictHandle(key, blob); }, EstimateHandleBytes(clusters));
  } catch (const std::bad_alloc&) {
    return {Code::kOutOfMemory, {}};
  }
  Result Open(ChunkObjectKey id, BlobPin& pin, IoDeadline deadline = {}, bool* opening_target = nullptr) {
    auto result = OpenHandle(id, pin, deadline, opening_target);
    // Evicting a different spdk blob or opening this handle has not issued data IO.
    // Preserve definite missing/corrupt target errors for chunk fencing.
    if (!result.ok() && result.code != Code::kNotFound && result.code != Code::kCorruption)
      result.data_io_not_started = true;
    return result;
  }
  Result OpenHandle(ChunkObjectKey id, BlobPin& pin, IoDeadline deadline, bool* opening_target) {
    auto result = Available();
    if (!result.ok()) return result;
    if (blobs.TryPin(id, pin)) {
      blobs.Hit();
      return {};
    }
    blobs.Miss();
    for (;;) {
      if (deadline.Expired()) return IoDeadline::Rejected();
      const auto found = records.find(id);
      if (found == records.end()) return {Code::kNotFound, "spdk blob mapping missing"};
      auto& locator = found->second;
      if (locator.operation) {
        if (locator.operation->ChangesMapping()) return {Code::kBusy, "spdk blob mapping is changing"};
        ++metadata_operations;  // Close must also drain woken readers that have yet to resume.
        DEFER(--metadata_operations);
        locator.operation->Wait(deadline.Remaining());
        if (deadline.Expired()) return IoDeadline::Rejected();
        result = Available();
        if (!result.ok()) return result;
        if (blobs.TryPin(id, pin)) return {};
        continue;
      }
      if (!locator.Usable()) return {Code::kNotFound, "spdk blob mapping missing or ambiguous"};
      SpdkBlobOperation opening(locator, SpdkBlobOperation::Kind::Open, metadata_operations);
      result = ReserveHandle(id, locator.clusters, pin);
      if (!result.ok()) return result;
      DEFER(if (!pin.get()) pin.Reset());
      if (opening_target) *opening_target = true;
      KYTE_FAULT_DELAY("spdk.handle_open_delay", photon::thread_usleep);
      if (deadline.Expired()) return IoDeadline::Rejected();
      KYTE_FAULT_RETURN("spdk.handle_open");
      Completion opened(this);
      spdk_bs_open_blob(bs, locator.blob_id, Completion::Blob, &opened);
      const int rc = opened.Wait();
      if (rc == -ENOENT) return {Code::kNotFound, "mapped spdk blob missing"};
      if (rc) return SpdkRuntime::Error("open cached spdk blob", rc);
      pin.Set(opened.blob);
      return {};
    }
  }
  // Lifecycle publication waits for the device barrier on persistent backends.
  Result Flush() {
    if (options.device == SpdkChunkOptions::Device::Malloc) return {};
    KYTE_FAULT_RETURN("spdk.flush");
    Completion done(this, "spdk_flush_callback");
    const auto* device = spdk_bdev_desc_get_bdev(device_desc);
    const int rc =
        spdk_bdev_flush(device_desc, device_channel, 0,
                        spdk_bdev_get_num_blocks(device) * spdk_bdev_get_block_size(device), Completion::Bdev, &done);
    if (rc) done.Finish(rc);
    const int status = done.Wait();
    return status ? SpdkRuntime::Error("SPDK device flush", status) : Result{};
  }
  Result PersistGeometry(spdk_blob* blob, SpdkBlobLocator& record) {
    KYTE_FAULT_RETURN("spdk.resize_sync");
    Completion sync(this);
    spdk_blob_sync_md(blob, Completion::Done, &sync);
    if (const int rc = sync.Wait()) return SpdkRuntime::Error("persist grown spdk blob geometry", rc);
    auto result = Flush();
    if (result.ok()) {
      record.clusters = spdk_blob_get_num_clusters(blob);
      record.resize_needs_sync = false;
    }
    return result;
  }
  Result Acquire(size_t count, PageBuffer& output, IoTrace* trace = nullptr, IoDeadline deadline = {}) {
    IoStageScope acquire(trace, IoStage::DmaAcquire);
    KYTE_FAULT_RETURN("spdk.acquire");
    auto result = Available();
    if (!result.ok()) return result;
    if (output.data || !count || count > options.batch_pages)
      return {Code::kInvalidArgument, "invalid SPDK batch size"};
    if (engine->pool->WouldWait()) IoTrace::Add(trace, IoCounter::DmaWaits);
    auto* memory = engine->pool->Acquire(deadline.Remaining());
    if (!memory) return errno == ETIMEDOUT ? IoDeadline::Rejected() : SpdkRuntime::Error("DMA pool", errno);
    output = PageBuffer(static_cast<Page*>(memory), count, engine->pool.get(), [](void* owner, Page* data) noexcept {
      static_cast<kytestore::memory::DmaPool*>(owner)->Release(data);
    });
    return {};
  }
  Result AcquireBuffer(uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace) try {
    output.Reset();
    IoStageScope acquire(trace, IoStage::DmaAcquire);
    KYTE_FAULT_RETURN("spdk.acquire");
    auto result = Available();
    if (!result.ok()) return result;
    result = kytestore::client::ValidateRange(offset, length);
    if (!result.ok()) return result;
    result = kytestore::client::ValidatePayload(length);
    if (!result.ok()) return result;
    ChunkBuffer buffer;
    buffer.offset = offset;
    buffer.length = length;
    buffer.page_count = ChunkBuffer::Pages(offset, length);
    buffer.block_pages = options.batch_pages;
    const size_t count = ChunkBuffer::Blocks(buffer.page_count, buffer.block_pages);
    buffer.blocks.resize(count);
    for (size_t i = 0; i < count; ++i)
      buffer.blocks[i] = PageBuffer(
          nullptr, std::min(buffer.block_pages, buffer.page_count - i * buffer.block_pages), engine->request_pool.get(),
          [](void* owner, Page* page) noexcept { static_cast<kytestore::memory::DmaPool*>(owner)->Release(page); });
    if (!engine->request_pool->TryAcquireMany(count, &buffer, [](void* context, size_t i, void* pages) noexcept {
          auto& block = static_cast<ChunkBuffer*>(context)->blocks[i];
          block.data = static_cast<Page*>(pages);
          auto& pool = *static_cast<kytestore::memory::DmaPool*>(block.owner);
          block.mapping = pool.MappingSlot(pages);
          block.allocation_bytes = pool.block_bytes();
        }))
      return count > engine->request_pool->capacity()
                 ? Result{Code::kRequestTooLarge, "request exceeds total request DMA capacity"}
                 : Result{Code::kBusy, "request DMA capacity exhausted"};
    output = std::move(buffer);
    return {};
  } catch (const std::bad_alloc&) {
    return {Code::kOutOfMemory, {}};
  }
  Result AcquireIoSlot(size_t count, IoDeadline deadline, IoTrace* trace) {
    kytestore::tracing::StageTimer wait(trace ? trace->detail() : kytestore::tracing::Context::CurrentTimings(),
                                        IoStage::IoQueue);
    kytestore::metrics::QueueTracker::Ticket waiting;
    if (!engine->io_slots.count()) waiting.Enter(engine->io_waiters, count * kPageBytes);
    const auto left = deadline.Remaining();
    if (!left || engine->io_slots.wait(1, left) != 0) return IoDeadline::Rejected();
    return {};
  }
  void IssueIo(spdk_blob* blob, uint64_t index, Page* dma, size_t count, bool write, Completion& done,
               spdk_blob_op_complete callback, void* arg) {
    done.blob_id = spdk_blob_get_id(blob);
    done.page_index = index;
    events.Record(write ? "spdk_write_submit" : "spdk_read_submit");
    const uint64_t units = kPageBytes / io_unit;
    ++io_stats.submissions;
    io_stats.pages += count;
    IoTrace::Submit(done.trace, write, count * kPageBytes);
    done.io_ticket.Enter(engine->data_pending, count * kPageBytes);
    if (done.trace && done.trace->sampled()) done.submitted_ns = kytestore::SystemUtil::MonotonicNanos();
    if (write)
      spdk_blob_io_write(blob, channel, dma, index * units, count * units, callback, arg);
    else
      spdk_blob_io_read(blob, channel, dma, index * units, count * units, callback, arg);
  }
  Result Submit(spdk_blob* blob, uint64_t index, Page* dma, size_t count, bool write, IoTrace* trace = nullptr,
                IoDeadline deadline = {}) {
    auto result = AcquireIoSlot(count, deadline, trace);
    if (!result.ok()) return result;
    DEFER(engine->io_slots.signal(1));
    if (deadline.Expired()) return IoDeadline::Rejected();
    Completion done(this, write ? "spdk_write_callback" : "spdk_read_callback", trace);
    IssueIo(blob, index, dma, count, write, done, Completion::Done, &done);
    const int rc = done.Wait();
    if (rc) IoTrace::Add(trace, IoCounter::IoErrors);
    return rc ? SpdkRuntime::Error("spdk blob page IO", rc) : Result{};
  }
  Result PersistCreated(spdk_blob* blob, Page* header) {
    KYTE_FAULT_RETURN("spdk.create_header");
    auto result = Submit(blob, 0, header, 1, true);
    return result.ok() ? Flush() : result;
  }
  Result Transfer(ChunkObjectKey id, uint64_t index, Page* data, size_t count, bool write, IoTrace* trace = nullptr,
                  IoDeadline deadline = {}, bool user_pages = false, size_t prefix_pages = 0) {
    if (write) {
      KYTE_FAULT_BEFORE_IO("spdk.write");
    } else {
      KYTE_FAULT_RETURN("spdk.read");
    }
    auto result = Available();
    if (!result.ok()) return result;
    BlobPin pin;
    result = Open(id, pin, deadline);
    if (!result.ok()) return result;
    const auto pages = spdk_blob_get_num_clusters(pin.get()) * spdk_bs_get_cluster_size(bs) / kPageBytes;
    const uint64_t reserved = user_pages ? 2 : 0;
    if (pages < reserved) return {Code::kOutOfRange, "spdk blob too small for chunk layout"};
    const uint64_t limit = pages - reserved;
    if (!count || count > options.batch_pages || index > limit || count > limit - index)
      return {Code::kOutOfRange, "reserved chunk capacity exceeded"};
    PageBuffer staging;
    Page* dma = data;
    // The caller supplied a slice of one allocation. Validate its complete prefix before direct DMA.
    if (!engine->request_pool->Owns(data - prefix_pages, (prefix_pages + count) * kPageBytes) &&
        !engine->pool->Owns(data, count * kPageBytes)) {
      result = Acquire(count, staging, trace, deadline);
      if (!result.ok()) {
        result.data_io_not_started = true;
        return result;
      }
      dma = staging.data;
      if (write) {
        std::memcpy(dma, data, count * kPageBytes);
        IoTrace::Add(trace, IoCounter::StagingCopyBytes, count * kPageBytes);
      }
    }
    result = Submit(pin.get(), index + uint64_t(user_pages), dma, count, write, trace, deadline);
    if (!result.ok()) {
      const auto location = records.find(id);
      const auto uid = location == records.end() ? id.generation : location->second.unique_id;
      LOG_EVERY_N_SECONDS(ERROR, 1, kytestore::logging::Fields{uid},
                          "spdk_io_failed chunk=%llu page=%llu pages=%zu write=%u code=%s detail=%s",
                          (unsigned long long)id.id, (unsigned long long)index, count, unsigned(write),
                          kytestore::client::CodeName(result.code), result.message.c_str());
      return result;
    }
    if (write) {
      KYTE_FAULT_RETURN("spdk.write_complete");
    } else {
      if (dma != data) {
        std::memcpy(data, dma, count * kPageBytes);
        IoTrace::Add(trace, IoCounter::StagingCopyBytes, count * kPageBytes);
      }
    }
    return {};
  }
  // Return the next allocated half-open interval in spdk blob I/O units.
  static std::pair<uint64_t, uint64_t> NextAllocatedExtent(spdk_blob* blob, uint64_t cursor, uint64_t limit) {
    if (spdk_blob_get_num_allocated_clusters(blob) == spdk_blob_get_num_clusters(blob)) return {cursor, limit};
    const auto begin = spdk_blob_get_next_allocated_io_unit(blob, cursor);
    if (begin >= limit) return {limit, limit};
    return {begin, std::min(limit, spdk_blob_get_next_unallocated_io_unit(blob, begin))};
  }
  uint64_t AllocatedPageLimit(spdk_blob* blob, uint64_t pages) const {
    const uint64_t units = kPageBytes / io_unit, limit = pages * units;
    uint64_t end = 0;
    // Only allocated pages can contain a footer or a recoverable tail.
    while (end < limit) {
      const auto [begin, next] = NextAllocatedExtent(blob, end, limit);
      if (begin == limit) break;
      end = next;
    }
    return end / units;
  }
  Result RecoverWritable(uint64_t id, spdk_blob* blob, uint64_t pages, ChunkState& state, RecoveryStats& stats,
                         bool& valid, bool& retryable_io) {
    const uint64_t scan_end = AllocatedPageLimit(blob, pages);
    PageBuffer buffer;
    auto result = Acquire(std::min<uint64_t>(pages, options.batch_pages), buffer);
    if (!result.ok()) return result;
    const uint64_t data_pages = pages - 2;
    bool damaged_footer = false;
    if (scan_end == pages) {
      if (!stats.BeginIo("writable_footer")) return {Code::kIoTimeout, "inspection detached"};
      result = Transfer(state.Object(id), pages - 1, buffer.data, 1, false);
      ++stats.pages;
      if (!result.ok()) {
        retryable_io = ChunkFS::IsDeviceIoError(result.code);
        return result;
      }
      if (!ChunkFormat::ZeroPage(*buffer.data)) {
        valid = ChunkFormat::RecoverSeal(*buffer.data, id, 0, data_pages, state);
        if (valid) {
          ++stats.recovered_seals;
          return {};
        }
        damaged_footer = true;
        valid = true;
      }
    }
    result = ChunkRecovery::FindWritableEnd(id, std::min(data_pages, scan_end ? scan_end - 1 : 0), state, stats, buffer,
                                            valid, [&](uint64_t first, std::span<Page> batch) {
                                              return Transfer(state.Object(id), first + 1, batch.data(), batch.size(),
                                                              false);
                                            });
    if (damaged_footer) valid = false;
    if (!result.ok()) retryable_io = ChunkFS::IsDeviceIoError(result.code);
    return result;
  }
};
Result detail::SpdkBenchAccess::PinBlob(PhotonSpdkChunkFS& fs, uint64_t id, Pin& pin) {
  return fs.impl_->Open(id, pin);
}
Result detail::SpdkBenchAccess::Transfer(PhotonSpdkChunkFS& fs, const Pin& pin, uint64_t index, std::span<Page> pages,
                                         bool write) {
  auto& p = *fs.impl_;
  auto result = p.Available();
  if (!result.ok()) return result;
  if (!pin.get() || pages.empty()) return {Code::kInvalidArgument, "benchmark spdk blob/buffer"};
  const uint64_t slots = spdk_blob_get_num_clusters(pin.get()) * spdk_bs_get_cluster_size(p.bs) / kPageBytes;
  if (index >= slots || pages.size() > slots - index) return {Code::kOutOfRange, "physical page range"};
  return p.Submit(pin.get(), index, pages.data(), pages.size(), write);
}
PhotonSpdkChunkFS::PhotonSpdkChunkFS(MetadataBudget* budget) : impl_(kytestore::memory::MakeUnique<Impl>(budget)) {}
PhotonSpdkChunkFS::~PhotonSpdkChunkFS() {
  // Losing Impl while a live polling fiber owns it would be a use-after-free.
  // Call Close explicitly and handle/retry errors before destroying the object.
  if (!Close().ok()) std::terminate();
}
Result PhotonSpdkChunkFS::Initialize(const SpdkChunkOptions& options, ImageOpener* open_image) {
  auto& p = *impl_;
  auto result = p.Owner();
  if (!result.ok()) return result;
  if (p.claimed) return {Code::kConflict, "SPDK runtime already initialized"};
  if (!photon::CURRENT) return {Code::kInvalidArgument, "initialize Photon first"};
  result = SpdkOptionsValidator::Validate(options);
  if (!result.ok()) return result;
  const bool root = options.partition == 0;
  const bool leader = options.partition < options.workers;
  if (!root && !Impl::app_thread) return {Code::kConflict, "SPDK process runtime not ready"};
  if (!leader) {
    if (!Impl::local_engine) return {Code::kConflict, "RTC engine not ready"};
    p.engine = Impl::local_engine;
  }
  if (root) {
    bool expected = false;
    if (!p.runtime_memory.Acquire(SpdkOptionsValidator::ReservationBytes(options))) return {Code::kOutOfMemory, {}};
    if (!SpdkRuntime::claimed.compare_exchange_strong(expected, true)) {
      p.runtime_memory.Reset();
      return {Code::kConflict, "SPDK initialization was already attempted in this process"};
    }
    spdk_log_open(&SpdkRuntime::Log);
  }
  p.claimed = true;
  p.options = options;
  p.blobs.SetLimit(options.handles.max_open_handles, options.handle_cache_bytes);
  p.resources.blob_creates.limit = std::min(options.max_inflight_io, options.handles.max_open_handles);
  if (p.options.disk_id.empty()) {
    result = StoreIdentity::RandomId(p.options.disk_id);
    if (!result.ok()) return result;
  }
  if (p.options.node_id.empty() && (options.format || options.device == SpdkChunkOptions::Device::Malloc)) {
    result = StoreIdentity::RandomId(p.options.node_id);
    if (!result.ok()) return result;
  }
  if (options.device == SpdkChunkOptions::Device::Aio) {
    // Metadata-directory locking alone cannot protect an image addressed via
    // a second metadata directory. Keep this inode lock through store unload.
    p.image_lock_fd = ::open(options.address.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if (p.image_lock_fd < 0) {
      const int error = errno;
      Close();
      return SpdkRuntime::Error("open AIO image lock", error);
    }
    struct stat image {};
    if (::fstat(p.image_lock_fd, &image) < 0) {
      const int error = errno;
      Close();
      return SpdkRuntime::Error("stat opened AIO image", error);
    }
    if (!S_ISREG(image.st_mode)) {
      Close();
      return {Code::kInvalidArgument, "SPDK AIO requires a regular image file"};
    }
    if (::flock(p.image_lock_fd, LOCK_EX | LOCK_NB) != 0) {
      const int error = errno;
      Close();
      return SpdkRuntime::Error("SPDK image already owned", error);
    }
  }
  int rc = 0;
  if (root) {
    spdk_env_opts env{};
    env.opts_size = sizeof(env);
    spdk_env_opts_init(&env);
    env.name = "kyte-chunkfs";
    env.no_pci = options.device != SpdkChunkOptions::Device::Nvme;
    env.no_huge = options.no_huge;
    spdk_pci_addr pci_address{};
    if (options.device == SpdkChunkOptions::Device::Nvme) {
      if (spdk_pci_addr_parse(&pci_address, options.address.c_str()) != 0) {
        Close();
        return {Code::kInvalidArgument, "invalid PCI address for NVMe"};
      }
      // Each process owns one controller. Keep EAL away from sibling disks.
      env.pci_allowed = &pci_address;
      env.num_pci_addr = 1;
    }
    env.mem_size = static_cast<int>(options.memory_mib);
    // EAL selects an IOVA mode compatible with the PCI driver and IOMMU.
    if (options.device != SpdkChunkOptions::Device::Nvme) env.iova_mode = "va";
    // Restrict EAL to the current allowed CPU; never assume container CPU 0 exists.
    const std::string core = std::to_string(sched_getcpu());
    const std::string mapping = "0@" + core;
    env.core_mask = nullptr;
    env.lcore_map = mapping.c_str();
    {
      kytestore::ThreadPlacement::RuntimeScope affinity;
      if (affinity.error()) {
        Close();
        return SpdkRuntime::Error("prepare EAL CPU affinity", affinity.error());
      }
      rc = spdk_env_init(&env);
      p.env = rc == 0;
      const int restore = affinity.Restore();
      if (rc || restore) {
        Close();
        return SpdkRuntime::Error("SPDK env init/restore affinity", rc ? rc : restore);
      }
    }
    if (options.aio_interrupts) {
      rc = spdk_interrupt_mode_enable();
      if (rc) {
        Close();
        return SpdkRuntime::Error("enable SPDK AIO completion events", rc);
      }
      rc = spdk_thread_lib_init_ext(SpdkRuntime::ThreadOperation, SpdkRuntime::SupportsThreadOperation, 0,
                                    SPDK_DEFAULT_MSG_MEMPOOL_SIZE);
    } else
      rc = spdk_thread_lib_init(nullptr, 0);
    if (rc) {
      Close();
      return SpdkRuntime::Error("SPDK thread library", rc);
    }
    p.threads = true;
  }
  if (leader) {
    p.thread = spdk_thread_create("kyte-owner", nullptr);
    if (!p.thread) {
      Close();
      return SpdkRuntime::Error("SPDK owner thread", ENOMEM);
    }
    if (options.aio_interrupts) p.interrupt_fd = spdk_thread_get_interrupt_fd(p.thread);
    spdk_set_thread(p.thread);
    p.running = true;
    auto* fiber = photon::thread_create(Impl::Poll, &p, PhotonMemory::StackBytes());
    if (!fiber) {
      Close();
      return SpdkRuntime::Error("Photon SPDK polling fiber", ENOMEM);
    }
    p.poller = photon::thread_enable_join(fiber);
    p.poller_thread = fiber;
    Impl::local_engine = &p;
    if (root) Impl::app_thread = p.thread;
  }
  if (root) {
    spdk_iobuf_opts buffers{};
    spdk_iobuf_get_opts(&buffers, sizeof(buffers));
    const SpdkChannelBudget cache(options.workers);
    buffers.small_pool_count = SpdkChannelBudget::kSmall;
    buffers.large_pool_count = SpdkChannelBudget::kLarge;
    rc = spdk_iobuf_set_opts(&buffers);
    if (!rc) rc = spdk_iobuf_initialize();
    if (rc) {
      Close();
      return SpdkRuntime::Error("SPDK iobuf init", rc);
    }
    p.iobuf = true;
    spdk_accel_opts accel{};
    spdk_accel_get_opts(&accel, sizeof(accel));
    accel.small_cache_size = std::min(accel.small_cache_size, cache.small);
    accel.large_cache_size = std::min(accel.large_cache_size, cache.large);
    rc = spdk_accel_set_opts(&accel);
    if (rc) {
      Close();
      return SpdkRuntime::Error("SPDK accel opts", rc);
    }
    p.accel = true;  // initialize registers resources before reporting late failures.
    rc = spdk_accel_initialize();
    if (rc) {
      Close();
      return SpdkRuntime::Error("SPDK accel init", rc);
    }
    spdk_bdev_opts bopts{};
    spdk_bdev_get_opts(&bopts, sizeof(bopts));
    bopts.bdev_io_pool_size = SpdkChannelBudget::kIo;
    bopts.bdev_io_cache_size = cache.io;
    bopts.iobuf_small_cache_size = std::min(bopts.iobuf_small_cache_size, cache.small);
    bopts.iobuf_large_cache_size = std::min(bopts.iobuf_large_cache_size, cache.large);
    rc = spdk_bdev_set_opts(&bopts);
    if (rc) {
      Close();
      return SpdkRuntime::Error("SPDK bdev opts", rc);
    }
    if (options.device == SpdkChunkOptions::Device::Nvme) {
      // NVMe flush must reach controllers with volatile write caches.
      spdk_bdev_nvme_opts nvme_options{};
      spdk_bdev_nvme_get_opts(&nvme_options, sizeof(nvme_options));
      nvme_options.enable_flush = true;
      rc = spdk_bdev_nvme_set_opts(&nvme_options);
      if (rc) {
        Close();
        return SpdkRuntime::Error("NVMe flush options", rc);
      }
    }
    p.bdev = true;  // finish also releases resources allocated by failed initialization.
    {
      Impl::Completion done(&p, "spdk_bdev_init");
      spdk_bdev_initialize(Impl::Completion::Done, &done);
      rc = done.Wait();
    }
    if (rc) {
      Close();
      return SpdkRuntime::Error("SPDK bdev init", rc);
    }
  }
  // Only partitioned AIO images share a filesystem budget. A raw device's
  // discard semantics do not guarantee zero reads after deallocation.
  const bool sparse = options.partitions > 1 && options.device == SpdkChunkOptions::Device::Aio;
  std::string name = "KyteMalloc";
  if (options.device == SpdkChunkOptions::Device::Malloc) {
    malloc_bdev_opts malloc_opts{};
    malloc_opts.name = name.data();
    malloc_opts.num_blocks = options.device_bytes / kPageBytes;
    malloc_opts.block_size = kPageBytes;
    spdk_bdev* device = nullptr;
    rc = create_malloc_disk(&device, &malloc_opts);
  } else if (options.device == SpdkChunkOptions::Device::Aio) {
    name = "KyteAio" + std::to_string(options.partition);
    // Open the locked inode even if the configured image is renamed during startup.
    const auto locked_path = "/proc/self/fd/" + std::to_string(p.image_lock_fd);
    // SPDK requires bdev registration on the application thread. This
    // runs only at mount, before serving any RPC. All BS and channel calls
    // below, including metadata operations, execute on this partition's RTC.
    struct Registration {
      const char *name, *path;            // Device name and locked regular-file path.
      ImageOpener* open;                  // Optional experimental engine factory.
      bool sparse;                        // Enable Linux AIO UNMAP via hole punching.
      int result = 0;                     // SPDK registration status.
      std::atomic<bool> finished{false};  // Publish result to the mounting RTC.
      static void Run(void* arg) {
        auto& r = *static_cast<Registration*>(arg);
        spdk_uuid uuid{};
        r.result = r.open ? r.open(r.name, r.path, kPageBytes)
                          : create_aio_bdev(r.name, r.path, kPageBytes, false, r.sparse, &uuid);
        r.finished.store(true, std::memory_order_release);
      }
    } reg{name.c_str(), locked_path.c_str(), open_image, sparse};
    if (spdk_get_thread() == Impl::app_thread)
      Registration::Run(&reg);
    else
      rc = spdk_thread_send_msg(Impl::app_thread, Registration::Run, &reg);
    if (!rc) {
      while (!reg.finished.load(std::memory_order_acquire)) photon::thread_usleep(100);
      rc = reg.result;
    }
  } else {
    spdk_nvme_transport_id trid{};
    spdk_nvme_trid_populate_transport(&trid, SPDK_NVME_TRANSPORT_PCIE);
    if (options.address.size() >= sizeof(trid.traddr)) {
      Close();
      return {Code::kInvalidArgument, "PCI address too long"};
    }
    std::strcpy(trid.traddr, options.address.c_str());
    spdk_nvme_ctrlr_opts driver{};
    spdk_nvme_ctrlr_get_default_ctrlr_opts(&driver, sizeof(driver));
    spdk_bdev_nvme_ctrlr_opts controller{};
    spdk_bdev_nvme_get_default_ctrlr_opts(&controller);
    Impl::Completion done(&p);
    rc = spdk_bdev_nvme_create(&trid, "KyteNvme", nullptr, 0, Impl::Completion::Nvme, &done, &driver, &controller);
    if (rc) done.Finish(rc);
    rc = done.Wait();
    if (!rc) {
      // Only the configured PCI controller is attached in this process.
      auto* ns = spdk_bdev_first();
      while (ns && spdk_bdev_get_nvme_nsid(ns) != options.namespace_id) ns = spdk_bdev_next(ns);
      if (!ns) {
        Close();
        return {Code::kNotFound,
                "NVMe namespace " + std::to_string(options.namespace_id) + " is unavailable on " + options.address};
      }
      name = spdk_bdev_get_name(ns);
    }
  }
  if (rc) {
    Close();
    return SpdkRuntime::Error("attach SPDK device", rc);
  }
  rc = spdk_bdev_open_ext(name.c_str(), true, Impl::DeviceEvent, &p, &p.device_desc);
  if (rc) {
    Close();
    return SpdkRuntime::Error("open SPDK device", rc);
  }
  // The SPDK blob bdev treats unsupported UNMAP as success. That would
  // silently retain blocks and could expose old bytes on cluster reuse.
  if (sparse &&
      (open_image || !spdk_bdev_io_type_supported(spdk_bdev_desc_get_bdev(p.device_desc), SPDK_BDEV_IO_TYPE_UNMAP))) {
    Close();
    return {Code::kUnsupported, "partitioned AIO requires file hole punching"};
  }
  p.device_channel = spdk_bdev_get_io_channel(p.device_desc);
  if (!p.device_channel) {
    Close();
    return SpdkRuntime::Error("device IO channel", ENOMEM);
  }
  if (options.device != SpdkChunkOptions::Device::Malloc) {
    // One disk barrier covers all surviving footers before startup can journal a recovered Seal.
    auto barrier = p.Flush();
    if (!barrier.ok()) {
      Close();
      return barrier;
    }
  }
  if (options.format && options.device != SpdkChunkOptions::Device::Malloc) {
    void* header = spdk_zmalloc(kPageBytes, kPageBytes, nullptr, SPDK_ENV_NUMA_ID_ANY, SPDK_MALLOC_DMA);
    if (!header) {
      Close();
      return SpdkRuntime::Error("format probe DMA", ENOMEM);
    }
    Impl::Completion done(&p, "spdk_format_probe_read");
    rc = spdk_bdev_read(p.device_desc, p.device_channel, header, 0, kPageBytes, Impl::Completion::Bdev, &done);
    if (rc) done.Finish(rc);
    rc = done.Wait();
    const bool empty = ChunkFormat::ZeroPage(*static_cast<Page*>(header));
    spdk_free(header);
    if (rc || !empty) {
      Close();
      return rc ? SpdkRuntime::Error("format probe", rc)
                : Result{Code::kAlreadyExists, "refuse format: nonzero device header"};
    }
  }
  spdk_bs_dev* bs_device = nullptr;
  rc = spdk_bdev_create_bs_dev_ext(name.c_str(), Impl::DeviceEvent, &p, &bs_device);
  if (rc) {
    Close();
    return SpdkRuntime::Error("spdk blob bdev", rc);
  }
  // Linux PUNCH_HOLE on a regular file guarantees zero reads, including
  // partially covered filesystem blocks. Old blobs persist WRITE_ZEROES
  // as their clear method. Honor it with the same zero-preserving operation
  // as new blobs so both return space before SPDK reuses the clusters.
  if (sparse && !open_image) {
    bs_device->write_zeroes = bs_device->unmap;
  } else {
    // A bdev without UNMAP can report success without clearing a single byte.
    // Other devices may return arbitrary data after deallocation. Force a
    // zero-preserving operation before Blobstore releases the thin mapping:
    // a reused cluster must have a canonical empty suffix during crash recovery.
    bs_device->unmap = bs_device->write_zeroes;
  }
  spdk_bs_opts bs_opts{};
  spdk_bs_opts_init(&bs_opts, sizeof(bs_opts));
  bs_opts.cluster_sz = RuntimeDefaults::kSpdkClusterBytes;
  if (options.partitions > 1 && options.format) {
    // Thin images address the entire drive. Avoid reserving one metadata
    // page per addressable cluster in *each* image. Keep ample headroom for
    // small units even when ownership is skewed.
    const uint64_t clusters = options.device_bytes / RuntimeDefaults::kSpdkClusterBytes;
    bs_opts.num_md_pages =
        std::min<uint64_t>(clusters, std::max<uint64_t>({65536, clusters / options.partitions, clusters / 16}));
  }
  if (options.format) bs_opts.clear_method = options.partitions > 1 ? BS_CLEAR_WITH_UNMAP : BS_CLEAR_WITH_WRITE_ZEROES;
  std::strcpy(bs_opts.bstype.bstype, SpdkMappingFormat::kStoreType);
  bs_opts.max_channel_ops = std::max<uint32_t>(128, options.max_inflight_io * 2);
  {
    const bool initialize = options.device == SpdkChunkOptions::Device::Malloc || options.format;
    Impl::Completion done(&p, initialize ? "spdk_blobstore_init" : "spdk_blobstore_load");
    if (initialize)
      spdk_bs_init(bs_device, &bs_opts, Impl::Completion::Store, &done);
    else
      spdk_bs_load(bs_device, &bs_opts, Impl::Completion::Store, &done);
    rc = done.Wait();
    p.bs = done.store;
  }
  if (rc) {
    Close();
    return SpdkRuntime::Error("SPDK blobstore init", rc);
  }
  p.io_unit = spdk_bs_get_io_unit_size(p.bs);
  if (!p.io_unit || kPageBytes % p.io_unit) {
    Close();
    return {Code::kInvalidArgument, "unsupported spdk blob IO unit"};
  }
  p.channel = spdk_bs_alloc_io_channel(p.bs);
  if (!p.channel) {
    Close();
    return SpdkRuntime::Error("spdk blob IO channel", ENOMEM);
  }
  uint64_t durable_limit = 0;
  result = p.Identity(options.format || options.device == SpdkChunkOptions::Device::Malloc, durable_limit);
  if (result.ok()) result = StartWriteSequence(durable_limit);
  if (!result.ok()) {
    Close();
    return result;
  }
  result = p.LoadRecords();
  if (!result.ok()) {
    Close();
    return result;
  }
  if (leader) {
    SpdkRuntime::dma_node = options.numa_node;
    try {
      p.pool = kytestore::memory::MakeUnique<kytestore::memory::DmaPool>(
          options.batch_pages * kPageBytes, options.max_inflight_io, options.cache_dma_buffers,
          &SpdkRuntime::AllocateDma, &spdk_free);
      const auto capacity = (uint64_t(options.request_dma_mib) << 20) / (options.batch_pages * kPageBytes);
      // Warm one batch per device queue entry. Larger requests grow the bounded
      // pool on demand; a logical Chunk reservation must not pin its size in DMA.
      p.request_pool = kytestore::memory::MakeUnique<kytestore::memory::DmaPool>(
          options.batch_pages * kPageBytes, capacity, options.cache_dma_buffers, &SpdkRuntime::AllocateDma, &spdk_free,
          options.max_inflight_io);
    } catch (const std::bad_alloc&) {
      Close();
      return SpdkRuntime::Error("initialize DMA pool", ENOMEM);
    }
    p.io_slots.signal(options.max_inflight_io);
  }
  p.ready = true;
  return {};
}
Result PhotonSpdkChunkFS::PersistWriteSeqLimit(uint64_t upper) {
  auto& p = *impl_;
  const auto record = p.StoreIdentityRecord(upper);
  ++p.metadata_operations;
  DEFER(--p.metadata_operations);
  Impl::Completion opened(&p);
  spdk_bs_open_blob(p.bs, p.identity_blob, Impl::Completion::Blob, &opened);
  int rc = opened.Wait();
  if (rc) return SpdkRuntime::Error("open write sequence reservation", rc);
  rc = spdk_blob_set_xattr(opened.blob, SpdkMappingFormat::kIdentityAttr, record.data(), record.size());
  if (!rc) {
    Impl::Completion synced(&p);
    spdk_blob_sync_md(opened.blob, Impl::Completion::Done, &synced);
    rc = synced.Wait();
  }
  const int closed = p.CloseBlob(opened.blob);
  if (rc || closed) return SpdkRuntime::Error("persist write sequence reservation", rc ? rc : closed);
  return p.Flush();
}
Result PhotonSpdkChunkFS::Close() {
  auto& p = *impl_;
  auto result = p.Owner();
  if (!result.ok()) return result;
  if (!p.claimed) return {};
  p.inspections.Drain();
  if (p.closing || p.metadata_operations || p.pending || p.blobs.metrics().pinned ||
      (p.pool && (p.pool->stats().live || p.pool->stats().acquiring)) ||
      (p.request_pool && (p.request_pool->stats().live || p.request_pool->stats().acquiring)))
    return {Code::kConflict, "drain all ChunkFS operations before Close"};
  p.closing = true;
  DEFER(p.closing = false);
  p.ready = false;
  p.pool.reset();
  p.request_pool.reset();
  if (p.channel) {
    spdk_bs_free_io_channel(p.channel);
    p.channel = nullptr;
  }
  if (p.iteration_blob) {
    const int rc = p.CloseBlob(p.iteration_blob);
    if (rc) return SpdkRuntime::Error("close recovery iterator", rc);
    p.iteration_blob = nullptr;
  }
  result = p.blobs.CloseAll([&p](ChunkObjectKey, auto* blob) { return p.CloseCached(blob); });
  if (!result.ok()) return result;  // Retain failed handles, store and poller for retry.
  if (p.bs) {
    const int rc = p.UnloadStore(p.bs);
    if (rc) return SpdkRuntime::Error("unload Blobstore (retry Close)", rc);
    p.bs = nullptr;
  }
  p.records.clear();
  p.logical_locators = 0;
  p.metadata->SetLocators(0);
  if (p.device_channel) {
    spdk_put_io_channel(p.device_channel);
    p.device_channel = nullptr;
  }
  if (p.device_desc) {
    spdk_bdev_close(p.device_desc);
    p.device_desc = nullptr;
  }
  if (p.bdev) {
    Impl::Completion done(&p);
    spdk_bdev_finish(Impl::Completion::VoidDone, &done);
    done.Wait();
    p.bdev = false;
  }
  if (p.accel) {
    Impl::Completion done(&p);
    spdk_accel_finish(Impl::Completion::VoidDone, &done);
    done.Wait();
    p.accel = false;
  }
  if (p.iobuf) {
    Impl::Completion done(&p);
    spdk_iobuf_finish(Impl::Completion::VoidDone, &done);
    done.Wait();
    p.iobuf = false;
  }
  if (p.thread) {
    const int rc = spdk_thread_send_msg(p.thread, Impl::ExitThread, p.thread);
    if (rc) return SpdkRuntime::Error("schedule SPDK thread shutdown", rc);
    while (!spdk_thread_is_exited(p.thread)) {
      if (p.poller)
        photon::thread_yield();
      else
        spdk_thread_poll(p.thread, 0, 0);  // Poller allocation failed before subsystem init.
    }
    p.running = false;
    p.Wake();
    if (p.poller) photon::thread_join(p.poller);
    p.poller = nullptr;
    p.poller_thread = nullptr;
    spdk_set_thread(nullptr);
    spdk_thread_destroy(p.thread);
    p.thread = nullptr;
  }
  if (p.threads) {
    spdk_thread_lib_fini();
    p.threads = false;
  }
  if (p.env) {
    spdk_env_fini();
    p.env = false;
  }
  p.runtime_memory.Reset();
  if (p.image_lock_fd >= 0) {
    ::close(p.image_lock_fd);
    p.image_lock_fd = -1;
  }
  if (Impl::local_engine == &p) Impl::local_engine = nullptr;
  if (!p.options.partition) {
    Impl::app_thread = nullptr;
    spdk_log_close();
  }
  p.claimed = false;
  return {};
}
Result PhotonSpdkChunkFS::Create(ChunkObjectKey id, ChunkCreateProfile options, uint64_t unique_id) try {
  kytestore::tracing::StageTimer device(IoStage::StorageMeta);
  KYTE_FAULT_RETURN("spdk.create");
  auto& p = *impl_;
  auto result = p.Available();
  if (!result.ok()) return result;
  if (options == ChunkCreateProfile{}) options = {LogicalCapacity(), true};
  ChunkHeader header;
  result = header.Initialize(id.id, unique_id, options);
  if (!result.ok()) return result;
  const auto existing = p.records.lower_bound(id);
  if (existing != p.records.end() && existing->first == id) {
    if (existing->second.operation && existing->second.operation->ChangesMapping())
      return {Code::kBusy, "spdk blob mapping is changing"};
    return {Code::kAlreadyExists, "spdk blob mapping already exists"};
  }
  auto& creates = p.resources.blob_creates;
  if (creates.inflight >= creates.limit) {
    ++creates.rejected;
    return {Code::kBusy, "disk spdk blob create limit reached"};
  }
  const bool new_chunk = !p.HasLogicalLocator(id.id);
  if (new_chunk && !p.metadata->AllowRecords(p.logical_locators + 1)) return {Code::kMetadataLimitExceeded, {}};
  auto slot = p.records.try_emplace(existing, id);
  p.logical_locators += new_chunk;
  p.metadata->SetLocators(p.records.size());
  creates.peak = std::max(creates.peak, ++creates.inflight);
  DEFER(--creates.inflight);
  auto& locator = slot->second;
  DEFER(if (locator.blob_id == SPDK_BLOBID_INVALID) { p.RemoveLocator(slot); });
  SpdkBlobOperation creating(locator, SpdkBlobOperation::Kind::Create, p.metadata_operations);
  spdk_blob_opts opts{};
  spdk_blob_opts_init(&opts, sizeof(opts));
  opts.thin_provision = !options.preallocate;
  // Thin virtual extents can grow past device size. Bound their initial
  // metadata to the device geometry. Untouched clusters consume no data space.
  opts.num_clusters = p.ClustersFor(options.capacity);
  if (opts.thin_provision) opts.num_clusters = std::min(opts.num_clusters, spdk_bs_total_data_cluster_count(p.bs));
  Impl::BlobPin pin;
  result = p.ReserveHandle(id, opts.num_clusters, pin);
  if (!result.ok()) return result;
  // Inline extents avoid allocating a separate metadata page for each small spdk blob.
  opts.use_extent_table = false;
  // Recovery uses canonical zero pages as the unwritten suffix. NVMe UNMAP
  // alone does not guarantee those values on every controller.
  opts.clear_method = p.options.device == SpdkChunkOptions::Device::Aio && p.options.partitions > 1
                          ? BLOB_CLEAR_WITH_UNMAP
                          : BLOB_CLEAR_WITH_WRITE_ZEROES;
  locator.unique_id = header.unique_id;
  auto record = SpdkMappingFormat::Encode(id.id, header.unique_id);
  char* names[] = {const_cast<char*>(id.generation ? SpdkMappingFormat::kRepairAttr : SpdkMappingFormat::kRecordAttr)};
  opts.xattrs.count = 1;
  opts.xattrs.names = names;
  opts.xattrs.ctx = &record;
  opts.xattrs.get_value = [](void* context, const char*, const void** value, size_t* length) {
    auto* r = static_cast<SpdkMappingFormat::Record*>(context);
    *value = r->data();
    *length = r->size();
  };
  PageBuffer header_page;
  result = p.Acquire(1, header_page);
  if (!result.ok()) return result;
  header.Encode(*header_page.data);
  spdk_blob_id blob_id;
  {
    Impl::Completion done(&p);
    spdk_bs_create_blob_ext(p.bs, &opts, Impl::Completion::Id, &done);
    const int rc = done.Wait();
    if (rc) return SpdkRuntime::Error("create spdk blob for chunk", rc);
    blob_id = done.id;
  }
  locator.blob_id = blob_id;
  locator.clusters = opts.num_clusters;
  locator.thin = opts.thin_provision;
  Impl::Completion opened(&p);
  spdk_bs_open_blob(p.bs, blob_id, Impl::Completion::Blob, &opened);
  const int rc = opened.Wait();
  // The new handle stays private while initializing its data and mapping.
  DEFER(if (opened.blob) pin.Set(opened.blob));
  if (rc)
    result = SpdkRuntime::Error("open new spdk blob", rc);
  else {
    result = p.PersistCreated(opened.blob, header_page.data);
    if (result.ok()) return {};
    if (const int close_rc = p.CloseBlob(opened.blob)) {
      LOG(ERROR, kytestore::logging::Fields{header.unique_id},
          "chunk_create_cleanup_failed chunk=%llu blob=%llu close_rc=%d", (unsigned long long)id.id,
          (unsigned long long)blob_id, close_rc);
      return result;
    }
    opened.blob = nullptr;
  }
  // This operation still exclusively owns the unpublished spdk blob.
  Impl::Completion removed(&p);
  spdk_bs_delete_blob(p.bs, blob_id, Impl::Completion::Done, &removed);
  if (const int delete_rc = removed.Wait()) {
    LOG(ERROR, kytestore::logging::Fields{header.unique_id},
        "chunk_create_cleanup_failed chunk=%llu blob=%llu delete_rc=%d", (unsigned long long)id.id,
        (unsigned long long)blob_id, delete_rc);
  } else {
    locator.blob_id = SPDK_BLOBID_INVALID;
    const auto synced = p.Flush();
    if (!synced.ok())
      LOG(ERROR, kytestore::logging::Fields{header.unique_id},
          "chunk_create_cleanup_failed chunk=%llu blob=%llu flush=%s", (unsigned long long)id.id,
          (unsigned long long)blob_id, kytestore::client::CodeName(synced.code));
  }
  return result;
} catch (const MetadataBudget::Limit&) {
  return {Code::kMetadataLimitExceeded, {}};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
}
Result PhotonSpdkChunkFS::ReadPage(ChunkObjectKey id, uint64_t index, Page& page, IoTrace* trace) {
  return impl_->Transfer(id, index, &page, 1, false, trace, {}, true);
}
Result PhotonSpdkChunkFS::WritePage(ChunkObjectKey id, uint64_t index, const Page& page, IoTrace* trace) {
  return impl_->Transfer(id, index, const_cast<Page*>(&page), 1, true, trace, {}, true);
}
std::size_t PhotonSpdkChunkFS::BatchPages() const { return impl_->options.batch_pages; }
uint64_t PhotonSpdkChunkFS::LogicalCapacity() const { return SpdkOptionsValidator::LogicalCapacity(impl_->options); }
Result PhotonSpdkChunkFS::EnsureLength(ChunkObjectKey id, uint64_t length) {
  auto& p = *impl_;
  if (length > ChunkFormat::kMaxCapacity + KYTESTORE_IO_HARD_LIMIT)
    return {Code::kLengthOverflow, "unaddressable spdk blob length"};
  const uint64_t required = p.ClustersFor(length);
  const auto found = p.records.find(id);
  if (found == p.records.end()) return {Code::kNotFound, "no spdk blob mapping for write"};
  if (found->second.operation && found->second.operation->ChangesMapping())
    return {Code::kBusy, "spdk blob mapping is changing"};
  if (!found->second.Usable()) return {Code::kNotFound, "spdk blob mapping missing or ambiguous"};
  if (required <= found->second.clusters && !found->second.resize_needs_sync) return {};
  Impl::BlobPin pin;
  auto result = p.Open(id, pin);
  if (!result.ok()) return result;
  auto& record = p.records.at(id);
  // A failed metadata sync can leave an in-memory resize. Retry the barrier
  // before using those extents or treating their last page as the new footer.
  if (required > spdk_bs_total_data_cluster_count(p.bs))
    return {Code::kNoSpace, "write exceeds the Blobstore data area"};
  if (required > spdk_blob_get_num_clusters(pin.get())) {
    result = p.blobs.Grow(pin, Impl::EstimateHandleBytes(required),
                          [&p](auto key, auto* blob) { return p.EvictHandle(key, blob); });
    if (!result.ok()) {
      result.data_io_not_started = true;
      return result;
    }
    Impl::Completion resize(&p);
    spdk_blob_resize(pin.get(), required, Impl::Completion::Done, &resize);
    const int rc = resize.Wait();
    const auto actual = spdk_blob_get_num_clusters(pin.get());
    // An eviction can close and reopen this handle before a failed metadata barrier is retried.
    // Charge the observed geometry on reopen and retain the outstanding barrier independently.
    if (record.clusters != actual) {
      record.clusters = actual;
      record.resize_needs_sync = true;
    }
    if (rc) return SpdkRuntime::Error("grow spdk blob for chunk", rc);
  }
  return p.PersistGeometry(pin.get(), record);
}
Result PhotonSpdkChunkFS::AcquirePages(size_t count, PageBuffer& output, IoTrace* trace) {
  return impl_->Acquire(count, output, trace);
}
Result PhotonSpdkChunkFS::AcquireBuffer(uint64_t offset, size_t length, ChunkBuffer& output, IoTrace* trace) {
  return impl_->AcquireBuffer(offset, length, output, trace);
}
Result PhotonSpdkChunkFS::ReadPages(ChunkObjectKey id, uint64_t index, std::span<Page> pages, IoTrace* trace,
                                    IoDeadline deadline) {
  return impl_->Transfer(id, index, pages.data(), pages.size(), false, trace, deadline, true);
}
Result PhotonSpdkChunkFS::ReadPageSlice(ChunkObjectKey id, uint64_t index, std::span<Page> block, size_t skip,
                                        IoTrace* trace, IoDeadline deadline) {
  if (skip >= block.size()) return {Code::kInvalidArgument, "empty DMA slice"};
  return impl_->Transfer(id, index, block.data() + skip, block.size() - skip, false, trace, deadline, true, skip);
}
Result PhotonSpdkChunkFS::WritePages(ChunkObjectKey id, uint64_t index, std::span<const Page> pages, IoTrace* trace,
                                     IoDeadline deadline) {
  return impl_->Transfer(id, index, const_cast<Page*>(pages.data()), pages.size(), true, trace, deadline, true);
}
Result PhotonSpdkChunkFS::SyncData(ChunkObjectKey id) {
  KYTE_FAULT_RETURN("chunk.sync_data");
  auto& p = *impl_;
  if (p.options.device == SpdkChunkOptions::Device::Malloc)
    return {Code::kUnsupported, "volatile SPDK memory device has no persistence barrier"};
  Impl::BlobPin pin;
  auto result = p.Open(id, pin);
  if (!result.ok()) return result;
  Impl::Completion sync(&p);
  spdk_blob_sync_md(pin.get(), Impl::Completion::Done, &sync);
  if (const int rc = sync.Wait()) return SpdkRuntime::Error("sync spdk blob metadata", rc);
  return p.Flush();
}
Result PhotonSpdkChunkFS::SyncCreated(ChunkObjectKey id) {
  auto& p = *impl_;
  auto result = p.Available();
  if (!result.ok()) return result;
  const auto found = p.records.find(id);
  if (found != p.records.end() && found->second.operation && found->second.operation->ChangesMapping())
    return {Code::kBusy, "spdk blob mapping is changing"};
  if (found == p.records.end() || !found->second.Usable()) return {Code::kNotFound, "spdk blob missing"};
  return p.Flush();
}
Result PhotonSpdkChunkFS::Seal(ChunkObjectKey id, uint64_t length, uint64_t seal_time, uint64_t unique_id) {
  kytestore::tracing::StageTimer device(IoStage::StorageMeta);
  auto& p = *impl_;
  auto result = p.Available();
  if (!result.ok()) return result;
  Impl::BlobPin pin;
  result = p.Open(id, pin);
  if (!result.ok()) return result;
  auto& record = p.records.at(id);
  if (record.resize_needs_sync || spdk_blob_get_num_clusters(pin.get()) != record.clusters) {
    result = p.PersistGeometry(pin.get(), record);
    if (!result.ok()) {
      result.data_io_not_started = true;
      return result;
    }
  }
  const auto pages = record.clusters * spdk_bs_get_cluster_size(p.bs) / kPageBytes;
  if (pages < 2 || length > (pages - 2) * kPayloadBytes) return {Code::kOutOfRange, "sealed length exceeds spdk blob"};
  if (unique_id != record.unique_id) return {Code::kCorruption, "seal instance mismatch"};
  Page footer = ChunkFormat::MakeFooter(id.id, unique_id, length, seal_time);
  result = p.Transfer(id, pages - 1, &footer, 1, true);
  if (!result.ok()) return result;
  // Data and footer precede the durable Seal journal entry. Append has no flush.
  return p.Flush();
}
Result PhotonSpdkChunkFS::Delete(ChunkObjectKey id) {
  kytestore::tracing::StageTimer device(IoStage::StorageMeta);
  KYTE_FAULT_RETURN("spdk.delete");
  auto& p = *impl_;
  auto result = p.Available();
  if (!result.ok()) return result;
  const auto found = p.records.find(id);
  if (found == p.records.end()) {
    if (p.unindexed_blobs)
      return {Code::kCorruption, "unidentified spdk blob prevents confirming physical reclamation"};
    return {};
  }
  auto& locator = found->second;
  if (locator.operation) return {Code::kBusy, "spdk blob metadata operation in progress"};
  {
    SpdkBlobOperation deleting(locator, SpdkBlobOperation::Kind::Delete, p.metadata_operations);
    if (!locator.delete_needs_flush) {
      if (!locator.Usable()) return {Code::kCorruption, "ambiguous spdk blob mapping"};
      result = p.blobs.Erase(id, [&p](ChunkObjectKey, auto* blob) { return p.CloseCached(blob); });
      if (!result.ok()) return result;
      Impl::Completion removed(&p);
      spdk_bs_delete_blob(p.bs, locator.blob_id, Impl::Completion::Done, &removed);
      const int rc = removed.Wait();
      if (rc) return SpdkRuntime::Error("delete spdk blob", rc);
      locator.blob_id = SPDK_BLOBID_INVALID;
      locator.delete_needs_flush = true;
    }
    KYTE_FAULT_RETURN("spdk.delete_flush");
    result = p.Flush();
    if (!result.ok()) return result;
  }
  p.RemoveLocator(found);
  return {};
}
Result PhotonSpdkChunkFS::TrimClusters(ChunkObjectKey id, std::span<const DiscardedPages> pages) {
  kytestore::tracing::StageTimer device(IoStage::StorageMeta);
  static_assert(RuntimeDefaults::kSpdkClusterBytes == kytestore::protocol::kReclaimClusterBytes);
  auto& p = *impl_;
  Impl::BlobPin pin;
  auto result = p.Open(id, pin);
  if (!result.ok()) return result;
  auto* blob = pin.get();
  const uint64_t cluster = spdk_bs_get_cluster_size(p.bs);
  if (cluster != RuntimeDefaults::kSpdkClusterBytes || !p.io_unit || cluster % p.io_unit ||
      !spdk_blob_is_thin_provisioned(blob))
    return {Code::kUnsupported, "cluster release requires a matching thin Blobstore"};
  const uint64_t capacity = spdk_blob_get_num_clusters(blob) * cluster;
  const auto physical_pages = capacity / kPageBytes;
  if (physical_pages < 2) return {Code::kInvalidArgument, "missing cluster release boundaries"};
  result = ValidateTrimPages(pages, physical_pages - 1, physical_pages - 2, true);
  if (!result.ok()) return result;

  // The Blobstore updates one whole mapping at a time. Keep the handle pinned
  // and verify each completion before submitting the next cluster on this RTC.
  const auto units = cluster / p.io_unit;
  const auto unmap = [&](uint64_t pos) -> Result {
    KYTE_FAULT_RETURN("spdk.cluster_unmap");
    Impl::Completion done(&p);
    spdk_blob_io_unmap(blob, p.channel, pos, units, Impl::Completion::Done, &done);
    if (const int rc = done.Wait()) return UnknownMutation(SpdkRuntime::Error("unmap discarded cluster", rc));
    if (spdk_blob_get_next_allocated_io_unit(blob, pos) == pos)
      return {Code::kBusy, "cluster mapping still present after unmap"};
    p.resources.unmapped_bytes += cluster;
    return {};
  };
  bool changed = false;
  for (const auto [first, count] : pages) {
    const auto begin = (first + 1) * kPageBytes / p.io_unit;
    const auto limit = begin + count * kPageBytes / p.io_unit;
    for (auto pos = begin; pos < limit; pos += units) {
      if (spdk_blob_get_next_allocated_io_unit(blob, pos) != pos) continue;
      result = unmap(pos);
      if (!result.ok()) return changed ? UnknownMutation(std::move(result)) : result;
      changed = true;
    }
  }
  // A previous caller may have lost the flush result. Even a no-op replay must
  // complete the device barrier before acknowledging a durable batch to MS.
  result = p.Flush();
  return result.ok() ? result : UnknownMutation(std::move(result));
}
Result PhotonSpdkChunkFS::Trim(ChunkObjectKey id, uint64_t offset, uint64_t length) {
  kytestore::tracing::StageTimer device(IoStage::StorageMeta);
  KYTE_FAULT_RETURN("spdk.trim");
  auto& p = *impl_;
  Impl::BlobPin pin;
  auto result = p.Open(id, pin);
  if (!result.ok()) return result;
  const uint64_t capacity = spdk_blob_get_num_clusters(pin.get()) * spdk_bs_get_cluster_size(p.bs);
  if (capacity < 2 * kPageBytes || !length || offset % kPageBytes || length % kPageBytes ||
      offset > capacity - 2 * kPageBytes || length > capacity - 2 * kPageBytes - offset)
    return {Code::kInvalidArgument, "invalid SPDK discard range"};
  const uint64_t first = (kPageBytes + offset) / p.io_unit, limit = first + length / p.io_unit;
  // A thin replacement already reads zeroes in its holes. Writing zeroes to
  // those holes would allocate new clusters on an otherwise idempotent Trim.
  for (uint64_t cursor = first; cursor < limit;) {
    const auto [begin, end] = Impl::NextAllocatedExtent(pin.get(), cursor, limit);
    if (begin == limit) break;
    Impl::Completion zeroed(&p);
    spdk_blob_io_write_zeroes(pin.get(), p.channel, begin, end - begin, Impl::Completion::Done, &zeroed);
    if (const int rc = zeroed.Wait()) return UnknownMutation(SpdkRuntime::Error("zero discarded range", rc));
    cursor = end;
  }
  result = p.Flush();
  return result.ok() ? result : UnknownMutation(std::move(result));
}
Result PhotonSpdkChunkFS::AuditMappings(MemoryLocalKV& directory, const std::atomic<bool>& stopping,
                                        BlobAuditStats& published) {
  auto& p = *impl_;
  auto result = p.Available();
  if (!result.ok()) return result;
  BlobAuditStats audit;
  audit.invalid = p.unindexed_blobs;
  constexpr size_t batch_size = 256;
  const auto last = p.records.empty() ? ChunkObjectKey{} : p.records.rbegin()->first;
  std::optional<ChunkObjectKey> after;
  for (;;) {
    if (stopping.load(std::memory_order_relaxed)) return {};
    const auto start = kytestore::SystemUtil::MonotonicMicros();
    auto it = after ? p.records.upper_bound(*after) : p.records.begin();
    for (size_t n = 0; n < batch_size && it != p.records.end() && it->first <= last; ++n, ++it) {
      const auto& [id, locator] = *it;
      after = id;
      ++audit.locators;
      if (locator.operation || locator.delete_needs_flush) {
        ++audit.skipped;
        continue;
      }
      if (locator.duplicate)
        ++audit.duplicates;
      else if (!locator.Usable())
        ++audit.invalid;
      ChunkState state;
      result = directory.Get(id.id, state);
      if (result.code == Code::kBusy) {
        ++audit.skipped;
        continue;
      }  // Reserved Create awaiting journal publication.
      if (!result.ok() && result.code != Code::kNotFound) return result;
      if (result.code == Code::kNotFound) {
        ++audit.orphans;
        LOG_EVERY_N_SECONDS(WARNING, 30, kytestore::logging::Fields{locator.unique_id},
                            "blob_audit_orphan chunk=%llu blob=%llu", (unsigned long long)id.id,
                            (unsigned long long)locator.blob_id);
      }
    }
    audit.max_batch_us = std::max(audit.max_batch_us, kytestore::SystemUtil::MonotonicMicros() - start);
    if (it == p.records.end() || it->first > last) break;
    photon::thread_usleep(100);  // Resume by key; a foreground operation may erase the old iterator.
  }
  std::vector<KVRecord> batch;
  size_t cursor = 0;
  const auto limit = directory.SnapshotLimit();
  while (cursor < limit) {
    if (stopping.load(std::memory_order_relaxed)) return {};
    const auto start = kytestore::SystemUtil::MonotonicMicros();
    result = directory.CopyBatch(cursor, limit, batch_size, batch);
    if (!result.ok()) return result;
    for (const auto& record : batch) {
      ++audit.records;
      if (record.state.status != ChunkStatus::LogicalDeleted && !p.records.contains(record.state.Object(record.id))) {
        ++audit.missing;
        LOG_EVERY_N_SECONDS(WARNING, 30, kytestore::logging::Fields{record.state.unique_id},
                            "blob_audit_missing chunk=%llu lifecycle_chunk_journal_sn=%llu",
                            (unsigned long long)record.id, (unsigned long long)record.state.chunk_journal_sn);
      }
    }
    audit.max_batch_us = std::max(audit.max_batch_us, kytestore::SystemUtil::MonotonicMicros() - start);
    if (cursor < limit) photon::thread_usleep(100);
  }
  audit.passes = published.passes + 1;
  published = audit;
  return {};
}
Result PhotonSpdkChunkFS::Recover(MemoryLocalKV& directory, RecoveryStats& stats) {
  auto& p = *impl_;
  auto result = p.Available();
  if (!result.ok()) return result;
  if (p.recovered || p.pending) return {Code::kConflict, "recovery requires startup"};
  p.recovered = true;
  for (const auto& [key, locator] : p.records) {
    if (!locator.Usable()) continue;
    result = DiscoverRepairObject(directory, key);
    if (!result.ok()) return result;
  }
  return ChunkRecovery::Scan(*this, directory, stats,
                             std::min(p.options.max_inflight_io, p.options.handles.max_open_handles));
}
Result PhotonSpdkChunkFS::VerifyGarbage(ChunkObjectKey key, bool empty_create) {
  auto& p = *impl_;
  const auto it = p.records.find(key);
  if (it == p.records.end()) return {};
  if (key.generation && key.generation != it->second.unique_id)
    return {Code::kConflict, "retired spdk blob identity mismatch"};
  // The native delete already completed. Delete() will retry just its durability
  // barrier and release this locator. There is no longer a blob ID to inspect.
  if (it->second.delete_needs_flush) return {};
  if (!it->second.Usable() || (empty_create && p.unindexed_blobs))
    return {Code::kConflict, "ambiguous spdk blob inventory"};
  if (!empty_create) return {};  // The validated mapping xattr identifies the retired physical object.
  Impl::BlobPin pin;
  auto result = p.Open(key, pin);
  if (!result.ok()) return result;
  Page page;
  result = p.Transfer(key, 0, &page, 1, false);
  if (!result.ok()) return result;
  ChunkHeader header;
  const auto disk_clusters = spdk_bs_total_data_cluster_count(p.bs);
  if (ChunkHeader::Decode(page, header)) {
    if (header.id != key.id || header.unique_id != it->second.unique_id ||
        header.options.preallocate == it->second.thin)
      return {Code::kConflict, "spdk blob mapping and create header disagree"};
    const auto clusters = p.ClustersFor(header.options.capacity);
    if (it->second.clusters != (it->second.thin ? std::min(clusters, disk_clusters) : clusters))
      return {Code::kConflict, "spdk blob differs from initial create geometry"};
  } else if (!ChunkFormat::ZeroPage(page) || it->second.clusters > disk_clusters) {
    return {Code::kConflict, "unreferenced spdk blob has an invalid create header or geometry"};
  }
  // Create can persist the mapping before writing the header. An all-zero header is safe to retire only
  // after checking every allocated data and footer page below. Any nonzero undecodable header stays on disk.
  const uint64_t pages = it->second.clusters * spdk_bs_get_cluster_size(p.bs) / kPageBytes,
                 units = kPageBytes / p.io_unit;
  PageBuffer batch;
  result = p.Acquire(std::min<uint64_t>(p.options.batch_pages, pages), batch);
  if (!result.ok()) return result;
  for (uint64_t next = 1; next < pages;) {
    const auto allocated = spdk_blob_get_next_allocated_io_unit(pin.get(), next * units);
    if (allocated == UINT64_MAX) break;
    next = allocated / units;
    const auto count = std::min<uint64_t>(batch.count, pages - next);
    result = p.Transfer(key, next, batch.data, count, false);
    if (!result.ok()) return result;
    for (const auto& data : batch.pages().first(count))
      if (!ChunkFormat::ZeroPage(data)) return {Code::kConflict, "unreferenced spdk blob contains data or a footer"};
    next += count;
    photon::thread_yield();
  }
  return {};
}
Result PhotonSpdkChunkFS::InspectForRecovery(uint64_t id, ChunkState& state, RecoveryStats& stats, bool& retryable,
                                             ChunkInspection mode) {
  auto& p = *impl_;
  return p.inspections.Run(*this, id, state, stats, retryable, mode, recovery_io_timeout_us_,
                           std::min(p.options.max_inflight_io, p.options.handles.max_open_handles));
}
Result PhotonSpdkChunkFS::InspectChunk(uint64_t id, ChunkState& state, RecoveryStats& stats, bool& retryable_io,
                                       ChunkInspection mode) {
  auto& p = *impl_;
  retryable_io = false;
  if (state.NeedsReclaim()) return {};
  const auto key = state.Object(id);
  const auto locator = p.records.find(key);
  const bool options_valid = ChunkFormat::ValidExtent(state.options.capacity, state.length);
  const bool geometry_valid =
      options_valid && locator != p.records.end() && locator->second.Usable() &&
      locator->second.unique_id == state.unique_id && locator->second.thin == !state.options.preallocate &&
      locator->second.clusters >=
          std::min(p.ClustersFor(state.options.capacity), spdk_bs_total_data_cluster_count(p.bs)) &&
      locator->second.clusters <= p.ClustersFor(state.options.capacity + KYTESTORE_IO_HARD_LIMIT);
  Impl::BlobPin pin;
  bool opening_target = false;
  auto result = p.Open(key, pin, {}, &opening_target);
  if (!result.ok() && result.code != Code::kNotFound) {
    retryable_io = (opening_target || result.failed_eviction.has_value()) && ChunkFS::IsDeviceIoError(result.code);
    return result;
  }
  bool valid = result.ok();
  uint64_t pages = valid ? spdk_blob_get_num_clusters(pin.get()) * spdk_bs_get_cluster_size(p.bs) / kPageBytes : 0;
  if (!valid) ++stats.missing_files;
  valid = valid && geometry_valid && pages >= 3;
  if (valid) {
    if (!stats.BeginIo("header")) return {Code::kIoTimeout, "inspection detached"};
    Page header;
    result = p.Transfer(state.Object(id), 0, &header, 1, false);
    ++stats.pages;
    if (!result.ok()) {
      retryable_io = ChunkFS::IsDeviceIoError(result.code);
      return result;
    }
    valid = ChunkRecovery::VerifyHeader(header, id, state, stats);
  }
  const bool trusted_extent = valid && state.length <= (pages - 2) * kPayloadBytes;
  if (valid && state.status == ChunkStatus::Sealed) {
    Page footer{};
    if (!stats.BeginIo("sealed_footer")) return {Code::kIoTimeout, "inspection detached"};
    result = p.Transfer(key, pages - 1, &footer, 1, false);
    ++stats.pages;
    if (!result.ok()) {
      retryable_io = ChunkFS::IsDeviceIoError(result.code);
      return result;
    }
    valid = state.length <= (pages - 2) * kPayloadBytes && ChunkFormat::FooterValid(footer, id, state);
  } else if (valid && state.status == ChunkStatus::Writable && mode == ChunkInspection::Recover) {
    result = p.RecoverWritable(id, pin.get(), pages, state, stats, valid, retryable_io);
    if (!result.ok()) return result;
  } else
    valid =
        trusted_extent && (state.status.phase == ChunkPhase::Frozen || state.status == ChunkStatus::BrokenReadOnly ||
                           (mode == ChunkInspection::Scrub && state.status == ChunkStatus::Writable));
  ChunkRecovery::FinishInspection(id, state, stats, valid, trusted_extent);
  return {};
}
void PhotonSpdkChunkFS::SetIdlePollUs(uint32_t us) {
  impl_->options.idle_poll_us = us;
  impl_->Wake();
}
Result PhotonSpdkChunkFS::GetDiskAllocation(DiskAllocationSpace& space) const {
  auto* bs = impl_->bs;
  if (!bs) return {Code::kUnavailable, "spdk blobstore capacity unavailable"};
  space = {spdk_bs_total_data_cluster_count(bs), spdk_bs_free_cluster_count(bs), spdk_bs_get_cluster_size(bs)};
  return {};
}
std::optional<uint64_t> PhotonSpdkChunkFS::PhysicalUsedBytes() const {
  DiskAllocationSpace space;
  if (!GetDiskAllocation(space).ok()) return {};
  return (space.total_units - space.free_units) * space.unit_bytes;
}
IoResourceMetrics PhotonSpdkChunkFS::GetIoResources() const {
  if (!impl_->Owner().ok()) std::terminate();
  auto result = impl_->resources;
  result.queue_coverage = IoResourceMetrics::QueueCoverage::Spdk;
  result.handles = impl_->blobs.metrics();
  result.dma_capacity = impl_->options.max_inflight_io;
  result.io_pending = impl_->data_pending.Snapshot();
  result.io_resume = impl_->data_resume.Snapshot();
  result.io_wait = impl_->io_waiters.Snapshot();
  if (impl_->pool) {
    const auto s = impl_->pool->stats();
    result.dma_live = s.live;
    result.dma_waits = s.waits;
    result.dma_wait = impl_->pool->WaitQueue();
  }
  if (impl_->request_pool) {
    const auto& pool = *impl_->request_pool;
    const auto s = pool.stats();
    result.request_dma_bytes = s.live * pool.block_bytes();
    result.request_dma_peak_bytes = s.peak * pool.block_bytes();
    result.request_dma_capacity_bytes = pool.capacity() * pool.block_bytes();
    result.request_dma_resident_bytes = pool.resident_bytes();
    result.request_dma_rejected = s.rejected;
  }
  return result;
}
SpdkIoStats PhotonSpdkChunkFS::stats() const {
  auto result = impl_->io_stats;
  if (impl_->pool) {
    const auto s = impl_->pool->stats();
    result.dma_allocations = s.allocations;
    result.dma_acquisitions = s.acquisitions;
    result.dma_waits = s.waits;
    result.dma_peak = s.peak;
  }
  return result;
}
const std::vector<RtcEvent>& PhotonSpdkChunkFS::CaptureRtcEvents() { return impl_->events.Start(); }
}  // namespace kyte::v2::local
