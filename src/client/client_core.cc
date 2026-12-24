#include "client/client_core.h"

#include <arpa/inet.h>
#include <photon/io/fd-events.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <sys/eventfd.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <thread>
#include <unordered_map>
#include <vector>

#include "chunk_rpc_queue.h"
#include "chunkserver_route.h"
#include "client/chunkserver_client.h"
#include "client/rpc/dispatch.h"
#include "common/append_dispatch_probe.h"
#include "common/fault_injection.h"
#include "common/photon_log.h"
#include "cooperative_condition.h"
#include "kytestore/c/client.h"
#include "protocol/chunk_pages.h"
#include "protocol/multi_read_chunk.h"
#include "sdk_io_slots.h"
#include "transport/photon_request_context.h"

namespace kytestore::client {
using Clock = std::chrono::steady_clock;
using Operation = ClientOperation;
class ClientCoreUtil {
 public:
  static uint64_t& CallerDeadline() {
    if (auto* task = kytestore_io_current()) return task->client_deadline_us;
    static thread_local uint64_t deadline = 0;
    return deadline;
  }
  static ChunkServerRoute::Deadline Deadline(uint64_t configured) {
    const auto end = CallerDeadline();
    return ChunkServerRoute::Deadline::Until(end ? end : UINT64_MAX).Capped(configured);
  }
  static constexpr uint64_t kBatchTarget = KYTESTORE_APPEND_BATCH_TARGET;
  static bool Mutates(Operation op) { return op != Operation::Read && op != Operation::Info; }
  static Result Validate(const ClientOptions& options, bool elastic) {
    if ((options.port || options.rdma_port || !options.resolve_target) &&
        !ChunkServerRoute::ValidEndpoint({options.host, options.port, options.rdma_port}))
      return {Code::kInvalidArgument, "numeric IPv4 endpoint required without a target resolver"};
    if ((!options.target.Empty() || options.resolve_target) && !options.target.Valid())
      return {Code::kInvalidArgument, "a resolved target requires both node_id and disk_id"};
    if (!options.target_refresh_failures || options.target_refresh_failures > ClientOptions::kMaxTargetRefreshFailures)
      return {Code::kInvalidArgument, "invalid target refresh failure threshold"};
    if (!options.timeout_us || options.timeout_us > ClientOptions::kMaxTimeoutUs || !options.max_inflight_requests ||
        options.max_inflight_requests > ClientOptions::kMaxInflightRequests ||
        options.max_inflight_bytes < PayloadReservation(0) ||
        options.metrics_sample_every > ClientOptions::kMaxMetricsSampleEvery || !options.max_connections ||
        (!elastic && options.max_connections > ClientOptions::kMaxConnections) || !options.max_append_batch ||
        options.max_append_batch > ClientOptions::kMaxAppendBatch)
      return {Code::kInvalidArgument, "invalid timeout, connection, batch or queue limits"};
    return {};
  }
  static Result Normalize(Result result) { return NormalizeTransport(std::move(result)); }
};
struct ClientCore::Impl : ClientCoreUtil {
  struct ReadDestination {
    ReadDestination(void* data = nullptr) : data(data) {}
    explicit ReadDestination(std::span<const iovec> buffers) : vectors(buffers) {}
    explicit ReadDestination(std::span<kytestore_chunk_read_range_t> ranges) : sparse(ranges) {}
    std::span<kytestore_chunk_read_range_t> sparse;  // Preplanned ranges borrowed until the lane completes.
    void* data = nullptr;            // Contiguous caller storage, including storage granted after admission.
    std::span<const iovec> vectors;  // Alternatively, ordered segments borrowed through synchronous completion.
  };
  struct Request {
    Operation operation;                             // Requested Chunk operation.
    uint64_t id;                                     // Logical Chunk ID.
    uint64_t offset;                                 // Requested Chunk byte offset.
    uint64_t length;                                 // Requested payload length in bytes.
    uint64_t bytes;                                  // Bytes charged to admission.
    std::string_view input;                          // Borrowed input bytes for the request.
    Clock::time_point deadline;                      // Absolute deadline shared by its stages.
    ReadDestination read_output;                     // Destination retained until transport stops accessing it.
    ChunkInfo* info_output = nullptr;                // Caller output for Chunk metadata.
    uint64_t unique_id = 0;                          // Expected local physical incarnation.
    kytestore_seal_info_t* seal_info = nullptr;      // Optional output for seal observations.
    const ChunkFreezeToken* freeze_token = nullptr;  // Optional writer generation fence.
    uint64_t* assigned_offset = nullptr;             // Caller output for the actual append offset.
    kytestore_append_info_t* append_info = nullptr;  // Caller output for detailed append evidence.
    kytestore_trace_options_t trace_options{};       // Trace options supplied by the caller.
    Result result;                                   // Final status sent to the caller.
    CooperativeCondition completion;                 // Notifies a caller waiting on completion.
    bool started = false;                            // Transport work has started.
    bool done = false;                               // Result is ready for consumption.
    bool sampled = false;                            // Collect detailed stage timings for this request.
    uint64_t submitted_us = 0;                       // Submission timestamp in microseconds.
    uint64_t queued_us = 0;                          // Time the request entered the queue in microseconds.
    uint64_t selected_us = 0;                        // Time it was selected in microseconds.
    uint64_t completed_us = 0;                       // Time completion was recorded in microseconds.
    uint64_t queue_end_us = 0;                       // End of queue residence in microseconds.
    uint64_t bridge_us = 0;                          // Time attributed to the dispatch bridge in microseconds.
    uint64_t prepare_us = 0;                         // Time spent preparing the request in microseconds.
    ChunkRpcQueue<Request>::Link link{};             // Borrowed scheduling links valid while pending.
    std::span<const std::string_view>
        append_parts{};       // Segments of a single physical Append, borrowed through completion.
    uint64_t receipt_us = 0;  // Absolute monotonic end of the optional append receipt window.
  };
  struct Group {
    std::array<Request*, ClientOptions::kMaxAppendBatch> requests{};  // Requests coalesced into this dispatch.
    size_t count = 0;                                                 // Number of populated request pointers.
    bool batch_read = false;          // Each request owns a separate physical Chunk range.
    bool individual_results = false;  // Members have distinct per-request results.
    ClientGroupTrace trace;           // Timing measurements shared by this group.
    uint64_t selected_us = 0;         // Selection timestamp in microseconds.
    Request& first() const { return *requests[0]; }
  };
  struct Lane {
    Impl* parent;                         // ClientCore owning this lane.
    ChunkServerClient rpc;                // ChunkServer transport bound to the lane.
    photon::semaphore signal;             // Wakes the lane when work arrives.
    photon::join_handle* join = nullptr;  // Join handle for the lane coroutine.
    Group group;                          // Requests assigned to the current dispatch.
    std::optional<IoSlot> slot;           // SDK permit acquired by the disk owner and held through the physical RPC.
    uint64_t idle_until = 0;              // Monotonic microsecond deadline for closing this idle Blob SDK stream.
    uint64_t bound_generation = 0;        // Route generation used to bind this connection.
    bool busy = false;                    // Lane has an assigned request.
    bool retired = false;                 // Lane was removed from active routing.
    bool rebind = false;                  // Next use needs a new target binding.
    bool finish = false;                  // Lane has been asked to terminate.
    explicit Lane(Impl* p) : parent(p) {
      if (parent->Elastic()) rpc.TrackWorkerSockets(parent->pool->worker_sockets);
    }
    bool Start() {
      auto* thread = photon::thread_create(
          [](void* p) -> void* {
            static_cast<Lane*>(p)->Run();
            return nullptr;
          },
          this, KYTESTORE_DATA_CONNECTION_STACK_BYTES);
      if (!thread) return false;
      join = photon::thread_enable_join(thread);
      ++parent->live_lanes;
      if (parent->Elastic()) {
        if (parent->live_lanes == 1 && (!parent->placement.warm || parent->placement.warm->fetch_add(1) == 0))
          parent->pool->live_disks.fetch_add(1, std::memory_order_relaxed);
        parent->pool->live_lanes.fetch_add(1, std::memory_order_relaxed);
      }
      MarkIdle();
      return true;
    }
    void MarkIdle() {
      if (parent->pool && parent->pool->idle_us) idle_until = SystemUtil::MonotonicMicros() + parent->pool->idle_us;
    }
    void Stop() {
      finish = true;
      signal.signal(1);
    }
    void Join() {
      photon::thread_join(join);
      rpc.Close();
      bound_generation = 0;  // The next RPC must bind and verify the target again before sending.
      SetRetired(false);
      join = nullptr;
      finish = false;
      --parent->live_lanes;
      if (parent->Elastic()) {
        if (!parent->live_lanes && (!parent->placement.warm || parent->placement.warm->fetch_sub(1) == 1))
          parent->pool->live_disks.fetch_sub(1, std::memory_order_relaxed);
        parent->pool->live_lanes.fetch_sub(1, std::memory_order_relaxed);
      }
    }
    void SetRetired(bool value) {
      if (retired == value) return;
      std::lock_guard lock(parent->mutex);
      retired = value;
      if (value)
        ++parent->metrics.retired_channels;
      else
        --parent->metrics.retired_channels;
    }
    void Run() {
      for (;;) {
        while (signal.wait(1) != 0) photon::thread_yield();
        if (finish && !busy) return;
        if (group.trace.sampled) {
          *group.trace.Time(KYTESTORE_CLIENT_DISPATCH) = SystemUtil::MonotonicMicros() - group.selected_us;
        }
        Result result;
        bool mutation_issued = false;
        try {
          result = parent->Execute(*this, mutation_issued);
          // A short read can expire after selection, including during bind. Retry the still-live members
          // individually under this lane's existing permit.
          if (!result.ok() && group.count > 1 && !group.individual_results &&
              group.first().operation == Operation::Read && !Remaining(group))
            result = parent->ExecuteSeparately(*this, mutation_issued);
        } catch (const std::bad_alloc&) {
          result.code = mutation_issued ? Code::kOutcomeUnknown : Code::kOutOfMemory;
          rpc.Close();
          SetRetired(true);
        } catch (...) {
          result.code = mutation_issued ? Code::kOutcomeUnknown : Code::kInternal;
          rpc.Close();
          SetRetired(true);
        }
        slot.reset();
        // Capture the deadline before completion releases the caller's buffers.
        const auto left = rebind ? Remaining(group) : 0;
        const bool running = parent->Complete(*this, result);
        if (!rebind) continue;
        if (!parent->pool && running && left && (retired || bound_generation != parent->route.Generation())) {
          SetRetired(true);
          try {
            SetRetired(!parent->route.Connect(rpc, bound_generation, ChunkServerRoute::Deadline(left)).ok());
          } catch (...) {
            rpc.Close();
          }
        }
        rebind = false;
        photon::thread_interrupt(parent->dispatcher);
      }
    }
  };
  const ClientOptions options;              // Immutable bounds and transport configuration.
  ChunkServerRoute route;                   // Target routing and refresh state.
  std::mutex mutex;                         // Protects request queues and lane accounting.
  std::mutex shutdown_mutex;                // Serializes client shutdown.
  CooperativeCondition ready;               // Notifies the dispatcher of ready work.
  CooperativeCondition drained;             // Signals completion of a drain.
  ChunkRpcQueue<Request> queue;             // Requests awaiting selection.
  uint64_t inflight = 0;                    // Active request count.
  uint64_t inflight_bytes = 0;              // Bytes reserved for active requests.
  ClientStats counters;                     // Current and cumulative client counts.
  ClientMetricsSnapshot metrics{};          // Detailed per-operation measurements.
  uint64_t random = 0x510e527fade682d1ULL;  // Pseudo-random state used for sampling.
  bool Sample() noexcept {
    if (!options.metrics_sample_every) return false;
    random ^= random << 13;
    random ^= random >> 7;
    random ^= random << 17;
    return random % options.metrics_sample_every == 0;
  }
  // Request timestamps belong to caller-owned stack storage. Every access that
  // crosses the native/Photon bridge is protected by mutex.
  struct RequestObservation {
    Impl& self;        // ClientCore recording completion metrics.
    Request& request;  // Request whose outcome is being observed.
    ~RequestObservation() {
      const auto i = ClientMetrics::Index(request.operation);
      if (i >= ClientMetrics::kOperations.size()) return;
      auto& m = self.metrics.operations[i];
      ++m.completed;
      if (!request.result.ok()) ++m.failed;
      if (!request.sampled) return;
      ++m.sampled_requests;
      const auto now = SystemUtil::MonotonicMicros();
      ClientMetrics::Observe(m.request[KYTESTORE_CLIENT_BRIDGE_WAIT], request.bridge_us);
      ClientMetrics::Observe(m.request[KYTESTORE_CLIENT_PREPARE], request.prepare_us);
      if (request.queued_us)
        ClientMetrics::Observe(m.request[KYTESTORE_CLIENT_QUEUE_WAIT],
                               (request.queue_end_us ? request.queue_end_us : now) - request.queued_us);
      if (request.selected_us && request.completed_us)
        ClientMetrics::Observe(m.request[KYTESTORE_CLIENT_EXECUTE], request.completed_us - request.selected_us);
      if (request.completed_us)
        ClientMetrics::Observe(m.request[KYTESTORE_CLIENT_CALLER_RESUME], now - request.completed_us);
      ClientMetrics::Observe(m.request[KYTESTORE_CLIENT_TOTAL], now - request.submitted_us);
    }
  };
  static Result Failed(Request& r, Result result) {
    r.result.code = result.code;
    return result;
  }
  void EndQueued(Request& r, uint64_t now) noexcept {
    metrics.queued_bytes -= r.bytes;
    if (r.sampled) r.queue_end_us = now;
  }

  bool initialized = false;               // Owner runtime has initialized.
  bool stopping = false;                  // Shutdown has been requested.
  bool owner_failed = false;              // Runtime owner failed to initialize or run.
  Result initialization;                  // Status returned from startup.
  kytestore_rdma_qp_info_t opening_qp{};  // First lane's verified report, published once with initialization.
  std::thread worker;                     // Private I/O owner thread when used.
  kytestore_io_placement placement{UINT32_MAX, UINT32_MAX, nullptr};  // Stable until the last lane joins.
  kytestore_io_pool* pool = nullptr;                                  // Shared SDK I/O worker pool when supplied.
  bool owner_pending = false;                                         // Work is pending on the owner loop.
  kytestore_trace_options_t opening_trace{};                          // Trace context of a connection attempt.
  ChunkServerRoute::Deadline opening_deadline;                        // Deadline of a connection attempt.
  int wake_fd = -1;                                                   // Event descriptor waking the dispatcher.
  photon::thread* dispatcher = nullptr;      // Coroutine selecting and dispatching ready groups.
  std::vector<std::unique_ptr<Lane>> lanes;  // Owner-only below this boundary.
  size_t live_lanes = 0;                     // Allocated RPC fibers, including idle fibers eligible for reuse.
  uint64_t next_idle_check = 0;              // Earliest scheduled idle sweep in monotonic microseconds.
  explicit Impl(const ClientOptions& o) : options(o), route(o) {}
  ~Impl() {
    if (wake_fd >= 0) ::close(wake_fd);
  }
  void Notify() noexcept {
    if (wake_fd < 0) return;
    const uint64_t one = 1;
    ssize_t n;
    do {
      n = ::write(wake_fd, &one, sizeof(one));
    } while (n < 0 && errno == EINTR);
    // EAGAIN means the counter already contains a wakeup. It never loses work.
  }
  void PublishInitialization(Result result) {
    std::lock_guard guard(mutex);
    initialization = std::move(result);
    initialized = true;
    if (!initialization.ok()) stopping = true;
    ready.notify_all();
  }
  Result Start() {
    wake_fd = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (wake_fd < 0) return {IoCode(errno), "client eventfd creation failed"};
    opening_trace = tracing::Context::Options();
    opening_deadline = Deadline(options.timeout_us);
    if (pool) {
      owner_pending = true;
      const auto code = kytestore_io_post_on(
          pool, placement.worker, KYTESTORE_CLIENT_DISPATCH_STACK_BYTES,
          [](void* arg, bool started) {
            auto& self = *static_cast<Impl*>(arg);
            if (started)
              self.Run();
            else
              self.PublishInitialization({Code::kOutOfMemory, "disk dispatcher stack"});
            std::lock_guard guard(self.mutex);
            self.owner_pending = false;
            self.drained.notify_all();
          },
          this);
      if (code) {
        owner_pending = false;
        return {static_cast<Code>(code), "cannot schedule disk dispatcher"};
      }
    } else
      worker = std::thread(&Impl::Run, this);
    std::unique_lock lock(mutex);
    ready.wait(lock, [&] { return initialized; });
    return initialization;
  }
  static uint64_t Remaining(Clock::time_point deadline) {
    const auto us = std::chrono::ceil<std::chrono::microseconds>(deadline - Clock::now()).count();
    return us > 0 ? static_cast<uint64_t>(us) : 0;
  }
  static uint64_t Remaining(const Group& group) {
    auto deadline = group.first().deadline;
    for (size_t i = 1; i < group.count; ++i) deadline = std::min(deadline, group.requests[i]->deadline);
    return Remaining(deadline);
  }
  Result Execute(Lane& lane, bool& mutation_issued) {
    auto& first = lane.group.first();
    const auto& target = route.Target();
    tracing::Context context{target.node_id, target.disk_id, first.id, first.unique_id, first.trace_options};
    tracing::PhotonContextScope active(context);
    ClientStageScope prepare(&lane.group.trace, KYTESTORE_CLIENT_GROUP_PREPARE);
    KYTE_FAULT_DELAY("client.execute", photon::thread_usleep);
    // A CS can close its idle socket. Rebind before selecting the first payload transmission. Once issued,
    // Blob Append is never retried here, including when send fails before writing its first byte.
    if (lane.retired || lane.bound_generation != route.Generation() ||
        (pool && first.operation == Operation::Append && lane.rpc.NeedsAppendReconnect(first.id))) {
      auto connected =
          route.Connect(lane.rpc, lane.bound_generation, ChunkServerRoute::Deadline(Remaining(lane.group)));
      lane.SetRetired(!connected.ok());
      if (!connected.ok()) return connected;
    }
    const auto us = Remaining(lane.group);
    if (!us) return {Code::kDeadlineExceeded, "client deadline before send; not sent"};
    auto timed = lane.rpc.SetTimeout(us);
    if (!timed.ok()) return timed;
    auto result = Issue(lane, mutation_issued, prepare);
    const bool retry_read = !lane.group.individual_results && first.operation == Operation::Read &&
                            result.transport_failure && route.CanRetryReadOnTcp(lane.rpc);
    const bool unsent = (!pool || first.operation != Operation::Append) && result.transport_before_send;
    // Reads can overwrite a partial response after rebinding the same disk. Sent mutations keep their original result.
    if ((unsent || retry_read) && Remaining(lane.group)) {
      route.Observe(lane.bound_generation, result);
      lane.SetRetired(true);
      mutation_issued = false;
      auto connected =
          route.Connect(lane.rpc, lane.bound_generation, ChunkServerRoute::Deadline(Remaining(lane.group)));
      if (!connected.ok()) return connected;
      lane.SetRetired(false);
      const auto left = Remaining(lane.group);
      if (!left) return {Code::kDeadlineExceeded, "deadline before safe data retry"};
      timed = lane.rpc.SetTimeout(left);
      if (!timed.ok()) return timed;
      ClientStageScope retry_prepare(&lane.group.trace, KYTESTORE_CLIENT_GROUP_PREPARE);
      result = Issue(lane, mutation_issued, retry_prepare);
    }
    if (lane.group.first().operation == Operation::Delete && result.code == Code::kOutcomeUnknown)
      return ReconcileDelete(lane, std::move(result));
    if (lane.group.individual_results) return result;  // The batch or its fallback already reported to the route.
    if (route.Observe(lane.bound_generation, result)) lane.rebind = true;
    if (result.transport_failure) lane.SetRetired(true);
    return result;
  }
  Result ReconcileDelete(Lane& lane, Result unknown) {
    auto& group = lane.group;
    const auto& request = group.first();
    const auto observe = [&](const Result& result) {
      if (route.Observe(lane.bound_generation, result)) lane.rebind = true;
      if (result.transport_failure) lane.SetRetired(true);
    };
    observe(unknown);
    for (unsigned attempt = 0; attempt < ClientOptions::kDeleteReconcileRetries; ++attempt) {
      if (Remaining(group) <= ClientOptions::kTargetRetryBackoffUs) break;
      Result last;
      photon::thread_usleep(ClientOptions::kTargetRetryBackoffUs);
      if (lane.retired || lane.bound_generation != route.Generation()) {
        const auto remaining = Remaining(group);
        if (!remaining) return unknown;
        last = route.Connect(lane.rpc, lane.bound_generation, ChunkServerRoute::Deadline(remaining));
        lane.SetRetired(!last.ok());
        if (!last.ok()) {
          observe(last);
          continue;
        }
        lane.rebind = false;
      }
      const auto remaining = Remaining(group);
      if (!remaining) return unknown;
      last = lane.rpc.SetTimeout(remaining);
      if (last.ok()) last = Normalize(lane.rpc.Delete(request.id, request.unique_id));
      observe(last);
      if (last.ok() || last.code == Code::kNotFound) return {};
      if (last.code == Code::kConflict && !last.transport_failure) return last;
    }
    return unknown;
  }
  Result IssueTrim(Lane& lane, bool& mutation_issued) {
    const auto& request = lane.group.first();
    ChunkInfo info;
    auto result = Normalize(lane.rpc.GetInfo(request.id, info));
    if (!result.ok()) return result;
    if (info.disposition == ChunkStatus::LogicalDeleted) return {Code::kChunkDeleted, "deleted chunk"};
    if (info.unique_id != request.unique_id) return {Code::kConflict, "trim target unique_id changed"};
    if (info.disposition.health != ReplicaHealth::Healthy) return {Code::kChunkBroken, "trim target is damaged"};
    if (info.disposition != ChunkStatus::Sealed || (info.recovery_flags & kWriteRecoveryRequired))
      return {Code::kConflict, "discard requires a healthy sealed chunk"};

    protocol::DiscardedPages pages;
    result = protocol::DiscardedPages::FromBytes(request.offset, request.length, info.length, pages);
    if (!result.ok() || !pages.count) return result;
    const auto remaining = Remaining(lane.group);
    if (!remaining) return {Code::kDeadlineExceeded, "trim deadline before discard"};
    result = lane.rpc.SetTimeout(remaining);
    if (!result.ok()) return result;
    // A replacement after GetInfo must reject the UID on the actual mutation.
    mutation_issued = true;
    return Normalize(lane.rpc.Trim(request.id, request.unique_id, pages.first * protocol::kPayloadBytes,
                                   pages.count * protocol::kPayloadBytes));
  }
  Result IssueBatch(Lane& lane, bool& mutation_issued) {
    auto& group = lane.group;
    using Frame = wire::BatchReadFrame;
    std::array<Frame::Key, Frame::kMaxItems> keys;
    std::array<iovec, Frame::kMaxItems> single;
    std::array<kytestore_chunk_read_range_t, Frame::kMaxItems> ranges;
    for (size_t i = 0; i < group.count; ++i) {
      const auto& r = *group.requests[i];
      keys[i] = {r.id, r.unique_id};
      auto dst = r.read_output.vectors;
      if (dst.empty()) {
        single[i] = {r.read_output.data, size_t(r.length)};
        dst = {&single[i], 1};
      }
      ranges[i] = {r.offset, r.length, dst.data(), dst.size(), 0};
    }
    // A rebind can change either the capability or the mapping. Fall back to the original
    // independent reads on this permit. Never interpret disjoint items as a contiguous read.
    auto status = Normalize(
        lane.rpc.BatchRead(std::span(keys).first(group.count), std::span(ranges).first(group.count), &group.trace));
    if (status.code == Code::kConflict || status.code == Code::kUnsupported || status.code == Code::kRequestTooLarge)
      return ExecuteSeparately(lane, mutation_issued);
    if (status.ok()) {
      // A validated reply is one successful exchange, even when individual reads failed.
      route.Observe(lane.bound_generation, status);
      group.individual_results = true;
      for (size_t i = 0; i < group.count; ++i) group.requests[i]->result.code = static_cast<Code>(ranges[i].status);
    }
    return status;
  }
  Result Issue(Lane& lane, bool& mutation_issued, ClientStageScope& prepare) {
    auto& group = lane.group;
    auto& first = group.first();
    auto& rpc = lane.rpc;
    Result result;
    if (first.operation == Operation::Append) {
      std::array<std::string_view, ClientOptions::kMaxAppendBatch> parts{};
      auto wire_parts = first.append_parts;
      if (wire_parts.empty()) {
        for (size_t i = 0; i < group.count; ++i) parts[i] = group.requests[i]->input;
        wire_parts = {parts.data(), group.count};
      }
      {
        std::lock_guard lock(mutex);
        ++counters.append_rpcs;
        counters.coalesced_requests += group.count - 1;
      }
      prepare.Stop();
      mutation_issued = true;
      uint64_t assigned = UINT64_MAX;
      kytestore_append_info_t receipt{};
      uint64_t until = first.receipt_us;
      for (auto* r : std::span(group.requests).first(group.count)) until = std::min(until, r->receipt_us);
      result = Normalize(rpc.AppendV(first.id, first.unique_id, first.offset, wire_parts, &group.trace, group.count > 1,
                                     &assigned, &receipt, until));
      // A rejected aggregate has issued no write. Individual calls retain the
      // contract permitting one append to cross the soft capacity boundary.
      if (!pool && group.count > 1 && result.code == Code::kChunkCapacityExceeded)
        return ExecuteSeparately(lane, mutation_issued);
      for (size_t i = 0; i < group.count; ++i) {
        auto& request = *group.requests[i];
        if (request.append_info && receipt.server_replied) {
          *request.append_info = receipt;
          request.append_info->expect_offset = request.offset;
          request.append_info->request_length = request.length;
          request.append_info->assigned_offset = assigned;
        }
        if (result.ok()) {
          if (request.assigned_offset) *request.assigned_offset = assigned;
          assigned += request.length;
        }
      }
      return result;
    }
    prepare.Stop();
    mutation_issued = Mutates(first.operation);
    switch (first.operation) {
      case Operation::Trim:
        if (!first.input.empty()) {
          // MS already projected the cumulative byte map. CS validates the batch under
          // the local instance guard, avoiding a GetInfo RPC for each individual range.
          result = Normalize(rpc.TrimClusters(first.id, first.unique_id, first.input));
          break;
        }
        mutation_issued = false;
        return IssueTrim(lane, mutation_issued);
      case Operation::MarkReadOnly:
        result = Normalize(rpc.MarkReadOnly(first.id, first.length, first.offset));
        break;
      case Operation::Create: {
        ChunkCreateProfile options{first.offset};
        if (!options.SetFlags(first.length)) return {Code::kInvalidArgument, "invalid chunk creation flags"};
        options.creation_tag = first.unique_id;
        result = Normalize(rpc.Create(first.id, options, first.assigned_offset));
        break;
      }
      case Operation::Read:
        if (group.batch_read) return IssueBatch(lane, mutation_issued);
        if (!first.read_output.sparse.empty()) {
          result = Normalize(rpc.MultiReadChunk(first.id, first.unique_id, first.read_output.sparse, &group.trace));
          break;
        }
        if (group.count > 1) {
          std::array<iovec, ClientOptions::kMaxAppendBatch> segments;
          size_t count = 0;
          for (auto* r : std::span(group.requests).first(group.count)) {
            if (r->read_output.vectors.empty())
              segments[count++] = {r->read_output.data, size_t(r->length)};
            else
              for (auto segment : r->read_output.vectors) segments[count++] = segment;
          }
          result = Normalize(
              rpc.ReadIntoV(first.id, first.offset, std::span(segments).first(count), &group.trace, first.unique_id));
          if (!result.ok()) {
            if (result.transport_failure) lane.SetRetired(true);
            return ExecuteSeparately(lane, mutation_issued);
          }
          break;
        }
        result = first.read_output.vectors.empty()
                     ? Normalize(rpc.ReadInto(first.id, first.offset, first.length, first.read_output.data,
                                              &group.trace, first.unique_id))
                     : Normalize(rpc.ReadIntoV(first.id, first.offset, first.read_output.vectors, &group.trace,
                                               first.unique_id));
        break;
      case Operation::Info:
        result = Normalize(rpc.GetInfo(first.id, *first.info_output, first.unique_id));
        break;
      case Operation::Sync:
        result = Normalize(rpc.SyncChunk(first.id, first.unique_id, first.offset));
        break;
      case Operation::Freeze:
        result = Normalize(rpc.FreezeChunk(first.id, first.unique_id, *first.freeze_token, *first.info_output));
        break;
      case Operation::Seal:
        if (!first.input.empty()) {
          result = Normalize(rpc.SealBatch(first.id, first.offset, first.input, first.assigned_offset));
          break;
        }
        result = Normalize(
            rpc.Seal(first.id, *first.seal_info, first.freeze_token ? *first.freeze_token : ChunkFreezeToken{}));
        break;
      case Operation::Delete:
        result = Normalize(rpc.Delete(first.id, first.unique_id, first.offset != 0));
        break;
      default:
        return {Code::kInternal, "invalid scheduled operation"};
    }
    return result;
  }
  Result ExecuteSeparately(Lane& lane, bool& mutation_issued) {
    Group original = lane.group;
    original.individual_results = true;
    for (size_t i = 0; i < original.count; ++i) {
      lane.group = {};
      lane.group.requests[0] = original.requests[i];
      lane.group.count = 1;
      lane.group.trace = original.trace;
      bool issued = false;
      Result result;
      try {
        result = Execute(lane, issued);
      } catch (const std::bad_alloc&) {
        result.code = issued ? Code::kOutcomeUnknown : Code::kOutOfMemory;
        lane.rpc.Close();
        lane.SetRetired(true);
      } catch (...) {
        result.code = issued ? Code::kOutcomeUnknown : Code::kInternal;
        lane.rpc.Close();
        lane.SetRetired(true);
      }
      mutation_issued = mutation_issued || issued;
      original.requests[i]->result = std::move(result);
      original.trace = lane.group.trace;
    }
    lane.group = original;
    return {};
  }
  // The disk binding scopes the resource key. Only already queued reads can join, and only
  // after this lane owns an RPC slot. An isolated request bypasses this planner entirely.
  void GatherReads(Lane& lane, Clock::time_point now) {
    auto& group = lane.group;
    const auto& first = group.first();
    const auto* layout = lane.rpc.BatchRoute();
    if (!layout || lane.retired || route.Generation() != lane.bound_generation) return;
    using Frame = wire::BatchReadFrame;
    constexpr size_t limit = 8;
    auto owner = [&](const Request& r) { return layout->Owner(wire::Operation::Read, r.id); };
    rpc::Dispatch batch(owner(first), {rpc::Mode::Batch, limit, Frame::kMaxBytes, wire::MultiReadFrame::kMaxRanges}, 1);
    auto offer = [&](const Request& r) {
      if (r.operation != Operation::Read || !r.length || r.length > Frame::kMaxItemBytes || !r.unique_id ||
          !r.read_output.sparse.empty() || first.trace_options.trace_id != r.trace_options.trace_id ||
          first.trace_options.max_timeout_ms != r.trace_options.max_timeout_ms ||
          first.trace_options.force_log != r.trace_options.force_log)
        return false;
      return batch.Offer(owner(r), {size_t(r.length), std::max<size_t>(1, r.read_output.vectors.size())});
    };
    if (!offer(first)) return;
    group.count += queue.GatherReads(now, std::span(group.requests).subspan(1, limit - 1),
                                     [&](const Request& r) { return first.id != r.id && offer(r); });
    group.batch_read = group.count > 1;
  }
  // Both selection and completion hold the bridge mutex only for queue transfer.
  // No connection, socket wait or storage operation runs under this OS mutex.
  // A single hot disk can consume the full depth. With another warm target, leave one permit for its progress.
  // Already issued I/O retains its permit until completion. Call with mutex held on the disk owner.
  bool LeavePermitForPeer() const {
    return Elastic() && pool->depth > 1 && counters.active_channels >= placement.share &&
           pool->live_disks.load(std::memory_order_relaxed) > 1;
  }
  // Return false when no request can use any idle lane.
  bool Select(Lane& lane) {
    std::unique_lock lock(mutex);
    if (!queue.Size()) return false;
    auto reject = [&](Request& r, Code code) {
      const auto now = r.sampled ? SystemUtil::MonotonicMicros() : 0;
      EndQueued(r, now);
      if (r.sampled) r.completed_us = now;
      r.result.code = code;
      r.done = r.started = true;
      ++metrics.completing;
      r.completion.notify_one();
    };
    auto expire = [&](Request& r) {
      ++metrics.queue_expired;
      reject(r, Code::kDeadlineExceeded);
    };
    if (pool) {
      const auto* next = queue.Ready(Clock::now(), expire);
      if (!next || LeavePermitForPeer()) return false;
      // Only the disk owner assigns lanes. Leave requests in the queue while its idle lane waits for an
      // SDK permit. A caller can time out and release its Request while the mutex is unlocked.
      const auto deadline = next->deadline;
      KYTE_APPEND_PROBE(true, PermitIn, 0, 0, reinterpret_cast<uintptr_t>(this), counters.active_channels,
                        pool->active.load(std::memory_order_relaxed), queue.Size());
      lock.unlock();
      const auto remaining = Remaining(deadline);
      lane.slot.emplace(pool, remaining);
      KYTE_APPEND_PROBE(true, PermitOut, 0, 0, reinterpret_cast<uintptr_t>(this), 0,
                        pool->active.load(std::memory_order_relaxed), 0);
      if (!*lane.slot) {
        if (remaining && errno == ESHUTDOWN) throw std::runtime_error("client RPC permit wait shut down");
        lane.slot.reset();
        return true;  // Recheck deadlines and select any remaining work.
      }
      if (!lane.join) {
        // A warm lane may have finished during the permit wait. Reuse it before expanding the disk pool.
        if (std::any_of(lanes.begin(), lanes.end(), [](const auto& l) { return l->join && !l->busy && !l->rebind; })) {
          lane.slot.reset();
          return true;
        }
        lock.lock();
        const bool ready_to_send = queue.Ready(Clock::now(), expire) != nullptr;
        lock.unlock();
        if (!ready_to_send) {
          lane.slot.reset();
          return false;
        }
        if (!lane.Start()) {
          lane.slot.reset();
          if (live_lanes) return false;  // An active lane will wake the dispatcher and drain this disk's queue.
          lock.lock();
          if (auto* r = queue.Ready(Clock::now(), expire)) {
            queue.Cancel(*r);
            reject(*r, Code::kOutOfMemory);
          }
          return true;
        }
      }
      lock.lock();
      if (LeavePermitForPeer()) {
        lane.slot.reset();
        return false;
      }
    }
    const auto now = Clock::now();
    const auto now_us = std::chrono::duration_cast<std::chrono::microseconds>(now.time_since_epoch()).count();
    auto& group = lane.group;
    size_t segments = 0;
    auto compatible = [&](const Request& first, const Request& r, size_t total) {
      if (first.operation != r.operation || first.unique_id != r.unique_id || !first.length || !r.length ||
          total >= kBatchTarget || r.length > kBatchTarget - total ||
          r.trace_options.trace_id != first.trace_options.trace_id ||
          r.trace_options.max_timeout_ms != first.trace_options.max_timeout_ms ||
          r.trace_options.force_log != first.trace_options.force_log)
        return false;
      if (first.operation == Operation::Append)
        return first.append_parts.empty() && r.append_parts.empty() && (!pool || first.receipt_us == r.receipt_us);
      if (first.operation != Operation::Read || !first.unique_id || !first.read_output.sparse.empty() ||
          !r.read_output.sparse.empty())
        return false;
      if (!segments) segments = std::max<size_t>(1, first.read_output.vectors.size());
      const auto extra = std::max<size_t>(1, r.read_output.vectors.size());
      if (extra > group.requests.size() || segments > group.requests.size() - extra) return false;
      segments += extra;
      return true;
    };
    group.count = queue.Take(now, std::span(group.requests).first(options.max_append_batch), compatible, expire);
    if (!group.count) {
      lane.slot.reset();
      return false;
    }
    group.batch_read = false;
    if (group.count == 1 && queue.Size() && group.first().operation == Operation::Read) GatherReads(lane, now);
    auto* first = group.requests[0];
    group.trace = {};
    group.trace.sampled = first->sampled;
    group.individual_results = false;
    const auto selected_us = group.trace.sampled ? SystemUtil::MonotonicMicros() : 0;
    for (size_t i = 0; i < group.count; ++i) {
      auto& r = *group.requests[i];
      r.started = true;
      if (r.sampled) r.selected_us = selected_us ? selected_us : SystemUtil::MonotonicMicros();
      EndQueued(r, r.selected_us);
    }
    metrics.executing += group.count;
    const auto operation = ClientMetrics::Index(first->operation);
    if (operation < ClientMetrics::kOperations.size()) {
      ++metrics.operations[operation].groups;
      metrics.operations[operation].fragments += group.count;
    }
    if (group.trace.sampled) {
      group.selected_us = SystemUtil::MonotonicMicros();
      *group.trace.Time(KYTESTORE_CLIENT_SELECT) = group.selected_us - now_us;
    }
    lane.busy = true;
    ++counters.active_channels;
    KYTE_APPEND_PROBE(pool, Selected, first->operation == Operation::Append ? first->id : 0, first->offset,
                      reinterpret_cast<uintptr_t>(this), counters.active_channels,
                      pool->active.load(std::memory_order_relaxed), queue.Size());
    counters.peak_channels = std::max(counters.peak_channels, counters.active_channels);
    lane.signal.signal(1);
    return true;
  }
  bool Complete(Lane& lane, const Result& result) noexcept {
    std::lock_guard lock(mutex);
    const auto& group = lane.group;
    const auto operation = ClientMetrics::Index(group.first().operation);
    if (operation < ClientMetrics::kOperations.size() && group.trace.sampled) {
      auto& m = metrics.operations[operation];
      ++m.sampled_groups;
      for (size_t i = 0; i < group.trace.us.size(); ++i)
        if (group.trace.touched & (1u << i)) ClientMetrics::Observe(m.group[i], group.trace.us[i]);
    }
    metrics.executing -= group.count;
    if (Mutates(group.first().operation)) queue.FinishWrite(group.first().id);
    for (size_t i = 0; i < group.count; ++i) {
      auto* r = group.requests[i];
      if (!group.individual_results) {
        try {
          r->result = result;
        } catch (...) {
          r->result.code = result.code;
          r->result.message.clear();
        }
      }
      if (r->operation == Operation::Read && r->result.ok() && Clock::now() >= r->deadline)
        r->result.code = Code::kDeadlineExceeded;
      if (r->sampled) r->completed_us = SystemUtil::MonotonicMicros();
      ++metrics.completing;
      r->done = true;
      r->completion.notify_one();
    }
    lane.group.count = 0;
    lane.busy = false;
    lane.MarkIdle();
    --counters.active_channels;
    KYTE_APPEND_PROBE(pool, Released, 0, 0, reinterpret_cast<uintptr_t>(this), counters.active_channels,
                      pool->active.load(std::memory_order_relaxed), queue.Size());
    // New arrivals signal wake_fd. Only queued work can now use the released lane or writer.
    if (queue.Size()) photon::thread_interrupt(dispatcher);
    // Never access a caller-owned Request after unlocking.
    return !stopping;
  }
  uint32_t LaneLimit() const { return std::min(options.max_connections, options.max_inflight_requests); }
  bool Elastic() const { return pool && pool->idle_us; }
  void DispatchReady() {
    // A permit wait yields this coroutine. Revisit earlier lanes that may have completed during the pass.
    bool selected;
    do {
      selected = false;
      for (bool warm : {true, false}) {
        for (auto& lane : lanes) {
          if (bool(lane->join) != warm || lane->busy || lane->rebind) continue;
          if (!Select(*lane)) return;
          selected = true;
        }
      }
      // A disk with a large RPC allowance starts with a single lane. Expand its storage only for queued work.
      if (Elastic() && live_lanes == lanes.size() && lanes.size() < LaneLimit()) {
        {
          std::lock_guard guard(mutex);
          if (!queue.Size()) return;
        }
        lanes.emplace_back(std::make_unique<Lane>(this));
        if (!Select(*lanes.back())) return;
        selected = true;
      }
    } while (selected);
  }
  uint64_t IdleWait() {
    if (!pool || !pool->idle_us || !live_lanes) return UINT64_MAX;
    const auto now = SystemUtil::MonotonicMicros();
    if (now >= next_idle_check) {
      next_idle_check = now + pool->idle_us;
      bool joined = false;
      for (auto& lane : lanes) {
        if (!lane->join || lane->rebind) continue;
        if (lane->busy || lane->idle_until > now) {
          // An active RTC must not keep the other RTCs on this lane connected indefinitely.
          next_idle_check = std::min(next_idle_check, lane->rpc.ExpireIdleWorkers(now, pool->idle_us));
          if (!lane->busy) next_idle_check = std::min(next_idle_check, lane->idle_until);
          continue;
        }
        lane->Stop();
        lane->Join();
        pool->idle_closed.fetch_add(1, std::memory_order_relaxed);
        joined = true;
      }
      if (joined) {
        std::erase_if(lanes, [](const auto& lane) { return !lane->join; });
        return 0;  // Join can yield to a completion that makes an already queued request dispatchable.
      }
    }
    return next_idle_check - now;
  }
  void Pump() {
    dispatcher = photon::CURRENT;
    for (;;) {
      uint64_t counter;
      (void)::read(wake_fd, &counter, sizeof(counter));  // One read drains the eventfd counter.
      DispatchReady();
      {
        std::lock_guard lock(mutex);
        if (stopping && inflight == 0) return;
      }
      const auto wait = IdleWait();
      if (!wait) continue;
      const int rc = photon::wait_for_fd_readable(wake_fd, wait);
      if (rc < 0 && errno != EINTR && errno != ETIMEDOUT) throw std::runtime_error("client wakeup wait failed");
    }
  }
  void StopLanes() {
    for (auto& lane : lanes) {
      if (lane->join) lane->Stop();
    }
    for (auto& lane : lanes)
      if (lane->join) lane->Join();
    lanes.clear();
  }
  void FailQueued() noexcept {
    std::lock_guard lock(mutex);
    stopping = true;
    owner_failed = true;
    if (!initialized) {
      initialization.code = Code::kInternal;
      initialized = true;
      ready.notify_all();
    }
    queue.Drain([&](Request& request) {
      auto* r = &request;
      const auto now = r->sampled ? SystemUtil::MonotonicMicros() : 0;
      EndQueued(*r, now);
      if (r->sampled) r->completed_us = now;
      r->result.code = Code::kUnavailable;
      r->done = true;
      ++metrics.completing;
      r->completion.notify_one();
    });
    drained.notify_all();
  }
  void Run() {
    logging::PhotonLog::Install();
    if (!pool && photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) != 0) {
      PublishInitialization({Code::kInternal, "Photon client initialization failed"});
      return;
    }
    try {
      const uint32_t count = Elastic() ? 1 : LaneLimit();
      lanes.reserve(count);
      for (uint32_t i = 0; i < count; ++i) lanes.emplace_back(std::make_unique<Lane>(this));
      Result result;
      dispatcher = photon::CURRENT;
      // Bind the target under a physical RPC permit before allocating its first data-stream fiber.
      {
        tracing::Context opening{options.target.node_id, options.target.disk_id, 0, 0, opening_trace};
        tracing::PhotonContextScope scope(opening);
        IoSlot slot(pool, opening_deadline.Remaining());
        result = slot ? route.Connect(lanes[0]->rpc, lanes[0]->bound_generation, opening_deadline)
                      : ChunkServerRoute::Deadline::Rejected();
        if (result.ok()) opening_qp = lanes[0]->rpc.RdmaParams();
      }
      if (result.ok()) {
        for (auto& lane : lanes) {
          if (!lane->Start()) {
            result = {Code::kOutOfMemory, "disk RPC stack allocation failed"};
            break;
          }
          if (pool && pool->idle_us) break;  // Further Blob streams require dispatchable work.
        }
      }
      const bool bound = result.ok();
      PublishInitialization(std::move(result));
      if (bound) Pump();
      StopLanes();
    } catch (...) {
      // Stop new submissions before draining already dispatched RPCs.
      {
        std::lock_guard lock(mutex);
        stopping = true;
      }
      StopLanes();
      FailQueued();
    }
    if (!pool) photon::fini();
  }
  void Shutdown() {
    std::lock_guard guard(shutdown_mutex);
    {
      std::lock_guard lock(mutex);
      stopping = true;
    }
    Notify();
    if (worker.joinable()) worker.join();
    std::unique_lock lock(mutex);
    drained.wait(lock, [&] { return !owner_pending && inflight == 0; });
  }
  Result Submit(Operation op, uint64_t id, uint64_t offset, uint64_t length, std::string_view input,
                uint64_t unique_id = 0, ReadDestination output = nullptr, ChunkInfo* info = nullptr,
                uint64_t* assigned = nullptr, ReadAllocator allocate = nullptr, void* context = nullptr,
                kytestore_append_info_t* append_info = nullptr, kytestore_seal_info_t* seal_info = nullptr,
                const ChunkFreezeToken* freeze = nullptr, std::span<const std::string_view> append_parts = {}) {
    if (info) *info = {};
    if (assigned) *assigned = op == Operation::Create ? 0 : UINT64_MAX;
    if (freeze && (!freeze->Valid() || !options.target.Valid()))
      return {Code::kInvalidArgument, "writer recovery requires epoch, freeze operation ID and an explicit node/disk"};
    if ((op == Operation::Append || op == Operation::Trim || op == Operation::Delete || op == Operation::Freeze ||
         op == Operation::Sync) &&
        !unique_id)
      return {Code::kInvalidArgument, "local unique_id is required"};
    const bool payload = op == Operation::Append || op == Operation::Read;
    if (payload || op == Operation::Trim) {
      auto range = ValidateRange(offset, length);
      if (!range.ok()) return range;
    }
    if (payload) {
      auto valid = ValidatePayload(length);
      if (!valid.ok()) return valid;
    }
    if (op == Operation::Read && length && !output.data && output.vectors.empty() && output.sparse.empty() && !allocate)
      return {Code::kInvalidArgument, "null read buffer"};
    const auto begin = Clock::now();
    auto expires = begin + std::chrono::microseconds(options.timeout_us);
    const auto caller_deadline_us = CallerDeadline();
    if (caller_deadline_us) {
      const auto began_us = std::chrono::duration_cast<std::chrono::microseconds>(begin.time_since_epoch()).count();
      if (caller_deadline_us <= static_cast<uint64_t>(began_us))
        return {Code::kDeadlineExceeded, "outer request expired before submission"};
      expires =
          begin + std::chrono::microseconds(std::min<uint64_t>(options.timeout_us, caller_deadline_us - began_us));
    }
    Request request{op, id, offset, length, PayloadReservation(payload ? length : 0), input, expires};
    if (pool && op == Operation::Append) request.receipt_us = kytestore_client_exchange_receipt_deadline(UINT64_MAX);
    request.submitted_us = std::chrono::duration_cast<std::chrono::microseconds>(begin.time_since_epoch()).count();
    request.trace_options = tracing::Context::Options();
    request.unique_id = unique_id;
    request.append_info = append_info;
    request.append_parts = append_parts;
    request.seal_info = seal_info;
    request.freeze_token = freeze;
    request.read_output = output;
    request.info_output = info;
    request.assigned_offset = assigned;
    std::unique_lock lock(mutex);
    const auto operation = ClientMetrics::Index(op);
    request.sampled = operation < ClientMetrics::kOperations.size() && Sample();
    if (operation < ClientMetrics::kOperations.size()) ++metrics.operations[operation].requests;
    if (request.sampled) request.bridge_us = SystemUtil::MonotonicMicros() - request.submitted_us;
    RequestObservation observation{*this, request};
    if (stopping) return Failed(request, {Code::kClosed, "client is shut down"});
    if (request.bytes > options.max_inflight_bytes) {
      ++metrics.rejected_bytes;
      return Failed(request, {Code::kRequestTooLarge,
                              "request exceeds total client byte budget; reduce IO size or raise budget"});
    }
    if (inflight >= options.max_inflight_requests) {
      ++metrics.rejected_requests;
      return Failed(request, {Code::kBusy, "client request limit; not sent"});
    }
    if (inflight_bytes > options.max_inflight_bytes - request.bytes) {
      ++metrics.rejected_bytes;
      return Failed(request, {Code::kBusy, "client byte limit; not sent"});
    }
    ++inflight;
    inflight_bytes += request.bytes;
    ++metrics.preparing;
    metrics.inflight_peak = std::max(metrics.inflight_peak, inflight);
    metrics.inflight_bytes_peak = std::max(metrics.inflight_bytes_peak, inflight_bytes);
    bool preparing = true;
    auto release = [&] {
      if (preparing) --metrics.preparing;
      --inflight;
      inflight_bytes -= request.bytes;
      if (!inflight && stopping) {
        drained.notify_all();
        Notify();
      }
    };
    if (allocate && length) {
      // Account before allocating, but never hold the bridge mutex while invoking
      // caller code. Shutdown waits for these preparing requests as well as IO.
      const auto preparing_us = request.sampled ? SystemUtil::MonotonicMicros() : 0;
      lock.unlock();
      Code failure = Code::kOk;
      try {
        request.read_output.data = allocate(context, length);
      } catch (const std::bad_alloc&) {
        failure = Code::kOutOfMemory;
      } catch (...) {
        failure = Code::kInternal;
      }
      lock.lock();
      if (request.sampled) request.prepare_us = SystemUtil::MonotonicMicros() - preparing_us;
      if (failure != Code::kOk || !request.read_output.data) {
        release();
        return Failed(request, {failure == Code::kInternal ? failure : Code::kOutOfMemory,
                                "read buffer allocation failed; not sent"});
      }
      if (stopping || owner_failed) {
        release();
        return Failed(request, {Code::kClosed, "client stopped during read allocation; not sent"});
      }
      if (Clock::now() >= request.deadline) {
        release();
        return Failed(request, {Code::kDeadlineExceeded, "read allocation deadline; not sent"});
      }
    }
    try {
      queue.Push(request, Mutates(op));
    } catch (const std::bad_alloc&) {
      release();
      return Failed(request, {Code::kOutOfMemory, "queue allocation failed; not sent"});
    }
    request.queued_us = SystemUtil::MonotonicMicros();
    KYTE_APPEND_PROBE(pool && op == Operation::Append, Queued, id, offset, reinterpret_cast<uintptr_t>(this),
                      counters.active_channels, pool->active.load(std::memory_order_relaxed), queue.Size());
    --metrics.preparing;
    preparing = false;
    metrics.queued_bytes += request.bytes;
    metrics.queue_peak = std::max<uint64_t>(metrics.queue_peak, queue.Size());
    Notify();
    if (!request.completion.wait_until(lock, request.deadline, [&] { return request.done; })) {
      if (!request.started) {
        EndQueued(request, request.sampled ? SystemUtil::MonotonicMicros() : 0);
        ++metrics.queue_expired;
        queue.Cancel(request);
        release();
        return Failed(request, {Code::kDeadlineExceeded, "client queue deadline exceeded; not sent"});
      }
      request.completion.wait(lock, [&] { return request.done; });  // Keep borrowed buffers alive through completion.
    }
#ifdef KYTE_ENABLE_FAULT_INJECTION
    if (const auto delay = kytestore::fault::Delay("client.caller_resume")) {
      lock.unlock();
      if (kytestore_io_current())
        photon::thread_usleep(delay);
      else
        std::this_thread::sleep_for(std::chrono::microseconds(delay));
      lock.lock();
    }
#endif
    --metrics.completing;
    release();
    return std::move(request.result);
  }
};
ClientCore::ClientCore(const ClientOptions& options) : impl_(std::make_unique<Impl>(options)) {}
ClientCore::~ClientCore() { Shutdown(); }
Result ClientCore::Open(const ClientOptions& options, std::unique_ptr<ClientCore>& output, kytestore_io_pool* pool,
                        const kytestore_io_placement* placement) {
  if (output) return {Code::kInvalidArgument, "client already open"};
  auto result = ClientCoreUtil::Validate(options, pool && pool->idle_us);
  if (!result.ok()) return result;
  auto client = std::unique_ptr<ClientCore>(new ClientCore(options));
  client->impl_->pool = pool;
  if (pool) {
    if (placement) {
      if (!placement->share || placement->worker >= pool->workers.size())
        return {Code::kInvalidArgument, "invalid worker placement"};
      client->impl_->placement = *placement;
    } else {
      client->impl_->placement.share = pool->depth - 1;
    }
  }
  result = client->impl_->Start();
  if (result.ok()) output = std::move(client);
  return result;
}
kytestore_rdma_qp_info_t ClientCore::OpeningRdmaParams() const { return impl_->opening_qp; }
ClientStats ClientCore::GetStats() const {
  std::lock_guard lock(impl_->mutex);
  auto stats = impl_->counters;
  stats.queued = impl_->queue.Size();
  stats.inflight = impl_->inflight;
  stats.inflight_bytes = impl_->inflight_bytes;
  return stats;
}
uint64_t ClientCore::ExchangeCallerDeadline(uint64_t monotonic_us) noexcept {
  return std::exchange(ClientCoreUtil::CallerDeadline(), monotonic_us);
}
ClientMetricsSnapshot ClientCore::GetMetrics() const {
  std::lock_guard lock(impl_->mutex);
  auto result = impl_->metrics;
  result.struct_size = sizeof(result);
  result.version = KYTESTORE_CLIENT_METRICS_VERSION;
  result.sample_every = impl_->options.metrics_sample_every;
  result.queued = impl_->queue.Size();
  result.inflight = impl_->inflight;
  result.inflight_bytes = impl_->inflight_bytes;
  const auto now = SystemUtil::MonotonicMicros();
  impl_->queue.VisitPending([&](const auto& r, bool blocked) {
    result.oldest_queued_us = std::max(result.oldest_queued_us, now - r.queued_us);
    result.writer_blocked += blocked;
  });
  result.request_limit = impl_->options.max_inflight_requests;
  result.byte_limit = impl_->options.max_inflight_bytes;
  result.channels = impl_->LaneLimit();
  result.active_channels = impl_->counters.active_channels;
  result.peak_channels = impl_->counters.peak_channels;
  return result;
}
void ClientCore::Shutdown() { impl_->Shutdown(); }
Result ClientCore::Create(uint64_t id, ChunkCreateProfile options, uint64_t* created_uid) {
  if (created_uid) *created_uid = 0;
  if (!options.ValidProfile()) return {Code::kInvalidArgument, "invalid replica type or shard"};
  return impl_->Submit(Operation::Create, id, options.capacity, options.Flags(), {}, options.creation_tag, nullptr,
                       nullptr, created_uid);
}
Result ClientCore::Append(uint64_t id, uint64_t unique_id, uint64_t expect_offset, std::string_view data) {
  return impl_->Submit(Operation::Append, id, expect_offset, data.size(), data, unique_id);
}
Result ClientCore::AppendWithResult(uint64_t id, uint64_t unique_id, uint64_t expect_offset, std::string_view data,
                                    kytestore_append_info_t& info) {
  info = AppendInfo(id, expect_offset, data.size());
  return impl_->Submit(Operation::Append, id, expect_offset, data.size(), data, unique_id, nullptr, nullptr, nullptr,
                       nullptr, nullptr, &info);
}
Result ClientCore::AppendVectorWithResult(uint64_t id, uint64_t uid, uint64_t offset, std::span<const iovec> buffers,
                                          kytestore_append_info_t& info) {
  info = AppendInfo(id, offset, 0);
  std::array<std::string_view, ClientOptions::kMaxAppendBatch> parts;
  if (buffers.empty() || buffers.size() > parts.size()) return {Code::kInvalidArgument, "invalid Append segment count"};
  uint64_t length = 0;
  for (size_t i = 0; i < buffers.size(); ++i) {
    const auto& part = buffers[i];
    if (!part.iov_base || !part.iov_len) return {Code::kInvalidArgument, "empty Append segment"};
    if (part.iov_len > KYTESTORE_IO_HARD_LIMIT - length)
      return {Code::kRequestTooLarge, "Append exceeds the hard limit"};
    parts[i] = {static_cast<const char*>(part.iov_base), part.iov_len};
    length += part.iov_len;
  }
  info.request_length = length;
  return impl_->Submit(Operation::Append, id, offset, length, {}, uid, nullptr, nullptr, nullptr, nullptr, nullptr,
                       &info, nullptr, nullptr, {parts.data(), buffers.size()});
}
Result ClientCore::MarkReadOnly(uint64_t id, uint64_t unique_id, uint64_t observed_eof) {
  return impl_->Submit(Operation::MarkReadOnly, id, observed_eof, unique_id, {});
}
Result ClientCore::ReadInto(uint64_t id, uint64_t offset, size_t length, void* output, uint64_t uid) {
  return impl_->Submit(Operation::Read, id, offset, length, {}, uid, output);
}
Result ClientCore::MultiReadChunk(uint64_t id, uint64_t uid, std::span<kytestore_chunk_read_range_t> ranges) {
  size_t bytes;
  auto status = wire::MultiReadFrame::Validate(uid, ranges, bytes);
  if (!status.ok()) return status;
  return impl_->Submit(Operation::Read, id, ranges.front().offset, bytes, {}, uid, Impl::ReadDestination(ranges));
}
Result ClientCore::ReadUnitIntoV(uint64_t id, uint64_t uid, uint64_t offset, std::span<const iovec> output) {
  if (!uid) return {Code::kInvalidArgument, "unbound unit read"};
  size_t bytes;
  auto status = ChunkServerClient::ReadVectorSize(output, bytes);
  return status.ok() ? impl_->Submit(Operation::Read, id, offset, bytes, {}, uid, Impl::ReadDestination(output))
                     : status;
}
Result ClientCore::ReadAllocated(uint64_t id, uint64_t offset, size_t length, ReadAllocator allocate, void* context) {
  if (!allocate) return {Code::kInvalidArgument, "null read allocator"};
  return impl_->Submit(Operation::Read, id, offset, length, {}, 0, nullptr, nullptr, nullptr, allocate, context);
}
Result ClientCore::Read(uint64_t id, uint64_t offset, size_t length, std::string& output) {
  auto result = ReadAllocated(
      id, offset, length,
      [](void* context, uint64_t bytes) -> void* {
        auto& buffer = *static_cast<std::string*>(context);
        buffer.resize(bytes);
        return buffer.data();
      },
      &output);
  if (result.ok())
    output.resize(length);
  else
    output.clear();
  return result;
}
Result ClientCore::GetInfo(uint64_t id, ChunkInfo& info, uint64_t creation_tag) {
  return impl_->Submit(Operation::Info, id, 0, 0, {}, creation_tag, nullptr, &info);
}
Result ClientCore::TrimClusters(uint64_t id, uint64_t uid, std::string_view body) {
  return impl_->Submit(Operation::Trim, id, 0, body.size(), body, uid);
}
Result ClientCore::Trim(uint64_t id, uint64_t uid, uint64_t offset, uint64_t length) {
  return impl_->Submit(Operation::Trim, id, offset, length, {}, uid);
}
Result ClientCore::SyncChunk(uint64_t id, uint64_t uid, uint64_t end) {
  return impl_->Submit(Operation::Sync, id, end, 0, {}, uid);
}
Result ClientCore::FreezeChunk(uint64_t id, uint64_t uid, ChunkFreezeToken token, ChunkInfo& info) {
  return impl_->Submit(Operation::Freeze, id, 0, 0, {}, uid, nullptr, &info, nullptr, nullptr, nullptr, nullptr,
                       nullptr, &token);
}
Result ClientCore::SealBatch(uint64_t id, uint64_t cluster_id, std::string_view body, uint64_t* mask) {
  return impl_->Submit(Operation::Seal, id, cluster_id, body.size(), body, 0, nullptr, nullptr, mask);
}
Result ClientCore::Seal(uint64_t id, kytestore_seal_info_t& decision, ChunkFreezeToken token) {
  return impl_->Submit(Operation::Seal, id, 0, 0, {}, 0, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr,
                       &decision, token.Empty() ? nullptr : &token);
}
Result ClientCore::Delete(uint64_t id, uint64_t uid, bool notify) {
  return impl_->Submit(Operation::Delete, id, notify, 0, {}, uid);
}
}  // namespace kytestore::client
