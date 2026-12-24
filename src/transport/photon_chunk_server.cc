#include <photon/io/fd-events.h>
#include <photon/net/socket.h>
#include <photon/thread/thread.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "chunkserver/chunk_repair.h"
#include "common/log.h"
#include "common/memory_budget.h"
#include "common/photon_memory.h"
#include "common/system_util.h"
#include "protocol/trim_ranges.h"
#include "service/chunkserver_membership.h"
#include "service/maintenance_scheduler.h"
#include "service/store_identity.h"
#include "transport/photon_admission.h"
#include "transport/photon_batch_read.h"
#include "transport/photon_chunk.h"
#include "transport/photon_multi_read.h"
#include "transport/photon_request_context.h"
#include "transport/photon_wire.h"
#include "transport/rdma/direct.h"
#ifdef KYTE_ENABLE_RDMA
#include "transport/rdma/chunk_payload.h"
#endif
#include "transport/rpc_connection_pool.h"
namespace kyte::v2::local {
using namespace kytestore::wire;
class RpcTransport {
 public:
  static void YieldOwner() { photon::thread_usleep(1); }
  static Result Error() {
    return {kytestore::client::IoCode(errno), std::string("transport: ") + std::strerror(errno)};
  }
};
struct PhotonChunkServer::Impl {
  struct AdmissionScope {
    kyte::AdmissionController& controller;                                // Admission controller owning the request.
    kytestore::admission::PhotonAdmission& pressure;                      // Queue to wake after releasing capacity.
    kytestore::admission::PhotonAdmission::Capacity* resource = nullptr;  // Optional operation-specific permit.
    kyte::AdmissionTicket ticket;  // Capacity and list reservation for this call.
    bool accepted = false;         // This request obtained admission.
    kyte::AdmissionOutcome outcome =
        kyte::AdmissionOutcome::Failure;  // Completion classification returned to the controller.
    ~AdmissionScope() {
      if (accepted) {
        if (resource) --resource->active;
        controller.Complete(&ticket, kytestore::SystemUtil::MonotonicMicros(), outcome);
        pressure.Notify();
      }
    }
  };

  Routing routing;
  Routing::Partition Target(uint64_t chunk) const {
    if (routing.local.empty()) return {&store, repairer};
    return routing.local[routing.route.Partition(chunk)];
  }
  LocalChunkStore& store;                                   // Storage service handling data requests.
  ChunkRepairer* repairer = nullptr;                        // Optional internal repair executor.
  ChunkServerMembership* membership = nullptr;              // Optional source of verified node and disk identity.
  PhotonChunkServerOptions options;                         // Frontend resource and admission settings.
  kyte::AdmissionController admission;                      // Frontend rate and concurrency controller.
  kytestore::admission::PhotonAdmission pressure;           // Shared by TCP and RDMA listeners on this disk.
  kytestore::admission::PhotonAdmission::Capacity creates;  // Maximum concurrent foreground storage allocations.
  RpcAdmissionStats admission_stats;                        // Counters classifying admission outcomes.
  RpcMetricsSnapshot metrics;                               // Sampled RPC and I/O measurements.
  kytestore::metrics::QueueTracker writer_waiters;          // Queue waiting for per-Chunk writer access.
  kytestore::metrics::QueueTracker repair_requests;         // Internal repair request queue.
  RtcReadHelpers read_helpers;                    // Reusable sparse read fibers owned exclusively by this RTC.
  uint64_t sample_state = 0x6a09e667f3bcc909ULL;  // Pseudo-random state for request sampling.
  kytestore::admission::Load Load() const {
    // Never query disk allocation, process RSS or host CPU counters on a request.
    const auto io = store.GetIoResources(false);
    const auto memory = kytestore::memory::GetBudgetSnapshot();
    return {.depth = io.dma_capacity,
            .wait_us = std::max({io.io_wait.oldest_us, io.dma_wait.oldest_us, io.io_resume.oldest_us}),
            .byte_budget = io.request_dma_capacity_bytes,
            .allocation_failures = memory.rejected + io.request_dma_rejected,
            .memory_high = memory.limit && memory.used >= memory.limit - memory.limit / 20};
  }
  bool Sample() noexcept {
    if (!options.metrics_sample_every) return false;
    sample_state ^= sample_state << 13;
    sample_state ^= sample_state >> 7;
    sample_state ^= sample_state << 17;
    return sample_state % options.metrics_sample_every == 0;
  }
  class RequestTrace {
   public:
    RequestTrace(kytestore::tracing::Context& context, IoTrace& io, const Header& h, std::string_view operation,
                 uint64_t first_byte_us)
        : context_(context), io_(io) {
      context_.chunk_id = FrameCodec::Decode(h, HeaderSlot::ChunkId);
      const auto op = FrameCodec::Decode(h, HeaderSlot::OperationOrStatus);
      context_.unique_id =
          FrameCodec::GetOperation(op) == Operation::Append ? FrameCodec::Decode(h, HeaderSlot::UniqueId) : 0;
      context_.trace = FrameCodec::TraceOptions(h);
      if (!context_.trace.trace_id || (!context_.trace.force_log && !context_.trace.max_timeout_ms)) return;
      auto& times = times_.emplace();
      times.started_us = first_byte_us;
      times.operation = operation;
      times.tag = FrameCodec::Decode(h, HeaderSlot::Tag);
      times.offset = FrameCodec::Decode(h, HeaderSlot::Offset);
      times.length = FrameCodec::Decode(h, HeaderSlot::Length);
      times.internal = FrameCodec::GetSource(op) == uint64_t(RpcRequestSource::Internal);
      times.Add(IoStage::Header, kytestore::SystemUtil::MonotonicMicros() - first_byte_us);
      context_.timings = &times;
      io_.Detail(&times);
    }
    ~RequestTrace() {
      if (times_) times_->Report("transport_closed", "aborted");
      io_.Detail(nullptr);
      context_.timings = nullptr;
      context_.trace = {};
      context_.unique_id = 0;
      context_.chunk_id = 0;
    }
    static void Finish(IoTrace* io, bool sent, Code code) noexcept {
      if (auto* times = io ? io->detail() : nullptr) {
        times->Report(sent ? kytestore::client::CodeName(code) : "transport_error",
                      sent ? "after_send" : "send_failed");
        times->finished = true;
      }
    }

   private:
    kytestore::tracing::Context& context_;
    IoTrace& io_;
    std::optional<kytestore::tracing::Timings> times_;
  };
  struct RequestMetrics {
    RpcMetricsSnapshot& metrics;  // Snapshot receiving the measurements.
    size_t operation;             // Index of the RPC operation.
    uint64_t started;             // Monotonic start timestamp.
    Code code = Code::kInternal;  // Final status classified for counters.
    IoTrace trace;                // Per-request sampled timing state.
    RequestMetrics(RpcMetricsSnapshot& value, Operation op, bool sampled, uint64_t first_byte_us, bool freezing)
        : metrics(value),
          operation(freezing                                              ? RpcMetricsSnapshot::kFreezeOperation
                    : static_cast<uint64_t>(op) < value.operations.size() ? static_cast<size_t>(op)
                                                                          : 0),
          started(first_byte_us),
          trace(op == Operation::Append ? &value.io[0]
                : op == Operation::Read ? &value.io[1]
                                        : nullptr,
                sampled) {
      ++metrics.operations[operation].requests;
    }
    ~RequestMetrics() {
      auto& stat = metrics.operations[operation];
      ++stat.completed;
      stat.latency.Observe(kytestore::SystemUtil::MonotonicMicros() - started);
      if (code != Code::kOk) {
        ++stat.failed;
        const auto index = static_cast<size_t>(code);
        ++metrics.errors[index < metrics.errors.size() ? index : static_cast<size_t>(Code::kInternal)];
      }
    }
  };
  photon::mutex lifecycle_lock;  // Protects listener lifecycle transitions.
  struct Listener {
    kytestore::TransportProtocol transport;              // Protocol handled by this accept fiber.
    std::unique_ptr<photon::net::ISocketServer> socket;  // Socket bound on the storage owner.
    photon::thread* fiber = nullptr;                     // Interruptible accept loop.
    photon::join_handle* join = nullptr;                 // Joined before releasing the listener.
    uint16_t port = 0;                                   // Actual bound port, including OS-assigned ports.
  };
  Listener tcp{kytestore::TransportProtocol::kTCP, {}}, rdma{kytestore::TransportProtocol::kRDMA, {}};

  // Only active/waiting operations keep an entry. Unknown IDs cannot grow
  // this table forever; a shared handle remains valid across IO yields.
  struct ChunkWriter {
    photon::mutex mutex;         // Serializes mutations of this Chunk.
    size_t waiting_freezes = 0;  // Outstanding freeze requests awaiting the writer.
  };
  std::unordered_map<uint64_t, std::shared_ptr<ChunkWriter>> locks;  // Per-Chunk writer state shared by active calls.
  class WriterGuard {
   public:
    WriterGuard(Impl& server, uint64_t id) : server_(server), id_(id) {}
    ~WriterGuard() { Release(); }
    Result Acquire(const PhotonWireIO::Deadline& deadline, IoTrace* trace, uint64_t length, bool freeze = false) {
      if (owned_) return {};
      auto found = server_.locks.find(id_);
      if (found != server_.locks.end())
        lock_ = found->second;
      else {
        lock_ = std::make_shared<ChunkWriter>();
        server_.locks.emplace(id_, lock_);
      }
      IoStageScope stage(trace, IoStage::WriterWait);
      kytestore::metrics::QueueTracker::Ticket waiting;
      if (!freeze && lock_->waiting_freezes) return {Code::kBusy, "writer freeze pending"};
      if (lock_->mutex.locked()) waiting.Enter(server_.writer_waiters, length);
      if (freeze) ++lock_->waiting_freezes;
      const auto left = deadline.Remaining();
      owned_ = left && lock_->mutex.lock(left) == 0;
      if (freeze) --lock_->waiting_freezes;
      if (!owned_) return IoDeadline::Rejected();
      // A freeze can arrive after an Append queued. Only the writer already
      // executing may publish a new EOF before the freeze takes its snapshot.
      if (!freeze && lock_->waiting_freezes) return {Code::kBusy, "writer freeze pending"};
      return {};
    }
    void Release() {
      if (owned_) {
        owned_ = false;
        lock_->mutex.unlock();
      }
      if (lock_ && lock_.use_count() == 2) server_.locks.erase(id_);
      lock_.reset();
    }

   private:
    Impl& server_;
    uint64_t id_;
    std::shared_ptr<ChunkWriter> lock_;
    bool owned_ = false;
  };
  RpcConnectionPool connections;                   // Owns streams and reusable RTC handlers.
  std::string target_identity;                     // Encoded node and disk identity for replies.
  RtcEventRecorder events;                         // RTC thread observations.
  long owner = kytestore::SystemUtil::ThreadId();  // Operating-system thread owning this server.
  bool stopping = false;                           // Shutdown has been requested.
  MaintenanceScheduler embedded_scheduler;         // Scheduler owned by a standalone server instance.
  explicit Impl(LocalChunkStore& s, PhotonChunkServerOptions o)
      : store(s),
        options(o),
        admission(o.admission, kytestore::SystemUtil::MonotonicMicros()),
        connections(o.connections, [this](auto stream) { Serve(stream); }) {
    store.SetCooperativeYield(&RpcTransport::YieldOwner, [](uint64_t us) { photon::thread_usleep(us); });
  }
  bool Respond(RpcConnectionPool::Connection stream, Code code, const Header& request, std::string_view output,
               const PhotonWireIO::Deadline& deadline, IoTrace* trace = nullptr, uint64_t assigned_offset = UINT64_MAX,
               const AppendObservation* append = nullptr, Code cause = Code::kOk) {
    // No outcome, including rejection, may leave an unsolicited frame before the next ordinary RPC reply.
    if (FrameCodec::OneWay(request)) return true;
    if (code != Code::kOk && output.size() > kMaxErrorBytes) output = output.substr(0, kMaxErrorBytes);
    auto response = FrameCodec::ResponseHeader(request);
    FrameCodec::Encode(response, HeaderSlot::OperationOrStatus, static_cast<uint64_t>(code));
    FrameCodec::Encode(response, HeaderSlot::Offset, assigned_offset);
    FrameCodec::Encode(response, HeaderSlot::ResponseCause, uint64_t(cause));
    if (code == Code::kOk && stream.transport == kytestore::TransportProtocol::kTCP &&
        FrameCodec::GetOperation(FrameCodec::Decode(request, HeaderSlot::OperationOrStatus)) == Operation::BindTarget)
      FrameCodec::Encode(response, HeaderSlot::BindCapabilities, BatchReadFrame::kCapability);
    AppendFields fields{};
    std::array<std::string_view, 4> body;
    size_t count = 0, prefix = 0;
    if (append) {
      FrameCodec::Encode(fields, AppendSlot::Chunk, append->chunk_id);
      FrameCodec::Encode(fields, AppendSlot::ObservedEof, append->observed_eof);
      FrameCodec::Encode(fields, AppendSlot::UniqueId, append->unique_id);
      FrameCodec::Encode(fields, AppendSlot::NodeBytes, options.node_id.size());
      body[count++] = {reinterpret_cast<const char*>(fields.data()), fields.size()};
      if (!options.node_id.empty()) body[count++] = options.node_id;
      if (!options.disk_id.empty()) body[count++] = options.disk_id;
      prefix = fields.size() + options.node_id.size() + options.disk_id.size();
    }
    if (!output.empty()) body[count++] = output;
    FrameCodec::Encode(response, HeaderSlot::ChunkId, prefix);
    FrameCodec::Encode(response, HeaderSlot::Length, prefix + output.size());
    if (!PhotonWireIO::Checksum(response, {body.data(), count}, deadline, trace)) return false;
    std::array<iovec, 5> parts{};
    parts[0] = {response.data(), response.size()};
    for (size_t i = 0; i < count; ++i) parts[i + 1] = {const_cast<char*>(body[i].data()), body[i].size()};
    const bool sent = PhotonWireIO::SendV(stream, parts.data(), count + 1, deadline, trace, nullptr,
                                          kytestore::client::CodeName(code));
    if (sent) ChunkWireTrace::ResponseComplete(stream);
    RequestTrace::Finish(trace, sent, code);
    return sent;
  }
  bool ReceivePayload(RpcConnectionPool::Connection stream, ChunkBuffer& input, uint32_t& crc,
                      const PhotonWireIO::Deadline& deadline, IoTrace* trace) {
    for (size_t first = 0; first < input.page_count; first += 64) {
      std::array<iovec, 64> parts;
      const auto count = std::min<size_t>(parts.size(), input.page_count - first);
      for (size_t i = 0; i < count; ++i) {
        const auto payload = input.Payload(first + i);
        parts[i] = {const_cast<char*>(payload.data()), payload.size()};
      }
      if (!PhotonWireIO::ReceiveV(stream, parts.data(), count, deadline, &crc, trace)) return false;
      if (first + count < input.page_count) photon::thread_yield();
    }
    return true;
  }
  bool RespondPages(LocalChunkStore& store, RpcConnectionPool::Connection stream, const Header& request,
                    const ChunkBuffer& output, const PhotonWireIO::Deadline& deadline, IoTrace* trace,
                    bool repair_source, const rdma::Descriptor& descriptor) {
    auto response = FrameCodec::ResponseHeader(request);
    FrameCodec::Encode(response, HeaderSlot::OperationOrStatus, static_cast<uint64_t>(Code::kOk));
    FrameCodec::Encode(response, HeaderSlot::Length, output.length);
    bool placed = false;
#ifdef KYTE_ENABLE_RDMA
    if (descriptor.count) {
      IoStageScope send(trace, IoStage::Send);
      const auto placement = rdma::TransferPages(stream, descriptor, output, false, deadline);
      if (placement == rdma::Placement::Failed) return false;
      placed = placement == rdma::Placement::Complete;
      if (placed) {
        FrameCodec::Encode(response, HeaderSlot::Offset, FrameCodec::kDirectReadComplete);
        IoTrace::Add(trace, IoCounter::SendBytes, output.length);
      }
    }
#endif
    if (!PhotonWireIO::Checksum(
            response, output.page_count, [&](size_t i) { return output.Payload(i); }, deadline, trace))
      return false;
    size_t first = 0;
    do {
      std::array<iovec, 65> parts;
      size_t count = 0;
      if (first == 0) parts[count++] = {response.data(), response.size()};
      const auto pages = placed ? 0 : std::min<size_t>(64, output.page_count - first);
      for (size_t i = 0; i < pages; ++i) {
        const auto payload = output.Payload(first + i);
        parts[count++] = {const_cast<char*>(payload.data()), payload.size()};
      }
      if (repair_source) {
        size_t bytes = 0;
        for (size_t i = count - pages; i < count; ++i) bytes += parts[i].iov_len;
        auto budget = store.RepairBudget().Acquire(RepairTraffic::Send, bytes, deadline);
        if (!budget.ok()) {
          errno = budget.code == Code::kDeadlineExceeded ? ETIMEDOUT : ECANCELED;
          return false;
        }
      }
      if (!PhotonWireIO::SendV(stream, parts.data(), count, deadline, trace, nullptr, "ok")) {
        RequestTrace::Finish(trace, false, Code::kOk);
        return false;
      }
      first += pages;
      if (!placed && first < output.page_count) photon::thread_yield();
    } while (!placed && first < output.page_count);
    ChunkWireTrace::ResponseComplete(stream);
    RequestTrace::Finish(trace, true, Code::kOk);
    return true;
  }
  static bool Drain(RpcConnectionPool::Connection stream, uint64_t length, const PhotonWireIO::Deadline& deadline,
                    IoTrace* trace) {
    std::array<char, 4096> discard{};
    size_t discarded = 0;
    while (length) {
      const size_t bytes = std::min<uint64_t>(length, discard.size());
      if (!PhotonWireIO::Receive(stream, discard.data(), bytes, deadline, nullptr, trace)) return false;
      length -= bytes;
      discarded += bytes;
      if (discarded % 65536 == 0) photon::thread_yield();
    }
    return true;
  }
  bool Reject(RpcConnectionPool::Connection stream, Operation op, uint64_t length, const Header& request, Code code,
              IoTrace* trace, std::string_view message, const AppendObservation* append) {
    // Client sends body before receiving a reply. Drain without payload allocation
    // so the next request remains framed; slow/partial senders are disconnected.
    PhotonWireIO::Deadline deadline(options.rejected_drain_timeout_us);
    if (!FrameCodec::DirectCount(FrameCodec::Decode(request, HeaderSlot::OperationOrStatus)) &&
        !Drain(stream, FrameCodec::BodyBytes(op, length, FrameCodec::Decode(request, HeaderSlot::Offset)), deadline,
               trace))
      return false;
    if (message.empty())
      message = code == Code::kRequestTooLarge
                    ? "request exceeds total server byte budget; reduce IO size or raise budget"
                : code == Code::kBusy ? "server in-flight resource limit reached"
                                      : kytestore::client::CodeName(code);
    return Respond(stream, code, request, message, deadline, trace, UINT64_MAX, append);
  }

  void CloseConnections();
  Result OpenListener(Listener& listener, uint16_t port) {
    auto qp = options.rdma_qp;
    qp.block_pages = std::min<size_t>(store.RequestBlockPages(), kytestore::wire::rdma::kPlacementPages);
    std::unique_ptr<photon::net::ISocketServer> socket(kytestore::wire::ChunkSocket::Server(
        listener.transport, [this] { return connections.HasRdmaBufferCapacity(); },
        options.connections.rdma_buffer_budget_bytes, qp));
    if (!socket) return RpcTransport::Error();
    const int reuse = 1;
    if (listener.transport == kytestore::TransportProtocol::kTCP &&
        socket->setsockopt(SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0)
      return RpcTransport::Error();
    if (socket->bind(port, photon::net::IPAddr(options.listen_address.c_str())) < 0 || socket->listen() < 0)
      return RpcTransport::Error();
    photon::net::EndPoint address;
    if (socket->getsockname(address) < 0) return RpcTransport::Error();
    listener.port = address.port;
    listener.socket = std::move(socket);
    return {};
  }
  void Accept(Listener& listener) {
    while (!stopping) {
      try {
        std::unique_ptr<photon::net::ISocketStream> accepted(listener.socket->accept());
        if (stopping) break;
        if (!accepted) {
          if (connections.RecordAcceptError(errno)) ++admission_stats.connection_rejections;
          photon::thread_usleep(1000);
          continue;
        }
        if (!connections.Accept(std::move(accepted), listener.transport)) {
          ++admission_stats.connection_rejections;
          photon::thread_yield();
        }
      } catch (const std::bad_alloc&) {
        connections.RecordAcceptError(ENOMEM);
        ++admission_stats.connection_rejections;
        photon::thread_usleep(1000);
      } catch (...) {
        ++admission_stats.connection_rejections;
        photon::thread_usleep(1000);
      }
    }
  }
  void Serve(RpcConnectionPool::Connection stream) noexcept {
    try {
      kytestore::tracing::Context context{options.node_id, options.disk_id};
      kytestore::tracing::PhotonContextScope connection_context(context);
      if (routing.route.index || BindConnection(stream, context)) ServeRequests(stream, context);
    } catch (...) {
      ++admission_stats.service_errors;
    }
  }
  bool BindConnection(RpcConnectionPool::Connection stream, kytestore::tracing::Context& context) {
    const PhotonWireIO::Deadline bind_end(options.request_timeout_us);
    for (unsigned round = 0; round < 2; ++round) {
      Header request{};
      uint64_t first_byte_us = 0;
      auto deadline = bind_end;
      if (!PhotonWireIO::ReceiveRequestHeader(stream, request, deadline, options.request_timeout_us, bind_end,
                                              first_byte_us))
        return false;
      IoTrace io(nullptr, false);
      RequestTrace request_trace(context, io, request, "bind_target", first_byte_us);
      auto* trace = io.detail() ? &io : nullptr;
      const auto op = FrameCodec::Decode(request, HeaderSlot::OperationOrStatus);
      const auto size = FrameCodec::Decode(request, HeaderSlot::Length);
      if (FrameCodec::Decode(request, HeaderSlot::Magic) != kMagic ||
          (op != FrameCodec::OperationWord(Operation::BindTarget, RpcRequestSource::Sdk) &&
           op != FrameCodec::OperationWord(Operation::BindTarget, RpcRequestSource::Internal)) ||
          FrameCodec::Decode(request, HeaderSlot::ChunkId) || FrameCodec::Decode(request, HeaderSlot::Offset) ||
          size > FrameCodec::kMaxTargetBytes || (!size && round)) {
        Respond(stream, Code::kProtocolError, request, "BindTarget required", deadline, trace);
        return false;
      }
      std::array<char, FrameCodec::kMaxTargetBytes> buffer;
      auto crc = FrameCodec::HeaderCrc(request);
      if (!PhotonWireIO::Receive(stream, buffer.data(), size, deadline, &crc, trace)) return false;
      if (FrameCodec::Decode(request, HeaderSlot::Crc) != crc) {
        Respond(stream, Code::kCrcFailed, request, "target handshake CRC32C mismatch", deadline, trace);
        return false;
      }
      if (size && std::string_view(buffer.data(), size) != target_identity) {
        kytestore::ChunkServerTarget requested;
        if (FrameCodec::DecodeTarget({buffer.data(), size}, requested))
          Respond(stream, Code::kConflict, request, target_identity, deadline, trace);
        else
          Respond(stream, Code::kProtocolError, request, "invalid target identity", deadline, trace);
        return false;
      }
      uint64_t qp = UINT64_MAX;
      RtcRoute request_route{};
      const auto version = FrameCodec::Decode(request, HeaderSlot::UniqueId);
      if (stream.transport == kytestore::TransportProtocol::kTCP && version) {
        const auto& route = routing.route;
        if (!RtcRoute::Decode(version, request_route) ||
            (request_route.workers &&
             (route.workers != request_route.workers || route.partitions != request_route.partitions)) ||
            (request_route.index && (!routing.bind || !stream.custody))) {
          Respond(stream, Code::kConflict, request, target_identity, deadline, trace);
          return false;
        }
        qp = RtcRoute{route.workers, request_route.index, route.partitions}.Encode();
      } else if (routing.route.workers > 1) {
        Respond(stream, Code::kUnsupported, request, "multi-RTC requires TCP partition routing", deadline, trace);
        return false;
      }
#ifdef KYTE_ENABLE_RDMA
      if (stream.transport == kytestore::TransportProtocol::kRDMA) qp = rdma::BindPlan(stream);
#endif
      if (size && request_route.index) {
        // No outstanding reads. The worker, not the acceptor, must send the
        // final receipt. An exhausted worker can then reject before any mutation.
        routing.bind(request_route.index, {std::move(*stream.custody), request});
        return false;
      }
      if (!Respond(stream, Code::kOk, request, target_identity, deadline, trace, qp)) return false;
      if (size) return true;
    }
    return false;
  }
  // The connection already passed the disk bind handshake. Validate the request header and admission budget
  // before receiving a large payload. Verify its CRC before dispatching storage and retain buffers through reply.
  void ServeRequests(RpcConnectionPool::Connection stream, kytestore::tracing::Context& context) {
    struct SourceView {
      LocalChunkStore* store = nullptr;  // Store holding the repair source.
      std::optional<uint64_t> id;        // Optional logical Chunk pinned by this view.
      uint64_t uid = 0;                  // Source incarnation fixed at open.
      uint64_t next = 0;                 // Next contiguous offset for the source stream.
      uint64_t last_sn = 0;              // Last observed page write sequence.
      IoDeadline expires;                // Deadline limiting source access.
      ~SourceView() {
        if (id) store->CloseReplicaView(*id);
      }
    } view{};
    // A reused TCP read lane normally has no next header until the client receives our reply.
    // Keep the first read, bind, repair and non-TCP paths on the stream's own wait mechanism.
    const int tcp_fd = stream.transport == kytestore::TransportProtocol::kTCP ? stream->get_underlay_fd() : -1;
    bool wait_for_request = false;
    size_t handled = 0;
    while (!stopping) {
      // Bound non-yielding runs when the socket remains ready under a flood.
      if (++handled % 64 == 0) photon::thread_yield();
      Header request{};
      PhotonWireIO::Deadline deadline(view.id ? view.expires.Remaining() : options.request_timeout_us);
      // Wait only after the previous iteration has released its admission ticket and pinned pages.
      // ReceiveRequestHeader still handles a short header, EOF and a spurious readiness indication.
      if (std::exchange(wait_for_request, false) && photon::wait_for_fd_readable(tcp_fd, deadline.Remaining()) != 0)
        break;
      uint64_t first_byte_us = 0;
      if (!PhotonWireIO::ReceiveRequestHeader(stream, request, deadline, options.request_timeout_us,
                                              view.id ? view.expires : IoDeadline{}, first_byte_us))
        break;
      const uint64_t wire_op = FrameCodec::Decode(request, HeaderSlot::OperationOrStatus),
                     source = FrameCodec::GetSource(wire_op);
      const auto op = FrameCodec::GetOperation(wire_op);
      const bool valid_operation = FrameCodec::ValidOperation(wire_op);
      const auto seal_mode = SealMode(FrameCodec::Decode(request, HeaderSlot::SealMode));
      const bool batch_seal =
          op == Operation::Seal && (seal_mode == SealMode::PhysicalBatch || seal_mode == SealMode::NotifyBatch);
      const bool freezing = op == Operation::Seal && seal_mode == SealMode::FreezeAtLocalEnd;
      const bool multi = op == Operation::BatchRead;
      const bool sparse = op == Operation::MultiReadChunk;
      const bool reading = FrameCodec::IsRead(op);
      const bool sample_io = valid_operation && (op == Operation::Append || reading) && Sample();
      // Preserve one aggregate read request per frame in dashboards and expose the fan-in separately.
      const auto metric_op = reading ? Operation::Read : op == Operation::TrimRanges ? Operation::Trim : op;
      RequestMetrics observed(metrics, valid_operation ? metric_op : Operation{}, sample_io, first_byte_us,
                              valid_operation && freezing);
      auto* trace = &observed.trace;
      RequestTrace request_trace(context, *trace, request,
                                 multi    ? "batch_read"
                                 : sparse ? "multi_read_chunk"
                                          : RpcMetricsSnapshot::kOperations[observed.operation],
                                 first_byte_us);
      ChunkWireTrace wire_trace(stream, context.trace, op, true, context.chunk_id,
                                FrameCodec::Decode(request, HeaderSlot::Tag), first_byte_us,
                                {std::nullopt, context.node_id, context.disk_id});
      AppendObservation observation{context.chunk_id};
      auto* append = op == Operation::Append ? &observation : nullptr;
      try {
        IoStageScope validation(trace, IoStage::Validate);
        const uint64_t id = FrameCodec::Decode(request, HeaderSlot::ChunkId),
                       offset = FrameCodec::Decode(request, HeaderSlot::Offset);
        const uint64_t length = FrameCodec::Decode(request, HeaderSlot::Length);
        const auto magic = FrameCodec::Decode(request, HeaderSlot::Magic);
        ChunkCreateProfile create_options{offset};
        create_options.creation_tag = FrameCodec::Decode(request, HeaderSlot::UniqueId);
        Code invalid = Code::kOk;
        if (magic != kMagic || !valid_operation)
          invalid = Code::kProtocolError;
        else if (multi &&
                 (stream.transport != kytestore::TransportProtocol::kTCP ||
                  !BatchReadFrame::ValidHeader(FrameCodec::Decode(request, HeaderSlot::UniqueId), offset, length)))
          invalid = Code::kInvalidArgument;
        else if (op == Operation::TrimRanges &&
                 !TrimFrame::Header(FrameCodec::Decode(request, HeaderSlot::UniqueId), offset, length))
          invalid = Code::kInvalidArgument;
        else if (sparse &&
                 !MultiReadFrame::ValidHeader(FrameCodec::Decode(request, HeaderSlot::UniqueId), offset, length))
          invalid = Code::kInvalidArgument;
        else if ((op == Operation::Append || op == Operation::Read || op == Operation::Trim) &&
                 !kytestore::client::ValidateRange(offset, length).ok())
          invalid = kytestore::client::ValidateRange(offset, length).code;
        else if ((op == Operation::Append || op == Operation::Read) && length > KYTESTORE_CHUNK_IO_LIMIT)
          invalid = Code::kRequestTooLarge;
        else if ((op == Operation::Info && (length || offset)) || (op == Operation::Delete && (length || offset)) ||
                 (op == Operation::Create && (!create_options.SetFlags(length) || (!offset && length))))
          invalid = Code::kInvalidArgument;
        else if (op == Operation::Inventory &&
                 (!length || length > kytestore::protocol::ChunkInventoryPage::kMaxSlots ||
                  !kytestore::protocol::InventoryCursor{id, offset, FrameCodec::Decode(request, HeaderSlot::UniqueId)}
                       .Valid()))
          invalid = Code::kInvalidArgument;
        else if (op == Operation::Sync && (length || offset > uint64_t(INT64_MAX)))
          invalid = Code::kInvalidArgument;
        else if (FrameCodec::RequiresInternalSource(op) && source != uint64_t(RpcRequestSource::Internal))
          invalid = Code::kInvalidArgument;
        else if ((op == Operation::ReplicaInfo || op == Operation::OpenReplica || op == Operation::Repair ||
                  op == Operation::ScheduleInstall) &&
                 (offset || length != (op == Operation::Repair ? RepairFields{}.size() : 0)))
          invalid = Code::kInvalidArgument;
        else if (op == Operation::Seal && ((batch_seal ? !FrameCodec::ValidSealBatchSize(length) || !offset ||
                                                             source != uint64_t(RpcRequestSource::Internal)
                                                       : length != SealFields{}.size()) ||
                                           seal_mode > SealMode::NotifyBatch ||
                                           (freezing && (source != uint64_t(RpcRequestSource::Internal) || offset))))
          invalid = Code::kInvalidArgument;
        else if (view.id && (op != Operation::Read || source != uint64_t(RpcRequestSource::Internal) ||
                             id != *view.id || !length || (view.last_sn && view.next > offset)))
          invalid = Code::kConflict;
        const auto target =
            op == Operation::Inventory || batch_seal ? Routing::Partition{&store, repairer} : Target(id);
        if (invalid == Code::kOk && !target.store) invalid = Code::kConflict;
        if (invalid != Code::kOk) {
          validation.Stop();
          observed.code = invalid;
          const auto message = invalid == Code::kRequestTooLarge ? "CS IO exceeds 8 MiB"
                                                                 : std::string(kytestore::client::CodeName(invalid));
          Respond(stream, invalid, request, message, deadline, trace, UINT64_MAX, append);
          break;  // Invalid framing is never reused, and no data operation has run.
        }
        auto& store = *target.store;
        auto* repairer = target.repairer;
        if (RtcRoute::Data(op)) ++metrics.rtc[routing.route.index].requests;
        rdma::Descriptor descriptor;
        if (const auto n = FrameCodec::DirectCount(wire_op)) {
#ifdef KYTE_ENABLE_RDMA
          // Check the protected header and all range metadata before admission, DMA or rejection reuses the stream.
          const auto check = FrameCodec::Decode(request, HeaderSlot::Crc);
          rdma::Descriptor::Bytes encoded;
          if (stream.transport != kytestore::TransportProtocol::kRDMA ||
              !rdma::SupportsDirect(stream, append != nullptr) ||
              (append ? check >> 32 : check) != FrameCodec::HeaderCrc(request) ||
              !PhotonWireIO::Receive(stream, encoded.data(), rdma::Descriptor::Size(n), deadline, nullptr, trace) ||
              !descriptor.Decode(request, encoded, n, length))
            break;
#else
          break;
#endif
        }
        validation.Stop();
        kytestore::tracing::StageTimer admit(trace->detail(), IoStage::Admission);
        const bool allocation = op == Operation::Create || op == Operation::ScheduleInstall;
        if (membership && !membership->MayServe(observed.started, allocation)) {
          admit.Stop();
          observed.code = Code::kUnavailable;
          if (!Reject(stream, op, length, request, observed.code, trace, membership->Rejection(observed.started),
                      append))
            break;
          continue;
        }
        if (source == static_cast<uint64_t>(RpcRequestSource::Internal))
          ++admission_stats.internal_requests;
        else
          ++admission_stats.sdk_requests;
        AdmissionScope scope{admission, pressure};
        std::optional<kytestore::metrics::QueueTracker::Ticket> repair_ticket;
        const bool background_rpc = FrameCodec::RequiresInternalSource(op) || view.id.has_value() ||
                                    (op == Operation::Seal && source == uint64_t(RpcRequestSource::Internal));
        if (background_rpc) {
          // A validated source view can read while SDK permits are exhausted.
          const auto bytes = op == Operation::Read ? length : 0;
          if (bytes && bytes > ChunkRepairOptions::kMaxInflightSourceBytes - repair_requests.Snapshot().bytes) {
            admit.Stop();
            ++metrics.repair_read_budget_rejections;
            observed.code = Code::kBusy;
            if (!Reject(stream, op, length, request, Code::kBusy, trace, "repair source read byte limit reached",
                        nullptr))
              break;
            continue;
          }
          if (op != Operation::Inventory) repair_ticket.emplace().Enter(repair_requests, bytes);
        } else {
          const auto reserved =
              multi    ? PhotonBatchRead::Reservation(offset, length)
              : sparse ? PhotonMultiRead::Reservation(offset, length, options.read_merge)
                       : kytestore::client::PayloadReservation(op == Operation::Append || reading ? length : 0);
          const auto traffic = reading                   ? kyte::AdmissionTraffic::Read
                               : op == Operation::Append ? kyte::AdmissionTraffic::Write
                                                         : kyte::AdmissionTraffic::Control;
          using Gate = kytestore::admission::PhotonAdmission;
          auto gate = Gate::Result::Ready;
          // Several SDKs can provision new units simultaneously. Reserve a
          // create slot before yielding to storage, independently of data IO.
          auto* resource = op == Operation::Create && creates.limit ? &creates : nullptr;
          const auto& limits = admission.config();
          if (limits.backpressure != kytestore::admission::Mode::Off) {
            const auto& current = admission.current();
            gate = pressure.Wait(limits.backpressure, stopping, current.inflight, current.inflight_bytes,
                                 limits.max_inflight, limits.max_inflight_bytes,
                                 {reserved, deadline.Remaining(), traffic == kyte::AdmissionTraffic::Control, resource},
                                 [this] { return Load(); });
            if (gate == Gate::Result::Stopped) break;
            if (gate == Gate::Result::Waited) {
              const auto now = kytestore::SystemUtil::MonotonicMicros();
              if (deadline.ExpiredAt(now)) break;
              if (membership && !membership->MayServe(now, allocation)) {
                admit.Stop();
                observed.code = Code::kUnavailable;
                if (!Reject(stream, op, length, request, observed.code, trace, membership->Rejection(now), append))
                  break;
                continue;
              }
            }
          }
          const auto decision = gate == Gate::Result::Busy
                                    ? admission.RejectPressure()
                                    : admission.TryAcquire(kytestore::SystemUtil::MonotonicMicros(), reserved,
                                                           &scope.ticket, traffic, length);
          ++metrics.admission_decisions[static_cast<size_t>(decision)];
          if (decision != kyte::AdmissionDecision::Accepted) {
            admit.Stop();
            const auto code = reserved > admission.config().max_inflight_bytes ? Code::kRequestTooLarge : Code::kBusy;
            observed.code = code;
            const auto message =
                decision == kyte::AdmissionDecision::PressureLimited    ? "foreground admission queue full or expired"
                : decision == kyte::AdmissionDecision::RateLimited      ? "foreground QPS limit reached"
                : decision == kyte::AdmissionDecision::BandwidthLimited ? "foreground bandwidth limit reached"
                                                                        : "";
            if (!Reject(stream, op, length, request, code, trace, message, append)) break;
            continue;
          }
          scope.accepted = true;
          // Count reservations in all modes so switching to auto with live
          // requests cannot double-allocate their slots.
          scope.resource = resource;
          if (resource) ++resource->active;
        }
        admit.Stop();
        ChunkBuffer input, read_output;
        std::string output;
        WriterGuard writer(*this, id);
        uint64_t assigned_offset = UINT64_MAX, created_uid = 0;

        uint32_t crc;
        {
          IoStageScope checksum(trace, IoStage::RequestCrc);
          crc = FrameCodec::HeaderCrc(request);
        }
        const uint64_t checksum = FrameCodec::Decode(request, HeaderSlot::Crc);
        const uint64_t append_uid = FrameCodec::Decode(request, HeaderSlot::UniqueId);
        if (append) {
          if ((checksum >> 32) != crc) {
            observed.code = Code::kCrcFailed;
            ++admission_stats.rpc_crc_failures;
            scope.outcome = kyte::AdmissionOutcome::Neutral;
            Respond(stream, observed.code, request, "RPC request CRC32C mismatch in append header", deadline, trace,
                    UINT64_MAX, append);
            break;
          }
          auto target = Code::kInvalidArgument;
          if (append_uid)
            target = locks.contains(id) ? Code::kOk : store.CheckAppendTarget(id, append_uid, offset, *append);
          if (target != Code::kOk) {
            observed.code = target;
            ++admission_stats.business_errors;
            scope.outcome = kyte::AdmissionOutcome::Neutral;
            // The checked header is enough to reject. Send the receipt before draining
            // the discarded body. The next header is read only after restoring framing.
            const char* reason = "append requires a nonzero local unique_id";
            if (target == Code::kConflict) reason = "append target unique_id changed";
            if (target == Code::kOffsetMismatch) reason = "expected offset differs from local EOF";
            if (target == Code::kChunkFrozen) reason = "chunk is frozen for writer recovery";
            if (!Respond(stream, observed.code, request, reason, deadline, trace, UINT64_MAX, append) ||
                (!descriptor.count && !Drain(stream, length, deadline, trace)))
              break;
            continue;
          }
          auto prepared = store.PrepareBuffer(offset, length, input, trace);
          if (!prepared.ok()) {
            writer.Release();
            observed.code = prepared.code;
            const bool service_error = kytestore::client::IsServiceError(prepared.code);
            scope.outcome = prepared.admission_neutral || (!service_error && prepared.code != Code::kBusy)
                                ? kyte::AdmissionOutcome::Neutral
                                : kyte::AdmissionOutcome::Failure;
            if (service_error)
              ++admission_stats.service_errors;
            else
              ++admission_stats.business_errors;
            if (!Reject(stream, op, length, request, prepared.code, trace, prepared.message, append)) break;
            continue;
          }
          bool placed = false;
#ifdef KYTE_ENABLE_RDMA
          if (descriptor.count) {
            rdma::Placement placement;
            {
              IoStageScope receive(trace, IoStage::Receive);
              placement = rdma::TransferPages(stream, descriptor, input, true, deadline);
            }
            if (placement == rdma::Placement::Failed) break;
            placed = placement == rdma::Placement::Complete;
            if (placed) {
              IoTrace::Add(trace, IoCounter::ReceiveBytes, length);
              Header checked = request;
              if (!PhotonWireIO::Checksum(
                      checked, input.page_count, [&](size_t i) { return input.Payload(i); }, deadline, trace, nullptr,
                      false, IoStage::RequestCrc))
                break;
              crc = FrameCodec::Decode(checked, HeaderSlot::Crc);
            } else {
              // All completed direct reads have quiesced. Restart this body's transfer before any storage mutation.
              auto inline_request = FrameCodec::RequestInlineHeader(request);
              iovec part{inline_request.data(), inline_request.size()};
              if (!PhotonWireIO::SendV(stream, &part, 1, deadline, trace)) break;
            }
          }
#endif
          if (!placed && !ReceivePayload(stream, input, crc, deadline, trace)) {
            observed.code = kytestore::client::IoCode(errno);
            ++admission_stats.transport_errors;
            break;
          }
        }
        std::unique_ptr<PhotonBatchRead> independent;
        if (multi) {
          independent = std::make_unique<PhotonBatchRead>();
          if (!independent->Receive(stream, offset, crc, deadline, trace)) break;
        }
        std::unique_ptr<PhotonMultiRead> batch;
        if (sparse) {
          batch = std::make_unique<PhotonMultiRead>();
          if (!batch->Receive(stream, offset, crc, deadline, trace)) break;
        }
        std::vector<TrimFrame::Pair> trims;
        if (op == Operation::TrimRanges) {
          trims.resize(offset);
          if (!PhotonWireIO::Receive(stream, trims.data(), length, deadline, &crc, trace)) break;
        }
        InstanceFields instance_fields{};
        if (FrameCodec::RequiresInstance(op) &&
            !PhotonWireIO::Receive(stream, instance_fields.data(), instance_fields.size(), deadline, &crc, trace))
          break;
        SealFields seal_fields{};
        std::string batch_body;
        if (batch_seal) {
          batch_body.resize(length);
          if (!PhotonWireIO::Receive(stream, batch_body.data(), length, deadline, &crc, trace)) break;
        }
        if (op == Operation::Seal && !batch_seal &&
            !PhotonWireIO::Receive(stream, seal_fields.data(), seal_fields.size(), deadline, &crc, trace))
          break;
        RepairFields repair_fields{};
        if (op == Operation::Repair &&
            !PhotonWireIO::Receive(stream, repair_fields.data(), repair_fields.size(), deadline, &crc, trace))
          break;
        if ((append ? uint32_t(checksum) : checksum) != crc) {
          observed.code = Code::kCrcFailed;
          writer.Release();
          ++admission_stats.rpc_crc_failures;
          scope.outcome = kyte::AdmissionOutcome::Neutral;
          Respond(stream, Code::kCrcFailed, request, "RPC request CRC32C mismatch; storage not executed", deadline,
                  trace, UINT64_MAX, append);
          break;  // A damaged length may have lost framing; never reuse this stream.
        }
        if (FrameCodec::RequiresInstance(op))
          context.unique_id = FrameCodec::Decode(instance_fields, InstanceSlot::UniqueId);
        else if (op == Operation::Seal)
          context.unique_id = FrameCodec::Decode(seal_fields, SealSlot::UniqueId);
        else if (op == Operation::TrimRanges)
          context.unique_id = FrameCodec::Decode(request, HeaderSlot::UniqueId);
        else if (op == Operation::MarkReadOnly)
          context.unique_id = length;
        kytestore::tracing::StageTimer dispatch(trace->detail(), IoStage::Dispatch);
        events.Record("rpc_request");
        Result result;
        if (background_rpc && stopping)
          result = {Code::kUnavailable, "server draining before execution"};
        else if (background_rpc && deadline.Expired())
          result = IoDeadline::Rejected();
        else if (membership && !membership->MayServe(kytestore::SystemUtil::MonotonicMicros(), allocation)) {
          result = {Code::kUnavailable, membership->Rejection(kytestore::SystemUtil::MonotonicMicros())};
        } else if (batch_seal && membership && !membership->MatchesCluster(offset)) {
          result = {Code::kClusterMismatch, "Seal batch belongs to another physical cluster"};
        } else if (batch_seal && [&] {
                     for (size_t pos = 0; pos < length; pos += sizeof(DiskSealFields))
                       if (!Target(FrameCodec::DecodeDiskSeal(batch_body.data() + pos).chunk).store) return true;
                     return false;
                   }()) {
          result = {Code::kConflict, "seal spans RTCs"};
        } else if (batch_seal) {
          // For this operation the offset word carries the physical cluster ID (the high word of a Blob ID).
          // The whole bounded body passed CRC. Each item acquires only its own writer guard and reports after the
          // local journal is durable. A failed item cannot prevent later independent items from succeeding.
          assigned_offset = 0;
          for (size_t i = 0; i < length / sizeof(DiskSealFields); ++i) {
            const auto seal = FrameCodec::DecodeDiskSeal(batch_body.data() + i * sizeof(DiskSealFields));
            if (!seal.task || !seal.chunk || !seal.uid || !seal.revision || !seal.time || seal.end > INT64_MAX)
              continue;
            WriterGuard guard(*this, seal.chunk);
            if (!guard.Acquire(deadline, trace, 0).ok()) continue;
            const auto now = kytestore::SystemUtil::MonotonicMicros();
            if (stopping || deadline.ExpiredAt(now) || (membership && !membership->MayServe(now))) break;
            uint64_t observed_end = UINT64_MAX;
            const auto applied =
                Target(seal.chunk)
                    .store->FinalizeSeal(seal.chunk, seal.uid, {seal.revision, seal.end, seal.time}, observed_end);
            if (applied.ok() && observed_end == seal.end) {
              assigned_offset |= UINT64_C(1) << i;
            } else {
              LOG_EVERY_N_SECONDS(WARNING, 10,
                                  "seal_batch_unconfirmed cluster_id=%llu task=%llu chunk=%llu local_uid=%llu "
                                  "revision=%llu expected_eof=%llu observed_eof=%llu code=%s",
                                  (unsigned long long)offset, (unsigned long long)seal.task,
                                  (unsigned long long)seal.chunk, (unsigned long long)seal.uid,
                                  (unsigned long long)seal.revision, (unsigned long long)seal.end,
                                  (unsigned long long)observed_end, kytestore::client::CodeName(applied.code));
            }
          }
        } else if (op == Operation::ReplicaInfo || op == Operation::OpenReplica) {
          ChunkState state;
          result = op == Operation::OpenReplica ? store.OpenReplicaView(id, state) : store.ReplicaInfo(id, state);
          if (result.ok()) {
            if (op == Operation::OpenReplica) {
              view.store = &store;
              view.id = id;
              view.uid = state.unique_id;
              view.expires = IoDeadline(ChunkRepairOptions::kViewLifetimeUs);
            }
            const auto fields = FrameCodec::EncodeReplica(state.Descriptor());
            output.assign(reinterpret_cast<const char*>(fields.data()), fields.size());
          }
        } else if (op == Operation::ScheduleInstall) {
          result = repairer ? repairer->ScheduleInstall(id)
                            : Result{Code::kUnavailable, "repair topology client is not configured"};
        } else if (op == Operation::Repair) {
          ChunkRepairResult receipt;
          const ChunkRepairRequest repair{id, RepairKind(FrameCodec::Decode(repair_fields, RepairSlot::Kind)),
                                          FrameCodec::Decode(repair_fields, RepairSlot::FirstPage),
                                          FrameCodec::Decode(repair_fields, RepairSlot::PageCount),
                                          FrameCodec::Decode(repair_fields, RepairSlot::TimeoutUs)};
          if (repair.ValidTimeout()) deadline = PhotonWireIO::Deadline(repair.timeout_us);
          result = repairer ? repairer->Repair(repair, receipt, deadline)
                            : Result{Code::kUnavailable, "repair topology client is not configured"};
          if (result.ok()) {
            RepairReply reply{};
            FrameCodec::Encode(reply, RepairReplySlot::UniqueId, receipt.unique_id);
            FrameCodec::Encode(reply, RepairReplySlot::VerifiedBytes, receipt.verified_bytes);
            FrameCodec::Encode(reply, RepairReplySlot::Published, receipt.published);
            output.assign(reinterpret_cast<const char*>(reply.data()), reply.size());
          }
        } else if (op == Operation::Inventory) {
          kytestore::protocol::ChunkInventoryPage page;
          const kytestore::protocol::InventoryCursor cursor{id, offset,
                                                            FrameCodec::Decode(request, HeaderSlot::UniqueId)};
          result = routing.inventory ? routing.inventory(cursor, length, page) : store.Inventory(cursor, length, page);
          if (result.ok()) output = page.Encode();
        } else if (op == Operation::Info) {
          ChunkInfo info;
          result = store.GetInfo(id, info, FrameCodec::Decode(request, HeaderSlot::UniqueId));
          if (result.ok()) {
            const auto fields = FrameCodec::EncodeInfo(info);
            output.assign(reinterpret_cast<const char*>(fields.data()), fields.size());
          }
          events.Record("chunk_complete");
        } else if (multi) {
          context.unique_id = FrameCodec::Decode(request, HeaderSlot::UniqueId);
          result = independent->Run(
              routing.route, [this](uint64_t chunk) { return Target(chunk).store; }, {id, context.unique_id}, length,
              deadline, trace, context, read_helpers);
          if (result.ok()) {
            ++metrics.batch_read_requests;
            metrics.batch_read_items += offset;
            metrics.batch_read_failed_items += independent->reply.Failed();
            ++metrics.batch_read_size[offset - 1];
          }
          events.Record("chunk_complete");
        } else if (sparse) {
          context.unique_id = FrameCodec::Decode(request, HeaderSlot::UniqueId);
          result = batch->Run(store, id, context.unique_id, length, deadline, trace, context, read_helpers,
                              options.read_merge);
          if (result.ok()) {
            ++metrics.multi_read_requests;
            metrics.multi_read_ranges += offset;
            const auto& counters = batch->Counters();
            metrics.multi_read_saved_ios += counters.saved_ios;
            metrics.multi_read_shared_pages += counters.shared_pages;
            metrics.multi_read_hole_pages += counters.hole_pages;
            metrics.multi_read_split_retries += counters.split_retries;
            metrics.multi_read_failed_ranges += batch->reply.Failed();
          }
          events.Record("chunk_complete");
        } else if (op == Operation::Read) {
          // Reads do not wait for the writer mutex. LocalChunkStore pins the old
          // committed tail and hides any uncompleted append length.
          if (view.id) {
            result = store.ReadReplicaRange(id, view.uid, offset, length, read_output, view.last_sn, trace, deadline);
            if (result.ok()) {
              view.next = offset + length;
              view.expires = IoDeadline(ChunkRepairOptions::kViewLifetimeUs);
            }
          } else
            result = store.Read(id, offset, length, read_output, trace, deadline,
                                FrameCodec::Decode(request, HeaderSlot::UniqueId));
          events.Record("chunk_complete");
        } else {
          ChunkFreezeToken token{};
          uint64_t seal_uid = 0;
          if (op == Operation::Seal) {
            seal_uid = FrameCodec::Decode(seal_fields, SealSlot::UniqueId);
            token = {FrameCodec::Decode(seal_fields, SealSlot::WriterEpoch),
                     FrameCodec::Decode(seal_fields, SealSlot::FreezeOperationId)};
            if (!seal_uid || (!token.Empty() && (!token.Valid() || source != uint64_t(RpcRequestSource::Internal))) ||
                (freezing && (!token.Valid() || FrameCodec::Decode(seal_fields, SealSlot::Revision) ||
                              FrameCodec::Decode(seal_fields, SealSlot::Time))))
              result = {Code::kInvalidArgument, "invalid writer recovery request"};
            if (result.ok() && freezing) {
              // A stale UID must not cancel writes queued against its replacement.
              ChunkState current;
              result = store.ReplicaInfo(id, current);
              if (result.ok() && current.unique_id != seal_uid)
                result = {Code::kConflict, "freeze target unique_id changed"};
            }
          }
          if (result.ok()) result = writer.Acquire(deadline, trace, op == Operation::Append ? length : 0, freezing);
          if (result.ok()) {
            const auto now = kytestore::SystemUtil::MonotonicMicros();
            if (stopping)
              result = {Code::kUnavailable, "server draining before execution"};
            else if (membership && !membership->MayServe(now, allocation))
              result = {Code::kUnavailable, membership->Rejection(now)};
            else if (deadline.ExpiredAt(now))
              result = IoDeadline::Rejected();
            else if (op == Operation::Create)
              result = store.Create(id, create_options, &created_uid);
            else if (op == Operation::Append) {
              result = store.Append(id, append_uid, input, trace, deadline, wire_op & FrameCodec::kGroupedAppend,
                                    &assigned_offset, append);
            } else if (freezing) {
              ChunkInfo info;
              // Reserve the receipt before the irreversible journal update.
              output.resize(InfoFields{}.size());
              result = store.FreezeChunk(id, seal_uid, token, info);
              if (result.ok()) {
                const auto fields = FrameCodec::EncodeInfo(info);
                std::memcpy(output.data(), fields.data(), fields.size());
                assigned_offset = info.length;
              }
            } else if (op == Operation::Seal)
              result = store.FinalizeSeal(id, seal_uid,
                                          {FrameCodec::Decode(seal_fields, SealSlot::Revision), offset,
                                           FrameCodec::Decode(seal_fields, SealSlot::Time)},
                                          assigned_offset, token);
            else if (op == Operation::Quarantine)
              result = repairer ? repairer->Quarantine(id, offset, length, deadline)
                                : Result{Code::kUnavailable, "repair topology client is not configured"};
            else if (op == Operation::Sync)
              result = store.SyncChunk(id, context.unique_id, offset);
            else if (op == Operation::Delete)
              result = store.Delete(id, FrameCodec::Decode(instance_fields, InstanceSlot::UniqueId));
            else if (op == Operation::MarkReadOnly)
              result = store.MarkReadOnly(id, length, offset);
            else if (op == Operation::TrimRanges)
              result = store.TrimClusters(id, context.unique_id, TrimFrame::Decode(trims));
            else if (op == Operation::Trim)
              result = store.Trim(id, FrameCodec::Decode(instance_fields, InstanceSlot::UniqueId), offset, length);
            else
              result = {Code::kProtocolError, "unhandled RPC operation"};
          }
          writer.Release();
          events.Record("chunk_complete");
        }
        dispatch.Stop();
        const auto* grouped = multi ? &independent->reply : sparse ? &batch->reply : nullptr;
        observed.code = grouped && result.ok() ? grouped->Error() : result.code;
        const bool service_error =
            kytestore::client::IsServiceError(result.cause == Code::kOk ? observed.code : result.cause);
        if (result.code == Code::kOutcomeUnknown && result.cause != Code::kOk)
          result.message.insert(0, std::string(kytestore::client::CodeName(result.cause)) + ": ");
        if (!result.ok() && result.code != Code::kBusy)
          LOG_EVERY_N_SECONDS(
              WARNING, 1, "rpc_failed op=%llu chunk=%llu offset=%llu length=%llu tag=%llu code=%s reason=%s",
              (unsigned long long)op, (unsigned long long)id, (unsigned long long)offset, (unsigned long long)length,
              (unsigned long long)FrameCodec::Decode(request, HeaderSlot::Tag),
              kytestore::client::CodeName(result.code), result.message.c_str());
        if (result.ok() && (op == Operation::Append || reading)) {
          const auto bytes = grouped ? grouped->Payload() : length;
          metrics.operations[observed.operation].bytes += bytes;
          IoTrace::Size(trace, IoSize::Request, bytes);
        }
        if (service_error)
          ++admission_stats.service_errors;
        else if (observed.code != Code::kOk)
          ++admission_stats.business_errors;
        else
          ++admission_stats.successful;
        const std::string_view body = result.ok() ? std::string_view(output) : std::string_view(result.message);
        const auto reply_deadline = observed.code == Code::kDeadlineExceeded && (reading || result.data_io_not_started)
                                        ? PhotonWireIO::Deadline(options.rejected_drain_timeout_us)
                                        : deadline;
        bool sent;
        if (result.ok() && grouped) {
          sent = multi ? independent->Send(stream, request, reply_deadline, trace)
                       : batch->Send(stream, request, reply_deadline, trace);
          if (sent) ChunkWireTrace::ResponseComplete(stream);
          RequestTrace::Finish(trace, sent, observed.code);
        } else
          sent = result.ok() && op == Operation::Read
                     ? RespondPages(store, stream, request, read_output, reply_deadline, trace, view.id.has_value(),
                                    descriptor)
                     : Respond(stream, result.code, request, body, reply_deadline, trace,
                               op == Operation::Create ? created_uid : assigned_offset, append, result.cause);
        if (!sent) {
          observed.code = kytestore::client::IoCode(errno);
          ++admission_stats.transport_errors;
          break;
        }
        // Expected business errors are neutral: fast NotFound/Conflict/etc must
        // neither dilute successful IO latency nor trigger failure-rate backoff.
        if (observed.code == Code::kOk)
          scope.outcome = kyte::AdmissionOutcome::Success;
        else if (result.admission_neutral || (!service_error && observed.code != Code::kBusy))
          scope.outcome = kyte::AdmissionOutcome::Neutral;
        if (observed.code == Code::kOk && RtcRoute::Data(op))
          metrics.rtc[routing.route.index].bytes += grouped ? grouped->Payload() : length;
        events.Record("rpc_response");
        if (view.id && !result.ok()) break;
        wait_for_request = tcp_fd >= 0 && reading && result.ok() && !view.id;
        continue;
      } catch (const std::bad_alloc&) {
        observed.code = Code::kOutOfMemory;
      } catch (...) {
        observed.code = Code::kInternal;
      }
      ++admission_stats.service_errors;
      Respond(stream, observed.code, request, kytestore::client::CodeName(observed.code),
              PhotonWireIO::Deadline(options.rejected_drain_timeout_us), trace, UINT64_MAX, append);
      return;
    }
  }
};
PhotonChunkServer::PhotonChunkServer(LocalChunkStore& store, PhotonChunkServerOptions options)
    : impl_(std::make_unique<Impl>(store, options)) {}
PhotonChunkServer::~PhotonChunkServer() { Stop(); }
Result PhotonChunkServer::InspectRequests() {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) return {Code::kInvalidArgument, "RPC watchdog owner"};
  impl_->admission.Tick(kytestore::SystemUtil::MonotonicMicros());
  const auto& stats = impl_->admission.snapshot();
  if (stats.oldest_age_us > impl_->options.request_timeout_us)
    LOG_EVERY_N_SECONDS(ERROR, 5, "rpc_stalled oldest_us=%llu inflight=%llu bytes=%llu store_fenced=%u",
                        (unsigned long long)stats.oldest_age_us, (unsigned long long)stats.inflight,
                        (unsigned long long)stats.inflight_bytes, unsigned(impl_->store.IsFenced()));
  return {};
}
Result PhotonChunkServer::Configure(Routing routing) {
  RtcRoute validated;
  const auto route = routing.route;
  if (!route.workers || !RtcRoute::Decode(route.Encode(), validated) || routing.local.size() != route.partitions)
    return {Code::kInvalidArgument, "invalid partition table"};
  for (unsigned p = 0; p < route.partitions; ++p) {
    auto& slot = routing.local[p];
    if (bool(slot.store) != (p % route.workers == route.index))
      return {Code::kInvalidArgument, "partition owner mismatch"};
    if (slot.store)
      slot.store->SetCooperativeYield(&RpcTransport::YieldOwner, [](uint64_t us) { photon::thread_usleep(us); });
  }
  impl_->routing = std::move(routing);
  return {};
}
void PhotonChunkServer::AcceptBound(PendingBind pending) {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner || !impl_->routing.route.index) std::terminate();
  auto acknowledge = [self = impl_.get(), request = pending.request](RpcConnectionPool::Connection stream) {
    PhotonWireIO::Deadline deadline(self->options.request_timeout_us);
    return self->Respond(stream, Code::kOk, request, self->target_identity, deadline, nullptr,
                         self->routing.route.Encode());
  };
  if (!impl_->connections.Accept(std::move(pending.socket), kytestore::TransportProtocol::kTCP, std::move(acknowledge)))
    ++impl_->admission_stats.connection_rejections;
}
void PhotonChunkServer::SetRepairer(ChunkRepairer* repairer) { impl_->repairer = repairer; }
void PhotonChunkServer::SetMembership(ChunkServerMembership* membership) { impl_->membership = membership; }
Result PhotonChunkServer::Start(uint16_t port) { return StartImpl(port, true); }
Result PhotonChunkServer::StartListener(uint16_t port) { return StartImpl(port, false); }
Result PhotonChunkServer::StartImpl(uint16_t port, bool embedded_watchdog) try {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) return {Code::kInvalidArgument, {}};
  photon::scoped_lock lifecycle(impl_->lifecycle_lock);
  if (impl_->tcp.socket || impl_->rdma.socket || !impl_->connections.Empty()) return {Code::kInvalidArgument, {}};
  impl_->creates.limit = impl_->store.GetIoResources(false).blob_creates.limit;
  // Standalone hosts supply the mounted identities. Embedded stores have a
  // process-local identity for the lifetime of this server object.
  for (auto* id : {&impl_->options.node_id, &impl_->options.disk_id}) {
    if (id->empty()) {
      auto result = StoreIdentity::RandomId(*id);
      if (!result.ok()) return result;
    }
  }
  kytestore::ChunkServerTarget target{impl_->options.node_id, impl_->options.disk_id};
  if (!target.Valid()) return {Code::kInvalidArgument, "invalid RPC node or disk identity"};
  impl_->target_identity = FrameCodec::EncodeTarget(target);
  if (!impl_->options.connections.Valid() || impl_->options.metrics_sample_every > 1000000 ||
      !impl_->options.request_timeout_us || impl_->options.request_timeout_us > RuntimeDefaults::kMaxTimeoutUs ||
      !impl_->options.rejected_drain_timeout_us ||
      impl_->options.rejected_drain_timeout_us > RuntimeDefaults::kMaxTimeoutUs)
    return {Code::kInvalidArgument, "invalid fixed server options"};
  using Mode = kytestore::ChunkListenerMode;
  const auto mode = impl_->options.listen_mode;
  if (mode != Mode::Tcp && mode != Mode::Rdma && mode != Mode::Both)
    return {Code::kInvalidArgument, "invalid ChunkServer listener selection"};
  // Bind every requested port before starting any handler or publishing membership. Roll back both on failure.
  if (!impl_->routing.route.index && mode != Mode::Rdma) {
    auto r = impl_->OpenListener(impl_->tcp, port);
    if (!r.ok()) return r;
  }
  if (mode != Mode::Tcp) {
    const auto rdma_port = mode == Mode::Rdma && !impl_->options.rdma_port ? port : impl_->options.rdma_port;
    auto r = impl_->OpenListener(impl_->rdma, rdma_port);
    if (!r.ok()) {
      impl_->CloseConnections();
      return r;
    }
  }
  impl_->stopping = false;
  impl_->connections.Start();
  for (auto* listener : {&impl_->tcp, &impl_->rdma}) {
    if (!listener->socket) continue;
    listener->fiber = PhotonMemory::Create([self = impl_.get(), listener] { self->Accept(*listener); });
    if (!listener->fiber) {
      impl_->CloseConnections();
      return {Code::kOutOfMemory, "could not start ChunkServer accept fiber"};
    }
    listener->join = photon::thread_enable_join(listener->fiber);
  }
  if (embedded_watchdog) {
    auto result = impl_->embedded_scheduler.Start({{MaintenanceTask::RpcWatchdog, MaintenanceSchedule::kWatchdogUs,
                                                    [this](const std::atomic<bool>&) { return InspectRequests(); }}});
    if (!result.ok()) impl_->CloseConnections();
    return result;
  }
  return {};
} catch (const std::bad_alloc&) {
  Stop();
  return {Code::kOutOfMemory, {}};
} catch (...) {
  Stop();
  return {Code::kInternal, {}};
}
void PhotonChunkServer::Impl::CloseConnections() {
  if (!tcp.socket && !rdma.socket && (!routing.route.index || stopping)) return;
  stopping = true;
  pressure.Reset();
  connections.Close();
  embedded_scheduler.Stop();
  for (auto* listener : {&tcp, &rdma})
    if (listener->fiber) photon::thread_interrupt(listener->fiber);
  for (auto* listener : {&tcp, &rdma}) {
    if (listener->join) photon::thread_join(listener->join);
    listener->fiber = nullptr;
    listener->join = nullptr;
    listener->socket.reset();
    listener->port = 0;
  }
  LOG(INFO, "rpc_shutdown active_handlers=%llu", (unsigned long long)connections.Stats().active);
}
void PhotonChunkServer::CloseConnections() {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  photon::scoped_lock lifecycle(impl_->lifecycle_lock);
  impl_->CloseConnections();
}
void PhotonChunkServer::Stop() {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  photon::scoped_lock lifecycle(impl_->lifecycle_lock);
  impl_->CloseConnections();
  // Keep handler state alive until all request fibers leave. Disk IO is not cancelled.
  while (!impl_->connections.Empty()) photon::thread_usleep(1000);
  impl_->read_helpers.Drain();
}
uint16_t PhotonChunkServer::port() const { return impl_->tcp.port; }
uint16_t PhotonChunkServer::rdma_port() const { return impl_->rdma.port; }
const PhotonChunkServerOptions& PhotonChunkServer::Options() const { return impl_->options; }
void PhotonChunkServer::UpdateRpcTuning(const PhotonChunkServerOptions& o) {
  impl_->options.metrics_sample_every = o.metrics_sample_every;
  impl_->options.request_timeout_us = o.request_timeout_us;
  impl_->options.rejected_drain_timeout_us = o.rejected_drain_timeout_us;
}
kyte::AdmissionConfig PhotonChunkServer::GetAdmissionConfig() const {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  return impl_->admission.config();
}
Result PhotonChunkServer::UpdateAdmissionConfig(const kyte::AdmissionConfig& config) {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) return {Code::kInvalidArgument, "server owner"};
  if (config.max_inflight_bytes > impl_->options.admission_byte_ceiling)
    return {Code::kInvalidArgument, "online admission exceeds startup byte budget"};
  std::string reason;
  if (!kyte::AdmissionController::ValidateConfig(config, &reason)) return {Code::kInvalidArgument, reason};
  if (!impl_->admission.UpdateConfig(config, kytestore::SystemUtil::MonotonicMicros()))
    return {Code::kInvalidArgument, "admission update"};
  impl_->pressure.Reset();
  return {};
}
kyte::AdmissionSnapshot PhotonChunkServer::GetAdmissionSnapshot() const {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  auto snapshot = impl_->admission.snapshot();
  snapshot.pressure = impl_->pressure.stats();
  if (impl_->routing.account) impl_->routing.account(&snapshot, nullptr);
  return snapshot;
}
RpcAdmissionStats PhotonChunkServer::GetRpcAdmissionStats() const {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  auto s = impl_->admission_stats;
  if (impl_->routing.account) impl_->routing.account(nullptr, &s);
  return s;
}
RpcConnectionStats PhotonChunkServer::GetConnectionStats() const {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  if (impl_->routing.aggregate) return GetMetricsSnapshot(false).connections;
  return impl_->connections.Stats();
}
RpcMetricsSnapshot PhotonChunkServer::GetMetricsSnapshot(bool include_disk_allocation) const {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  auto result = impl_->metrics;
  result.sample_every = impl_->options.metrics_sample_every;
  result.store_fenced = impl_->store.IsFenced();
  result.resources = impl_->store.GetIoResources(include_disk_allocation);
  result.trim_reads = impl_->store.GetTrimReadMetrics();
  result.writer_wait = impl_->writer_waiters.Snapshot();
  result.writer_chunks = impl_->locks.size();
  result.repair_rpc = impl_->repair_requests.Snapshot();
  result.connections = impl_->connections.Stats();
  result.rtc_count = impl_->routing.route.workers;
  result.rtc[impl_->routing.route.index].active = result.connections.active;
  if (impl_->routing.aggregate) impl_->routing.aggregate(result);
  return result;
}
const std::vector<RtcEvent>& PhotonChunkServer::CaptureRtcEvents() { return impl_->events.Start(); }
}  // namespace kyte::v2::local
