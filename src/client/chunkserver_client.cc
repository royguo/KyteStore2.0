#include "client/chunkserver_client.h"

#include <photon/thread/thread.h>
#include <poll.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <cstring>
#include <optional>
#include <utility>

#include "client/metrics.h"
#include "common/append_dispatch_probe.h"
#include "common/log.h"
#include "common/system_util.h"
#include "protocol/multi_read_chunk.h"
#include "protocol/trim_ranges.h"
#include "transport/chunk_iovec.h"
#include "transport/chunk_socket.h"
#ifdef KYTE_ENABLE_RDMA
#include "transport/rdma/direct.h"
#endif
#include "transport/photon_wire.h"
namespace kytestore::client {
using namespace kytestore::wire;
class ClientTransport {
 public:
  static Result Error(bool sent = false, bool mutation = false) {
    const int error = errno;
    const bool disconnected = error == ECONNRESET || error == EPIPE || error == ENOTCONN || error == ECONNABORTED ||
                              error == ESHUTDOWN || error == ENETRESET;
    const bool uncertain = sent && (mutation || disconnected);
    auto result =
        NormalizeTransport({Code::kIoError, std::string("transport: ") + std::strerror(error), true, uncertain, error});
    result.transport_before_send = !sent;
    return result;
  }
};

struct ChunkServerClient::Impl {
  TransportProtocol transport = TransportProtocol::kTCP;  // Actual transport of the bound data stream.
  kytestore_rdma_qp_info_t qp{};         // Verified CS limits on this bound connection, zero on TCP or an older peer.
  RequestOrigin source;                  // Request origin used in framing.
  ChunkServerTarget bound_target;        // Stable node and disk verified on this connection.
  bool explicitly_bound = false;         // Target validation was explicitly requested.
  ChunkWireTrace::Sampler wire_sampler;  // Selects physical data RPCs on this lane when requested.
  explicit Impl(RequestOrigin s) : source(s) {}
  std::unique_ptr<photon::net::ISocketClient> dialer;  // Socket client used to establish the connection.
  std::unique_ptr<photon::net::ISocketStream> stream;  // Currently connected RPC stream.
  struct WorkerSocket {
    std::unique_ptr<photon::net::ISocketClient> client;  // Outlives the worker stream.
    std::unique_ptr<photon::net::ISocketStream> socket;  // Opened on first use under the lane lock.
    uint64_t last_request_us = 0;                        // Preflight disconnect probe before reusing the stream.
    uint64_t idle_since_us = 0;  // Zero while binding or issuing a request, including any Photon waits.
  };
  bool batch_reads = false;                             // Confirmed by this stream on TCP BindTarget.
  RtcRoute layout;                                      // Negotiated on the primary, checked again for every secondary.
  std::vector<WorkerSocket> workers;                    // RTC 1..N-1, RTC 0 owns the original connection.
  photon::net::EndPoint worker_endpoint;                // All workers share the advertised TCP port.
  photon::mutex lock;                                   // Serializes exchanges on the stream.
  long owner = kytestore::SystemUtil::ThreadId();       // Thread owning the Photon connection.
  uint64_t timeout = ClientOptions::kDefaultTimeoutUs;  // Request timeout in microseconds.
  uint64_t sequence = 0;                                // Next RPC correlation sequence.
  uint64_t last_request_us = 0;                         // Timestamp of the latest request in microseconds.
  // Shared across the SDK's lanes for accounting only. A direct Chunk client has no counter.
  std::atomic<uint32_t>* worker_sockets = nullptr;
  void ResetWorkers() {
    if (worker_sockets) {
      uint32_t live = 0;
      for (const auto& w : workers) live += bool(w.socket);
      if (live) worker_sockets->fetch_sub(live, std::memory_order_relaxed);
    }
    // Detach the entire layout before closing sockets. A close may yield to the idle sweep.
    std::vector<WorkerSocket> retired;
    retired.swap(workers);
  }
  void DropFailedStream() {
    if (transport == TransportProtocol::kRDMA) failed_rdma_stream = true;
    ResetWorkers();
    stream.reset();
  }
  bool failed_rdma_stream = false;  // Prefer the alternative on the next bind after this lane loses an RDMA stream.
  Result DialAndBind(TransportProtocol protocol, const std::string& host, uint16_t port, uint64_t budget,
                     const ChunkServerTarget& expected, ChunkServerTarget* observed, kytestore_rdma_params_t params) {
    PhotonWireIO::Deadline deadline(budget);
    std::unique_ptr<photon::net::ISocketClient> client(ChunkSocket::Client(protocol, params));
    if (!client) return ClientTransport::Error();
    client->timeout(budget);
    std::unique_ptr<photon::net::ISocketStream> socket(
        client->connect(photon::net::EndPoint(photon::net::IPAddr(host.c_str()), port)));
    if (!socket) return ClientTransport::Error();
    ChunkServerTarget actual;
    kytestore_rdma_qp_info_t negotiated{};
    kytestore_rdma_qp_info_t* report = nullptr;
#ifdef KYTE_ENABLE_RDMA
    if (protocol == TransportProtocol::kRDMA && rdma::ReportsPlan(socket.get())) report = &negotiated;
#endif
    RtcRoute route{0, 0, 0};
    uint64_t capabilities = 0;
    auto* probe = protocol == TransportProtocol::kTCP ? &route : nullptr;
    auto result = PhotonWireIO::BindTarget(socket.get(), source, expected.Empty() ? bound_target : expected, actual,
                                           deadline, report, probe, &capabilities);
    if (observed) *observed = actual;
    if (!result.ok()) return result;
    batch_reads = capabilities & BatchReadFrame::kCapability;
    layout = route;
    ResetWorkers();
    if (route.workers > 1) {
      workers.resize(route.workers - 1);
      worker_endpoint = photon::net::EndPoint(photon::net::IPAddr(host.c_str()), port);
    }
    last_request_us = SystemUtil::MonotonicMicros();
    failed_rdma_stream = false;
    transport = protocol;
    qp = negotiated;
    bound_target = std::move(actual);
    explicitly_bound = expected.Valid();
    dialer = std::move(client);
    stream = std::move(socket);
    return {};
  }
  // Bind before sending application bytes. Validate both disk identity and the
  // number of workers so a restarted disk can never inherit a stale routing table.
  Result OpenWorker(unsigned index, const PhotonWireIO::Deadline& deadline, uint64_t now) {
    auto& worker = workers[index - 1];
    worker.idle_since_us = 0;
    // Probe this particular connection before reusing it for a mutation. A
    // closed idle socket is safe to replace only before sending any RPC bytes.
    if (worker.socket && now - worker.last_request_us >= ClientOptions::kIdlePeerProbeUs &&
        ChunkSocket::IdleDisconnected(TransportProtocol::kTCP, worker.socket.get())) {
      if (worker_sockets) worker_sockets->fetch_sub(1, std::memory_order_relaxed);
      worker.socket.reset();
      worker.client.reset();
    }
    worker.last_request_us = now;
    if (worker.socket) return {};
    std::unique_ptr<photon::net::ISocketClient> client(ChunkSocket::Client(TransportProtocol::kTCP));
    if (!client) return ClientTransport::Error();
    const auto left = deadline.Remaining();
    if (!left) return PhotonWireIO::Deadline::Rejected();
    client->timeout(left);
    std::unique_ptr<photon::net::ISocketStream> socket(client->connect(worker_endpoint));
    if (!socket) return ClientTransport::Error();
    ChunkServerTarget actual;
    RtcRoute route{unsigned(workers.size() + 1), index, layout.partitions};
    uint64_t capabilities = 0;
    auto result =
        PhotonWireIO::BindTarget(socket.get(), source, bound_target, actual, deadline, nullptr, &route, &capabilities);
    if (result.ok() && batch_reads && !(capabilities & BatchReadFrame::kCapability))
      return {Code::kUnavailable, "RTC capability changed during bind", true};
    if (!result.ok()) return result;
    worker.client = std::move(client);
    worker.socket = std::move(socket);
    if (worker_sockets) worker_sockets->fetch_add(1, std::memory_order_relaxed);
    return {};
  }
  unsigned Worker(Operation op, uint64_t id) const { return workers.empty() ? 0 : layout.Owner(op, id); }
  // A lane owns the stream and has no pending replies here. Readability means EOF, error or a stray frame.
  bool IdleDisconnected(uint64_t now) const {
    if (!stream) return true;
    if (!last_request_us || now - last_request_us < ClientOptions::kIdlePeerProbeUs) return false;
    return ChunkSocket::IdleDisconnected(transport, stream.get());
  }
  Result MutateInstance(Operation op, uint64_t id, uint64_t uid, uint64_t offset, uint64_t length) {
    if (!uid) return {Code::kInvalidArgument, "local unique_id is required"};
    InstanceFields fields;
    FrameCodec::Encode(fields, InstanceSlot::UniqueId, uid);
    const std::string_view input(reinterpret_cast<const char*>(fields.data()), fields.size());
    std::string output;
    return Call(op, id, offset, length, {&input, 1}, output);
  }
  Result Call(Operation op, uint64_t id, uint64_t offset, uint64_t length, std::span<const std::string_view> input,
              std::string& output, void* direct = nullptr, ClientGroupTrace* trace = nullptr, bool grouped = false,
              uint64_t* actual_offset = nullptr, kytestore_append_info_t* receipt = nullptr,
              std::span<const iovec> destination = {}, uint64_t operation_timeout = 0, uint64_t expect_uid = 0,
              kytestore_seal_info_t* seal = nullptr, std::optional<SealMode> recovery_mode = std::nullopt,
              uint64_t receipt_deadline_us = 0, std::span<kytestore_chunk_read_range_t> sparse = {}) {
    if (kytestore::SystemUtil::ThreadId() != owner) return {Code::kInvalidArgument, "wrong client owner thread"};
    if (source != RequestOrigin::Sdk && source != RequestOrigin::Internal)
      return {Code::kInvalidArgument, "RPC source"};
    if (op == Operation::Append || op == Operation::Read || op == Operation::Trim) {
      auto range = ValidateRange(offset, length);
      if (!range.ok()) return range;
    }
    if (op == Operation::Append || op == Operation::Read) {
      auto valid = ValidatePayload(length);
      if (!valid.ok()) return valid;
    }
    if (input.size() > ClientOptions::kMaxAppendBatch) return {Code::kInvalidArgument, "too many append segments"};
    if ((op == Operation::Append || op == Operation::Read) && length > KYTESTORE_CHUNK_IO_LIMIT) {
      // The Blob planner normally splits before fan-out. Chunk clients, recovery and
      // vector reads also have to respect the frame limit, under one absolute deadline.
      LOG_EVERY_N_SECONDS(WARNING, 30,
                          "chunk_large_io chunk=%llu bytes=%llu split at 8MiB, atomicity is not guaranteed",
                          (unsigned long long)id, (unsigned long long)length);
      PhotonWireIO::Deadline budget(operation_timeout ? operation_timeout : timeout);
      const bool write = op == Operation::Append;
      std::string assembled;
      if (!write && !direct && destination.empty()) {
        assembled.resize(length);
        direct = assembled.data();
      }
      std::vector<iovec> vectors;
      vectors.reserve(destination.size());
      std::array<std::string_view, ClientOptions::kMaxAppendBatch> pieces;
      size_t part = 0, skip = 0;
      for (size_t done = 0; done < length;) {
        const size_t bytes = std::min<uint64_t>(length - done, KYTESTORE_CHUNK_IO_LIMIT);
        size_t n = 0;
        vectors.clear();
        if (write || !destination.empty()) {
          for (size_t left = bytes; left;) {
            if (part >= (write ? input.size() : destination.size()))
              return {Code::kInvalidArgument, "incomplete IO vector"};
            const auto size = write ? input[part].size() : destination[part].iov_len;
            const auto take = std::min(left, size - skip);
            if (take && write) pieces[n++] = input[part].substr(skip, take);
            if (take && !write) vectors.push_back({static_cast<char*>(destination[part].iov_base) + skip, take});
            if ((skip += take) == size) {
              ++part;
              skip = 0;
            }
            left -= take;
          }
        }
        std::string unused;
        const auto left = budget.Remaining();
        auto status = left ? Call(op, id, offset + done, bytes, std::span(pieces).first(n), unused,
                                  direct ? static_cast<char*>(direct) + done : nullptr, trace, grouped, actual_offset,
                                  receipt, vectors, left, expect_uid, nullptr, std::nullopt, receipt_deadline_us)
                           : PhotonWireIO::Deadline::Rejected();
        if (!status.ok()) {
          if (!write || !done) return status;
          // A later pre-send failure must never make a confirmed prefix safe to replay.
          if (receipt) receipt->assigned_offset = UINT64_MAX;
          if (actual_offset) *actual_offset = UINT64_MAX;
          status.transport_before_send = false;
          status.request_may_have_executed = true;
          return UnknownMutation(std::move(status));
        }
        done += bytes;
      }
      if (write && actual_offset) *actual_offset = offset;
      if (write && receipt) receipt->assigned_offset = offset;
      if (!assembled.empty()) output = std::move(assembled);
      return {};
    }
    photon::scoped_lock guard(lock);
    if (!explicitly_bound && (recovery_mode || op == Operation::TrimRanges || op == Operation::Inventory ||
                              (op == Operation::Delete && offset == uint64_t(DeleteMode::Notify))))
      return {Code::kInvalidArgument, "physical notification or recovery requires an expected node and disk"};
    if (!stream) return {Code::kUnavailable, "client disconnected", true, false};
    const auto now = SystemUtil::MonotonicMicros();
    const auto index = Worker(op, id);
    if (!index && IdleDisconnected(now)) {
      DropFailedStream();
      Result lost{Code::kUnavailable, "idle ChunkServer connection closed before send", true, false};
      lost.transport_before_send = true;
      return lost;
    }
    PhotonWireIO::Deadline deadline(operation_timeout ? operation_timeout : timeout);
    auto* selected = stream.get();
    if (index) {
      auto result = OpenWorker(index, deadline, now);
      if (!result.ok()) {
        DropFailedStream();
        result.transport_before_send = true;
        result.data_io_not_started = true;
        return result;
      }
      selected = workers[index - 1].socket.get();
    } else {
      last_request_us = now;
    }
    // Start the idle interval on completion, never at dispatch. An error may have
    // dropped the layout altogether, so never retain a reference across the RPC.
    struct WorkerUse {
      Impl& lane;
      unsigned index;
      ~WorkerUse() {
        if (index && lane.worker_sockets && index <= lane.workers.size())
          lane.workers[index - 1].idle_since_us = SystemUtil::MonotonicMicros();
      }
    } use{*this, index};
    Header request{};
    const auto tag = ++sequence;
    const auto tracing = wire_sampler.Select(kytestore::tracing::Context::Options(), op, source);
    ChunkStream socket{selected, transport};
    ChunkWireTrace wire_trace(socket, tracing, op, false, id, tag, now,
                              {expect_uid, bound_target.node_id, bound_target.disk_id});
    FrameCodec::SetTraceOptions(request, tracing);
    FrameCodec::Encode(request, HeaderSlot::UniqueId, expect_uid);
    const bool freezing = recovery_mode == SealMode::FreezeAtLocalEnd;
    if (recovery_mode) FrameCodec::Encode(request, HeaderSlot::SealMode, uint64_t(*recovery_mode));
    FrameCodec::Encode(request, HeaderSlot::Magic, kMagic);
    FrameCodec::Encode(
        request, HeaderSlot::OperationOrStatus,
        FrameCodec::OperationWord(op, (recovery_mode || op == Operation::TrimRanges) ? RequestOrigin::Internal : source,
                                  grouped));
    FrameCodec::Encode(request, HeaderSlot::ChunkId, id);
    FrameCodec::Encode(request, HeaderSlot::Offset, offset);
    FrameCodec::Encode(request, HeaderSlot::Length, length);
    FrameCodec::Encode(request, HeaderSlot::Tag, tag);
    std::array<iovec, ClientOptions::kMaxAppendBatch + 1> vectors{};
    vectors[0] = {request.data(), request.size()};
    for (size_t i = 0; i < input.size(); ++i) vectors[i + 1] = {const_cast<char*>(input[i].data()), input[i].size()};
    std::span<iovec> outgoing(vectors.data(), 1 + input.size());
#ifdef KYTE_ENABLE_RDMA
    // A string-returning Read publishes its temporary destination only after the final CRC passes.
    std::string read_storage;
    rdma::Exposure exposure;
    if (transport == TransportProtocol::kRDMA && source == RequestOrigin::Sdk &&
        (op == Operation::Read || op == Operation::Append) && rdma::Eligible(socket, length, op == Operation::Append)) {
      iovec single{direct, size_t(length)};
      if (op == Operation::Read && !direct && destination.empty()) {
        read_storage.resize(length);
        direct = single.iov_base = read_storage.data();
      }
      const auto buffers = op == Operation::Append ? std::span<const iovec>(outgoing.subspan(1))
                           : destination.empty()   ? std::span<const iovec>(&single, 1)
                                                   : destination;
      if (exposure.Prepare(socket, buffers, op == Operation::Append))
        FrameCodec::SetDirectCount(request, exposure.count);
    }
#endif
    {
      ClientStageScope checksum(trace, KYTESTORE_CLIENT_REQUEST_CRC);
      if (trace) {
        KYTE_FAULT_DELAY("client.request_crc", photon::thread_usleep);
      }
      if (!PhotonWireIO::ChecksumRequest(request, input, deadline, nullptr,
                                         trace ? trace->Time(KYTESTORE_CLIENT_REQUEST_CRC_WORK) : nullptr))
        return {Code::kDeadlineExceeded, "CRC deadline before send; not sent"};
    }

#ifdef KYTE_ENABLE_RDMA
    rdma::Descriptor::Bytes descriptor;
    std::array<iovec, 2> control;
    if (exposure.count) {
      exposure.Encode(request, descriptor);
      control = {vectors.front(), iovec{descriptor.data(), rdma::Descriptor::Size(exposure.count)}};
      outgoing = control;
      exposure.Publish();
    }
#endif
    Header response{};
    const bool mutation = !FrameCodec::IsRead(op) && op != Operation::Info && op != Operation::Inventory &&
                          op != Operation::OpenReplica && op != Operation::ReplicaInfo;
    {
      ClientStageScope send(trace, KYTESTORE_CLIENT_SEND);
      if (trace) {
        KYTE_FAULT_DELAY("client.send", photon::thread_usleep);
      }
      bool sent = false;
      KYTE_APPEND_PROBE(op == Operation::Append, Sending, id, offset, 0, 0, 0, 0);
      if (!PhotonWireIO::SendV(socket, outgoing.data(), outgoing.size(), deadline, nullptr, &sent)) {
        auto result = ClientTransport::Error(sent, mutation);
        if (!sent && result.transport_errno == ETIMEDOUT) {
          result.code = Code::kDeadlineExceeded;
          result.message = "send deadline before first request byte";
        }
        DropFailedStream();
        return result;
      }
    }
    KYTE_APPEND_PROBE(op == Operation::Append, Sent, id, offset, 0, 0, 0, 0);
    if (FrameCodec::OneWay(request)) return {};
      // Only a fully transmitted mutation can use this shared receipt window. Never extend admission or send.
#ifdef KYTE_ENABLE_RDMA
    const auto send_deadline = deadline;
#endif
    if (receipt_deadline_us) deadline = PhotonWireIO::Deadline(PhotonWireIO::Deadline::Until(receipt_deadline_us));
    {
      ClientStageScope wait(trace, KYTESTORE_CLIENT_RESPONSE_WAIT);
      if (!PhotonWireIO::ReceiveHeader(socket, response, deadline)) {
        auto result = ClientTransport::Error(true, mutation);
        DropFailedStream();
        return result;
      }
    }
#ifdef KYTE_ENABLE_RDMA
    if (op == Operation::Append && exposure.count && response == FrameCodec::RequestInlineHeader(request)) {
      // CS declined direct placement before dispatch. Supply the body of the outstanding request exactly once.
      if (send_deadline.Expired()) {
        DropFailedStream();
        return {Code::kDeadlineExceeded, "inline append body deadline expired before storage dispatch"};
      }
      if (!PhotonWireIO::SendV(socket, vectors.data() + 1, input.size(), send_deadline) ||
          !PhotonWireIO::ReceiveHeader(socket, response, deadline)) {
        auto result = ClientTransport::Error(true, true);
        DropFailedStream();
        return result;
      }
    }
#endif
    KYTE_APPEND_PROBE(op == Operation::Append, Header, id, offset, 0, 0, 0, 0);
    const auto code = FrameCodec::Decode(response, HeaderSlot::OperationOrStatus),
               bytes = FrameCodec::Decode(response, HeaderSlot::Length);
    const auto cause = FrameCodec::Decode(response, HeaderSlot::ResponseCause);
    const auto prefix = FrameCodec::Decode(response, HeaderSlot::ChunkId);
    if (FrameCodec::Decode(response, HeaderSlot::Magic) != kMagic ||
        FrameCodec::Decode(response, HeaderSlot::Tag) != tag ||
        FrameCodec::Decode(response, HeaderSlot::TraceId) != tracing.trace_id || bytes > kHardLimit ||
        !IsValidCode(cause) || (cause && code != uint64_t(Code::kOutcomeUnknown)) || prefix > bytes ||
        (op == Operation::Append ? (prefix < AppendFields{}.size() || prefix > kMaxAppendPrefix) : prefix != 0) ||
        (code && bytes - prefix > kMaxErrorBytes) || !IsValidCode(code)) {
      DropFailedStream();
      return NormalizeTransport({Code::kProtocolError, "invalid RPC response", true, mutation});
    }
    const auto expected = op == Operation::Read                                            ? length
                          : (op == Operation::Info || freezing)                            ? InfoFields{}.size()
                          : (op == Operation::OpenReplica || op == Operation::ReplicaInfo) ? ReplicaFields{}.size()
                          : op == Operation::Repair                                        ? RepairReply{}.size()
                                                                                           : 0;
    const auto status_bytes = MultiReadFrame::ResultBytes(sparse.size());
    const bool invalid_length = !sparse.empty()              ? bytes < status_bytes || bytes > length + status_bytes
                                : op == Operation::Inventory ? !protocol::ChunkInventoryPage::ValidSize(bytes, length)
                                                             : bytes - prefix != expected;
    if (!code && invalid_length) {
      DropFailedStream();
      return NormalizeTransport({Code::kProtocolError, "unexpected RPC result length", true, mutation});
    }
    uint32_t crc;
    {
      ClientStageScope checksum(trace, KYTESTORE_CLIENT_RESPONSE_CRC);
      crc = FrameCodec::HeaderCrc(response);
    }
    auto verify = [&]() -> Result {
      if (FrameCodec::Decode(response, HeaderSlot::Crc) == crc) {
#ifdef KYTE_ENABLE_RDMA
        exposure.Confirm();
#endif
        ChunkWireTrace::ResponseComplete(socket);
        return {};
      }
      DropFailedStream();
      return NormalizeTransport({Code::kCrcFailed, "RPC response CRC32C mismatch", true, mutation});
    };
    auto finish_read = [&] {
      auto result = verify();
#ifdef KYTE_ENABLE_RDMA
      if (result.ok() && !read_storage.empty()) output = std::move(read_storage);
#endif
      return result;
    };
    ClientStageScope receive(trace, KYTESTORE_CLIENT_RESPONSE_BODY);
#ifdef KYTE_ENABLE_RDMA
    if (!code && op == Operation::Read &&
        FrameCodec::Decode(response, HeaderSlot::Offset) == FrameCodec::kDirectReadComplete) {
      if (!exposure.count) {
        DropFailedStream();
        return NormalizeTransport({Code::kProtocolError, "unexpected direct read completion", true});
      }
      Header checked = response;
      if (!PhotonWireIO::Checksum(
              checked, exposure.count,
              [&](size_t i) {
                const auto& range = exposure.ranges[i];
                return std::string_view(reinterpret_cast<const char*>(range.address), range.length);
              },
              deadline, nullptr, trace ? trace->Time(KYTESTORE_CLIENT_RESPONSE_CRC) : nullptr)) {
        auto result = ClientTransport::Error(true);
        DropFailedStream();
        return result;
      }
      crc = FrameCodec::Decode(checked, HeaderSlot::Crc);
      return finish_read();
    }
#endif
    auto scatter = [&](std::span<const iovec> targets) -> Result {
      while (!targets.empty()) {
        std::array<iovec, 64> batch;
        const auto count = DisjointPrefix(targets.first(std::min(batch.size(), targets.size())));
        std::copy_n(targets.begin(), count, batch.begin());
        if (!PhotonWireIO::ReceiveV(socket, batch.data(), count, deadline, &crc, nullptr,
                                    trace ? trace->Time(KYTESTORE_CLIENT_RESPONSE_CRC) : nullptr)) {
          auto result = ClientTransport::Error(true);
          DropFailedStream();
          return result;
        }
        targets = targets.subspan(count);
        if (!targets.empty()) photon::thread_yield();
      }
      return verify();
    };
    if (!code && !sparse.empty()) {
      // Use only the caller's validated lengths to select destinations. No status becomes visible until
      // the entire response, including the status vector and all successful payloads, has passed CRC.
      MultiReadFrame::Results states;
      if (!PhotonWireIO::Receive(socket, states.data(), status_bytes, deadline, &crc, nullptr,
                                 trace ? trace->Time(KYTESTORE_CLIENT_RESPONSE_CRC) : nullptr)) {
        auto result = ClientTransport::Error(true);
        DropFailedStream();
        return result;
      }
      std::array<iovec, MultiReadFrame::kMaxRanges> targets;
      size_t n = 0, expected_bytes = status_bytes;
      for (size_t i = 0; i < sparse.size(); ++i) {
        const auto status = FrameCodec::Decode(states, i);
        if (!IsValidCode(status)) {
          DropFailedStream();
          return NormalizeTransport({Code::kProtocolError, "invalid sparse read status", true, false});
        }
        if (status) continue;
        const auto& r = sparse[i];
        std::copy_n(r.buffers, r.count, targets.data() + n);
        n += r.count;
        expected_bytes += r.length;
      }
      if (expected_bytes != bytes) {
        DropFailedStream();
        return NormalizeTransport({Code::kProtocolError, "inconsistent sparse read size", true, false});
      }
      auto result = scatter({targets.data(), n});
      if (result.ok())
        for (size_t i = 0; i < sparse.size(); ++i)
          sparse[i].status = static_cast<kytestore_status_t>(FrameCodec::Decode(states, i));
      return result;
    }
    if (!code && op == Operation::Read && !destination.empty()) return scatter(destination);
    if (!code && op == Operation::Read && direct) {
      if (!PhotonWireIO::Receive(socket, direct, bytes, deadline, &crc, nullptr,
                                 trace ? trace->Time(KYTESTORE_CLIENT_RESPONSE_CRC) : nullptr)) {
        auto result = ClientTransport::Error(true);
        DropFailedStream();
        return result;
      }
      return finish_read();
    }
    // Receive the small receipt separately; successful Appends allocate no response body.
    std::array<unsigned char, kMaxAppendPrefix> metadata;
    if (prefix && !PhotonWireIO::Receive(socket, metadata.data(), prefix, deadline, &crc, nullptr)) {
      auto result = ClientTransport::Error(true, mutation);
      DropFailedStream();
      return result;
    }
    std::string body(bytes - prefix, '\0');
    if (!PhotonWireIO::Receive(socket, body.data(), body.size(), deadline, &crc, nullptr,
                               trace ? trace->Time(KYTESTORE_CLIENT_RESPONSE_CRC) : nullptr)) {
      auto result = ClientTransport::Error(true, mutation);
      DropFailedStream();
      return result;
    }
    auto checked = verify();
    if (!checked.ok()) return checked;
    if (receipt_deadline_us && deadline.Expired())
      return UnknownMutation({Code::kDeadlineExceeded, "append receipt arrived after the collection window"});
    if (op == Operation::Append) {
      const auto actual = FrameCodec::Decode(response, HeaderSlot::Offset);
      const auto eof = FrameCodec::Decode(metadata, AppendSlot::ObservedEof);
      const auto uid = FrameCodec::Decode(metadata, AppendSlot::UniqueId);
      const auto node_size = FrameCodec::Decode(metadata, AppendSlot::NodeBytes);
      const auto names = prefix - AppendFields{}.size();
      const auto* node = reinterpret_cast<const char*>(metadata.data() + AppendFields{}.size());
      if (FrameCodec::Decode(metadata, AppendSlot::Chunk) != id || node_size > KYTESTORE_NODE_ID_MAX ||
          node_size > names || names - node_size > KYTESTORE_DISK_ID_MAX || std::memchr(node, 0, names) ||
          (code && actual != UINT64_MAX) || (eof != UINT64_MAX && eof > uint64_t(INT64_MAX)) ||
          (!code && (actual > uint64_t(INT64_MAX) - length || eof != actual + length || actual != offset ||
                     uid != expect_uid)) ||
          (code == uint64_t(Code::kOffsetMismatch) &&
           (uid != expect_uid || !uid || eof == UINT64_MAX || eof == offset))) {
        DropFailedStream();
        return NormalizeTransport({Code::kProtocolError, "invalid append receipt", true, true});
      }
      if (actual_offset) *actual_offset = actual;
      if (receipt) {
        receipt->assigned_offset = actual;
        receipt->observed_eof = eof;
        receipt->unique_id = uid;
        receipt->cause_code = cause;
        receipt->request_tag = tag;
        receipt->server_replied = 1;
        receipt->rpc_expect_offset = offset;
        receipt->rpc_length = length;
        std::memcpy(receipt->node_id, node, node_size);
        receipt->node_id[node_size] = 0;
        std::memcpy(receipt->disk_id, node + node_size, names - node_size);
        receipt->disk_id[names - node_size] = 0;
      }
    }
    if (seal) {
      const auto actual = FrameCodec::Decode(response, HeaderSlot::Offset);
      if ((actual != UINT64_MAX && actual > uint64_t(INT64_MAX)) || (!code && actual != offset) ||
          (code == uint64_t(Code::kSealNeedsRepair) && actual == UINT64_MAX)) {
        DropFailedStream();
        return NormalizeTransport({Code::kProtocolError, "invalid seal receipt", true, true});
      }
      seal->observed_eof = actual;
      seal->server_replied = 1;
    }
    if ((freezing || recovery_mode == SealMode::PhysicalBatch) && !code && actual_offset)
      *actual_offset = FrameCodec::Decode(response, HeaderSlot::Offset);
    if (code) {
      const bool rejected_crc =
          code == static_cast<uint64_t>(Code::kCrcFailed) && body.starts_with("RPC request CRC32C mismatch");
      if (rejected_crc) DropFailedStream();
      Result failure{static_cast<Code>(code), std::move(body), rejected_crc, false};
      failure.cause = static_cast<Code>(cause);
      return failure;
    }
    if (op == Operation::Create && actual_offset) {
      const auto uid = FrameCodec::Decode(response, HeaderSlot::CreatedUid);
      if (!uid) {
        DropFailedStream();
        return NormalizeTransport({Code::kProtocolError, "missing created chunk UID", true, true});
      }
      *actual_offset = uid;
    }
    output = std::move(body);
    return {};
  }
};
ChunkServerClient::ChunkServerClient(RequestOrigin source) : impl_(std::make_unique<Impl>(source)) {}
ChunkServerClient::~ChunkServerClient() { Close(); }
void ChunkServerClient::TrackWorkerSockets(std::atomic<uint32_t>& count) { impl_->worker_sockets = &count; }
uint64_t ChunkServerClient::ExpireIdleWorkers(uint64_t now, uint64_t idle_us) {
  // The lane and dispatcher share a Photon thread. Skip the worker in flight and detach
  // before closing so a yield cannot expose a half-closed stream to a new RPC.
  uint64_t next = UINT64_MAX;
  for (size_t i = 0; i < impl_->workers.size(); ++i) {
    auto& worker = impl_->workers[i];
    if (!worker.socket || !worker.idle_since_us) continue;
    const auto deadline = worker.idle_since_us + idle_us;
    if (deadline > now) {
      next = std::min(next, deadline);
      continue;
    }
    auto retired = std::exchange(worker, Impl::WorkerSocket{});
    if (impl_->worker_sockets) impl_->worker_sockets->fetch_sub(1, std::memory_order_relaxed);
  }
  return next;
}
Result ChunkServerClient::Connect(const std::string& host, uint16_t port, uint64_t timeout,
                                  const ChunkServerTarget& expected, ChunkServerTarget* observed) {
  return Connect({host, port}, TransportProtocol::kTCP, timeout, expected, observed);
}
Result ChunkServerClient::Connect(const ChunkServerEndpoint& endpoint, TransportProtocol transport_protocol,
                                  uint64_t timeout, const ChunkServerTarget& expected, ChunkServerTarget* observed,
                                  kytestore_rdma_params_t params) {
  if (SystemUtil::ThreadId() != impl_->owner || !timeout || timeout > ClientOptions::kMaxTimeoutUs ||
      !endpoint.HasPort() || (!expected.Empty() && !expected.Valid()) ||
      (transport_protocol != TransportProtocol::kTCP && transport_protocol != TransportProtocol::kRDMA))
    return {Code::kInvalidArgument, "invalid data connection options"};
  photon::scoped_lock guard(impl_->lock);
  PhotonWireIO::Deadline total(timeout);
  impl_->ResetWorkers();
  impl_->stream.reset();
  impl_->dialer.reset();
  impl_->timeout = timeout;
  const bool recovering = impl_->failed_rdma_stream && endpoint.port &&
                          transport_protocol == TransportProtocol::kRDMA &&
                          (expected.Empty() || expected == impl_->bound_target);
  const auto first = recovering ? TransportProtocol::kTCP : transport_protocol;
  const auto other = first == TransportProtocol::kTCP ? TransportProtocol::kRDMA : TransportProtocol::kTCP;
  Result failure{Code::kUnavailable, transport_protocol == TransportProtocol::kRDMA ? "RDMA port is not advertised"
                                                                                    : "TCP port is not advertised"};
  // No application frame has been sent. Each candidate must bind the expected disk using its own stream.
  // Reserve half the remaining deadline for the other port if both are advertised.
  for (auto kind : {first, other}) {
    const uint16_t port = kind == TransportProtocol::kRDMA ? endpoint.rdma_port : endpoint.port;
    if (!port) continue;
    const auto left = total.Remaining();
    if (!left) return PhotonWireIO::Deadline::Rejected();
    const auto budget = kind == first && endpoint.port && endpoint.rdma_port ? std::max<uint64_t>(left / 2, 1) : left;
    auto result = impl_->DialAndBind(kind, endpoint.ip, port, budget, expected, observed, params);
    if (kind != transport_protocol) {
      const auto& target = result.ok() ? impl_->bound_target : expected;
      const char* reason = recovering ? "previous RDMA data stream failed" : failure.message.c_str();
      LOG(WARNING, (logging::Fields{std::nullopt, target.node_id, target.disk_id}),
          "chunk_transport_fallback from=%s to=%s host=%s port=%u status=%s reason=%s",
          ChunkSocket::Name(transport_protocol), ChunkSocket::Name(kind), endpoint.ip.c_str(), unsigned(port),
          CodeName(result.code), reason);
    }
    if (!result.ok()) {
      failure = std::move(result);
      continue;
    }
    LOG(INFO, (logging::Fields{std::nullopt, impl_->bound_target.node_id, impl_->bound_target.disk_id}),
        "chunk_transport_connected transport=%s host=%s port=%u", ChunkSocket::Name(kind), endpoint.ip.c_str(),
        unsigned(port));
    return {};
  }
  return failure;
}
bool ChunkServerClient::NeedsAppendReconnect(uint64_t chunk) const {
  // A live worker socket can keep serving while the idle primary expires.
  // OpenWorker checks and rebinds that socket before the first application byte.
  if (impl_->Worker(Operation::Append, chunk)) return false;
  const bool lost = impl_->IdleDisconnected(SystemUtil::MonotonicMicros());
  if (lost && impl_->stream && impl_->transport == TransportProtocol::kRDMA) impl_->failed_rdma_stream = true;
  return lost;
}
bool ChunkServerClient::FailedRdmaStream() const { return impl_->failed_rdma_stream; }
kytestore_rdma_qp_info_t ChunkServerClient::RdmaParams() const {
  return impl_->stream ? impl_->qp : kytestore_rdma_qp_info_t{};
}
Result ChunkServerClient::SetTimeout(uint64_t timeout) {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner || timeout == 0 || timeout > ClientOptions::kMaxTimeoutUs)
    return {Code::kInvalidArgument, "client owner/timeout"};
  photon::scoped_lock guard(impl_->lock);
  impl_->timeout = timeout;
  return {};
}
Result ChunkServerClient::Create(uint64_t id, ChunkCreateProfile options, uint64_t* created_uid) {
  if (created_uid) *created_uid = 0;
  if (!options.ValidProfile()) return {Code::kInvalidArgument, "invalid replica type or shard"};
  std::string out;
  return impl_->Call(Operation::Create, id, options.capacity, options.Flags(), {}, out, nullptr, nullptr, false,
                     created_uid, nullptr, {}, 0, options.creation_tag);
}
Result ChunkServerClient::MarkReadOnly(uint64_t id, uint64_t unique_id, uint64_t observed_eof) {
  std::string out;
  return impl_->Call(Operation::MarkReadOnly, id, observed_eof, unique_id, {}, out);
}
Result ChunkServerClient::Delete(uint64_t id, uint64_t uid, bool notify) {
  return impl_->MutateInstance(Operation::Delete, id, uid, uint64_t(notify ? DeleteMode::Notify : DeleteMode::Confirm),
                               0);
}
Result ChunkServerClient::SyncChunk(uint64_t id, uint64_t uid, uint64_t end) {
  return impl_->MutateInstance(Operation::Sync, id, uid, end, 0);
}
Result ChunkServerClient::TrimClusters(uint64_t id, uint64_t uid, std::string_view body) {
  const auto count = body.size() / sizeof(TrimFrame::Pair);
  if (!TrimFrame::Header(uid, count, body.size())) return {Code::kInvalidArgument, "invalid trim frame"};
  std::string unused;
  return impl_->Call(Operation::TrimRanges, id, count, body.size(), {&body, 1}, unused, nullptr, nullptr, false,
                     nullptr, nullptr, {}, 0, uid);
}
Result ChunkServerClient::Trim(uint64_t id, uint64_t uid, uint64_t offset, uint64_t length) {
  return impl_->MutateInstance(Operation::Trim, id, uid, offset, length);
}
Result ChunkServerClient::Append(uint64_t id, uint64_t unique_id, uint64_t expect_offset, std::string_view data) {
  return AppendV(id, unique_id, expect_offset, {&data, 1});
}
Result ChunkServerClient::AppendV(uint64_t id, uint64_t unique_id, uint64_t expect_offset,
                                  std::span<const std::string_view> parts, ClientGroupTrace* trace, bool grouped,
                                  uint64_t* assigned_offset, kytestore_append_info_t* info,
                                  uint64_t receipt_deadline_us) {
  if (assigned_offset) *assigned_offset = UINT64_MAX;
  if (info) *info = AppendInfo(id, expect_offset, 0);
  uint64_t length = 0;
  for (auto part : parts) {
    if (part.size() > uint64_t(INT64_MAX) - length) return {Code::kLengthOverflow, "append length overflow"};
    length += part.size();
  }
  if (info) info->request_length = length;
  auto range = ValidateRange(expect_offset, length);
  if (!range.ok()) return range;
  if (!unique_id) return {Code::kInvalidArgument, "append requires the local unique_id"};
  std::string out;
  return impl_->Call(Operation::Append, id, expect_offset, length, parts, out, nullptr, trace, grouped, assigned_offset,
                     info, {}, 0, unique_id, nullptr, std::nullopt, receipt_deadline_us);
}
Result ChunkServerClient::ReadInto(uint64_t id, uint64_t offset, size_t length, void* output, ClientGroupTrace* trace,
                                   uint64_t uid) {
  if (length && !output) return {Code::kInvalidArgument, "null read buffer"};
  std::string unused;
  return impl_->Call(Operation::Read, id, offset, length, {}, unused, output, trace, false, nullptr, nullptr, {}, 0,
                     uid);
}
Result ChunkServerClient::Read(uint64_t id, uint64_t offset, size_t length, std::string& output) {
  output.clear();
  return impl_->Call(Operation::Read, id, offset, length, {}, output);
}
Result ChunkServerClient::FreezeChunk(uint64_t id, uint64_t uid, ChunkFreezeToken token, ChunkInfo& observation) {
  observation = {};
  if (!uid || !token.Valid())
    return {Code::kInvalidArgument, "freeze requires UID, writer epoch and freeze operation ID"};
  const auto fields = FrameCodec::EncodeSeal(uid, 0, 0, token);
  const std::string_view input(reinterpret_cast<const char*>(fields.data()), fields.size());
  std::string output;
  uint64_t eof = UINT64_MAX;
  auto result = impl_->Call(Operation::Seal, id, 0, input.size(), {&input, 1}, output, nullptr, nullptr, false, &eof,
                            nullptr, {}, 0, 0, nullptr, SealMode::FreezeAtLocalEnd);
  if (!result.ok()) return result;
  InfoFields reply;
  std::memcpy(reply.data(), output.data(), reply.size());
  ChunkInfo info;
  if (!FrameCodec::DecodeInfo(reply, id, info) || info.unique_id != uid || info.freeze != token ||
      info.disposition.phase != ChunkPhase::Frozen || info.seal_revision || !info.chunk_journal_sn ||
      (info.recovery_flags & kWriteRecoveryRequired) || eof != info.length) {
    impl_->DropFailedStream();
    return UnknownMutation({Code::kProtocolError, "invalid freeze receipt"});
  }
  observation = info;
  return {};
}
Result ChunkServerClient::SealBatch(uint64_t id, uint64_t cluster_id, std::string_view body, uint64_t* mask) {
  if (mask) *mask = 0;
  if (!cluster_id || !FrameCodec::ValidSealBatchSize(body.size()))
    return {Code::kInvalidArgument, "invalid Seal batch"};
  // The physical mask refers to the original item order, even when one
  // batch spans independent workers. The wire target is the first chunk of each subset.
  if (impl_->layout.workers > 1 && body.size() > sizeof(DiskSealFields)) {
    const auto layout = impl_->layout;
    const size_t count = body.size() / sizeof(DiskSealFields);
    std::array<unsigned, 64> owners{};
    for (size_t i = 0; i < count; ++i)
      owners[i] =
          layout.Owner(Operation::Seal, FrameCodec::DecodeDiskSeal(body.data() + i * sizeof(DiskSealFields)).chunk);
    if (!std::all_of(owners.begin(), owners.begin() + count, [&](auto w) { return w == owners[0]; })) {
      uint64_t confirmed = 0;
      for (unsigned w = 0; w < layout.workers; ++w) {
        std::string subset;
        for (size_t i = 0; i < count; ++i)
          if (owners[i] == w) subset.append(body.substr(i * sizeof(DiskSealFields), sizeof(DiskSealFields)));
        if (subset.empty()) continue;
        uint64_t partial = 0;
        const auto first = FrameCodec::DecodeDiskSeal(subset.data()).chunk;
        auto s = SealBatch(first, cluster_id, subset, mask ? &partial : nullptr);
        if (!s.ok()) return s;
        for (size_t i = 0, bit = 0; i < count; ++i)
          if (owners[i] == w) confirmed |= ((partial >> bit++) & 1) << i;
      }
      if (mask) *mask = confirmed;
      return {};
    }
  }
  std::string output;
  auto s = impl_->Call(Operation::Seal, id, cluster_id, body.size(), {&body, 1}, output, nullptr, nullptr, false, mask,
                       nullptr, {}, 0, 0, nullptr, mask ? SealMode::PhysicalBatch : SealMode::NotifyBatch);
  if (!mask) return s;
  if (!s.ok()) *mask = 0;
  if (*mask >> (body.size() / sizeof(DiskSealFields))) {
    *mask = 0;
    return UnknownMutation({Code::kProtocolError, "invalid Seal confirmation mask"});
  }
  return s;
}
Result ChunkServerClient::Seal(uint64_t id, kytestore_seal_info_t& decision, ChunkFreezeToken token) {
  if (!token.Empty() && !token.Valid()) return {Code::kInvalidArgument, "incomplete writer freeze identity"};
  const auto fields = FrameCodec::EncodeSeal(decision.unique_id, decision.revision, decision.seal_time, token);
  const std::string_view input(reinterpret_cast<const char*>(fields.data()), fields.size());
  std::string output;
  decision.observed_eof = UINT64_MAX;
  decision.server_replied = 0;
  return impl_->Call(Operation::Seal, id, decision.final_size, input.size(), {&input, 1}, output, nullptr, nullptr,
                     false, nullptr, nullptr, {}, 0, 0, &decision,
                     token.Empty() ? std::nullopt : std::optional{SealMode::FinalizeAtSize});
}
Result ChunkServerClient::ScheduleInstall(uint64_t id) {
  std::string body;
  return impl_->Call(Operation::ScheduleInstall, id, 0, 0, {}, body);
}
Result ChunkServerClient::Quarantine(uint64_t id, uint64_t revision, uint64_t sn) {
  std::string body;
  return impl_->Call(Operation::Quarantine, id, revision, sn, {}, body);
}
Result ChunkServerClient::GetReplicaInfo(uint64_t id, ReplicaDescriptor& descriptor) {
  descriptor = {};
  std::string body;
  auto result = impl_->Call(Operation::ReplicaInfo, id, 0, 0, {}, body);
  if (!result.ok()) return result;
  ReplicaFields fields;
  std::memcpy(fields.data(), body.data(), fields.size());
  if (!FrameCodec::DecodeReplica(fields, descriptor)) {
    Close();
    return {Code::kProtocolError, "invalid replica info"};
  }
  return {};
}
Result ChunkServerClient::Repair(const ChunkRepairRequest& request, ChunkRepairResult& result) {
  result = {};
  if (!request.ValidTimeout()) return {Code::kInvalidArgument, "invalid repair deadline"};
  RepairFields fields{};
  FrameCodec::Encode(fields, RepairSlot::Kind, uint64_t(request.kind));
  FrameCodec::Encode(fields, RepairSlot::FirstPage, request.first_page);
  FrameCodec::Encode(fields, RepairSlot::PageCount, request.page_count);
  FrameCodec::Encode(fields, RepairSlot::TimeoutUs, request.timeout_us);
  const std::string_view bytes{reinterpret_cast<const char*>(fields.data()), fields.size()};
  std::string response;
  auto call = impl_->Call(Operation::Repair, request.chunk_id, 0, bytes.size(), {&bytes, 1}, response, nullptr, nullptr,
                          false, nullptr, nullptr, {}, request.timeout_us);
  if (!call.ok()) return call;
  RepairReply reply;
  std::memcpy(reply.data(), response.data(), reply.size());
  const auto published = FrameCodec::Decode(reply, RepairReplySlot::Published);
  const auto uid = FrameCodec::Decode(reply, RepairReplySlot::UniqueId);
  const auto verified = FrameCodec::Decode(reply, RepairReplySlot::VerifiedBytes);
  if (!uid || published > 1 || (request.kind == RepairKind::Pages ? !verified : !published)) {
    Close();
    return {Code::kOutcomeUnknown, "invalid repair receipt", true, true};
  }
  result = {verified, uid, bool(published)};
  return {};
}
Result ChunkServerClient::OpenReplica(uint64_t id, ReplicaDescriptor& descriptor) {
  descriptor = {};
  std::string body;
  auto result = impl_->Call(Operation::OpenReplica, id, 0, 0, {}, body);
  if (!result.ok()) return result;
  ReplicaFields fields;
  std::memcpy(fields.data(), body.data(), fields.size());
  if (!FrameCodec::DecodeReplica(fields, descriptor)) {
    Close();
    return {Code::kProtocolError, "invalid source replica descriptor"};
  }
  return {};
}
const RtcRoute* ChunkServerClient::BatchRoute() const {
  return impl_->stream && impl_->batch_reads && impl_->source == RequestOrigin::Sdk ? &impl_->layout : nullptr;
}
Result ChunkServerClient::BatchRead(std::span<const BatchReadFrame::Key> keys,
                                    std::span<kytestore_chunk_read_range_t> items, ClientGroupTrace* trace) {
  const auto* route = BatchRoute();
  if (!route) return {Code::kUnsupported, "batch read not negotiated"};
  if (keys.size() != items.size() || keys.size() < 2 || keys.size() > BatchReadFrame::kMaxItems)
    return {Code::kInvalidArgument, "invalid batch size"};
  BatchReadFrame::Request body;
  size_t bytes = 0;
  const auto owner = route->Owner(Operation::Read, keys.front().id);
  for (size_t i = 0; i < items.size(); ++i) {
    const BatchReadFrame::Item item{keys[i], items[i].offset, items[i].length};
    if (!BatchReadFrame::Valid(item)) return {Code::kInvalidArgument, "invalid batch item"};
    if (route->Owner(Operation::Read, keys[i].id) != owner) return {Code::kConflict, "batch read routing changed"};
    BatchReadFrame::Encode(body, i, item);
    bytes += item.length;
  }
  if (auto valid = MultiReadFrame::ValidateDestinations(items); !valid.ok()) return valid;
  const std::string_view input(reinterpret_cast<const char*>(body.data()),
                               FrameCodec::BodyBytes(Operation::BatchRead, 0, items.size()));
  std::string unused;
  return impl_->Call(Operation::BatchRead, keys.front().id, items.size(), bytes, {&input, 1}, unused, nullptr, trace,
                     false, nullptr, nullptr, {}, 0, keys.front().uid, nullptr, std::nullopt, 0, items);
}
Result ChunkServerClient::MultiReadChunk(uint64_t id, uint64_t uid, std::span<kytestore_chunk_read_range_t> ranges,
                                         ClientGroupTrace* trace) {
  size_t bytes;
  auto result = MultiReadFrame::Validate(uid, ranges, bytes);
  if (!result.ok()) return result;
  MultiReadFrame::Request body;
  MultiReadFrame::Encode(body, ranges);
  const std::string_view input(reinterpret_cast<const char*>(body.data()), MultiReadFrame::RequestBytes(ranges.size()));
  std::string unused;
  return impl_->Call(Operation::MultiReadChunk, id, ranges.size(), bytes, {&input, 1}, unused, nullptr, trace, false,
                     nullptr, nullptr, {}, 0, uid, nullptr, std::nullopt, 0, ranges);
}
Result ChunkServerClient::ReadIntoV(uint64_t id, uint64_t offset, std::span<const iovec> buffers,
                                    ClientGroupTrace* trace, uint64_t uid) {
  size_t bytes;
  auto status = ReadVectorSize(buffers, bytes);
  if (!status.ok()) return status;
  std::string unused;
  return impl_->Call(Operation::Read, id, offset, bytes, {}, unused, nullptr, trace, false, nullptr, nullptr, buffers,
                     0, uid);
}
Result ChunkServerClient::ReadVectorSize(std::span<const iovec> buffers, size_t& bytes) {
  bytes = 0;
  for (const auto& v : buffers) {
    if (!v.iov_len || !v.iov_base) return {Code::kInvalidArgument, "empty read segment"};
    if (v.iov_len > kHardLimit - bytes) return {Code::kRequestTooLarge, "read exceeds hard limit"};
    bytes += v.iov_len;
  }
  return {};
}
Result ChunkServerClient::Inventory(const protocol::InventoryCursor& cursor, uint32_t limit,
                                    protocol::ChunkInventoryPage& page) {
  page = {};
  if (!cursor.Valid() || !limit || limit > protocol::ChunkInventoryPage::kMaxSlots)
    return {Code::kInvalidArgument, "invalid inventory cursor"};
  std::string body;
  auto s = impl_->Call(Operation::Inventory, cursor.incarnation, cursor.position, limit, {}, body, nullptr, nullptr,
                       false, nullptr, nullptr, {}, 0, cursor.ceiling);
  if (s.ok() && !protocol::ChunkInventoryPage::Decode(body, cursor, limit, page))
    return {Code::kProtocolError, "invalid inventory response"};
  return s;
}
Result ChunkServerClient::GetInfo(uint64_t id, ChunkInfo& info, uint64_t creation_tag) {
  info = {};
  std::string output;
  auto result = impl_->Call(Operation::Info, id, 0, 0, {}, output, nullptr, nullptr, false, nullptr, nullptr, {}, 0,
                            creation_tag);
  if (!result.ok()) return result;
  InfoFields fields{};
  std::memcpy(fields.data(), output.data(), fields.size());
  if (!FrameCodec::DecodeInfo(fields, id, info)) {
    Close();
    return {Code::kProtocolError, "invalid chunk info", true, false};
  }
  return {};
}
void ChunkServerClient::Close() {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  photon::scoped_lock guard(impl_->lock);
  impl_->ResetWorkers();
  impl_->stream.reset();
  impl_->dialer.reset();
}
}  // namespace kytestore::client
