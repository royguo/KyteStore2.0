#include "transport/chunk_wire_trace.h"

#include <array>
#include <atomic>
#include <cstdlib>

#include "common/text.h"

namespace kytestore::wire {
static int SocketBytes(ChunkStream stream, int option) {
  int value;
  socklen_t size = sizeof(value);
  return stream->getsockopt(SOL_SOCKET, option, &value, &size) == 0 && size == sizeof(value) ? value : -1;
}
ChunkWireTrace::ChunkWireTrace(ChunkStream& stream, const kytestore_trace_options_t& policy, Operation op, bool server,
                               uint64_t chunk, uint64_t tag, uint64_t started, logging::Fields target)
    : stream_(stream) {
  if (!policy.trace_id || (!policy.force_log && !policy.max_timeout_ms) ||
      (op != Operation::Append && !FrameCodec::IsRead(op)))
    return;
  const int saved = errno;
  data_.emplace(Data{policy, op, server, chunk, tag, started, target, SocketBytes(stream, SO_SNDBUF),
                     SocketBytes(stream, SO_RCVBUF)});
#ifdef KYTE_ENABLE_RDMA
  if (stream.transport == TransportProtocol::kRDMA) data_->latest = data_->baseline = rdma::Observe(stream);
#endif
  stream_.wire = this;
  errno = saved;
}
ChunkWireTrace::~ChunkWireTrace() {
  if (!data_) return;
  stream_.wire = nullptr;
  const auto& d = *data_;
  const int saved = errno;
  const auto elapsed = SystemUtil::MonotonicMicros() - d.started;
  if (tracing::Timings::ShouldReport(d.policy, elapsed) && logging::Enabled(logging::Level::WARNING)) {
    std::array<char, 1536> buffer;
    text::Writer fields(std::span{buffer}.first(buffer.size() - 1));
    for (auto dir : {Tx, Rx}) {
      const auto& t = d.transfers[dir];
      auto field = [&](std::string_view key, uint64_t value) {
        fields.Append(dir == Tx ? " tx_" : " rx_");
        fields.Append(key);
        fields.Append('=');
        fields.Decimal(value);
      };
      field("calls", t.calls);
      field("bytes", t.bytes);
      field("short", t.partial);
      field("max_iov", t.max_iov);
      field("max_offer_bytes", t.max_offer);
      field("max_done_bytes", t.max_done);
      field("us", t.ns / 1000);
      if (dir == Rx && !d.server) field("header_us", d.header_rx_ns / 1000);
    }
    if (stream_.transport == TransportProtocol::kRDMA) {
      auto field = [&](std::string_view key, uint64_t rdma::Counters::*counter) {
        fields.Append(" verbs_");
        fields.Append(key);
        fields.Append('=');
        fields.Decimal(d.latest.*counter - d.baseline.*counter);
      };
      field("data_tx", &rdma::Counters::data_tx);
      field("data_rx", &rdma::Counters::data_rx);
      field("credit_tx", &rdma::Counters::credit_tx);
      field("credit_rx", &rdma::Counters::credit_rx);
      field("send_cqe", &rdma::Counters::send_cqe);
      field("credit_wait", &rdma::Counters::credit_wait);
      field("sleeps", &rdma::Counters::sleeps);
      field("staged_tx_bytes", &rdma::Counters::staged_tx);
      field("staged_rx_bytes", &rdma::Counters::staged_rx);
      field("read_wr", &rdma::Counters::read_wr);
      field("write_wr", &rdma::Counters::write_wr);
      field("direct_bytes", &rdma::Counters::direct_bytes);
      field("mr_reg", &rdma::Counters::registrations);
      field("mr_hit", &rdma::Counters::cache_hits);
      field("inline_fallback", &rdma::Counters::inline_fallback);
      field("direct_waits", &rdma::Counters::direct_waits);
      if (d.server) {
        fields.Append(" verbs_direct_us=");
        fields.Decimal(d.placement_ns / 1000);
        fields.Append(" qp_write_sge=");
        fields.Decimal(d.latest.write_sge);
        fields.Append(" qp_read_sge=");
        fields.Decimal(d.latest.read_sge);
        fields.Append(" qp_write_depth=");
        fields.Decimal(d.latest.write_depth);
        fields.Append(" qp_read_depth=");
        fields.Decimal(d.latest.read_depth);
      }
    }
    buffer[fields.Size()] = 0;
    LOG(WARNING, d.target,
        "rpc_wire wire_id=%llu side=%s transport=%s operation=%s chunk=%llu tag=%llu elapsed_us=%llu "
        "sndbuf_bytes=%d rcvbuf_bytes=%d frame_complete=%u io_errno=%d%s",
        (unsigned long long)d.policy.trace_id, d.server ? "cs" : "client", ChunkSocket::Name(stream_.transport),
        d.op == Operation::Append           ? "append"
        : d.op == Operation::BatchRead      ? "batch_read"
        : d.op == Operation::MultiReadChunk ? "multi_read_chunk"
                                            : "read",
        (unsigned long long)d.chunk, (unsigned long long)d.tag, (unsigned long long)elapsed, d.sndbuf, d.rcvbuf,
        unsigned(d.complete), d.io_error, buffer.data());
  }
  errno = saved;
}
ChunkWireTrace::Sampler::Sampler() {
  uint64_t n;
  const char* value = std::getenv("KYTE_CHUNK_WIRE_TRACE_EVERY");
  if (value && SystemUtil::ParseUnsigned(value, n)) every_ = n;
}
kytestore_trace_options_t ChunkWireTrace::Sampler::Select(kytestore_trace_options_t caller, Operation op,
                                                          client::RequestOrigin origin) {
  if (!every_ || caller.trace_id || origin != client::RequestOrigin::Sdk ||
      (op != Operation::Append && !FrameCodec::IsRead(op)))
    return caller;
  if (skip_) {
    --skip_;
    return caller;
  }
  skip_ = every_ - 1;
  // Use one seed per process and one sequence across its concurrent client lanes.
  static std::atomic<uint64_t> next{SystemUtil::UnixNanos() ^ (uint64_t(getpid()) << 32)};
  do {
    caller.trace_id = next.fetch_add(1, std::memory_order_relaxed);
  } while (!caller.trace_id);
  caller.force_log = 1;
  return caller;
}
}  // namespace kytestore::wire
