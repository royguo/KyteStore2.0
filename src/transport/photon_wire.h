#pragma once
#include <photon/io/fd-events.h>
#include <photon/net/socket.h>
#include <photon/thread/thread.h>
#include <sys/socket.h>
#include <sys/uio.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <span>
#include <string_view>

#include "chunkserver/io_metrics.h"
#include "common/fault_injection.h"
#include "common/io_deadline.h"
#include "protocol/chunk_rpc.h"
#include "protocol/rtc_route.h"
#include "transport/chunk_wire_trace.h"
namespace kytestore::wire {
class PhotonWireIO {
  // Borrow the caller's descriptors for one syscall. Only a vector crossing
  // the byte quantum needs a temporary length, restored before partial IO advances it.
  class VectorWindow {
   public:
    VectorWindow(iovec* vectors, size_t available) {
      size_t remaining = kWorkQuantum;
      const size_t limit = std::min<size_t>(available, 65);
      while (size_t(count) < limit && remaining) {
        auto& part = vectors[count++];
        if (part.iov_len > remaining) {
          clipped = &part;
          original = part.iov_len;
          part.iov_len = remaining;
        }
        remaining -= part.iov_len;
      }
      bytes = kWorkQuantum - remaining;
    }
    ~VectorWindow() {
      if (clipped) clipped->iov_len = original;
    }
    VectorWindow(const VectorWindow&) = delete;
    int count = 0;  // Number of offered descriptors.
    size_t bytes;   // Offered bytes after clipping this call to the work quantum.

   private:
    iovec* clipped = nullptr;
    size_t original = 0;
  };
  class CrcTimer {
   public:
    explicit CrcTimer(uint64_t* sum) : sum_(sum), start_(sum ? kytestore::SystemUtil::MonotonicMicros() : 0) {}
    ~CrcTimer() {
      if (sum_) *sum_ += kytestore::SystemUtil::MonotonicMicros() - start_;
    }

   private:
    uint64_t* sum_;
    uint64_t start_;
  };
  using IoTrace = kyte::v2::local::IoTrace;
  using IoStage = kyte::v2::local::IoStage;
  using IoCounter = kyte::v2::local::IoCounter;
  using IoStageScope = kyte::v2::local::IoStageScope;

 public:
#ifdef KYTE_ENABLE_FAULT_INJECTION
  static bool Fault(photon::net::ISocketStream* stream, const char* site) {
    kytestore::client::Code code;
    if (!kytestore::fault::Inject(site, code)) return false;
    stream->shutdown(ShutdownHow::ReadWrite);
    errno = code == kytestore::client::Code::kIoTimeout ? ETIMEDOUT : ECONNRESET;
    return true;
  }
#endif
  // Exact transfers with a single operation deadline shared by CRC, header and body.
  struct Deadline : kyte::v2::local::IoDeadline {
    using IoDeadline::IoDeadline;
    explicit Deadline(IoDeadline end) : IoDeadline(end) {}
    bool Apply(photon::net::ISocketStream* stream) const {
      const auto left = Remaining();
      if (!left) {
        errno = ETIMEDOUT;
        return false;
      }
      stream->timeout(left);
      return true;
    }
  };
  static bool Receive(ChunkStream s, void* data, size_t size, const Deadline& deadline, uint32_t* crc = nullptr,
                      IoTrace* trace = nullptr, uint64_t* crc_us = nullptr) {
    IoStageScope receive(trace, IoStage::Receive);
    if (trace) {
      KYTE_FAULT_DELAY("rpc.receive", photon::thread_usleep);
    }
    auto* p = static_cast<char*>(data);
    size_t worked = 0;
    while (size) {
      if (!deadline.Apply(s)) return false;
#ifdef KYTE_ENABLE_FAULT_INJECTION
      if (Fault(s, "rpc.receive_error")) return false;
#endif
      const auto bytes = std::min(size, size_t(256U << 10));
      const ssize_t n = ChunkWireTrace::Call(s, ChunkWireTrace::Rx, bytes, 1, [&] { return s->read(p, bytes); });
      if (n <= 0) {
        if (n == 0) errno = ECONNRESET;
        return false;
      }
      IoTrace::Add(trace, IoCounter::ReceiveBytes, n);
      if (crc) {
        CrcTimer cpu(crc_us);
        IoStageScope checksum(trace, IoStage::RequestCrc);
        *crc = kyte::v2::local::ExtendCrc32c(*crc, {p, static_cast<size_t>(n)});
      }
      p += n;
      size -= n;
      worked += n;
      if (worked >= kWorkQuantum) {
        worked = 0;
        photon::thread_yield();
      }
    }
    return true;
  }
  static bool ReceiveHeader(ChunkStream s, Header& h, const Deadline& d) {
    const bool received = Receive(s, h.data(), h.size(), d);
    ChunkWireTrace::ResponseHeaderRead(s);
    return received;
  }
  // The initial deadline bounds an idle socket. Once the first bytes arrive, give this request
  // its own deadline, including the remaining header and body. A pinned source or bind can end sooner.
  static bool ReceiveRequestHeader(photon::net::ISocketStream* s, Header& h, Deadline& deadline, uint64_t timeout_us,
                                   const kyte::v2::local::IoDeadline& hard_end, uint64_t& first_byte_us) {
    if (!deadline.Apply(s)) return false;
#ifdef KYTE_ENABLE_FAULT_INJECTION
    if (Fault(s, "rpc.receive_error")) return false;
#endif
    const ssize_t n = s->recv(h.data(), h.size());
    if (n <= 0) {
      if (!n) errno = ECONNRESET;
      return false;
    }
    first_byte_us = SystemUtil::MonotonicMicros();
    const auto expires = std::min(hard_end.ExpiresUs(), SystemUtil::DeadlineAfter(first_byte_us, timeout_us));
    deadline = Deadline(Deadline::Until(expires));
    return n == ssize_t(h.size()) || Receive(s, h.data() + n, h.size() - n, deadline);
  }
  // Scatter directly into final payload locations, checking only received bytes.
  // Like SendV, advance descriptors after partial transfers; never flatten data.
  static bool ReceiveV(ChunkStream s, iovec* vectors, size_t count, const Deadline& deadline, uint32_t* crc,
                       IoTrace* trace = nullptr, uint64_t* crc_us = nullptr) {
    IoStageScope receive(trace, IoStage::Receive);
    size_t worked = 0;
    if (trace) {
      KYTE_FAULT_DELAY("rpc.receive", photon::thread_usleep);
    }
    while (count) {
      while (count && !vectors->iov_len) {
        ++vectors;
        --count;
      }
      if (!count) break;
      if (!deadline.Apply(s)) return false;
#ifdef KYTE_ENABLE_FAULT_INJECTION
      if (Fault(s, "rpc.receive_error")) return false;
#endif
      ssize_t n;
      {
        VectorWindow window(vectors, count);
        n = ChunkWireTrace::Call(s, ChunkWireTrace::Rx, window.bytes, window.count,
                                 [&] { return s->recv(vectors, window.count); });
      }
      if (n <= 0) {
        if (n == 0) errno = ECONNRESET;
        return false;
      }
      IoTrace::Add(trace, IoCounter::ReceiveBytes, n);
      worked += n;
      size_t remaining = n;
      {
        CrcTimer cpu(crc_us);
        IoStageScope checksum(trace, IoStage::RequestCrc);
        while (remaining) {
          const auto bytes = std::min(remaining, vectors->iov_len);
          if (crc) *crc = kyte::v2::local::ExtendCrc32c(*crc, {static_cast<char*>(vectors->iov_base), bytes});
          remaining -= bytes;
          vectors->iov_base = static_cast<char*>(vectors->iov_base) + bytes;
          vectors->iov_len -= bytes;
          if (!vectors->iov_len) {
            ++vectors;
            --count;
          }
        }
      }
      if (worked >= kWorkQuantum) {
        worked = 0;
        photon::thread_yield();
      }
    }
    return true;
  }
  static bool Checksum(Header& h, std::span<const std::string_view> parts, const Deadline& deadline,
                       IoTrace* trace = nullptr, uint64_t* crc_us = nullptr) {
    return Checksum(
        h, parts.size(), [&](size_t i) { return parts[i]; }, deadline, trace, crc_us);
  }
  static bool ChecksumRequest(Header& h, std::span<const std::string_view> parts, const Deadline& deadline,
                              IoTrace* trace = nullptr, uint64_t* crc_us = nullptr) {
    const bool append =
        FrameCodec::GetOperation(FrameCodec::Decode(h, HeaderSlot::OperationOrStatus)) == Operation::Append;
    return Checksum(
        h, parts.size(), [&](size_t i) { return parts[i]; }, deadline, trace, crc_us, append);
  }
  template <class PartAt>
  static bool Checksum(Header& h, size_t count, PartAt part_at, const Deadline& deadline, IoTrace* trace = nullptr,
                       uint64_t* crc_us = nullptr, bool protect_header = false, IoStage stage = IoStage::ResponseCrc) {
    IoStageScope checksum(trace, stage);
    uint32_t crc;
    {
      CrcTimer cpu(crc_us);
      crc = FrameCodec::HeaderCrc(h);
    }
    const uint64_t header_bits = protect_header ? uint64_t(crc) << 32 : 0;
    size_t worked = 0;
    for (size_t i = 0; i < count; ++i) {
      auto part = part_at(i);
      while (!part.empty()) {
        if (deadline.Expired()) {
          errno = ETIMEDOUT;
          return false;
        }
        const auto n = std::min(part.size(), kWorkQuantum - worked);
        {
          CrcTimer cpu(crc_us);
          crc = kyte::v2::local::ExtendCrc32c(crc, part.substr(0, n));
        }
        part.remove_prefix(n);
        worked += n;
        if (worked == kWorkQuantum) {
          worked = 0;
          photon::thread_yield();
        }
      }
    }
    if (deadline.Expired()) {
      errno = ETIMEDOUT;
      return false;
    }
    FrameCodec::Encode(h, HeaderSlot::Crc, header_bits | crc);
    return true;
  }
  static bool Send(photon::net::ISocketStream* s, const void* data, size_t size, const Deadline& deadline) {
    auto* p = static_cast<const char*>(data);
    while (size) {
      if (!deadline.Apply(s)) return false;
      ssize_t n = s->write(p, size);
      if (n <= 0) {
        if (n == 0) errno = ECONNRESET;
        return false;
      }
      p += n;
      size -= n;
    }
    return true;
  }
  static client::Result BindTarget(photon::net::ISocketStream* stream, client::RequestOrigin origin,
                                   const ChunkServerTarget& expected, ChunkServerTarget& actual,
                                   const Deadline& deadline, kytestore_rdma_qp_info_t* qp = nullptr,
                                   RtcRoute* route = nullptr, uint64_t* capabilities = nullptr) {
    using client::Code;
    auto io_error = [] {
      const int e = errno;
      return client::NormalizeTransport(
          {client::IoCode(e), std::string("target handshake: ") + std::strerror(e), true, false, e});
    };
    std::string body = expected.Empty() ? std::string{} : FrameCodec::EncodeTarget(expected);
    for (;;) {
      const bool discover = body.empty();
      Header request{}, reply{};
      const auto tracing = kytestore::tracing::Context::Options();
      FrameCodec::SetTraceOptions(request, tracing);
      FrameCodec::Encode(request, HeaderSlot::Magic, kMagic);
      FrameCodec::Encode(request, HeaderSlot::OperationOrStatus,
                         FrameCodec::OperationWord(Operation::BindTarget, origin));
      if (route) FrameCodec::Encode(request, HeaderSlot::UniqueId, route->Encode());
      FrameCodec::Encode(request, HeaderSlot::Length, body.size());
      std::string_view payload = body;
      iovec parts[] = {{request.data(), request.size()}, {body.data(), body.size()}};
      if (!ChecksumRequest(request, {&payload, 1}, deadline) || !SendV(stream, parts, 2, deadline) ||
          !ReceiveHeader(stream, reply, deadline))
        return io_error();
      const auto code = FrameCodec::Decode(reply, HeaderSlot::OperationOrStatus),
                 size = FrameCodec::Decode(reply, HeaderSlot::Length);
      if (FrameCodec::Decode(reply, HeaderSlot::Magic) != kMagic || FrameCodec::Decode(reply, HeaderSlot::Tag) != 0 ||
          FrameCodec::Decode(reply, HeaderSlot::TraceId) != tracing.trace_id ||
          FrameCodec::Decode(reply, HeaderSlot::ChunkId) != 0 || size > FrameCodec::kMaxTargetBytes ||
          !client::IsValidCode(code))
        return {Code::kProtocolError, "invalid target handshake response", true};
      std::array<char, FrameCodec::kMaxTargetBytes> buffer;
      auto crc = FrameCodec::HeaderCrc(reply);
      if (!Receive(stream, buffer.data(), size, deadline, &crc)) return io_error();
      if (FrameCodec::Decode(reply, HeaderSlot::Crc) != crc)
        return {Code::kCrcFailed, "target handshake CRC32C mismatch", true};
      const std::string_view identity(buffer.data(), size);
      if (code && code != uint64_t(Code::kConflict)) return {static_cast<Code>(code), std::string(identity)};
      if (!FrameCodec::DecodeTarget(identity, actual)) return {Code::kProtocolError, "invalid server identity", true};
      if (code || (!discover && identity != body))
        return {Code::kConflict, "target mismatch: actual node=" + actual.node_id + " disk=" + actual.disk_id};
      if (!discover) {
        if (route) {
          const auto word = FrameCodec::Decode(reply, HeaderSlot::Offset);
          RtcRoute confirmed;
          // Unextended peers leave Offset unset. Only a fresh probe can accept this.
          if (!(word == UINT64_MAX || word == 0) && (!RtcRoute::Decode(word, confirmed) || !confirmed.workers))
            return {Code::kProtocolError, "invalid RTC bind result", true};
          if (confirmed.index != route->index ||
              (route->workers && (route->workers != confirmed.workers || route->partitions != confirmed.partitions)))
            return {Code::kUnavailable, "RTC configuration changed during bind", true};
          *route = confirmed;
          if (capabilities) *capabilities = FrameCodec::Decode(reply, HeaderSlot::BindCapabilities);
        }
        if (qp && !rdma::UnpackPlan(FrameCodec::Decode(reply, HeaderSlot::Offset), *qp))
          return {Code::kProtocolError, "invalid negotiated RDMA queue limits", true};
        return {};
      }
      body.assign(identity);  // Confirm the discovered identity on the same stream before using it.
    }
  }
  // On TCP expose the writable wait so a slow report can precede a backpressured send.
  // RDMA handles are owned by rdma-core and must go through the Photon stream.
  static ssize_t SendTracedReply(photon::net::ISocketStream* stream, iovec* parts, size_t count,
                                 const Deadline& deadline, tracing::Timings& timing, const char* code,
                                 uint64_t started) {
    const int fd = stream->get_underlay_fd();
    msghdr message{};
    message.msg_iov = parts;
    message.msg_iovlen = count;
    for (;;) {
      if (fd < 0 || timing.reported) return stream->send(parts, int(count));
      const auto n = ::sendmsg(fd, &message, MSG_DONTWAIT | MSG_NOSIGNAL);
      if (n >= 0) return n;
      if (errno != EINTR) {
        if (errno != EAGAIN && errno != EWOULDBLOCK) return -1;
        if (photon::wait_for_fd_writable(fd, deadline.Remaining()) < 0 && errno != EINTR) return -1;
      }
      if (!deadline.Apply(stream)) return -1;
      timing.Report(code, "before_send", started);
    }
  }
  // Mutates only the caller's short iovec array, never the borrowed payloads.
  static bool SendV(ChunkStream s, iovec* vectors, size_t count, const Deadline& deadline, IoTrace* trace = nullptr,
                    bool* sent_any = nullptr, const char* reply_status = nullptr) {
    auto* detail = trace && reply_status ? trace->detail() : nullptr;
    IoStageScope send(trace, IoStage::Send);
    if (trace) {
      KYTE_FAULT_DELAY("rpc.send", photon::thread_usleep);
    }
    size_t worked = 0;
    while (count) {
      while (count && vectors->iov_len == 0) {
        ++vectors;
        --count;
      }
      if (!count) break;
      if (!deadline.Apply(s)) return false;
#ifdef KYTE_ENABLE_FAULT_INJECTION
      if (Fault(s, "rpc.send_error")) return false;
#endif
      ssize_t written;
      {
        VectorWindow window(vectors, count);
        if (detail && !detail->reported) detail->Report(reply_status, "before_send", send.started_us());
        written = ChunkWireTrace::Call(s, ChunkWireTrace::Tx, window.bytes, window.count, [&] {
          return detail && !detail->reported && s.transport == TransportProtocol::kTCP
                     ? SendTracedReply(s, vectors, window.count, deadline, *detail, reply_status, send.started_us())
                     : s->send(vectors, window.count);
        });
      }
      if (written <= 0) {
        if (written == 0) errno = ECONNRESET;
        return false;
      }
      if (sent_any) *sent_any = true;
      IoTrace::Add(trace, IoCounter::SendBytes, written);
      size_t consumed = written;
      worked += written;
      while (count && consumed >= vectors->iov_len) {
        consumed -= vectors->iov_len;
        ++vectors;
        --count;
      }
      if (count && consumed) {
        vectors->iov_base = static_cast<char*>(vectors->iov_base) + consumed;
        vectors->iov_len -= consumed;
      }
      if (worked >= kWorkQuantum) {
        worked = 0;
        photon::thread_yield();
      }
    }
    return true;
  }
};
}  // namespace kytestore::wire
