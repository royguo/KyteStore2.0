#include <fcntl.h>
#include <photon/net/socket.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <cassert>
#include <iostream>

#include "chunkserver/file_chunk_fs.h"
#include "common/memory_budget.h"
#include "transport/photon_chunk.h"
#include "transport/photon_wire.h"
#include "transport/rtc_read_helpers.h"
#include "ut/common/chunk_instance.h"
namespace kytestore::tests::photon_chain {
using namespace kyte::v2::local;
#ifdef KYTE_AIO_OWNER_AUDIT
extern "C" void BeginAioOwnerAudit();
extern "C" void FinishAioOwnerAudit();
#endif
static void Check(Result result) {
  if (!result.ok()) {
    std::cerr << result.message << '\n';
    std::abort();
  }
}
struct ConcurrentAppend {
  uint16_t port;  // RPC port of the server under test.
  Result result;  // Result of the concurrent append.
  void Run() {
    PhotonChunkClient client;
    Check(client.Connect("127.0.0.1", port));
    result = client.Append(2, kytestore::tests::ObservedUid(client, 2), 0, std::string(8192, 'c'));
  }
};
struct SharedRead {
  PhotonChunkClient* client;  // Client shared between the test's readers.
  Result result;              // Result of the concurrent read.
  void Run() {
    std::string out;
    result = client->Read(1, 0, 8192, out);
  }
};
struct Blackhole {
  int Serve(photon::net::ISocketStream*) {
    photon::thread_usleep(50000);
    return 0;
  }
};
static void BackendErrors() {
  class FaultFS : public ChunkFS {
   public:
    Code write_code = Code::kOk;
    Result Create(ChunkObjectKey, ChunkCreateProfile, uint64_t) override { return {}; }
    Result WritePage(ChunkObjectKey, uint64_t, const Page&, IoTrace* = nullptr) override {
      return {write_code, "injected IO"};
    }
    Result ReadPage(ChunkObjectKey, uint64_t, Page&, IoTrace* = nullptr) override {
      return {Code::kIoTimeout, "device IO timed out"};
    }
  } fs;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs, 2 * kPayloadBytes);
  PhotonChunkServer server(store);
  Check(server.Start());
  PhotonChunkClient client;
  Check(client.Connect("127.0.0.1", server.port()));
  Check(client.Create(1));
  std::string out;
  Check(client.Create(3));
  Check(client.Append(3, kytestore::tests::ObservedUid(client, 3), 0, std::string(2 * kPayloadBytes + 1, 'x')));
  assert(client.Append(3, kytestore::tests::ObservedUid(client, 3), 2 * kPayloadBytes + 1, "x").code ==
         Code::kChunkCapacityExceeded);
  Check(client.Append(1, kytestore::tests::ObservedUid(client, 1), 0, std::string(kPayloadBytes, 'x')));
  assert(client.Read(1, INT64_MAX, 1, out).code == Code::kLengthOverflow);
  assert(client.Trim(1, 1, UINT64_MAX, kPayloadBytes).code == Code::kOffsetOverflow);
  assert(client.Read(1, 0, 1, out).code == Code::kIoTimeout && out.empty());
  assert(client.Read(1, 0, 1, out).code == Code::kIoTimeout && out.empty());
  ChunkInfo info;
  Check(client.GetInfo(1, info));
  assert(info.Status() == uint32_t(ChunkStatus::Writable) && info.length == kPayloadBytes);
  Check(client.Create(2));
  fs.write_code = Code::kNoSpace;
  const auto uncertain = client.Append(2, kytestore::tests::ObservedUid(client, 2), 0, "x");
  assert(uncertain.code == Code::kOutcomeUnknown && uncertain.cause == Code::kNoSpace);
  Check(client.GetInfo(2, info));
  assert(info.length == 0 && info.Status() == KYTESTORE_CHUNK_WRITABLE &&
         (info.recovery_flags & KYTESTORE_WRITE_RECOVERY_REQUIRED));
  auto encoded = kytestore::wire::FrameCodec::EncodeInfo(info);
  kytestore::wire::FrameCodec::Encode(encoded, kytestore::wire::InfoSlot::RecoveryFlags, 1ULL << 40);
  assert(!kytestore::wire::FrameCodec::DecodeInfo(encoded, 2, info));
  assert(client.Append(2, kytestore::tests::ObservedUid(client, 2), 0, "x").code == Code::kConflict);
  client.Close();
  server.Stop();
}
// Exercise simultaneous borrowers on a single RTC, including requests that exceed all helper slots.
static void ReadHelperLifecycle() {
  RtcReadHelpers pool;
  kytestore::tracing::Context context;
  pool.Run(0, context, [](size_t) noexcept { std::abort(); });
  size_t calls = 0;
  pool.Run(1, context, [&](size_t i) noexcept {
    assert(!i);
    ++calls;
  });
  assert(calls == 1 && pool.Live() == 0);
  constexpr unsigned requests = 10;
  std::array<photon::join_handle*, requests> joins{};
  std::array<std::array<unsigned, 19>, requests> visits{};
  for (unsigned round = 0; round < 2; ++round) {
    for (unsigned k = 0; k < requests; ++k) {
      auto* worker = photon::thread_create11([&, k] {
        kytestore::tracing::Context request;
        request.chunk_id = k + round * requests;
        kytestore::tracing::PhotonContextScope current(request);
        pool.Run(visits[k].size(), request, [&](size_t i) noexcept {
          auto& seen = visits[k].at(i);
          assert(seen++ == round);
          photon::thread_yield();
          assert(kytestore::tracing::Context::Current() == &request);
        });
      });
      assert(worker);
      joins[k] = photon::thread_enable_join(worker);
    }
    for (auto* join : joins) photon::thread_join(join);
    assert(pool.Live() == RtcReadHelpers::kPerOwner);
    for (auto& row : visits)
      for (auto n : row) assert(n == round + 1);
  }
  pool.Drain();
  assert(!pool.Live());

  // A rejected stack charge must leave every job runnable by the connection itself.
  const auto budget = memory::GetBudgetSnapshot();
  assert(memory::SetBudgetLimit(budget.used + 1));
  size_t completed = 0;
  pool.Run(9, context, [&](size_t i) noexcept { assert(i == completed++); });
  assert(memory::SetBudgetLimit(budget.limit));
  const auto fallback = memory::GetBudgetSnapshot();
  assert(completed == 9 && !pool.Live() && fallback.stacks == budget.stacks);
  assert(fallback.rejected > budget.rejected);

  pool.Run(2, context, [&](size_t) noexcept { ++calls; });
  assert(calls == 3 && pool.Live() == 1);
  photon::thread_usleep(RpcConnectionResources::kCacheLifetimeUs + 10000);
  assert(!pool.Live() && memory::GetBudgetSnapshot().stacks == budget.stacks);
}

// A header may already be queued, arrive one byte at a time or end at EOF on a reused socket.
static void ReusedReadLane(uint16_t port, uint64_t uid) {
  using namespace kytestore::wire;
  std::unique_ptr<photon::net::ISocketClient> raw(photon::net::new_tcp_socket_client());
  std::unique_ptr<photon::net::ISocketStream> socket(
      raw->connect(photon::net::EndPoint(photon::net::IPAddr("127.0.0.1"), port)));
  assert(socket);
  PhotonWireIO::Deadline deadline(2000000);
  kytestore::ChunkServerTarget target;
  Check(PhotonWireIO::BindTarget(socket.get(), RpcRequestSource::Sdk, {}, target, deadline));
  Header h{};
  FrameCodec::Encode(h, HeaderSlot::Magic, kMagic);
  FrameCodec::Encode(h, HeaderSlot::OperationOrStatus,
                     FrameCodec::OperationWord(Operation::Read, RpcRequestSource::Sdk));
  FrameCodec::Encode(h, HeaderSlot::ChunkId, 1);
  FrameCodec::Encode(h, HeaderSlot::Length, 4);
  FrameCodec::Encode(h, HeaderSlot::UniqueId, uid);
  auto send = [&](unsigned tag, size_t split) {
    FrameCodec::Encode(h, HeaderSlot::Tag, tag);
    assert(PhotonWireIO::ChecksumRequest(h, {}, deadline));
    assert(PhotonWireIO::Send(socket.get(), h.data(), split, deadline));
    if (split == h.size()) return;
    photon::thread_usleep(1500);
    assert(PhotonWireIO::Send(socket.get(), h.data() + split, h.size() - split, deadline));
  };
  auto receive = [&](unsigned tag) {
    Header reply{};
    assert(PhotonWireIO::ReceiveHeader(socket.get(), reply, deadline));
    assert(FrameCodec::Decode(reply, HeaderSlot::Tag) == tag);
    assert(FrameCodec::Decode(reply, HeaderSlot::OperationOrStatus) == 0);
    assert(FrameCodec::Decode(reply, HeaderSlot::Length) == 4);
    char data[4];
    assert(PhotonWireIO::Receive(socket.get(), data, sizeof(data), deadline));
    assert(std::string_view(data, sizeof(data)) == "aaaa");
  };
  send(1, h.size());
  send(2, h.size());
  receive(1);
  receive(2);
  send(3, 1);
  receive(3);
  assert(PhotonWireIO::Send(socket.get(), h.data(), 1, deadline));
  assert(::shutdown(socket->get_underlay_fd(), SHUT_WR) == 0);
  char byte;
  assert(socket->recv(&byte, 1) == 0);
}

static void Test(const std::string& directory) {
  PhotonFileChunkFS fs(directory);
  const auto& io_events = fs.CaptureRtcEvents();
  Check(fs.Ready());
  LocalChunkStore store(fs);
  PhotonChunkServer server(store);
  const auto& rpc_events = server.CaptureRtcEvents();
  Check(server.Start());
  PhotonChunkClient client;
  Check(client.Connect("127.0.0.1", server.port()));
  Check(client.Create(1));
  assert(client.Create(1).code == Code::kAlreadyExists);
  std::string expected(2048, 'a');
  Check(client.Append(1, kytestore::tests::ObservedUid(client, 1), 0, expected));
  ReusedReadLane(server.port(), ObservedUid(store, 1));
  Check(client.Append(1, kytestore::tests::ObservedUid(client, 1), 2048, std::string(2048, 'b')));
  expected += std::string(2048, 'b');
  ChunkState state;
  Check(store.Stat(1, state));
  assert(state.length == 4096);
  // Sync carries an eight-byte instance body even when the payload length field is zero.
  // It checks the current EOF and leaves the Chunk writable for the next Append.
  const auto uid = state.unique_id;
  assert(kytestore::wire::FrameCodec::BodyBytes(kytestore::wire::Operation::Sync, 0) == sizeof(uint64_t));
  assert(client.SyncChunk(1, uid == 1 ? 2 : 1, state.length).code == Code::kConflict);
  assert(client.SyncChunk(1, uid, state.length - 1).code == Code::kOffsetMismatch);
  Check(client.SyncChunk(1, uid, state.length));
  std::string more(24000, '\0');
  for (size_t i = 0; i < more.size(); ++i) more[i] = static_cast<char>(i * 17);
  Check(client.Append(1, kytestore::tests::ObservedUid(client, 1), expected.size(), more));
  expected += more;
  std::string output;
  Check(client.Read(1, 0, expected.size(), output));
  assert(output == expected);
  for (size_t offset = 0; offset < expected.size(); offset += 137) {
    const size_t length = std::min<size_t>(5000, expected.size() - offset);
    Check(client.Read(1, offset, length, output));
    assert(output == expected.substr(offset, length));
  }
  assert(client.Read(1, expected.size(), 1, output).code == Code::kReadPastEnd);
  assert(client.Read(999, 0, 1, output).code == Code::kNotFound);
  const std::string oversized(KYTESTORE_IO_HARD_LIMIT + 1, 'x');
  assert(client.Append(1, kytestore::tests::ObservedUid(client, 1), expected.size(), oversized).code ==
         Code::kRequestTooLarge);
  const std::string_view parts[] = {std::string_view(oversized).substr(0, 1024 * 1024),
                                    std::string_view(oversized).substr(1024 * 1024)};
  assert(client.AppendV(1, kytestore::tests::ObservedUid(client, 1), expected.size(), parts).code ==
         Code::kRequestTooLarge);
  assert(client.Read(1, 0, oversized.size(), output).code == Code::kRequestTooLarge && output.empty());
  Check(client.Create(2));
  ConcurrentAppend first{server.port(), {}}, second{server.port(), {}};
  auto* a = photon::thread_create11(&ConcurrentAppend::Run, &first);
  auto* b = photon::thread_create11(&ConcurrentAppend::Run, &second);
  auto* ja = photon::thread_enable_join(a);
  auto* jb = photon::thread_enable_join(b);
  photon::thread_join(ja);
  photon::thread_join(jb);
  assert(first.result.ok() != second.result.ok());
  assert((first.result.ok() ? second.result : first.result).code == Code::kOffsetMismatch);
  // Lifecycle calls serialize with an in-flight call on the same SDK.
  SharedRead shared{&client, {}};
  auto* reader = photon::thread_create11(&SharedRead::Run, &shared);
  auto* reader_join = photon::thread_enable_join(reader);
  photon::thread_yield();
  client.Close();
  photon::thread_join(reader_join);
  Check(shared.result);
  Check(client.Connect("127.0.0.1", server.port()));
  // Flip a known payload byte. A constant written into the time-based write sequence can match the existing byte.
  int fd = ::open((directory + "/1.chunk").c_str(), O_WRONLY);
  assert(fd >= 0);
  const char bad = expected.front() ^ 1;
  assert(::pwrite(fd, &bad, 1, kPageBytes + kHeaderBytes) == 1);
  ::close(fd);
  assert(client.Read(1, 0, 100, output).code == Code::kCrcFailed);
  Check(client.Read(2, 0, 1, output));
  assert(output == "c");
  Check(client.Create(4));
  Check(client.Append(4, kytestore::tests::ObservedUid(client, 4), 0, std::string(2 * kPayloadBytes, 'x')));
  fd = ::open((directory + "/4.chunk").c_str(), O_WRONLY);
  assert(fd >= 0);
  assert(::ftruncate(fd, kPageBytes + 100) == 0);
  ::close(fd);
  output = "must clear";
  assert(client.Read(4, 0, kPayloadBytes, output).code == Code::kIoError && output.empty());
  // Bypass every client-side check: reject oversized Append AND Read from their
  // headers alone, without receiving a body or touching an empty writable Chunk.
  Check(client.Create(3));
  for (unsigned mode = 0; mode < 7; ++mode) {
    using namespace kytestore::wire;
    std::unique_ptr<photon::net::ISocketClient> raw(photon::net::new_tcp_socket_client());
    std::unique_ptr<photon::net::ISocketStream> socket(
        raw->connect(photon::net::EndPoint(photon::net::IPAddr("127.0.0.1"), server.port())));
    assert(socket);
    kytestore::ChunkServerTarget actual;
    Check(PhotonWireIO::BindTarget(socket.get(), RpcRequestSource::Sdk, {}, actual, PhotonWireIO::Deadline(500000)));
    socket->timeout(100000);
    const bool old_version = mode >= 1 && mode <= 4;
    Header header{};
    if (mode) FrameCodec::Encode(header, 0, old_version ? 0x4b59544500000000ULL + mode : kMagic);
    FrameCodec::Encode(header, 1, mode % 2 ? 2 : 3);
    FrameCodec::Encode(header, 2, 3);
    FrameCodec::Encode(header, 4, KYTESTORE_CHUNK_IO_LIMIT + 1);
    FrameCodec::Encode(header, 5, 123);
    PhotonWireIO::Deadline deadline(100000);
    assert(PhotonWireIO::Send(socket.get(), header.data(), header.size(), deadline));
    Header response{};
    assert(PhotonWireIO::ReceiveHeader(socket.get(), response, deadline));
    const auto expected_code = (!mode || old_version) ? Code::kProtocolError : Code::kRequestTooLarge;
    assert(FrameCodec::Decode(response, 1) == static_cast<uint64_t>(expected_code));
    assert(FrameCodec::Decode(response, 0) == kMagic && FrameCodec::Decode(response, 5) == 123);
    assert(FrameCodec::Decode(response, 4) < 256);
    std::string message(FrameCodec::Decode(response, 4), '\0');
    assert(PhotonWireIO::Receive(socket.get(), message.data(), message.size(), deadline));
    if (expected_code == Code::kRequestTooLarge) assert(message.find("8 MiB") != std::string::npos);
    Check(store.Stat(3, state));
    assert(state.length == 0 && state.status == ChunkStatus::Writable);
  }
  Check(client.Append(3, kytestore::tests::ObservedUid(client, 3), 0, "still usable"));
  // Corrupt body, offset, CRC field, or a header-only Create after computing CRC.
  // None may reach storage, even if the resulting header is structurally valid.
  const auto io_before = io_events.size();
  for (unsigned mode = 0; mode < 4; ++mode) {
    using namespace kytestore::wire;
    std::unique_ptr<photon::net::ISocketClient> raw(photon::net::new_tcp_socket_client());
    std::unique_ptr<photon::net::ISocketStream> socket(
        raw->connect(photon::net::EndPoint(photon::net::IPAddr("127.0.0.1"), server.port())));
    assert(socket);
    PhotonWireIO::Deadline deadline(1000000);
    Header header{};
    kytestore::ChunkServerTarget target;
    Check(PhotonWireIO::BindTarget(socket.get(), RpcRequestSource::Sdk, {}, target, deadline));
    std::string data = mode == 3 ? "" : "crc protected";
    std::string_view payload = data;
    FrameCodec::Encode(header, 0, kMagic);
    FrameCodec::Encode(header, 1, mode == 3 ? 1 : 2);
    FrameCodec::Encode(header, 2, mode == 3 ? 77 : 3);
    FrameCodec::Encode(header, 3, mode == 3 ? 0 : 12);
    FrameCodec::Encode(header, 4, data.size());
    FrameCodec::Encode(header, 5, 200 + mode);
    if (mode != 3) FrameCodec::Encode(header, HeaderSlot::UniqueId, ObservedUid(store, 3));
    assert(PhotonWireIO::ChecksumRequest(header, {&payload, 1}, deadline));
    if (mode == 0) data[0] ^= 1;
    if (mode == 1) FrameCodec::Encode(header, 3, 13);
    if (mode == 2) FrameCodec::Encode(header, 6, FrameCodec::Decode(header, 6) ^ 1);
    if (mode == 3) FrameCodec::Encode(header, 2, 78);
    iovec parts[] = {{header.data(), header.size()}, {data.data(), data.size()}};
    assert(PhotonWireIO::SendV(socket.get(), parts, 2, deadline));
    Header response{};
    assert(PhotonWireIO::ReceiveHeader(socket.get(), response, deadline));
    assert(FrameCodec::Decode(response, 1) == uint64_t(Code::kCrcFailed) &&
           FrameCodec::Decode(response, 5) == 200 + mode);
    assert(FrameCodec::Decode(response, 4) < 256);
    std::string error(FrameCodec::Decode(response, 4), '\0');
    uint32_t crc = FrameCodec::HeaderCrc(response);
    assert(PhotonWireIO::Receive(socket.get(), error.data(), error.size(), deadline, &crc) &&
           FrameCodec::Decode(response, 6) == crc);
    char byte;
    assert(socket->read(&byte, 1) == 0);
    Check(store.Stat(3, state));
    assert(state.length == 12 && state.status == ChunkStatus::Writable);
    assert(store.Stat(77, state).code == Code::kNotFound && store.Stat(78, state).code == Code::kNotFound);
  }
  assert(io_events.size() == io_before && server.GetRpcAdmissionStats().rpc_crc_failures == 4);
  assert(server.GetAdmissionSnapshot().inflight_bytes == 0);
  long owner = syscall(SYS_gettid);
  size_t io = 0;
  for (const auto& event : io_events) {
    assert(event.tid == owner);
    ++io;
  }
  for (const auto& event : rpc_events) assert(event.tid == owner);
  assert(io > 0);
  std::cout << "PASS TCP SDK -> ChunkServer -> O_DIRECT Photon libaio; owner_tid=" << owner
            << " disk_trace_events=" << io << " rpc_trace_events=" << rpc_events.size() << '\n';
  for (size_t i = 0; i < std::min<size_t>(4, io_events.size()); ++i)
    std::cout << io_events[i].stage << " tid=" << io_events[i].tid << '\n';
  client.Close();
  server.Stop();
  // Connections can be accepted but their handler not yet entered when Stop runs.
  for (unsigned i = 0; i < 32; ++i) {
    PhotonChunkServer short_lived(store);
    Check(short_lived.Start());
    PhotonChunkClient pending;
    Check(pending.Connect("127.0.0.1", short_lived.port()));
    short_lived.Stop();
    pending.Close();
  }
  PhotonChunkServer draining(store);
  Check(draining.Start());
  PhotonChunkClient in_flight;
  Check(in_flight.Connect("127.0.0.1", draining.port()));
  SharedRead cancelled{&in_flight, {}};
  auto* queued = photon::thread_create11(&SharedRead::Run, &cancelled);
  auto* queued_join = photon::thread_enable_join(queued);
  photon::thread_yield();
  draining.Stop();
  photon::thread_join(queued_join);
  assert(cancelled.result.ok() || cancelled.result.code == Code::kOutcomeUnknown ||
         cancelled.result.code == Code::kIoError || cancelled.result.code == Code::kChunkBroken ||
         cancelled.result.code == Code::kProtocolError || cancelled.result.code == Code::kIoTimeout ||
         cancelled.result.code == Code::kUnavailable);
  in_flight.Close();
  Blackhole blackhole;
  std::unique_ptr<photon::net::ISocketServer> stalled(photon::net::new_tcp_socket_server());
  stalled->set_handler({&blackhole, &Blackhole::Serve});
  assert(stalled->bind_v4localhost() == 0 && stalled->listen() == 0);
  photon::net::EndPoint endpoint;
  assert(stalled->getsockname(endpoint) == 0);
  assert(stalled->start_loop(false) == 0);
  PhotonChunkClient timed;
  auto timeout = timed.Connect("127.0.0.1", endpoint.port, 1000);
  assert(timeout.code == Code::kIoTimeout);
  assert(timeout.message.find("timed out") != std::string::npos);
  assert(timed.Create(8).code == Code::kUnavailable);  // failed connection is discarded
  timed.Close();
  stalled->terminate();
  photon::thread_usleep(60000);
  std::cout << "PASS concurrent same-offset exclusion, CRC, bounds, transport timeout\n";
}

int Entry(int argc, char** argv) {
  if (argc != 2) {
    std::cerr << "usage: photon_chain_test EXISTING_EMPTY_DIRECTORY\n";
    return 2;
  }
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_LIBAIO) != 0) return 3;
#ifdef KYTE_AIO_OWNER_AUDIT
  BeginAioOwnerAudit();
#endif
  ReadHelperLifecycle();
  Test(argv[1]);
  BackendErrors();
#ifdef KYTE_AIO_OWNER_AUDIT
  FinishAioOwnerAudit();
#endif
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::photon_chain
