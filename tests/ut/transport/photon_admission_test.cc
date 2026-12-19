#include "transport/photon_admission.h"

#include <photon/net/socket.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>
#include <sys/socket.h>

#include <array>
#include <cassert>
#include <iostream>
#include <map>

#include "common/memory_budget.h"
#include "common/photon_memory.h"
#include "common/system_util.h"
#include "transport/photon_chunk.h"
#include "transport/photon_wire.h"
#include "transport/rpc_connection_pool.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/connection_stack_failure.h"
namespace kytestore::tests::photon_admission {
using namespace kyte::v2::local;
class AdmissionTest {
 public:
  static void Check(const Result& result) {
    if (!result.ok()) {
      std::cerr << result.message << '\n';
      std::abort();
    }
  }
  class GateFS final : public ChunkFS {
   public:
    std::map<std::pair<uint64_t, uint64_t>, Page> pages;
    bool gate = false, entered = false, release = false;
    uint64_t writes = 0;
    Result Create(ChunkObjectKey, ChunkCreateProfile, uint64_t) override { return {}; }
    Result ReadPage(ChunkObjectKey object, uint64_t index, Page& page, IoTrace* = nullptr) override {
      const auto id = object.id;
      page = pages.at({id, index});
      return {};
    }
    Result WritePage(ChunkObjectKey object, uint64_t index, const Page& page, IoTrace* = nullptr) override {
      const auto id = object.id;
      ++writes;
      if (gate) {
        entered = true;
        while (!release) photon::thread_usleep(100);
      }
      pages[{id, index}] = page;
      return {};
    }
  };
  struct Writer {
    PhotonChunkClient& client;  // Client making the concurrent write.
    Result result;              // Final write result.
    void Run() { result = client.Append(1, kytestore::tests::ObservedUid(client, 1), 0, "accepted"); }
  };
  static void WaitEntered(GateFS& fs) {
    for (unsigned i = 0; !fs.entered && i < 10000; ++i) photon::thread_usleep(100);
    assert(fs.entered);
  }
  static std::unique_ptr<photon::net::ISocketStream> ConnectRaw(uint16_t port, bool bind_target = true) {
    std::unique_ptr<photon::net::ISocketClient> client(photon::net::new_tcp_socket_client());
    auto* stream = client->connect(photon::net::EndPoint(photon::net::IPAddr("127.0.0.1"), port));
    assert(stream);
    stream->timeout(500000);
    kytestore::ChunkServerTarget actual;
    if (bind_target)
      Check(kytestore::wire::PhotonWireIO::BindTarget(stream, RpcRequestSource::Sdk, {}, actual,
                                                      kytestore::wire::PhotonWireIO::Deadline(500000)));
    return std::unique_ptr<photon::net::ISocketStream>(stream);
  }
  static void Header(photon::net::ISocketStream* socket, uint64_t length, uint64_t uid) {
    kytestore::wire::Header header{};
    const std::array<uint64_t, 8> slots{kytestore::wire::kMagic, 2, 1, 0, length, 1, 0, uid};
    for (size_t slot = 0; slot < slots.size(); ++slot) kytestore::wire::FrameCodec::Encode(header, slot, slots[slot]);
    const std::string_view body = length == 8 ? "accepted" : "";
    kytestore::wire::PhotonWireIO::Deadline deadline(1000000);
    assert(kytestore::wire::PhotonWireIO::ChecksumRequest(header, {&body, 1}, deadline));
    assert(socket->write(header.data(), header.size()) == static_cast<ssize_t>(header.size()));
  }
  static void DeadlineStartsOnFirstByte() {
    using namespace kytestore::wire;
    GateFS fs;
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs);
    PhotonChunkServerOptions options;
    options.request_timeout_us = 900'000;
    PhotonChunkServer server(store, options);
    Check(server.Start());
    auto raw = ConnectRaw(server.port());
    kytestore::wire::Header request{};
    FrameCodec::Encode(request, HeaderSlot::Magic, kMagic);
    FrameCodec::Encode(request, HeaderSlot::OperationOrStatus, uint64_t(Operation::Info));
    FrameCodec::Encode(request, HeaderSlot::ChunkId, 123);
    FrameCodec::Encode(request, HeaderSlot::Tag, 42);
    PhotonWireIO::Deadline client_deadline(4'000'000);
    assert(PhotonWireIO::ChecksumRequest(request, {}, client_deadline));
    // Neither the idle wait nor the fragmented header exceeds the timeout on its own.
    // A persistent connection that bills idle time to this frame will close before returning NotFound.
    photon::thread_usleep(600'000);
    assert(PhotonWireIO::Send(raw.get(), request.data(), 1, client_deadline));
    photon::thread_usleep(600'000);
    assert(PhotonWireIO::Send(raw.get(), request.data() + 1, request.size() - 1, client_deadline));
    kytestore::wire::Header response{};
    assert(PhotonWireIO::ReceiveHeader(raw.get(), response, client_deadline));
    assert(FrameCodec::Decode(response, HeaderSlot::OperationOrStatus) == uint64_t(Code::kNotFound) &&
           FrameCodec::Decode(response, HeaderSlot::Tag) == 42);
    // A second fragment does not renew the first byte's deadline.
    auto stalled = ConnectRaw(server.port());
    assert(PhotonWireIO::Send(stalled.get(), request.data(), 1, client_deadline));
    photon::thread_usleep(600'000);
    assert(PhotonWireIO::Send(stalled.get(), request.data() + 1, 1, client_deadline));
    photon::thread_usleep(600'000);
    stalled->timeout(150'000);
    char byte;
    const auto received = stalled->recv(&byte, 1);
    assert(received == 0 || (received < 0 && errno == ECONNRESET));
  }
  static void AdaptiveQueue() {
    using namespace kytestore::admission;
    using Outcome = PhotonAdmission::Result;
    PhotonAdmission gate;
    Mode mode = Mode::Observe;
    bool stop = false;
    uint64_t active = 1, used = 128;
    auto enter = [&](uint64_t bytes = 128, uint64_t timeout = 1000000, bool control = false) {
      return gate.Wait(mode, stop, active, used, 2, 256, {bytes, timeout, control}, [] { return Load{}; });
    };
    assert(enter() == Outcome::Ready && gate.stats().would_wait == 1 && !gate.stats().waits);
    mode = Mode::Auto;
    assert(enter(128, 1000) == Outcome::Busy && gate.stats().expired == 1);
    assert(enter(257) == Outcome::Ready);  // Hard check reports oversized requests.
    auto run = [&](Outcome expected) {
      auto* worker = photon::thread_create11([&, expected] { assert(enter() == expected); });
      auto* join = photon::thread_enable_join(worker);
      photon::thread_yield_to(worker);
      assert(gate.stats().queued == 1 && gate.stats().queued_bytes == 128);
      return join;
    };
    auto* waking = run(Outcome::Waited);
    assert(enter(129) == Outcome::Busy && gate.stats().overflow == 1);
    assert(enter(128, 1000000, true) == Outcome::Ready);  // Last slot goes to control.
    active = used = 0;
    gate.Notify();
    photon::thread_join(waking);
    active = 1;
    auto* disabled = run(Outcome::Waited);
    mode = Mode::Off;
    gate.Reset();
    photon::thread_join(disabled);
    mode = Mode::Auto;
    active = 2;
    auto* create = photon::thread_create11([&] { assert(enter(128, 1000000, true) == Outcome::Waited); });
    auto* control_join = photon::thread_enable_join(create);
    photon::thread_yield_to(create);
    assert(gate.stats().queued == 1);
    active = 1;
    gate.Notify();
    photon::thread_join(control_join);
    PhotonAdmission::Capacity pool{1, 1};
    auto* allocation = photon::thread_create11([&] {
      assert(gate.Wait(mode, stop, active, used, 2, 256, {128, 1000000, true, &pool}, [] { return Load{}; }) ==
             Outcome::Waited);
    });
    auto* allocation_join = photon::thread_enable_join(allocation);
    photon::thread_yield_to(allocation);
    assert(gate.stats().queued == 1);
    assert(enter(128, 1000000, true) == Outcome::Ready);
    --pool.active;
    gate.Notify();
    photon::thread_join(allocation_join);
    auto* cancelled = run(Outcome::Stopped);
    stop = true;
    gate.Reset();
    photon::thread_join(cancelled);
    assert(!gate.stats().queued && !gate.stats().queued_bytes && gate.stats().waits == 6);
  }
  static void AdaptiveFraming() {
    GateFS fs;
    LocalChunkStore store(fs);
    PhotonChunkServer server(store);
    auto config = server.GetAdmissionConfig();
    config.max_inflight = 2;
    config.backpressure = kytestore::admission::Mode::Auto;
    Check(server.UpdateAdmissionConfig(config));
    Check(server.Start());
    PhotonChunkClient first, second;
    Check(first.Connect("127.0.0.1", server.port()));
    Check(second.Connect("127.0.0.1", server.port()));
    Check(first.Create(1));
    const auto uid = kytestore::tests::ObservedUid(first, 1);
    fs.gate = true;
    Writer writer{first};
    auto* join = photon::thread_enable_join(photon::thread_create11(&Writer::Run, &writer));
    WaitEntered(fs);
    Check(second.Create(2));  // Control remains available while data is gated.
    assert(second.Append(1, uid, 8, "not committed").code == Code::kBusy);
    assert(server.GetAdmissionSnapshot().pressure.expired == 1 && fs.writes == 1);
    fs.release = true;
    photon::thread_join(join);
    Check(writer.result);
    std::string output;
    Check(second.Read(1, 0, 8, output));
    assert(output == "accepted" && !server.GetAdmissionSnapshot().inflight);
    first.Close();
    second.Close();
    server.Stop();
  }
  static void BusyAndFraming() {
    GateFS fs;
    LocalChunkStore store(fs);
    PhotonChunkServer server(store);
    auto config = server.GetAdmissionConfig();
    config.max_inflight = 1;
    Check(server.UpdateAdmissionConfig(config));
    Check(server.Start());
    PhotonChunkClient first, second;
    Check(first.Connect("127.0.0.1", server.port()));
    Check(second.Connect("127.0.0.1", server.port()));
    Check(first.Create(1));
    fs.gate = true;
    Writer writer{first};
    auto* join = photon::thread_enable_join(photon::thread_create11(&Writer::Run, &writer));
    WaitEntered(fs);
    {
      // A deliberately wrong CRC is not scanned/validated when admission rejects
      // the request. Drain its body, return Busy, and retain the protected writer.
      using namespace kytestore::wire;
      auto raw = ConnectRaw(server.port());
      kytestore::wire::Header request{};
      FrameCodec::Encode(request, 0, kMagic);
      FrameCodec::Encode(request, 1, 2);
      FrameCodec::Encode(request, 2, 1);
      FrameCodec::Encode(request, 4, 1);
      PhotonWireIO::Deadline deadline(1000000);
      assert(PhotonWireIO::Send(raw.get(), request.data(), request.size(), deadline) &&
             PhotonWireIO::Send(raw.get(), "x", 1, deadline));
      kytestore::wire::Header response{};
      assert(PhotonWireIO::ReceiveHeader(raw.get(), response, deadline));
      assert(FrameCodec::Decode(response, 1) == uint64_t(Code::kBusy) && FrameCodec::Decode(response, 4) < 256);
      std::string body(FrameCodec::Decode(response, 4), '\0');
      auto crc = FrameCodec::HeaderCrc(response);
      assert(PhotonWireIO::Receive(raw.get(), body.data(), body.size(), deadline, &crc) &&
             FrameCodec::Decode(response, 6) == crc);
      assert(server.GetRpcAdmissionStats().rpc_crc_failures == 0);
    }
    const auto inflight = server.GetAdmissionSnapshot();
    assert(inflight.inflight == 1);
    assert(second.Append(1, 1, 0, std::string(1 << 20, 'x')).code == Code::kBusy);
    assert(second.Trim(1, 7, 0, kPayloadBytes).code == Code::kBusy);
    assert(second.Delete(1, 7).code == Code::kBusy);
    assert(fs.writes == 1 && server.GetAdmissionSnapshot().inflight == 1);
    // A stricter online budget does not cancel or release already accepted work.
    config.max_inflight_bytes = 1;
    Check(server.UpdateAdmissionConfig(config));
    fs.release = true;
    photon::thread_join(join);
    Check(writer.result);
    assert(server.GetAdmissionSnapshot().inflight == 0 && server.GetAdmissionSnapshot().inflight_bytes == 0);
    config.max_inflight_bytes = 64ULL << 20;
    Check(server.UpdateAdmissionConfig(config));
    std::string output;
    Check(second.Read(1, 0, 8, output));
    assert(output == "accepted");  // same connection after 1 MiB drain
    assert(second.Read(1, 0, 9, output).code == Code::kReadPastEnd);
    assert(server.GetRpcAdmissionStats().business_errors == 1);
    assert(server.GetAdmissionSnapshot().neutral == 1);
    assert(server.GetAdmissionSnapshot().failed == 0);
    auto invalid = config;
    invalid.control.max_qps = 1000000001;
    assert(server.UpdateAdmissionConfig(invalid).code == Code::kInvalidArgument);
    assert(server.GetAdmissionConfig().control.max_qps == config.control.max_qps);
    first.Close();
    second.Close();
    server.Stop();
    std::cout << "PASS RPC BUSY no mutation, full-body drain/framing, online decrease, ticket lifetime\n";
  }
  static void DisconnectAndDrainTimeout() {
    GateFS fs;
    LocalChunkStore store(fs);
    PhotonChunkServerOptions options;
    options.rejected_drain_timeout_us = 20000;
    PhotonChunkServer server(store, options);
    Check(server.Start());
    {
      auto raw = ConnectRaw(server.port());
      Header(raw.get(), 4096, 1);
      const auto limit = kytestore::SystemUtil::MonotonicMicros() + 1000000;
      while (server.GetAdmissionSnapshot().oldest_age_us < 50000) {
        assert(kytestore::SystemUtil::MonotonicMicros() < limit);
        photon::thread_usleep(1000);
      }
      assert(server.GetAdmissionSnapshot().inflight == 1);
      raw.reset();
      for (unsigned i = 0; server.GetAdmissionSnapshot().inflight && i < 10000; ++i) photon::thread_usleep(100);
      assert(server.GetAdmissionSnapshot().inflight == 0);
      assert(server.GetAdmissionSnapshot().inflight_bytes == 0);
      assert(server.GetAdmissionSnapshot().failed == 1 && fs.writes == 0);
    }
    auto config = server.GetAdmissionConfig();
    config.max_inflight_bytes = 1;
    Check(server.UpdateAdmissionConfig(config));
    auto raw = ConnectRaw(server.port());
    Header(raw.get(), 1 << 20, 1);
    char byte;
    assert(raw->read(&byte, 1) <= 0);  // body never sent: no unbounded drain wait
    assert(server.GetAdmissionSnapshot().inflight == 0 && fs.writes == 0);
    raw.reset();
    server.Stop();
    std::cout << "PASS disconnected ticket release and rejected incomplete-body deadline\n";
  }
  static void DisconnectDuringIO() {
    GateFS fs;
    LocalChunkStore store(fs);
    Check(store.Create(1));
    PhotonChunkServer server(store);
    Check(server.Start());
    fs.gate = true;
    auto raw = ConnectRaw(server.port());
    Header(raw.get(), 8, ObservedUid(store, 1));
    assert(raw->write("accepted", 8) == 8);
    WaitEntered(fs);
    raw.reset();
    photon::thread_usleep(1000);
    // A transport disconnect is not disk cancellation. Keep the ticket and page
    // alive until the underlying operation really finishes.
    assert(server.GetAdmissionSnapshot().inflight == 1);
    fs.release = true;
    for (unsigned i = 0; server.GetAdmissionSnapshot().inflight && i < 10000; ++i) photon::thread_usleep(100);
    assert(server.GetAdmissionSnapshot().inflight == 0 && server.GetAdmissionSnapshot().inflight_bytes == 0);
    ChunkState state;
    Check(store.Stat(1, state));
    assert(state.length == 8);
    server.Stop();
    std::cout << "PASS disconnect during IO retains ticket until completion\n";
  }
  static void DirectionalBandwidth() {
    GateFS fs;
    LocalChunkStore store(fs);
    PhotonChunkServerOptions options;
    options.admission.read = {0, 1};
    options.admission.write = {0, 1};
    PhotonChunkServer server(store, options);
    Check(server.Start());
    PhotonChunkClient client;
    Check(client.Connect("127.0.0.1", server.port()));
    Check(client.Create(1));
    const auto uid = kytestore::tests::ObservedUid(client, 1);
    const std::string data(256U << 10, 'x');
    Check(client.Append(1, uid, 0, data));
    auto status = client.Append(1, uid, data.size(), "y");
    assert(status.code == Code::kBusy && status.message.find("bandwidth") != std::string::npos);
    std::string out;
    Check(client.Read(1, 0, data.size(), out));
    assert(out == data);
    status = client.Read(1, 0, 4096, out);
    assert(status.code == Code::kBusy && status.message.find("bandwidth") != std::string::npos);
    auto config = server.GetAdmissionConfig();
    config.write = {0, 0};
    Check(server.UpdateAdmissionConfig(config));
    Check(client.Append(1, uid, data.size(), "y"));
    config.read = {0, 0};
    Check(server.UpdateAdmissionConfig(config));
    Check(client.Read(1, data.size(), 1, out));
    assert(out == "y");
    const auto stats = server.GetAdmissionSnapshot();
    assert(stats.throttled[size_t(kyte::AdmissionTraffic::Read)].bandwidth == 1);
    assert(stats.throttled[size_t(kyte::AdmissionTraffic::Write)].bandwidth == 1);
    client.Close();
    server.Stop();
  }
  static void ConnectionAllocationFailure() {
    using Stream = RpcConnectionPool::Stream;
    RpcConnectionPool pool({}, [](Stream* stream) { assert(stream->write("v", 1) == 1); });
    auto attempt = [&](auto accept, bool expected) {
      int fds[2];
      assert(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0, fds) == 0);
      std::unique_ptr<Stream> incoming(photon::net::new_kernel_socket_stream(fds[0]));
      std::unique_ptr<Stream> peer(photon::net::new_kernel_socket_stream(fds[1]));
      assert(incoming && peer);
      peer->timeout(1'000'000);
      assert(accept(std::move(incoming)) == expected);
      char marker = 0;
      assert(peer->read(&marker, 1) == (expected ? 1 : 0));
      if (expected) assert(marker == 'v');
    };
    // Exhaust the managed heap while registering a peer, then fail its separate virtual stack allocation.
    attempt(
        [&](auto socket) {
          assert(memory::SetBudgetLimit(memory::GetBudgetSnapshot().used));
          const bool accepted = pool.Accept(std::move(socket));
          assert(memory::SetBudgetLimit(0));
          return accepted;
        },
        false);
    attempt(
        [&](auto socket) {
          ConnectionStackFailure pressure;
          return pool.Accept(std::move(socket));
        },
        false);
    assert(pool.Empty() && pool.Stats().memory_rejections == 2 && pool.Stats().created == 0);
    attempt([&](auto socket) { return pool.Accept(std::move(socket)); }, true);
    assert(pool.Stats().created == 1 && pool.Stats().cached_bytes > 0);
    // A transient socket error leaves the idle handler available. Kernel memory pressure releases it.
    assert(!pool.RecordAcceptError(EAGAIN));
    assert(pool.RecordAcceptError(ENOBUFS));
    photon::thread_yield();
    assert(pool.Empty() && pool.Stats().memory_rejections == 3);
    pool.Close();
  }
  static void ConnectionResources() {
    constexpr size_t peers = 272;
    constexpr uint64_t stack = KYTESTORE_DATA_CONNECTION_STACK_BYTES;
    PhotonMemory::Install(stack);
    GateFS fs;
    LocalChunkStore store(fs);
    PhotonChunkServerOptions options;
    options.connections.max_connections = peers;
    options.admission.max_inflight = 1;
    options.admission_byte_ceiling = options.admission.max_inflight_bytes;
    options.request_timeout_us = 60'000'000;
    PhotonChunkServer server(store, options);
    Check(server.StartListener());
    auto excessive = server.GetAdmissionConfig();
    ++excessive.max_inflight_bytes;
    assert(server.UpdateAdmissionConfig(excessive).code == Code::kInvalidArgument);
    assert(server.GetAdmissionConfig().max_inflight_bytes == options.admission_byte_ceiling);
    auto stats = [&] { return server.GetConnectionStats(); };
    auto wait = [&](auto predicate) {
      const auto until = SystemUtil::MonotonicMicros() + 5'000'000;
      while (!predicate(stats()) && SystemUtil::MonotonicMicros() < until) photon::thread_usleep(500);
      assert(predicate(stats()));
    };
    PhotonChunkClient first;
    Check(first.Connect("127.0.0.1", server.port()));
    Check(first.Create(1));
    const auto uid = kytestore::tests::ObservedUid(first, 1);
    Check(first.Append(1, uid, 0, "under budget"));
    const auto managed_stacks = memory::GetBudgetSnapshot().stacks;
    std::vector<std::unique_ptr<photon::net::ISocketStream>> sockets;
    for (size_t i = 1; i < peers; ++i) sockets.push_back(ConnectRaw(server.port()));
    assert(stats().active == peers && stats().stack_bytes == peers * stack && stats().created == peers);
    assert(stats().socket_bytes == peers * RpcConnectionResources::kSocketBytes && stats().limit == peers);
    assert(memory::GetBudgetSnapshot().stacks == managed_stacks);
    PhotonChunkClient denied;
    assert(!denied.Connect("127.0.0.1", server.port()).ok());
    assert(stats().count_rejections == 1 && !stats().memory_rejections && !stats().fd_rejections);
    // The same admitted socket remains useful at the resource ceiling and reads the acknowledged bytes.
    std::string out;
    Check(first.Read(1, 0, 12, out));
    assert(out == "under budget");
    sockets.pop_back();
    wait([](const auto& s) { return s.cached_bytes == stack; });
    sockets.push_back(ConnectRaw(server.port()));
    assert(stats().created == peers && stats().reused == 1 && stats().cached_bytes == 0);

    sockets.clear();
    wait([](const auto& s) { return s.active == 1; });
    assert(stats().cached_bytes <= RpcConnectionResources::kMaxCachedBytes);
    wait([](const auto& s) { return !s.cached_bytes; });
    assert(stats().stack_bytes == stack && stats().socket_bytes == RpcConnectionResources::kSocketBytes);
    Check(first.Read(1, 0, 12, out));
    first.Close();
    wait([](const auto& s) { return s.cached_bytes == stack; });
    wait([](const auto& s) { return !s.stack_bytes; });  // Quiet sockets and stacks need no future accept to expire.
    Check(first.Connect("127.0.0.1", server.port()));
    Check(first.Read(1, 0, 12, out));
    assert(out == "under budget" && stats().created == peers + 1);
    first.Close();
    wait([](const auto& s) { return s.cached_bytes == stack; });
    server.Stop();
    assert(!stats().stack_bytes);
    Check(server.StartListener());
    Check(first.Connect("127.0.0.1", server.port()));
    first.Close();
    server.Stop();

    options.connections.fd_ceiling = 1;
    PhotonChunkServer fd_limited(store, options);
    Check(fd_limited.StartListener());
    assert(!denied.Connect("127.0.0.1", fd_limited.port()).ok());
    const auto fd_stats = fd_limited.GetMetricsSnapshot(false).connections;
    assert(fd_stats.fd_rejections == 1 && !fd_stats.stack_bytes && !fd_stats.memory_rejections);
    fd_limited.Stop();
    options.connections.stack_bytes = 0;
    PhotonChunkServer invalid(store, options);
    assert(invalid.StartListener().code == Code::kInvalidArgument);
    PhotonMemory::Install();
  }
};
int Entry(int, char**) {
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  AdmissionTest::AdaptiveQueue();
  AdmissionTest::AdaptiveFraming();
  AdmissionTest::BusyAndFraming();
  AdmissionTest::DeadlineStartsOnFirstByte();
  AdmissionTest::DisconnectAndDrainTimeout();
  AdmissionTest::DisconnectDuringIO();
  AdmissionTest::ConnectionAllocationFailure();
  AdmissionTest::ConnectionResources();
  AdmissionTest::DirectionalBandwidth();
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::photon_admission
