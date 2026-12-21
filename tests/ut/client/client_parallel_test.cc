#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <photon/thread/thread.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <set>
#include <thread>

#include "client/client_core.h"
#include "client/pooled_chunk_client.h"
#include "client/sdk_runtime.h"
#include "common/crc32c.h"
#include "common/fault_injection.h"
#include "common/request_context.h"
#include "kytestore/c/client.h"
#include "kytestore/chunk_sdk.h"
#include "protocol/rtc_route.h"
#include "sdk/core/replica_append.h"
#include "ut/common/connection_stack_failure.h"
#include "ut/common/target_handshake.h"
namespace kytestore::tests::client_parallel {
using namespace kytestore::client;
using Header = kytestore::wire::Header;
uint64_t Get(const Header& h, size_t slot) {
  uint64_t v = 0;
  for (size_t i = 0; i < 8; ++i) v = (v << 8) | h[slot * 8 + i];
  return v;
}
template <size_t N>
void Put(std::array<unsigned char, N>& h, size_t slot, uint64_t v) {
  for (size_t i = 0; i < 8; ++i) h[slot * 8 + i] = v >> (56 - i * 8);
}
void Recv(int fd, void* buffer, size_t size) {
  auto* p = static_cast<char*>(buffer);
  while (size) {
    auto n = recv(fd, p, size, 0);
    assert(n > 0);
    p += n;
    size -= n;
  }
}
uint32_t FrameCrc(Header h, std::string_view body = {}) {
  Put(h, 6, 0);
  return kyte::v2::local::ExtendCrc32c(kyte::v2::local::Crc32c({reinterpret_cast<const char*>(h.data()), h.size()}),
                                       body);
}
struct Frame {
  Header header;     // Decoded protocol header.
  std::string body;  // Owned bytes carried after the header.
};
Frame Read(int fd) {
  Frame f;
  Recv(fd, f.header.data(), f.header.size());
  const auto op = static_cast<kytestore::wire::Operation>(Get(f.header, 1) & 255);
  f.body.resize(kytestore::wire::FrameCodec::BodyBytes(op, Get(f.header, 4)));
  if (!f.body.empty()) Recv(fd, f.body.data(), f.body.size());
  assert(Get(f.header, 0) == kytestore::wire::kMagic &&
         Get(f.header, 6) ==
             ((uint64_t((Get(f.header, 1) & 255) == 2 ? FrameCrc(f.header) : 0) << 32) | FrameCrc(f.header, f.body)));
  return f;
}
void Reply(int fd, const Frame& request, Code code = Code::kOk, std::string_view body = {},
           uint64_t assigned = UINT64_MAX, Code cause = Code::kOk) {
  Header h{};
  Put(h, 0, Get(request.header, 0));
  Put(h, 1, static_cast<uint64_t>(code));
  Put(h, 4, body.size());
  Put(h, 5, Get(request.header, 5));
  wire::FrameCodec::SetTraceOptions(h, wire::FrameCodec::TraceOptions(request.header));
  const auto start = assigned == UINT64_MAX ? Get(request.header, 3) : assigned;
  Put(h, 3, code == Code::kOk ? start : UINT64_MAX);
  std::string encoded;
  if ((Get(request.header, 1) & 255) == 2) {
    std::array<unsigned char, 32> fields{};
    Put(fields, 0, Get(request.header, 2));
    Put(fields, 1, start + Get(request.header, 4));
    Put(fields, 2, Get(request.header, 7));
    wire::FrameCodec::Encode(h, wire::HeaderSlot::ResponseCause, uint64_t(cause));
    encoded.assign(reinterpret_cast<const char*>(fields.data()), fields.size());
    encoded.append(body);
    body = encoded;
    Put(h, 2, fields.size());
    Put(h, 4, body.size());
  }
  Put(h, 6, FrameCrc(h, body));
  assert(send(fd, h.data(), h.size(), MSG_NOSIGNAL) == ssize_t(h.size()));
  if (!body.empty()) assert(send(fd, body.data(), body.size(), MSG_NOSIGNAL) == ssize_t(body.size()));
}
int Accept(int listener, const ChunkServerTarget& target = {"test-node", "test-disk"}, bool matches = true,
           uint64_t route = 0) {
  const auto fd = accept(listener, nullptr, nullptr);
  assert(fd >= 0);
  timeval t{4, 0};
  // Match production Photon sockets: fragmented test replies must not acquire
  // unrelated Nagle/delayed-ACK latency and consume the deadline of a held write.
  const int nodelay = 1;
  assert(setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay)) == 0);
  assert(setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &t, sizeof(t)) == 0);
  assert(TargetHandshake::Serve(fd, target, route) == matches);
  return fd;
}
struct Peer {
  int listener;        // Test peer's listening socket.
  uint16_t port;       // Loopback TCP port assigned to the peer.
  std::thread worker;  // Thread serving responses from the fixture.
  explicit Peer(std::function<void(int)> run) {
    listener = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    assert(listener >= 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    assert(bind(listener, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
    socklen_t n = sizeof(addr);
    assert(getsockname(listener, reinterpret_cast<sockaddr*>(&addr), &n) == 0);
    port = ntohs(addr.sin_port);
    assert(listen(listener, 16) == 0);
    worker = std::thread([=, this] {
      run(listener);
      shutdown(listener, SHUT_RDWR);
    });
  }
  void Join() {
    if (worker.joinable()) worker.join();
  }
  ~Peer() {
    Join();
    close(listener);
  }
};
void Check(const Result& r) {
  if (!r.ok()) {
    std::cerr << CodeName(r.code) << ": " << r.message << '\n';
    std::abort();
  }
}
template <class Fn>
void Wait(Fn fn) {
  auto end = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!fn() && std::chrono::steady_clock::now() < end) std::this_thread::yield();
  assert(fn());
}
struct TestDirectory {
  std::atomic<uint16_t> port{0};     // Endpoint returned by the test resolver.
  std::atomic<unsigned> queries{0};  // Number of observed route lookups.
  uint64_t lookup_delay_us = 0;      // Injected delay per route lookup in microseconds.
  static kytestore_status_t Resolve(void* context, const char* node, const char* disk, uint64_t timeout,
                                    kytestore_target_endpoint_t* out, kytestore_error_t*) {
    auto& dir = *static_cast<TestDirectory*>(context);
    assert(std::string_view(node) == "test-node" && std::string_view(disk) == "test-disk" && timeout);
    ++dir.queries;
    if (dir.lookup_delay_us) photon::thread_usleep(dir.lookup_delay_us);
    *out = {"127.0.0.1", dir.port.load()};
    return out->port ? KYTESTORE_OK : KYTESTORE_UNAVAILABLE;
  }
  ChunkSdkOptions Options(uint16_t hint, unsigned threshold = 2) {
    ChunkSdkOptions options;
    options.port = hint;
    options.target = {"test-node", "test-disk"};
    options.max_connections = 1;
    options.timeout_us = 1000000;
    options.target_refresh_failures = threshold;
    options.resolve_target = Resolve;
    options.resolve_context = this;
    return options;
  }
};
void TargetRefresh() {
  TestDirectory directory;
  Peer stale([](int listener) {
    const int fd = Accept(listener, {"test-node", "other-disk"}, false);
    char byte;
    assert(recv(fd, &byte, 1, 0) == 0);
    close(fd);
  });
  Peer first([](int listener) {
    const int fd = Accept(listener);
    for (Code code : {Code::kUnavailable, Code::kNotFound, Code::kNotFound, Code::kUnavailable}) {
      auto frame = Read(fd);
      assert(Get(frame.header, 1) == 1);
      Reply(fd, frame, code);
    }
    auto append = Read(fd);
    assert(Get(append.header, 1) == 2);
    Reply(fd, append, Code::kOutcomeUnknown, "submitted IO timed out", UINT64_MAX, Code::kIoTimeout);
    char byte;
    assert(recv(fd, &byte, 1, 0) == 0);
    close(fd);
  });
  Peer moved([](int listener) {
    const int fd = Accept(listener);
    auto frame = Read(fd);
    assert(Get(frame.header, 1) == 1 && Get(frame.header, 2) == 6);
    Reply(fd, frame);
    close(fd);
  });
  directory.port = first.port;
  ChunkSdk sdk;
  assert(sdk.Open(directory.Options(stale.port)).ok() && directory.queries == 1);
  directory.port = moved.port;
  assert(sdk.CreateChunk(1).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.CreateChunk(2).code == KYTESTORE_NOT_FOUND && sdk.CreateChunk(3).code == KYTESTORE_NOT_FOUND);
  assert(sdk.CreateChunk(4).code == KYTESTORE_UNAVAILABLE && directory.queries == 1);
  auto timed_out = sdk.AppendChunk(5, 7, 0, "data");
  assert(timed_out.code == KYTESTORE_OUTCOME_UNKNOWN && timed_out.info.cause_code == KYTESTORE_IO_TIMEOUT);
  Wait([&] { return directory.queries == 2; });
  assert(sdk.CreateChunk(6).ok() && directory.queries == 2);
}
void SilentTargetRefresh() {
  TestDirectory directory;
  Peer silent([](int listener) {
    for (int i = 0; i < 2; ++i) {
      const int fd = accept(listener, nullptr, nullptr);
      assert(fd >= 0);
      Header header;
      Recv(fd, header.data(), header.size());
      assert(Get(header, 1) == uint64_t(kytestore::wire::Operation::BindTarget));
      std::string identity(Get(header, 4), '\0');
      Recv(fd, identity.data(), identity.size());
      char byte;
      assert(recv(fd, &byte, 1, 0) == 0);
      close(fd);
    }
  });
  Peer moved([](int listener) {
    const int fd = Accept(listener);
    auto frame = Read(fd);
    Reply(fd, frame);
    close(fd);
  });
  directory.port = moved.port;
  ChunkSdk sdk;
  auto options = directory.Options(silent.port);
  options.timeout_us = 900000;
  assert(sdk.Open(options).ok() && directory.queries == 1);
  assert(sdk.CreateChunk(16).ok());
}
void ConcurrentTargetRefresh() {
  TestDirectory directory;
  directory.lookup_delay_us = 30000;
  Peer old([](int listener) {
    const int a = Accept(listener);
    auto first = Read(a);
    const int b = Accept(listener);
    auto second = Read(b);
    Reply(a, first, Code::kUnavailable);
    Reply(b, second, Code::kUnavailable);
    close(a);
    close(b);
  });
  Peer moved([](int listener) {
    const int a = Accept(listener), b = Accept(listener);
    auto first = Read(a), second = Read(b);
    Reply(a, first);
    Reply(b, second);
    close(a);
    close(b);
  });
  ChunkSdk sdk;
  auto options = directory.Options(old.port, 1);
  options.max_connections = 2;
  directory.port = moved.port;
  assert(sdk.Open(options).ok());
  auto create = [&](uint64_t id) {
    return std::async(std::launch::async, [&, id] { return sdk.CreateChunk(id).code; });
  };
  auto first = create(1), second = create(2);
  assert(first.get() == KYTESTORE_UNAVAILABLE && second.get() == KYTESTORE_UNAVAILABLE);
  auto third = create(3), fourth = create(4);
  assert(third.get() == KYTESTORE_OK && fourth.get() == KYTESTORE_OK && directory.queries == 1);
}
void TargetDialAndUnknownWrite() {
  TestDirectory directory;
  Peer first([](int listener) {
    const int fd = Accept(listener);
    auto frame = Read(fd);
    assert(Get(frame.header, 1) == 2 && frame.body == "once");
    close(fd);
  });
  Peer moved([](int listener) {
    const int fd = Accept(listener);
    auto frame = Read(fd);
    assert(Get(frame.header, 1) == 1 && Get(frame.header, 2) == 22);
    Reply(fd, frame);
    close(fd);
  });
  // Reserve a port without listening so every dial to the cached address fails.
  const int unused = socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  assert(bind(unused, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  socklen_t n = sizeof(addr);
  assert(getsockname(unused, reinterpret_cast<sockaddr*>(&addr), &n) == 0);
  directory.port = first.port;
  ChunkSdk sdk;
  assert(sdk.Open(directory.Options(ntohs(addr.sin_port), 1)).ok() && directory.queries == 1);
  close(unused);
  directory.port = moved.port;
  auto lost = sdk.AppendChunk(21, 7, 0, "once");
  assert(lost.code == KYTESTORE_OUTCOME_UNKNOWN && !lost.info.server_replied);
  assert(sdk.CreateChunk(22).ok() && directory.queries == 2);
  ChunkSdk missing;
  directory.port = 0;
  assert(missing.Open(directory.Options(0)).code == KYTESTORE_UNAVAILABLE && directory.queries == 3);
}
// Serial peer scripts accept exactly one connection. Multiple channels may
// legitimately dispatch the first request on a lazily connected channel.
std::unique_ptr<ClientCore> Open(uint16_t port, unsigned channels = 1) {
  ClientOptions options;
  options.port = port;
  options.max_connections = channels;
  options.timeout_us = 2000000;
  std::unique_ptr<ClientCore> client;
  Check(ClientCore::Open(options, client));
  return client;
}
// Two disk owners share one network thread and one physical RPC permit. The first disk holds its
// response while a free connection on the second disk accumulates requests from native callers.
static void BatchAfterSharedPermit() {
  constexpr size_t page = 4096;
  std::promise<void> received, release;
  Peer gate([&](int listener) {
    const int fd = Accept(listener, {"test-node", "gate-disk"});
    const auto first = Read(fd);
    received.set_value();
    release.get_future().wait();
    Reply(fd, first, Code::kOk, "g");
    close(fd);
  });
  Peer peer([](int listener) {
    const int fd = Accept(listener);
    const auto read = Read(fd);
    assert(Get(read.header, 2) == 10 && Get(read.header, 3) == 0 && Get(read.header, 4) == 2 * page);
    Reply(fd, read, Code::kOk, std::string(page, 'a') + std::string(page, 'b'));
    // The ready ring moves to the other Chunk before the sparse read on Chunk 10.
    const auto write = Read(fd);
    assert(Get(write.header, 2) == 20 && Get(write.header, 3) == 0 && write.body == "abcd");
    Reply(fd, write);
    const auto sparse = Read(fd);
    assert(Get(sparse.header, 2) == 10 && Get(sparse.header, 3) == 3 * page && Get(sparse.header, 4) == 1);
    Reply(fd, sparse, Code::kOk, "s");
    close(fd);
  });
  kytestore_io_pool* raw = nullptr;
  assert(kytestore_io_pool_create(1, 1, &raw) == KYTESTORE_OK);
  const std::unique_ptr<kytestore_io_pool, decltype(&kytestore_io_pool_destroy)> pool(raw, kytestore_io_pool_destroy);
  class PooledDisk : public ChunkSdk {
   public:
    PooledDisk(uint16_t port, const char* disk, kytestore_io_pool* runtime) {
      ChunkSdkOptions options;
      options.port = port;
      options.target = {"test-node", disk};
      options.max_connections = 1;
      assert(
          OpenWith(options, [runtime](auto... args) { return kytestore_client_open_pooled(runtime, args...); }).ok());
    }
  };
  PooledDisk holding(gate.port, "gate-disk", raw), waiting(peer.port, "test-disk", raw);
  auto metrics = [&] {
    ChunkSdkMetrics snapshot;
    assert(waiting.GetMetrics(snapshot).ok());
    return snapshot;
  };
  auto read = [](ChunkSdk& disk, uint64_t id, uint64_t offset, char* data, size_t length) {
    uint64_t count = 0;
    const auto status = disk.ReadUnitInto(id, 7, offset, data, length, count);
    assert(status.ok() && count == length);
  };
  char g{}, sparse{};
  std::array<char, page> a{}, b{};
  auto active = std::async(std::launch::async, [&] { read(holding, 1, 0, &g, 1); });
  received.get_future().wait();

  const auto previous = kytestore_client_exchange_deadline(SystemUtil::MonotonicMicros() + 30000);
  const auto expired = waiting.AppendChunk(30, 7, 0, "expired");
  kytestore_client_exchange_deadline(previous);
  assert(expired.code == KYTESTORE_DEADLINE_EXCEEDED && metrics().queue_expired == 1);
  size_t pending = 0;
  auto enqueue = [&](auto fn) {
    auto result = std::async(std::launch::async, fn);
    ++pending;
    Wait([&] { return metrics().queued == pending; });
    return result;
  };
  auto left = enqueue([&] { read(waiting, 10, 0, a.data(), page); });
  auto append = [&](size_t offset, std::string_view data) {
    const auto result = waiting.AppendChunk(20, 7, offset, data);
    assert(result.ok() && result.info.assigned_offset == offset);
  };
  auto w1 = enqueue([&] { append(0, "ab"); });
  auto right = enqueue([&] { read(waiting, 10, page, b.data(), page); });
  auto gap = enqueue([&] { read(waiting, 10, 3 * page, &sparse, 1); });
  auto w2 = enqueue([&] { append(2, "cd"); });
  assert(!metrics().executing && kytestore_io_pool_stats(raw).active == 1);
  release.set_value();
  for (auto* request : {&active, &left, &w1, &right, &gap, &w2}) request->get();
  assert(g == 'g' && sparse == 's' && std::string_view(a.data(), page) == std::string(page, 'a') &&
         std::string_view(b.data(), page) == std::string(page, 'b'));
  const auto stats = kytestore_io_pool_stats(raw);
  assert(!stats.active && stats.peak == 1 && !metrics().queued);
}
// Both disks are already bound. Saturating the slow disk must leave a permit for the healthy peer.
static void WarmDiskIsolation() {
  std::promise<void> entered, release;
  auto gate = release.get_future().share();
  Peer slow([&](int listener) {
    const int fd = Accept(listener);
    for (unsigned i = 0; i < 2; ++i) {
      auto request = Read(fd);
      if (!i) {
        entered.set_value();
        gate.wait();
      }
      Reply(fd, request, Code::kOk, "s");
    }
    close(fd);
  });
  Peer fast([](int listener) {
    const int fd = Accept(listener, {"test-node", "healthy-disk"});
    Reply(fd, Read(fd), Code::kOk, "f");
    close(fd);
  });
  kytestore_io_pool* raw = nullptr;
  assert(kytestore_io_pool_create_elastic(1, 2, 3'000'000, &raw) == KYTESTORE_OK);
  const std::unique_ptr<kytestore_io_pool, decltype(&kytestore_io_pool_destroy)> pool(raw, kytestore_io_pool_destroy);
  ChunkSdkOptions options;
  options.port = slow.port;
  options.target = {"test-node", "test-disk"};
  options.max_connections = 2;
  PooledChunkClient a, b;
  assert(a.OpenBound(options, raw).ok());
  options.port = fast.port;
  options.target.disk_id = "healthy-disk";
  assert(b.OpenBound(options, raw).ok());
  auto read = [](ChunkSdk& client, uint64_t id, char expected) {
    char out = 0;
    uint64_t count = 0;
    assert(client.ReadUnitInto(id, 7, 0, &out, 1, count).ok() && count == 1 && out == expected);
  };
  auto first = std::async(std::launch::async, [&] { read(a, 1, 's'); });
  assert(entered.get_future().wait_for(std::chrono::seconds(2)) == std::future_status::ready);
  auto queued = std::async(std::launch::async, [&] { read(a, 2, 's'); });
  auto busy = [&] {
    ChunkSdkMetrics m{};
    assert(a.GetMetrics(m).ok());
    return m.queued == 1;
  };
  Wait(busy);
  auto healthy = std::async(std::launch::async, [&] { read(b, 3, 'f'); });
  assert(healthy.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
  healthy.get();
  assert(busy() && kytestore_io_pool_stats(raw).peak == 2);
  release.set_value();
  first.get();
  queued.get();
}
static void ReopenAfterStackFailure() {
  Peer disk([](int listener) {
    const int failed = Accept(listener);
    char byte = 0;
    assert(recv(failed, &byte, 1, 0) == 0);  // The failed Open bound a target and sent no data request.
    close(failed);
    const int retried = Accept(listener);
    Reply(retried, Read(retried), Code::kOk, "q");
    close(retried);
  });
  ClientOptions options;
  options.port = disk.port;
  options.max_connections = 1;
  std::unique_ptr<ClientCore> client;
  {
    ConnectionStackFailure pressure;
    assert(ClientCore::Open(options, client).code == Code::kOutOfMemory && !client);
  }
  Check(ClientCore::Open(options, client));
  std::string data;
  Check(client->Read(1, 0, 1, data));
  assert(data == "q");
}
// Hold calls for distinct Chunks. An unconstrained disk can consume all twelve SDK permits on one worker.
static void ElasticDiskDepth() {
  constexpr unsigned depth = 12;
  std::atomic<unsigned> received{};
  std::promise<void> release;
  auto gate = release.get_future().share();
  Peer disk([&](int listener) {
    std::vector<std::thread> handlers;
    for (unsigned i = 0; i < depth; ++i) {
      int fd = Accept(listener);
      handlers.emplace_back([&, fd] {
        char pending;
        while (recv(fd, &pending, 1, MSG_PEEK) == 1) {
          auto request = Read(fd);
          ++received;
          gate.wait();
          Reply(fd, request, Code::kOk, "v");
        }
        close(fd);
      });
    }
    for (auto& handler : handlers) handler.join();
  });
  kytestore_io_pool* raw = nullptr;
  assert(kytestore_io_pool_create_elastic(1, depth, 200'000, &raw) == KYTESTORE_OK);
  const std::unique_ptr<kytestore_io_pool, decltype(&kytestore_io_pool_destroy)> pool(raw, kytestore_io_pool_destroy);
  ChunkSdkOptions options;
  options.port = disk.port;
  options.target = {"test-node", "test-disk"};
  options.timeout_us = 4'000'000;
  options.max_connections = 1024;
  PooledChunkClient client;
  assert(client.OpenBound(options, raw).ok());
  assert(kytestore_io_pool_lane_stats(raw).live == 1);
  std::vector<std::future<void>> calls;
  for (unsigned i = 0; i <= depth; ++i)
    calls.push_back(std::async(std::launch::async, [&, i] {
      char out = 0;
      uint64_t n = 0;
      assert(client.ReadUnitInto(i + 1, 1, 0, &out, 1, n).ok() && n == 1 && out == 'v');
    }));
  Wait([&] { return received == depth; });
  assert(kytestore_io_pool_stats(raw).peak == depth && kytestore_io_pool_lane_stats(raw).live == depth);
  release.set_value();
  for (auto& call : calls) call.get();
  Wait([&] { return kytestore_io_pool_lane_stats(raw).idle_closed == depth; });
  assert(!kytestore_io_pool_lane_stats(raw).live && received == depth + 1);
}
// Observe TCP EOF at the peers independently of the SDK's stack accounting. A held RPC spans several idle periods.
// All three RTCs share one lane. RTC 1 has to expire while RTC 2 is still reading.
// The peer waits for a real FIN, so a full-lane cleanup or a reuse-time probe cannot pass.
static void IdleRtcSockets() {
  const ChunkServerTarget target{"test-node", "test-disk"};
  auto chunk = [](unsigned index) {
    uint64_t id = 1;
    while (wire::RtcRoute::ForChunk(id, 3) != index) ++id;
    return id;
  };
  auto closed = [](int fd) {
    char c;
    assert(recv(fd, &c, 1, 0) == 0);
    close(fd);
  };
  Peer disk([&](int listener) {
    auto bind_rtc = [&](unsigned index) {
      return Accept(listener, target, true, wire::RtcRoute{3, index, 3}.Encode());
    };
    const int primary = bind_rtc(0), first = bind_rtc(1);
    Reply(first, Read(first), Code::kOk, "q");
    const int second = bind_rtc(2);
    auto slow = Read(second);
    closed(first);
    Reply(second, slow, Code::kOk, "q");
    Reply(second, Read(second), Code::kOk, "q");
    const int reopened = bind_rtc(1);
    Reply(reopened, Read(reopened), Code::kOk, "q");
    closed(primary);
    closed(second);
    closed(reopened);
  });
  kytestore_io_pool* raw = nullptr;
  assert(kytestore_io_pool_create_elastic(1, 8, 200'000, &raw) == KYTESTORE_OK);
  const std::unique_ptr<kytestore_io_pool, decltype(&kytestore_io_pool_destroy)> pool(raw, kytestore_io_pool_destroy);
  ChunkSdkOptions o;
  o.port = disk.port;
  o.target = target;
  o.max_connections = 1;
  o.timeout_us = 4'000'000;
  PooledChunkClient client;
  assert(client.OpenBound(o, raw).ok());
  auto read = [&](unsigned index) {
    char out = 0;
    uint64_t received = 0;
    assert(client.ReadUnitInto(chunk(index), 7, 0, &out, 1, received).ok() && received == 1 && out == 'q');
  };
  read(1);
  read(2);
  auto stats = kytestore_io_pool_lane_stats(raw);
  assert(stats.live == 1 && stats.worker_sockets == 1 && stats.idle_closed == 0);
  read(2);  // Reuse the busy socket even though its first request took the entire idle interval.
  read(1);  // Fresh socket, same negotiated layout and disk identity.
  assert(kytestore_io_pool_lane_stats(raw).worker_sockets == 2);
  Wait([&] { return kytestore_io_pool_lane_stats(raw).idle_closed == 1; });
  stats = kytestore_io_pool_lane_stats(raw);
  assert(!stats.worker_sockets && stats.idle_closed == 1);
  client.Close();
}

static void IdleDiskStreams() {
  std::promise<void> slow, other, release_slow, release_other;
  auto slow_gate = release_slow.get_future().share(), other_gate = release_other.get_future().share();
  std::atomic<unsigned> closed{0}, appends{0};
  Peer disk([&](int listener) {
    std::vector<std::thread> handlers;
    for (unsigned i = 0; i < 3; ++i) {
      const int fd = Accept(listener);
      handlers.emplace_back([&, fd] {
        char byte;
        ssize_t pending;
        while ((pending = recv(fd, &byte, 1, MSG_PEEK)) == 1) {
          auto frame = Read(fd);
          const auto id = Get(frame.header, 2);
          if (id == 1) {
            slow.set_value();
            slow_gate.wait();
          } else if (id == 2) {
            other.set_value();
            other_gate.wait();
          }
          if (id == 5) {
            assert(frame.body == "once" && ++appends == 1);
            Reply(fd, frame);
          } else {
            Reply(fd, frame, Code::kOk, "q");
          }
        }
        assert(pending == 0);
        close(fd);
        ++closed;
      });
    }
    for (auto& t : handlers) t.join();
  });
  std::atomic<bool> second_closed{false};
  Peer second([&](int listener) {
    const int fd = Accept(listener, {"test-node", "second-disk"});
    Reply(fd, Read(fd), Code::kOk, "q");
    char byte;
    assert(recv(fd, &byte, 1, 0) == 0);
    close(fd);
    second_closed = true;
  });
  kytestore_io_pool* raw = nullptr;
  assert(kytestore_io_pool_create_elastic(1, 8, 200'000, &raw) == KYTESTORE_OK);
  const std::unique_ptr<kytestore_io_pool, decltype(&kytestore_io_pool_destroy)> pool(raw, kytestore_io_pool_destroy);
  ChunkSdkOptions o;
  o.port = disk.port;
  o.target = {"test-node", "test-disk"};
  o.max_connections = 2;
  o.timeout_us = 4'000'000;
  PooledChunkClient a, b;
  assert(a.OpenBound(o, raw).ok());
  assert(kytestore_io_pool_lane_stats(raw).live == 1);
  auto read = [](ChunkSdk& client, uint64_t id) {
    char out = 0;
    uint64_t received = 0;
    assert(client.ReadUnitInto(id, 7, 0, &out, 1, received).ok() && received == 1 && out == 'q');
  };
  auto first = std::async(std::launch::async, [&] { read(a, 1); });
  slow.get_future().wait();
  auto next = std::async(std::launch::async, [&] { read(a, 2); });
  other.get_future().wait();
  assert(kytestore_io_pool_lane_stats(raw).live == 2);
  auto queued = std::async(std::launch::async, [&] { read(a, 3); });
  Wait([&] {
    ChunkSdkMetrics m{};
    assert(a.GetMetrics(m).ok());
    return m.queued == 1;
  });
  assert(kytestore_io_pool_lane_stats(raw).live == 2);
  release_other.set_value();
  next.get();
  queued.get();  // The per-disk ceiling queues this request until a stream is free.
  Wait([&] { return closed == 1 && kytestore_io_pool_lane_stats(raw).live == 1; });
  o.port = second.port;
  o.target.disk_id = "second-disk";
  assert(b.OpenBound(o, raw).ok());
  read(b, 4);  // The second disk can open its own stream while the first disk still has an RPC in flight.
  Wait([&] { return second_closed && kytestore_io_pool_lane_stats(raw).live == 1; });
  release_slow.set_value();
  first.get();
  Wait([&] { return closed == 2 && !kytestore_io_pool_lane_stats(raw).live; });
  assert(a.AppendChunk(5, 7, 0, "once").ok());
  read(a, 6);
  a.Close();
  b.Close();
  Wait([&] { return closed == 3 && !kytestore_io_pool_lane_stats(raw).live; });
  assert(appends == 1);
}

void ParallelChunks() {
  std::promise<void> first_received, release;
  auto released = release.get_future();
  Peer peer([&](int listener) {
    int a = Accept(listener);
    auto first = Read(a);
    assert(Get(first.header, 2) == 1);
    first_received.set_value();
    int b = Accept(listener);
    auto second = Read(b);
    assert(Get(second.header, 2) == 2);
    Reply(b, second);
    close(b);
    released.wait();
    Reply(a, first);
    close(a);
  });
  auto client = Open(peer.port, 2);
  auto first = std::async(std::launch::async, [&] { return client->Create(1); });
  first_received.get_future().wait();
  auto second = std::async(std::launch::async, [&] { return client->Create(2); });
  assert(second.wait_for(std::chrono::milliseconds(500)) == std::future_status::ready);
  Check(second.get());
  assert(first.wait_for(std::chrono::milliseconds(1)) == std::future_status::timeout);
  release.set_value();
  Check(first.get());
  assert(client->GetStats().peak_channels == 2);
  client->Shutdown();
  peer.Join();
}
void AggregationAndOffsets(bool limited, bool lost_response = false, bool mismatch = false) {
  constexpr size_t count = 16, bytes = 64;
  std::promise<void> first_received, release;
  auto released = release.get_future();
  std::string observed;
  Peer peer([&](int listener) {
    int fd = Accept(listener);
    auto create = Read(fd);
    Reply(fd, create);
    auto first = Read(fd);
    assert(first.body == "a" && Get(first.header, 3) == 0);
    first_received.set_value();
    released.wait();
    Reply(fd, first);
    auto batch = Read(fd);
    assert(batch.body.size() == count * bytes && Get(batch.header, 3) == 1);
    assert(!(Get(batch.header, 1) & 512));
    if (!limited) {
      observed = batch.body;
      if (!lost_response) Reply(fd, batch, mismatch ? Code::kOffsetMismatch : Code::kOk, {}, 1);
    } else {
      Reply(fd, batch, Code::kChunkCapacityExceeded, "split");
      auto one = Read(fd);
      assert(one.body.size() == bytes);
      Reply(fd, one, Code::kOk, {}, 1);
      for (size_t i = 1; i < count; ++i) {
        auto frame = Read(fd);
        assert(frame.body.size() == bytes);
        Reply(fd, frame, Code::kChunkCapacityExceeded, "capacity");
      }
    }
    close(fd);
  });
  auto client = Open(peer.port);
  Check(client->Create(1));
  kytestore_append_info_t first_receipt{};
  auto first = std::async(std::launch::async, [&] { return client->AppendWithResult(1, 7, 0, "a", first_receipt); });
  first_received.get_future().wait();
  std::array<kytestore_append_info_t, count> receipts{};
  std::array<std::future<Result>, count> futures;
  for (size_t i = 0; i < count; ++i) {
    futures[i] = std::async(std::launch::async, [&, i] {
      const std::string data(bytes, char('a' + i));
      const auto suggested = 1 + i * bytes;
      return client->AppendWithResult(1, 7, suggested, data, receipts[i]);
    });
    Wait([&] { return client->GetStats().queued == i + 1; });
  }
  Wait([&] { return client->GetStats().queued == count; });
  release.set_value();
  Check(first.get());
  assert(first_receipt.assigned_offset == 0);
  size_t successes = 0;
  for (size_t i = 0; i < count; ++i) {
    const auto r = futures[i].get();
    const auto& receipt = receipts[i];
    assert(receipt.chunk_id == 1 && receipt.request_length == bytes && receipt.expect_offset == 1 + i * bytes);
    assert(bool(receipt.server_replied) == !lost_response);
    if (!lost_response) {
      assert(receipt.rpc_length == (limited ? bytes : count * bytes));
      assert(receipt.rpc_expect_offset == (limited ? 1 + i * bytes : 1) && receipt.unique_id == 7 &&
             receipt.request_tag);
      if (!limited) assert(receipt.observed_eof == 1 + count * bytes);
    }
    if (r.ok())
      ++successes;
    else {
      assert((limited && r.code == Code::kChunkCapacityExceeded) ||
             (lost_response && r.code == Code::kOutcomeUnknown) || (mismatch && r.code == Code::kOffsetMismatch));
      assert(receipt.assigned_offset == UINT64_MAX);
    }
  }
  assert(successes == (lost_response || mismatch ? 0 : limited ? 1 : count));
  client->Shutdown();
  peer.Join();
  const auto stats = client->GetStats();
  assert(stats.peak_channels == 1);
  if (!limited) {
    assert(stats.append_rpcs == 2 && stats.coalesced_requests == count - 1);
    if (lost_response || mismatch) return;
    const size_t base = 1;
    std::set<uint64_t> unique;
    for (size_t i = 0; i < count; ++i) {
      const auto offset = receipts[i].assigned_offset;
      assert(offset >= base && offset < base + count * bytes && (offset - base) % bytes == 0);
      unique.insert(offset);
      assert(observed.substr(offset - base, bytes) == std::string(bytes, char('a' + i)));
    }
    assert(unique.size() == count);
  }
}
void AggregationPayloadLimit() {
  constexpr size_t limit = KYTESTORE_APPEND_BATCH_TARGET, bytes = limit / 2, count = 3;
  std::promise<void> first_received, release;
  auto released = release.get_future();
  Peer peer([&](int listener) {
    int fd = Accept(listener);
    auto create = Read(fd);
    Reply(fd, create);
    auto first = Read(fd);
    assert(first.body == "a");
    first_received.set_value();
    released.wait();
    Reply(fd, first);
    auto batch = Read(fd);
    assert(batch.body.size() == limit && Get(batch.header, 3) == 1);
    assert(batch.body == std::string(bytes, 'x') + std::string(bytes, 'y'));
    Reply(fd, batch, Code::kOk, {}, 1);
    auto remaining = Read(fd);
    assert(remaining.body == std::string(bytes, 'z') && Get(remaining.header, 3) == 1 + limit);
    Reply(fd, remaining, Code::kOk, {}, 1 + limit);
    close(fd);
  });
  auto client = Open(peer.port);
  const std::string oversized(KYTESTORE_IO_HARD_LIMIT + 1, '!');
  std::string output = "unchanged";
  kytestore_append_info_t receipt{};
  assert(client->Append(1, 7, 0, oversized).code == Code::kRequestTooLarge);
  assert(client->AppendWithResult(1, 7, 0, oversized, receipt).code == Code::kRequestTooLarge &&
         receipt.assigned_offset == UINT64_MAX);
  assert(client->Read(1, 0, KYTESTORE_IO_HARD_LIMIT + 1, output).code == Code::kRequestTooLarge && output.empty());
  assert(client->GetStats().inflight == 0 && client->GetStats().append_rpcs == 0);
  Check(client->Create(1));
  auto first = std::async(std::launch::async, [&] { return client->AppendWithResult(1, 7, 0, "a", receipt); });
  first_received.get_future().wait();
  std::array<uint64_t, count> offsets{};
  std::array<std::future<Result>, count> futures;
  for (size_t i = 0; i < count; ++i) {
    offsets[i] = 1 + i * bytes;
    futures[i] = std::async(std::launch::async, [&, i] {
      const std::string data(bytes, char('x' + i));
      return client->Append(1, 7, offsets[i], data);
    });
    Wait([&] { return client->GetStats().queued == i + 1; });
  }
  release.set_value();
  Check(first.get());
  assert(receipt.assigned_offset == 0);
  for (size_t i = 0; i < count; ++i) {
    Check(futures[i].get());
    assert(offsets[i] == 1 + i * bytes);
  }
  client->Shutdown();
  peer.Join();
  assert(client->GetStats().append_rpcs == 3 && client->GetStats().coalesced_requests == 1);
}
void SeparateAppendInstances(bool trace_boundary) {
  std::promise<void> started, release;
  auto ready = release.get_future();
  Peer peer([&](int listener) {
    int fd = Accept(listener);
    auto first = Read(fd);
    started.set_value();
    ready.wait();
    Reply(fd, first);
    for (uint64_t index : {0, 1}) {
      auto next = Read(fd);
      const auto hint = wire::FrameCodec::TraceOptions(next.header);
      assert(Get(next.header, 7) == (trace_boundary ? 7 : 7 + index) && next.body.size() == 1);
      assert(hint.trace_id == (trace_boundary ? 81 + index : 0) && hint.max_timeout_ms == (trace_boundary ? 10 : 0));
      Reply(fd, next);
    }
    close(fd);
  });
  auto client = Open(peer.port);
  auto first = std::async(std::launch::async, [&] { return client->Append(9, 7, 0, "a"); });
  started.get_future().wait();
  auto old = std::async(std::launch::async, [&] {
    if (trace_boundary) tracing::Context::ExchangeCallerTrace({81, 10});
    return client->Append(9, 7, 1, "b");
  });
  Wait([&] { return client->GetStats().queued == 1; });
  auto replacement = std::async(std::launch::async, [&] {
    if (trace_boundary) tracing::Context::ExchangeCallerTrace({82, 10});
    return client->Append(9, trace_boundary ? 7 : 8, 2, "c");
  });
  Wait([&] { return client->GetStats().queued == 2; });
  release.set_value();
  Check(first.get());
  Check(old.get());
  Check(replacement.get());
  assert(!client->GetStats().coalesced_requests);
  client->Shutdown();
  peer.Join();
}
void DeleteAfterLostReply() {
  for (auto outcome : {Code::kOk, Code::kNotFound, Code::kConflict, Code::kJournalUnavailable}) {
    Peer peer([&](int listener) {
      const auto receive = [](int fd) {
        auto request = Read(fd);
        assert(Get(request.header, 1) == 5 && Get(request.header, 2) == 37);
        assert(request.body == std::string(7, '\0') + '*');
        return request;
      };
      int fd = Accept(listener);
      auto absent = receive(fd);
      Reply(fd, absent, Code::kNotFound);
      receive(fd);
      close(fd);  // The mutation reached the peer, the reply did not.
      fd = Accept(listener);
      auto retry = receive(fd);
      Reply(fd, retry, outcome);
      if (outcome == Code::kJournalUnavailable) {
        auto last = receive(fd);
        Reply(fd, last, outcome);
      }
      close(fd);
    });
    auto client = Open(peer.port);
    assert(client->Delete(37, 42).code == Code::kNotFound);
    const auto result = client->Delete(37, 42);
    const auto expected = outcome == Code::kJournalUnavailable ? Code::kOutcomeUnknown
                          : outcome == Code::kConflict         ? Code::kConflict
                                                               : Code::kOk;
    assert(result.code == expected);
    client->Shutdown();
    peer.Join();
  }
}
enum class ScatterFault { None, BadPage, LateReply };
// Hold the only lane until both logical readers are pending. The wire sees one UID-bound physical interval.
// A failed aggregate is localized without retaining either caller's output after its completion.
static void ScatterQueuedReads(ScatterFault fault) {
  std::promise<void> entered, release;
  Peer peer([&](int listener) {
    int fd = Accept(listener);
    auto gate = Read(fd);
    entered.set_value();
    release.get_future().wait();
    Reply(fd, gate, Code::kOk, "g");
    auto merged = Read(fd);
    assert(Get(merged.header, 2) == 2 && Get(merged.header, 3) == 0 && Get(merged.header, 4) == 4 &&
           Get(merged.header, 7) == 7);
    if (fault == ScatterFault::LateReply) {
      // Withhold the aggregate response until the short deadline closes its stream. Only the long reader
      // can be reissued against a freshly bound CS connection.
      char byte;
      assert(recv(fd, &byte, 1, 0) == 0);
      close(fd);
      fd = Accept(listener);
      auto right = Read(fd);
      assert(Get(right.header, 3) == 2 && Get(right.header, 4) == 2);
      Reply(fd, right, Code::kOk, "cd");
    } else if (fault == ScatterFault::BadPage) {
      Reply(fd, merged, Code::kCrcFailed, "bad page");
      auto left = Read(fd);
      assert(Get(left.header, 3) == 0 && Get(left.header, 4) == 2);
      Reply(fd, left, Code::kOk, "ab");
      auto right = Read(fd);
      assert(Get(right.header, 3) == 2 && Get(right.header, 4) == 2);
      Reply(fd, right, Code::kCrcFailed, "bad page");
    } else
      Reply(fd, merged, Code::kOk, "abcd");
    close(fd);
  });
  auto client = Open(peer.port);
  char g{}, a{}, b{}, right[2]{};
  auto gate = std::async(std::launch::async, [&] { return client->ReadInto(1, 0, 1, &g); });
  entered.get_future().wait();
  auto later = std::async(std::launch::async, [&] { return client->ReadInto(2, 2, 2, right, 7); });
  Wait([&] { return client->GetStats().queued == 1; });
  const iovec buffers[] = {{&a, 1}, {&b, 1}};
  auto earlier = std::async(std::launch::async, [&] {
    if (fault == ScatterFault::LateReply) ClientCore::ExchangeCallerDeadline(SystemUtil::MonotonicMicros() + 150000);
    return client->ReadUnitIntoV(2, 7, 0, buffers);
  });
  Wait([&] { return client->GetStats().queued == 2; });
  release.set_value();
  Check(gate.get());
  const auto left = earlier.get();
  assert(fault == ScatterFault::LateReply ? left.code == Code::kDeadlineExceeded : left.ok() && a == 'a' && b == 'b');
  assert(g == 'g');
  auto result = later.get();
  assert(fault == ScatterFault::BadPage ? result.code == Code::kCrcFailed
                                        : (result.ok() && std::string_view(right, 2) == "cd"));
}
void ReadIntoFailure() {
  Peer peer([](int listener) {
    int fd = Accept(listener);
    auto r = Read(fd);
    Header h{};
    Put(h, 0, Get(r.header, 0));
    Put(h, 4, 4);
    Put(h, 5, Get(r.header, 5));
    Put(h, 6, FrameCrc(h, "xyzw"));
    assert(send(fd, h.data(), h.size(), MSG_NOSIGNAL) == ssize_t(h.size()));
    assert(send(fd, "xy", 2, MSG_NOSIGNAL) == 2);
    close(fd);
  });
  auto client = Open(peer.port);
  std::array<char, 4> output{'?', '?', '?', '?'};
  auto r = client->ReadInto(1, 0, output.size(), output.data());
  if (r.code != Code::kOutcomeUnknown || output[0] != 'x' || output[1] != 'y')
    std::cerr << "partial read: " << CodeName(r.code) << " " << r.message << " bytes=" << int(output[0]) << ","
              << int(output[1]) << '\n';
  assert(r.code == Code::kOutcomeUnknown && output[0] == 'x' && output[1] == 'y');
  client->Shutdown();
}

void InvalidAppendReceipt() {
  for (bool automatic : {false, true}) {
    Peer peer([automatic](int listener) {
      const int fd = Accept(listener);
      auto request = Read(fd);
      Reply(fd, request, Code::kOk, {}, automatic ? uint64_t(INT64_MAX) : 9);
      close(fd);
    });
    auto client = Open(peer.port);
    kytestore_append_info_t info{};
    auto result = client->AppendWithResult(1, 7, 8, "x", info);
    assert(result.code == Code::kOutcomeUnknown && !info.server_replied && info.assigned_offset == UINT64_MAX &&
           info.observed_eof == UINT64_MAX && !info.node_id[0] && !info.disk_id[0]);
    client->Shutdown();
  }
}

void LostSingleResponse() {
  for (bool automatic : {false, true}) {
    Peer peer([automatic](int listener) {
      const int fd = Accept(listener);
      assert((Get(Read(fd).header, 1) & 255) == (automatic ? 2 : 7));
      close(fd);
    });
    auto client = Open(peer.port);
    kytestore::client::ChunkInfo info;
    kytestore_append_info_t receipt{};
    if (automatic) {
      auto result = client->AppendWithResult(1, 7, 0, "x", receipt);
      assert(result.code == Code::kOutcomeUnknown && receipt.assigned_offset == UINT64_MAX &&
             client->GetStats().append_rpcs == 1);
    } else {
      assert(client->GetInfo(1, info).code == Code::kOutcomeUnknown);
      assert(client->GetInfo(1, info).code == Code::kUnavailable);
    }
    client->Shutdown();
  }
}

void LostBatchResponse() {
  std::promise<void> first_received, release;
  auto gate = release.get_future();
  Peer peer([&](int listener) {
    const int fd = Accept(listener);
    auto first = Read(fd);
    assert(first.body == "a");
    first_received.set_value();
    gate.wait();
    Reply(fd, first);
    assert(Read(fd).body == "bc");
    close(fd);
  });
  auto client = Open(peer.port);
  auto first = std::async(std::launch::async, [&] { return client->Append(1, 7, 0, "a"); });
  first_received.get_future().wait();
  auto second = std::async(std::launch::async, [&] { return client->Append(1, 7, 1, "b"); });
  Wait([&] { return client->GetStats().queued == 1; });
  auto third = std::async(std::launch::async, [&] { return client->Append(1, 7, 2, "c"); });
  Wait([&] { return client->GetStats().queued == 2; });
  release.set_value();
  Check(first.get());
  assert(second.get().code == Code::kOutcomeUnknown && third.get().code == Code::kOutcomeUnknown);
  assert(client->GetStats().append_rpcs == 2);
  client->Shutdown();
}

#ifdef KYTE_ENABLE_FAULT_INJECTION
void ExpireBeforeSend() {
  Peer peer([](int listener) {
    const int fd = Accept(listener);
    char byte;
    assert(recv(fd, &byte, 1, 0) == 0);
    close(fd);
  });
  ClientOptions options;
  options.port = peer.port;
  options.max_connections = 1;
  options.timeout_us = 50000;
  std::unique_ptr<ClientCore> client;
  Check(ClientCore::Open(options, client));
  kytestore::fault::Configure(73, {{"client.send", 1000000, 0, 1, Code::kIoError, 100000}});
  assert(client->Append(1, 7, 0, "x").code == Code::kDeadlineExceeded);
  kytestore::fault::Reset();
  client->Shutdown();
}
#endif

class ClientMetricsTest {
 public:
  static std::unique_ptr<ClientCore> Connect(uint16_t port, uint64_t sample = 1, uint32_t limit = 256,
                                             uint64_t bytes = 1 << 20) {
    ClientOptions o;
    o.port = port;
    o.max_connections = 1;
    o.metrics_sample_every = sample;
    o.max_inflight_requests = limit;
    o.max_inflight_bytes = bytes;
    std::unique_ptr<ClientCore> c;
    Check(ClientCore::Open(o, c));
    return c;
  }
  static void Idle(const ClientMetricsSnapshot& s) {
    assert(!s.queued && !s.queued_bytes && !s.oldest_queued_us && !s.writer_blocked);
    assert(!s.completing && !s.preparing && !s.executing && !s.inflight && !s.inflight_bytes && !s.active_channels);
  }
  static void Queued(uint64_t sample) {
    constexpr size_t n = 8, bytes = 64;
    std::promise<void> received, release;
    auto gate = release.get_future();
    Peer peer([&](int listener) {
      int fd = Accept(listener);
      auto first = Read(fd);
      received.set_value();
      gate.wait();
      Reply(fd, first);
      auto batch = Read(fd);
      assert(batch.body.size() == n * bytes);
      Reply(fd, batch);
      auto read = Read(fd);
      Reply(fd, read, Code::kOk, "abc");
      close(fd);
    });
    auto c = Connect(peer.port, sample);
    auto first = std::async(std::launch::async, [&] { return c->Append(1, 7, 0, "a"); });
    received.get_future().wait();
    std::array<std::future<Result>, n> requests;
    for (size_t i = 0; i < n; ++i) {
      requests[i] =
          std::async(std::launch::async, [&, i] { return c->Append(1, 7, 1 + i * bytes, std::string(bytes, 'x')); });
      Wait([&] { return c->GetMetrics().queued == i + 1; });
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    auto pending = c->GetMetrics();
    assert(pending.queued == n && pending.writer_blocked == n && pending.oldest_queued_us >= 10000);
    assert(pending.executing == 1 && pending.active_channels == 1 && pending.inflight == n + 1);
    assert(pending.inflight_bytes_peak <= pending.byte_limit);
    assert(pending.queue_peak == n && pending.queued_bytes == n * (8192 + 2 * bytes));
    release.set_value();
    Check(first.get());
    for (auto& f : requests) Check(f.get());
    std::string out;
    Check(c->Read(1, 0, 3, out));
    assert(out == "abc");
    auto m = c->GetMetrics();
    Idle(m);
    const auto& a = m.operations[0];
    const auto& r = m.operations[1];
    assert(a.requests == n + 1 && a.completed == n + 1 && !a.failed && a.groups == 2 && a.fragments == n + 1);
    assert(r.requests == 1 && r.completed == 1 && r.groups == 1 && !r.failed);
    assert(a.sampled_requests == (sample ? n + 1 : 0) && a.sampled_groups == (sample ? 2 : 0));
    assert(a.group[KYTESTORE_CLIENT_REQUEST_CRC].count == (sample ? 2 : 0));
    assert(a.request[KYTESTORE_CLIENT_QUEUE_WAIT].count == (sample ? n + 1 : 0));
    if (sample) {
      assert(a.request[KYTESTORE_CLIENT_QUEUE_WAIT].sum_us >= n * 10000);
      assert(a.request[KYTESTORE_CLIENT_TOTAL].count == n + 1 && a.request[KYTESTORE_CLIENT_EXECUTE].count == n + 1);
      assert(r.request[KYTESTORE_CLIENT_PREPARE].count == 1 && r.group[KYTESTORE_CLIENT_RESPONSE_CRC].count == 1);
      assert(a.group[KYTESTORE_CLIENT_REQUEST_CRC].sum_us >= a.group[KYTESTORE_CLIENT_REQUEST_CRC_WORK].sum_us);
    }
    c->Shutdown();
    Idle(c->GetMetrics());
  }
  static void Rejection(bool bytes) {
    std::promise<void> received, release;
    auto gate = release.get_future();
    Peer peer([&](int listener) {
      int fd = Accept(listener);
      auto first = Read(fd);
      received.set_value();
      gate.wait();
      Reply(fd, first);
      close(fd);
    });
    auto c = Connect(peer.port, 1, bytes ? 256 : 1, bytes ? 16384 : 1 << 20);
    auto first = std::async(std::launch::async, [&] { return c->Append(1, 7, 0, "a"); });
    received.get_future().wait();
    assert(c->Append(2, 7, 0, "b").code == Code::kBusy);
    auto m = c->GetMetrics();
    assert(m.operations[0].failed == 1 && m.inflight == 1 && m.executing == 1);
    assert((bytes ? m.rejected_bytes : m.rejected_requests) == 1);
    release.set_value();
    Check(first.get());
    c->Shutdown();
    Idle(c->GetMetrics());
    assert(c->Append(1, 7, 1, "c").code == Code::kClosed);
    assert(c->GetMetrics().operations[0].failed == 2);
  }
  struct AllocationGate {
    std::promise<void> entered;  // Signals entry into the controlled allocation.
    std::promise<void> release;  // Allows the blocked allocation to continue.
  };
  static void* Allocate(void* context, size_t) {
    auto& g = *static_cast<AllocationGate*>(context);
    g.entered.set_value();
    g.release.get_future().wait();
    return nullptr;
  }
  static void Preparing() {
    Peer peer([](int listener) {
      int fd = Accept(listener);
      char byte;
      assert(recv(fd, &byte, 1, 0) == 0);
      close(fd);
    });
    auto c = Connect(peer.port, 1, 1, 8200);
    AllocationGate gate;
    auto r = std::async(std::launch::async, [&] { return c->ReadAllocated(1, 0, 4, Allocate, &gate); });
    gate.entered.get_future().wait();
    auto m = c->GetMetrics();
    assert(m.preparing == 1 && m.inflight == 1 && m.inflight_bytes == 8200 && !m.queued && !m.executing);
    bool allocated = false;
    auto forbidden = [](void* p, uint64_t) -> void* {
      *static_cast<bool*>(p) = true;
      return nullptr;
    };
    assert(c->ReadAllocated(2, 0, 4, forbidden, &allocated).code == Code::kBusy && !allocated);
    assert(c->ReadAllocated(2, 0, 5, forbidden, &allocated).code == Code::kRequestTooLarge && !allocated);

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    gate.release.set_value();
    assert(r.get().code == Code::kOutOfMemory);
    m = c->GetMetrics();
    Idle(m);
    assert(m.operations[1].failed == 3 && m.operations[1].request[KYTESTORE_CLIENT_PREPARE].sum_us >= 10000);
    assert(!m.operations[1].group[KYTESTORE_CLIENT_SEND].count);
    c->Shutdown();
  }
  static void Api() {
    Peer peer([](int listener) {
      int fd = Accept(listener);
      auto r = Read(fd);
      Reply(fd, r);
      close(fd);
    });
    kytestore_client_options_v2_t o;
    kytestore_client_options_v2_init(&o);
    o.base.port = peer.port;
    o.metrics_sample_every = 1;
    kytestore_client_t* c = nullptr;
    kytestore_error_t e{};
    auto invalid = o;
    invalid.base.struct_size -= 8;
    assert(kytestore_client_open_v2(&invalid, &c, &e) == KYTESTORE_INVALID_ARGUMENT);
    invalid = o;
    invalid.metrics_sample_every = 1000001;
    assert(kytestore_client_open_v2(&invalid, &c, &e) == KYTESTORE_INVALID_ARGUMENT);
    assert(!kytestore_client_open_v2(&o, &c, &e));
    assert(!kytestore_chunk_append(c, 1, 7, 0, "x", 1, &e));
    kytestore_client_metrics_t m{};
    assert(kytestore_client_get_metrics(c, &m, &e) == KYTESTORE_INVALID_ARGUMENT);
    m.struct_size = sizeof(m);
    m.version = KYTESTORE_CLIENT_METRICS_VERSION;
    assert(kytestore_client_get_metrics(nullptr, &m, &e) == KYTESTORE_INVALID_ARGUMENT);
    assert(!kytestore_client_get_metrics(c, &m, &e));
    assert(m.sample_every == 1 && m.operations[0].completed == 1);
    uint64_t size = 0;
    assert(!kytestore_client_metrics_text(c, nullptr, 0, &size, &e));
    assert(size < 131072 && size > 1000);
    char short_buffer = '?';
    assert(kytestore_client_metrics_text(c, &short_buffer, 1, &size, &e) == KYTESTORE_INVALID_ARGUMENT &&
           short_buffer == '?');
    assert(kytestore_client_metrics_text(c, nullptr, 1, &size, &e) == KYTESTORE_INVALID_ARGUMENT);
    assert(kytestore_client_metrics_text(c, nullptr, 0, nullptr, &e) == KYTESTORE_INVALID_ARGUMENT);
    std::string text(KYTESTORE_CLIENT_METRICS_TEXT_CAPACITY, '\0');
    assert(!kytestore_client_metrics_text(c, text.data(), text.size(), &size, &e));
    text.resize(size - 1);
    assert(text.ends_with("# EOF\n") &&
           text.find("kytestore_client_groups_total{operation=\"append\"} 1") != std::string::npos);
    kytestore_client_close(c);
    Peer sdk_peer([](int listener) {
      int fd = Accept(listener);
      auto r = Read(fd);
      Reply(fd, r);
      close(fd);
    });
    kytestore::ChunkSdk sdk;
    kytestore::ChunkSdkOptions options;
    options.port = sdk_peer.port;
    options.metrics_sample_every = 1;
    assert(sdk.Open(options).ok() && sdk.AppendChunk(1, 7, uint64_t(0), "x").ok());
    assert(sdk.GetMetrics(m).ok() && m.operations[0].completed == 1 && sdk.GetMetricsText(text).ok());
    if (const char* output = std::getenv("KYTESTORE_CLIENT_METRICS_TEXT")) {
      std::ofstream file(output);
      file << text;
      assert(file.good());
    }
    sdk.Close();
    assert(!sdk.GetMetrics(m).ok() && !sdk.GetMetricsText(text).ok() && text.empty());
  }
#ifdef KYTE_ENABLE_FAULT_INJECTION
  static void Completing() {
    Peer peer([](int listener) {
      int fd = Accept(listener);
      Reply(fd, Read(fd), Code::kOk, "abc");
      char byte;
      assert(recv(fd, &byte, 1, 0) == 0);
      close(fd);
    });
    auto c = Connect(peer.port, 1, 1, 8198);
    kytestore::fault::Configure(1, {{"client.caller_resume", 1000000, 0, 1, Code::kIoError, 200000}});
    std::string output;
    auto read = std::async(std::launch::async, [&] { return c->Read(1, 0, 3, output); });
    Wait([&] { return c->GetMetrics().completing == 1; });
    const auto m = c->GetMetrics();
    assert(m.inflight == 1 && m.inflight_bytes == 8198 && !m.executing && !m.queued);
    assert(c->Append(2, 7, 0, "a").code == Code::kBusy);
    Check(read.get());
    assert(output == "abc");
    kytestore::fault::Reset();
    Idle(c->GetMetrics());
    c->Shutdown();
  }
  static void Expired() {
    Peer peer([](int listener) {
      int fd = Accept(listener);
      char byte;
      assert(recv(fd, &byte, 1, 0) == 0);
      close(fd);
    });
    ClientOptions o;
    o.port = peer.port;
    o.max_connections = 1;
    o.metrics_sample_every = 1;
    o.timeout_us = 20000;
    std::unique_ptr<ClientCore> c;
    Check(ClientCore::Open(o, c));
    kytestore::fault::Configure(1, {{"client.execute", 1000000, 0, 1, Code::kIoError, 100000}});
    auto first = std::async(std::launch::async, [&] { return c->Append(1, 7, 0, "a"); });
    Wait([&] { return c->GetMetrics().executing == 1; });
    assert(c->Append(1, 7, 1, "b").code == Code::kDeadlineExceeded);
    auto m = c->GetMetrics();
    assert(m.queue_expired == 1 && !m.queued && m.executing == 1);
    assert(first.get().code == Code::kDeadlineExceeded);
    kytestore::fault::Reset();
    m = c->GetMetrics();
    Idle(m);
    assert(m.operations[0].failed == 2);
    c->Shutdown();
  }
  static void Delay(const char* site, size_t stage) {
    Peer peer([](int listener) {
      int fd = Accept(listener);
      auto r = Read(fd);
      Reply(fd, r);
      close(fd);
    });
    auto c = Connect(peer.port);
    kytestore::fault::Configure(1, {{site, 1000000, 0, 1, Code::kIoError, 20000}});
    Check(c->Append(1, 7, 0, "data"));
    kytestore::fault::Reset();
    const auto m = c->GetMetrics();
    assert(m.operations[0].group[stage].sum_us >= 10000);
    assert(m.operations[0].request[KYTESTORE_CLIENT_EXECUTE].sum_us >= 10000);
    if (stage == KYTESTORE_CLIENT_REQUEST_CRC)
      assert(m.operations[0].group[stage].sum_us - m.operations[0].group[KYTESTORE_CLIENT_REQUEST_CRC_WORK].sum_us >=
             10000);
    c->Shutdown();
    Idle(c->GetMetrics());
  }
#endif
  static int Run() {
    Queued(0);
    Queued(1);
    Rejection(false);
    Rejection(true);
    Preparing();
    Api();
#ifdef KYTE_ENABLE_FAULT_INJECTION
    Completing();
    Expired();
    Delay("client.execute", KYTESTORE_CLIENT_GROUP_PREPARE);
    Delay("client.request_crc", KYTESTORE_CLIENT_REQUEST_CRC);
    Delay("client.send", KYTESTORE_CLIENT_SEND);
#endif
    std::cout << "PASS client queue/channel metrics, per-request versus per-group sampling, rejection/OOM cleanup, "
                 "SDK/C/OpenMetrics API and phase delays\n";
    return 0;
  }
};
void ReplicaDecisions() {
  kytestore::ChunkAppendResult receipt;
  receipt.info.server_replied = 1;
  receipt.info.chunk_id = 42;
  receipt.info.unique_id = 7;
  receipt.info.node_id[0] = 'a';
  receipt.info.disk_id[0] = 'd';
  receipt.info.request_length = 3;
  receipt.info.observed_eof = 3;
  std::array<kytestore::ChunkAppendResult, 3> replicas{receipt, receipt, {}};
  replicas[1].info.node_id[0] = replicas[0].info.node_id[0] == 'a' ? 'b' : 'a';
  replicas[2].code = KYTESTORE_OUTCOME_UNKNOWN;
  for (auto policy : {kytestore::blob::ReplicaAckPolicy::All, kytestore::blob::ReplicaAckPolicy::Majority}) {
    kytestore::blob::ReplicaAppendTask task(receipt.info.chunk_id, 0, policy);
    auto decision = task.Decide(0, 3, replicas);
    assert(decision.needs_reconciliation && decision.acknowledged == 2);
    assert(decision.accepted == (policy == kytestore::blob::ReplicaAckPolicy::Majority));
    assert(task.ExpectOffset() == (decision.accepted ? 3u : 0u) && decision.confirmed_end == task.ExpectOffset());
    replicas[1] = replicas[0];
    assert(!task.Decide(0, 3, replicas).accepted);
    replicas[1].info.node_id[0] = replicas[0].info.node_id[0] == 'a' ? 'b' : 'a';
  }
}
static void VectoredAppend() {
  Peer peer([](int listener) {
    const int fd = Accept(listener);
    auto request = Read(fd);
    assert(request.body == "abcde" && Get(request.header, 3) == 9 && Get(request.header, 7) == 7);
    Reply(fd, request);
    close(fd);
  });
  ChunkSdk client;
  ChunkSdkOptions options;
  options.port = peer.port;
  assert(client.Open(options).ok());
  char head[] = "ab", tail[] = "cde";
  const iovec parts[] = {{head, 2}, {tail, 3}};
  assert(client.AppendChunkV(1, 7, 9, parts, 0).code == KYTESTORE_INVALID_ARGUMENT);
  assert(client.AppendChunkV(1, 7, 9, parts, ChunkSdkOptions::kMaxAppendBatch + 1).code == KYTESTORE_INVALID_ARGUMENT);
  const iovec oversized{head, KYTESTORE_IO_HARD_LIMIT + 1u}, missing{nullptr, 1};
  assert(client.AppendChunkV(1, 7, 9, &oversized, 1).code == KYTESTORE_REQUEST_TOO_LARGE);
  assert(client.AppendChunkV(1, 7, 9, &missing, 1).code == KYTESTORE_INVALID_ARGUMENT);
  const auto reply = client.AppendChunkV(1, 7, 9, parts, 2);
  assert(reply.ok() && reply.info.server_replied && reply.info.chunk_id == 1 && reply.info.unique_id == 7 &&
         reply.info.expect_offset == 9 && reply.info.assigned_offset == 9 && reply.info.observed_eof == 14 &&
         reply.info.request_length == 5 && reply.info.rpc_length == 5);
}
int Entry(int, char**) {
  VectoredAppend();
  ReplicaDecisions();
  TargetRefresh();
  SilentTargetRefresh();
  ConcurrentTargetRefresh();
  TargetDialAndUnknownWrite();
#ifdef KYTE_ENABLE_FAULT_INJECTION
  ExpireBeforeSend();
#endif
  ParallelChunks();
  BatchAfterSharedPermit();
  IdleDiskStreams();
  IdleRtcSockets();
  ElasticDiskDepth();
  ReopenAfterStackFailure();
  WarmDiskIsolation();
  AggregationAndOffsets(false);
  AggregationAndOffsets(true);
  AggregationAndOffsets(false, true);
  AggregationAndOffsets(false, false, true);
  ScatterQueuedReads(ScatterFault::None);
  ScatterQueuedReads(ScatterFault::BadPage);
  ScatterQueuedReads(ScatterFault::LateReply);
  ReadIntoFailure();
  InvalidAppendReceipt();
  LostSingleResponse();
  LostBatchResponse();
  AggregationPayloadLimit();
  SeparateAppendInstances(false);
  SeparateAppendInstances(true);
  DeleteAfterLostReply();
  std::cout << "PASS independent channels, one writer per Chunk, zero-concatenation batching, assigned offsets, 4 MiB "
               "batch boundary, capacity-safe split, partial direct read\n";
  return 0;
}
}  // namespace kytestore::tests::client_parallel

namespace kytestore::tests::client_metrics {
int Entry(int, char**) { return client_parallel::ClientMetricsTest::Run(); }
}  // namespace kytestore::tests::client_metrics
