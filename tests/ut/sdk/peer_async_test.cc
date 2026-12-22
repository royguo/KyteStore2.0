#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cassert>
#include <future>
#include <thread>

#include "kytestore/cpp/peer.h"
#include "kytestore/cpp/runtime.h"
#include "protocol/control_listener.h"
#include "protocol/control_socket.h"

namespace kytestore::tests::peer_connection {
using namespace std::chrono_literals;
using Frame = kyte::protocol::ControlFrame::Frame;
using Transfer = kyte::protocol::ControlSocket;
using Deadline = kyte::v2::local::IoDeadline;

struct Pending final : PeerCompletion {
  std::promise<std::pair<Status, PeerResponse>> ready;  // Double delivery fails the test.
  const BlobSdkRuntime* single = nullptr;               // Optional single-worker expectation, borrowed through Get.
  void Done(Status status, PeerResponse bytes) noexcept override {
    if (single) assert(single->CurrentWorker() == 0);
    ready.set_value({std::move(status), std::move(bytes)});
  }
  auto Get() {
    auto f = ready.get_future();
    assert(f.wait_for(4s) == std::future_status::ready);
    return f.get();
  }
};
static std::string Request(int fd, const Deadline& deadline) {
  Frame frame{};
  assert(Transfer::Transfer(fd, frame, false, deadline));
  std::string fields(frame.data());
  assert(fields.starts_with("KPP1\t") && fields.ends_with("\t0"));
  fields.resize(fields.size() - 2);
  return fields.substr(fields.rfind('\t') + 1);
}
static void Pipeline(Sdk& sdk, PeerOptions o) {
  // The server withholds every reply until the whole window arrives on one TCP connection.
  // Split the first header, then force a wrong ID behind a successful frame.
  TopologyScope scope{1, "pipeline-test", 1};
  PluginTopology topology(sdk, scope);
  kyte::protocol::ControlListener service;
  assert(service
             .Start("127.0.0.1", 0, 1,
                    [](int fd, unsigned) {
                      Deadline d(3000000);
                      auto first = Request(fd, d), second = Request(fd, d), third = Request(fd, d);
                      assert(first != second && second != third);
                      Frame frame{};
                      std::string("KPA1\t" + first + "\t0\t0\t3").copy(frame.data(), frame.size());
                      assert(Transfer::Transfer(fd, {frame.data(), 5}, true, d));
                      assert(Transfer::Transfer(fd, {frame.data() + 5, frame.size() - 5}, true, d));
                      char payload[] = {'a', '\0', 'b'};
                      assert(Transfer::Transfer(fd, payload, true, d));
                      frame = {};
                      std::string("KPA1\t" + third + "\t0\t0\t0").copy(frame.data(), frame.size());
                      assert(Transfer::Transfer(fd, frame, true, d));
                    })
             .ok());
  TopologyTicket ticket{};
  assert(topology.Join(o.advertise_ipv4, service.port(), true, 30000, ticket, {{0}}).ok());
  PeerConnection client;
  assert(client.Open(sdk, scope, o, [](auto, auto, auto&) { return Status{}; }, {{0}}).ok());
  Pending calls[3];
  for (auto& call : calls) assert(client.CallAsync(ticket.sdk_id, {}, call).ok());
  auto [s, reply] = calls[0].Get();
  assert(s.ok() && reply.View() == std::string_view("a\0b", 3));
  for (int i = 1; i <= 2; ++i) {
    auto [status, bytes] = calls[i].Get();
    assert(status.code == KYTESTORE_OUTCOME_UNKNOWN && status.cause_code == KYTESTORE_PROTOCOL_ERROR &&
           bytes.View().empty());
  }
  assert(client.Info().connections_opened == 1);
  assert(topology.Leave(ticket).ok());
  service.Stop();
  client.Close();
  assert(reply.View() == std::string_view("a\0b", 3));
}
static void Shutdown(Sdk& sdk, PeerOptions o, bool expire, bool shared = false) {
  TopologyScope scope{1, expire ? "deadline" : "drain", 1};
  std::promise<void> started, resume;
  auto gate = resume.get_future().share();
  PeerConnection server, client;
  assert(server
             .Open(sdk, scope, o,
                   [&](auto, auto request, std::string& out) {
                     if (request == "slow") {
                       started.set_value();
                       gate.wait();
                     }
                     out = request;
                     return Status{};
                   },
                   {{0}})
             .ok());
  o.read_only = 1;
  if (expire) o.timeout_ms = 350;
  auto handler = [](auto, auto, auto&) { return Status{}; };
  if (shared)
    assert(client.OpenOnRuntime(sdk, scope, o, handler, {{0}}).ok());
  else
    assert(client.OpenWithBackgroundRoutes(sdk, scope, o, handler, {{0}}).ok());
  auto id = server.Info().sdk_id;
  Pending calls[17];
  assert(client.CallAsync(id, "slow", calls[0]).ok());
  assert(started.get_future().wait_for(2s) == std::future_status::ready);
  std::string keep = "unchanged";
  assert(client.Call(id, "blocked", keep).code == KYTESTORE_BUSY && keep == "unchanged");
  if (!expire) {
    for (int i = 1; i < 16; ++i) assert(client.CallAsync(id, "queued", calls[i]).ok());
    assert(client.CallAsync(id, "full", calls[16]).code == KYTESTORE_BUSY);
    client.StopHeartbeat();
    assert(client.CallAsync(id, "after stop", calls[16]).code == KYTESTORE_CLOSED);
    client.Close();  // All accepted calls must have settled even with no reply.
    for (int i = 1; i < 16; ++i) {
      auto s = calls[i].Get().first;
      assert(s.code == KYTESTORE_CLOSED || (s.code == KYTESTORE_OUTCOME_UNKNOWN && s.cause_code == KYTESTORE_CLOSED));
    }
    assert(calls[16].ready.get_future().wait_for(0s) == std::future_status::timeout);
  }
  auto s = calls[0].Get().first;
  assert(s.code == KYTESTORE_OUTCOME_UNKNOWN &&
         s.cause_code == (expire ? KYTESTORE_DEADLINE_EXCEEDED : KYTESTORE_CLOSED));
  resume.set_value();
  if (expire) {
    assert(client.CallAsync(id, "recover", calls[1]).ok());
    auto [status, reply] = calls[1].Get();
    assert(status.ok() && reply.View() == "recover" && client.Info().connections_opened == 2);
  }
}
// A blocked handler on one connection must never block discovery or progress
// on a healthy destination. Submission only borrows input until completion.
static void IndependentPeers(Sdk& sdk, PeerOptions o) {
  TopologyScope group{1, "two-peers", 2};
  std::promise<void> entered, release;
  auto gate = release.get_future().share();
  PeerConnection slow, healthy, caller;
  o.max_outbound = 2;
  o.max_per_peer = 1;
  auto echo = [](auto, auto bytes, std::string& out) {
    out = bytes;
    return Status{};
  };
  assert(slow.Open(sdk, group, o,
                   [&](auto, auto, std::string& out) {
                     entered.set_value();
                     gate.wait();
                     out = "slow";
                     return Status{};
                   },
                   {{0}})
             .ok());
  assert(healthy.Open(sdk, group, o, echo, {{1}}).ok());
  o.read_only = 1;
  assert(caller.OpenWithBackgroundRoutes(sdk, group, o, echo, {{0, 1}}).ok());
  Pending parked, fast;
  assert(caller.CallAsync(slow.Info().sdk_id, {}, parked).ok());
  assert(entered.get_future().wait_for(2s) == std::future_status::ready);
  assert(caller.CallAsync(healthy.Info().sdk_id, "other", fast).ok());
  auto [status, reply] = fast.Get();
  assert(status.ok() && reply.View() == "other");
  PeerResponse next;
  assert(caller.Call(healthy.Info().sdk_id, "reused", next).ok());
  assert(next.View() == "reused" && caller.Info().connections_opened == 2);
  release.set_value();
  assert(parked.Get().second.View() == "slow");
}

// C response ownership on error, on success and on sink refusal.
static void ResponseStorage(Sdk& sdk, PeerOptions o) {
  const TopologyScope scope{1, "peer-storage", 1};
  std::atomic<unsigned> released{0};
  kytestore_peer_t* peer = nullptr;
  auto handler = [](void* ctx, uint64_t, kytestore_blob_string_view_t bytes, kytestore_peer_reply_t* out) {
    auto release = [](void* state) { ++*static_cast<std::atomic<unsigned>*>(state); };
    auto s = kytestore_blob_peer_reply_take(out, {"ok", 2}, release, ctx);
    assert(!s.code);
    if (bytes.size == 1) return kytestore_blob_status_t{KYTESTORE_CONFLICT, 0};
    return s;
  };
  uint16_t shard = 0;
  assert(!kytestore_blob_peer_open(sdk.NativeHandle(), scope.Native(), o, {&shard, 1, 0}, 1, handler, &released, &peer)
              .code);
  auto id = kytestore_blob_peer_info(peer).sdk_id;
  assert(kytestore_blob_peer_call_async(peer, id, {}, {}).code == KYTESTORE_INVALID_ARGUMENT);
  kytestore_peer_bytes_t output{};
  assert(kytestore_blob_peer_call(peer, id, {"x", 1}, &output).code == KYTESTORE_CONFLICT);
  assert(output.size == 0 && !output.data);
  assert(kytestore_blob_peer_call_into(peer, id, {"data", 4}, {nullptr, [](void*, size_t) -> char* { return nullptr; }})
             .code == KYTESTORE_OUT_OF_MEMORY);
  assert(!kytestore_blob_peer_call(peer, id, {"ok", 2}, &output).code);
  assert(std::string_view(output.data, output.size) == "ok");
  kytestore_blob_peer_bytes_free(&output);
  kytestore_blob_peer_close(peer);
  assert(released == 3);
}

// All network progress, handlers and the caller use the same worker. A
// partial header must not block a second handler, a timeout or peer shutdown.
static void SharedPeer(uint16_t coordinator, PeerOptions o) {
  Sdk sdk;
  const auto endpoint = "127.0.0.1:" + std::to_string(coordinator);
  SdkOptions budget{endpoint, 2000};
  budget.cpu_budget = 2;
  budget.io_threads = 1;
  assert(sdk.Initialize(budget).ok());
  BlobSdkRuntime runtime;
  assert(sdk.GetRuntime(runtime).ok());
  PeerConnection peer;
  o.workers = 2;
  o.max_inbound = 4;
  o.timeout_ms = 5000;
  TopologyScope group{1, "peer-one-worker", 1};
  auto echo = [&](auto, auto request, std::string& out) {
    assert(runtime.CurrentWorker() == 0);
    out = request;
    return Status{};
  };
#ifndef KYTE_HAS_PHOTON
  assert(peer.OpenOnRuntime(sdk, group, o, echo, {{0}}).code == KYTESTORE_UNSUPPORTED);
  return;
#else
  assert(peer.OpenOnRuntime(sdk, group, o, echo, {{0}}).ok());
  auto id = peer.Info().sdk_id;
  assert(peer.Ingress().active == 0 && !peer.Ingress().callback_threads);
  int partial = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(peer.Info().port);
  addr.sin_addr.s_addr = htonl(o.advertise_ipv4);
  assert(partial >= 0 && !connect(partial, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)));
  assert(send(partial, "K", 1, MSG_NOSIGNAL) == 1);
  Pending call;
  std::string data((1u << 20), 't');
  assert(peer.CallAsync(id, data, call).ok());
  auto [status, bytes] = call.Get();
  assert(status.ok() && bytes.View() == data);
  BlobSdkEvent done;
  assert(runtime
             .Post([&](auto code) noexcept {
               assert(!code && runtime.CurrentWorker() == 0);
               std::string response;
               assert(peer.Call(id, "same worker", response).ok() && response == "same worker");
               peer.Close();
               done.Signal();
             })
             .ok());
  assert(done.WaitFor(3s).ok());
  close(partial);
  BlobSdkRuntime::Stats stats{};
  assert(runtime.GetStats(stats).ok() && stats.io_threads == 1 && stats.control_threads == 0);
  // Ordinary Open supports blocking application code. Discovery on the
  // first call and the reactor share the SDK worker even in that mode.
  PeerConnection native;
  TopologyScope on_demand{1, "peer-on-demand", 1};
  assert(native
             .Open(sdk, on_demand, o,
                   [&](auto, auto request, std::string& out) {
                     assert(runtime.CurrentWorker() == BlobSdkRuntime::kAnyWorker);
                     out = request;
                     return Status{};
                   },
                   {{0}})
             .ok());
  assert(!native.Ingress().callback_threads && !native.Ingress().dispatched);
  Pending resolved;
  resolved.single = &runtime;
  assert(native.CallAsync(native.Info().sdk_id, "discover", resolved).ok());
  auto [discovered, body] = resolved.Get();
  assert(discovered.ok() && body.View() == "discover");
  assert(native.Ingress().callback_threads == 1);
  native.Close();
  assert(!native.Ingress().connections);
  Shutdown(sdk, o, false, true);
  Shutdown(sdk, o, true, true);
#endif
}

#ifdef KYTE_HAS_PHOTON
// Exhaust handler admission on a one-worker SDK. Even while every
// callback is suspended, the IO loop must run a separate job and the
// next ready socket must stay queued without allocating another stack.
static void IngressBound(uint16_t coordinator, PeerOptions options, bool isolated) {
  const auto endpoint = "127.0.0.1:" + std::to_string(coordinator);
  Sdk sdk;
  SdkOptions budget{endpoint, 2000};
  budget.cpu_budget = 1;
  budget.max_inflight_rpcs = 1;
  budget.max_memory_bytes = 128ull << 20;
  assert(sdk.Initialize(budget).ok());
  BlobSdkRuntime runtime;
  assert(sdk.GetRuntime(runtime).ok());
  PeerConnection peer;
  TopologyScope group{1, isolated ? "isolated-inbound" : "runtime-inbound", 1};
  options.workers = 2;
  options.max_per_peer = options.max_outbound = options.max_inbound = 4;
  options.timeout_ms = 5000;
  BlobSdkEvent saturated, progress, release;
  std::atomic<int> entered{0};
  auto handler = [&](auto, auto request, std::string& out) {
    assert(runtime.CurrentWorker() == (isolated ? BlobSdkRuntime::kAnyWorker : 0));
    if (++entered == 2) saturated.Signal();
    assert(release.WaitFor(3s).ok());
    out = request;
    return Status{};
  };
  auto open = isolated ? peer.OpenWithBackgroundRoutes(sdk, group, options, handler, {{0}})
                       : peer.OpenOnRuntime(sdk, group, options, handler, {{0}});
  assert(open.ok());
  assert(peer.Ingress().active == 0 && peer.Ingress().callback_threads == 0);
  Pending calls[4];
  for (auto& call : calls) assert(peer.CallAsync(peer.Info().sdk_id, "bounded", call).ok());
  assert(saturated.WaitFor(3s).ok());
  assert(runtime
             .Post([&](auto code) noexcept {
               assert(!code);
               progress.Signal();
             })
             .ok());
  assert(progress.WaitFor(1s).ok());
  auto stats = peer.Ingress();
  assert(entered == 2 && stats.active == 2 && stats.limit == 2 && stats.peak == 2);
  assert(stats.callback_threads == (isolated ? 2u : 0u) && stats.throttled > 0);
  release.Signal();
  for (auto& call : calls) {
    auto [status, reply] = call.Get();
    assert(status.ok() && reply.View() == "bounded");
  }
  assert(entered == 4 && !peer.Ingress().rejected);
  peer.Close();
  options.workers = 0;
  assert(peer.OpenOnRuntime(sdk, group, options, handler, {{0}}).ok());
  assert(peer.Ingress().limit == 4 && !peer.Ingress().active);
  peer.Close();
}

// Opening on a worker must not convert every independent listener into a
// child of that worker. Park each receiver until the next one is running
// so the test checks placement without relying on load or timing.
static void ListenerPlacement(uint16_t coordinator, PeerOptions options) {
  const auto endpoint = "127.0.0.1:" + std::to_string(coordinator);
  Sdk sdk;
  SdkOptions budget{endpoint, 2000};
  budget.cpu_budget = budget.io_threads = 3;
  assert(sdk.Initialize(budget).ok());
  BlobSdkRuntime runtime;
  assert(sdk.GetRuntime(runtime).ok());
  PeerConnection peer;
  options.workers = options.max_per_peer = options.max_outbound = 3;
  options.max_inbound = 6;
  options.timeout_ms = 5000;
  BlobSdkEvent opened, release, ready[3];
  std::atomic<unsigned> seen{0}, arrived{0};
  auto handler = [&](auto, auto request, std::string& out) {
    const auto worker = runtime.CurrentWorker();
    assert(worker < 3);
    seen.fetch_or(1u << worker);
    ready[arrived.fetch_add(1)].Signal();
    assert(release.WaitFor(3s).ok());
    assert(runtime.CurrentWorker() == worker);
    out = request;
    return Status{};
  };
  assert(runtime
             .Post(
                 [&](auto code) noexcept {
                   assert(!code && runtime.CurrentWorker() == 1);
                   assert(peer.OpenOnRuntime(sdk, {1, "listener-placement", 1}, options, handler, {{0}}).ok());
                   opened.Signal();
                 },
                 1)
             .ok());
  assert(opened.WaitFor(3s).ok());
  Pending calls[3];
  for (size_t n = 0; n < 3; ++n) {
    assert(peer.CallAsync(peer.Info().sdk_id, "request", calls[n]).ok());
    assert(ready[n].WaitFor(2s).ok());
  }
  release.Signal();
  for (auto& call : calls) {
    auto [status, reply] = call.Get();
    assert(status.ok() && reply.View() == "request");
  }
  peer.Close();
  assert(seen == 7);
}
#endif

void RunAsync(uint16_t coordinator) {
  Sdk sdk;
  assert(sdk.Initialize({"127.0.0.1:" + std::to_string(coordinator), 2000}).ok());
  PeerOptions o{};
  o.advertise_ipv4 = o.bind_ipv4 = 0x7f000001;
  o.max_outbound = 1;
  o.timeout_ms = 2500;
  SharedPeer(coordinator, o);
#ifdef KYTE_HAS_PHOTON
  ListenerPlacement(coordinator, o);
  for (bool isolated : {false, true}) IngressBound(coordinator, o, isolated);
#endif
  Pipeline(sdk, o);
  IndependentPeers(sdk, o);
  ResponseStorage(sdk, o);
  Shutdown(sdk, o, true);
  Shutdown(sdk, o, false);
  PeerConnection a, b;
  TopologyScope scope{1, "async-large", 1};
  auto echo = [](uint64_t, std::string_view request, std::string& out) {
    out = request;
    if (request == "fail") return Status{KYTESTORE_CONFLICT, {}, KYTESTORE_NOT_FOUND};
    return Status{};
  };
  assert(a.Open(sdk, scope, o, echo, {{0}}).ok());
  o.read_only = 1;
  assert(b.OpenWithBackgroundRoutes(sdk, scope, o, echo, {{0}}).ok());
  auto id = a.Info().sdk_id;
  Pending calls[10];
  std::string large((1u << 20) + 1, '\0');
  assert(b.CallAsync(id, large, calls[0]).code == KYTESTORE_REQUEST_TOO_LARGE);
  assert(b.CallAsync(0, {}, calls[0]).code == KYTESTORE_INVALID_ARGUMENT);
  assert(b.CallAsync(id + 999, {}, calls[0]).code == KYTESTORE_UNAVAILABLE);
  large.pop_back();
  large.back() = 'Z';
  assert(b.CallAsync(id, "fail", calls[0]).ok());
  for (int i = 1; i < 9; ++i) assert(b.CallAsync(id, large, calls[i]).ok());
  assert(b.CallAsync(id, {}, calls[9]).ok());
  auto [status, body] = calls[0].Get();
  assert(status.code == KYTESTORE_CONFLICT && status.cause_code == KYTESTORE_NOT_FOUND && body.View().empty());
  for (int i = 1; i < 10; ++i) {
    auto [s, bytes] = calls[i].Get();
    assert(s.ok() && bytes.View() == (i == 9 ? std::string_view{} : std::string_view(large)));
  }
  assert(b.Info().connections_opened == 1);
}
}  // namespace kytestore::tests::peer_connection
