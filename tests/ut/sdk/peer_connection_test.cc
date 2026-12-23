#include <cassert>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>

#include "kytestore/cpp/peer.h"
#include "protocol/control_listener.h"
#include "protocol/control_socket.h"
#include "sdk/peer/listener.h"
#include "ut/common/loopback_socket.h"
namespace kytestore::tests::peer_connection {
using namespace std::chrono_literals;
static void RejectFrame(uint16_t port, std::string text) {
  auto stream = LoopbackSocket(port);
  kyte::protocol::ControlFrame::Frame wire{};
  text.copy(wire.data(), wire.size());
  kyte::v2::local::IoDeadline d(2000000);
  assert(kyte::protocol::ControlSocket::Transfer(stream.value, wire, true, d));
  char c;
  assert(::recv(stream.value, &c, 1, 0) <= 0);
}
template <class Condition>
static void Until(Condition done) {
  const auto limit = std::chrono::steady_clock::now() + 3s;
  while (!done()) {
    assert(std::chrono::steady_clock::now() < limit);
    std::this_thread::sleep_for(10ms);
  }
}
static void LostReply(PeerConnection& peer, PluginTopology& directory) {
  // A registered service sends a reply for the wrong RPC, then disappears before the lease expires.
  kyte::protocol::ControlListener server;
  std::atomic<unsigned> calls{0};
  auto wrong_id = [&](int fd, unsigned) {
    kyte::v2::local::IoDeadline deadline(2000000);
    kyte::protocol::ControlFrame::Frame frame{};
    assert(kyte::protocol::ControlSocket::Transfer(fd, frame, false, deadline));
    ++calls;
    frame = {};
    std::string_view("KPA1\t0\t0\t0\t0").copy(frame.data(), frame.size());
    assert(kyte::protocol::ControlSocket::Transfer(fd, frame, true, deadline));
  };
  assert(server.Start("127.0.0.1", 0, 1, wrong_id).ok());
  TopologyTicket ticket{};
  assert(directory.Join(0x7f000001, server.port(), true, 30000, ticket, {{0}}).ok());
  std::string out = "previous";
  auto lost = peer.Call(ticket.sdk_id, {}, out);
  assert(lost.code == KYTESTORE_OUTCOME_UNKNOWN && lost.cause_code == KYTESTORE_PROTOCOL_ERROR);
  assert(calls == 1 && out == "previous");
  server.Stop();
  auto unreachable = peer.Call(ticket.sdk_id, {}, out);
  assert(unreachable.code == KYTESTORE_UNAVAILABLE && calls == 1 && out == "previous");
  assert(directory.Leave(ticket).ok());
}
static void ExplicitPlacement(Sdk& sdk, PeerOptions options) {
  const TopologyScope scope{1, "explicit-c-placement", 3};
  const auto handler = [](void*, uint64_t, kytestore_blob_string_view_t body, kytestore_peer_reply_t* reply) {
    return kytestore_blob_peer_reply_set(reply, body);
  };
  options.route_cache_ms = 1000;
  kytestore_peer_t *direct = nullptr, *background = nullptr;
  auto* client = sdk.NativeHandle();
  const uint16_t shards[]{0, 1};
  assert(kytestore_blob_peer_open(client, scope.Native(), options, {}, 0, handler, nullptr, &direct).code ==
         KYTESTORE_INVALID_ARGUMENT);
  assert(!kytestore_blob_peer_open(client, scope.Native(), options, {shards, 1, 0}, 0, handler, nullptr, &direct).code);
  assert(
      !kytestore_blob_peer_open(client, scope.Native(), options, {shards + 1, 1, 0}, 1, handler, nullptr, &background)
           .code);
  kytestore_topology_snapshot_t cached{};
  assert(kytestore_blob_peer_cached_topology(direct, &cached).code == KYTESTORE_UNSUPPORTED);
  assert(kytestore_blob_peer_cached_topology(background, nullptr).code == KYTESTORE_INVALID_ARGUMENT);
  assert(!kytestore_blob_peer_cached_topology(background, &cached).code && cached.count == 2);
  assert(kytestore_blob_peer_cached_topology(background, &cached).code == KYTESTORE_INVALID_ARGUMENT);
  kytestore_blob_topology_snapshot_free(&cached);
  TopologyMember writers[3]{};
  assert(kytestore_blob_peer_cached_writer_members(direct, 0, writers, 3).code == KYTESTORE_UNSUPPORTED);
  assert(!kytestore_blob_peer_cached_writer_members(background, 0, writers, 3).code);
  assert(writers[0].sdk_id == kytestore_blob_peer_info(direct).sdk_id && writers[0].sdk_id);
  assert(writers[1].sdk_id == kytestore_blob_peer_info(background).sdk_id && writers[1].sdk_id);
  assert(!writers[2].sdk_id);
  kytestore_blob_peer_close(background);
  kytestore_blob_peer_close(direct);
}
void RunCombined(uint16_t port, std::atomic<unsigned>& beats, std::atomic<unsigned>& lists) {
  Sdk sdk;
  assert(sdk.Initialize({"127.0.0.1:" + std::to_string(port)}).ok());
  PeerOptions o{};
  o.bind_ipv4 = o.advertise_ipv4 = 0x7f000001;
  const TopologyScope scope{1, "heartbeat-count", 1};
  o.read_only = 1;
  o.lease_ms = 900;
  o.route_cache_ms = 0;  // The default background policy uses one check per renewal.
  PeerConnection reader;
  assert(reader.OpenWithBackgroundRoutes(sdk, scope, o, [](auto, auto, auto&) { return Status{}; }, {{0}}).ok());
  assert(lists == 1);
  Until([&] { return beats >= 3; });
  // One initial List and one read-only fill on the first heartbeat. No
  // periodic full scans between renewals and no separate refresh worker.
  assert(lists == 2);
  uint64_t id = 0;
  assert(reader.CachedWriter(0, id).code == KYTESTORE_NOT_FOUND);
  TopologyTicket writer{};
  PluginTopology members(sdk, scope);
  assert(members.Join(0x7f000001, 9031, false, 30000, writer, {{0}, 7}).ok());
  Until([&] { return reader.CachedWriter(0, id).ok() && id == writer.sdk_id; });
  TopologyMember endpoint{};
  assert(reader.CachedWriterMembers(0, &endpoint, 1).ok() && endpoint.capabilities == 7);
  assert(members.Leave(writer).ok());
  Until([&] { return reader.CachedWriter(0, id).code == KYTESTORE_NOT_FOUND; });
  reader.Close();
}
static void BackgroundRoutes(Sdk& sdk, PeerOptions o, std::atomic<bool>& fail_list) {
  TopologyScope scope{1, "background-routes", 1};
  PeerConnection writer, reader, successor;
  uint64_t owner = 999;
  TopologySnapshot view;
  assert(reader.CachedTopology(view).code == KYTESTORE_CLOSED);
  assert(reader.CachedWriter(0, owner).code == KYTESTORE_CLOSED);
  std::atomic<unsigned> handled{0};
  auto echo = [&](uint64_t, std::string_view req, std::string& reply) -> Status {
    ++handled;
    reply.assign(req);
    return {};
  };
  o.read_only = 1;
  o.route_cache_ms = 100;
  TopologyMember member{};
  assert(reader.CachedWriterMembers(0, &member, 1).code == KYTESTORE_CLOSED);
  assert(reader.OpenWithBackgroundRoutes(sdk, scope, o, echo, {{0, 0}}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(reader.OpenWithBackgroundRoutes(sdk, scope, o, echo, {{0}, 42}).ok());
  assert(reader.CachedTopology(view).ok() && !view.Writer(0));
  assert(view.Find(reader.Info().sdk_id)->capabilities == 42);
  assert(reader.CachedWriterMembers(0, &member, 0).code == KYTESTORE_INVALID_ARGUMENT);
  assert(reader.CachedWriterMembers(0, nullptr, 1).code == KYTESTORE_INVALID_ARGUMENT);
  assert(reader.CachedWriter(0, owner).code == KYTESTORE_NOT_FOUND && owner == 999);
  assert(reader.CachedWriters(0, nullptr, 1).code == KYTESTORE_INVALID_ARGUMENT);
  assert(reader.CachedWriters(0, &owner, 0).code == KYTESTORE_INVALID_ARGUMENT && owner == 999);
  assert(reader.CachedWriters(0, &owner, SIZE_MAX).code == KYTESTORE_OUT_OF_RANGE && owner == 999);
  o.read_only = 0;
  assert(writer.OpenWithBackgroundRoutes(sdk, scope, o, echo, {{1}}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(writer.OpenWithBackgroundRoutes(sdk, scope, o, echo, {{0}}).ok());
  const auto id = writer.Info().sdk_id;
  assert(writer.CachedWriter(17, owner).code == KYTESTORE_OUT_OF_RANGE && owner == 999);
  assert(writer.CachedWriter(0, owner).ok() && owner == id);
  Until([&] { return reader.CachedWriter(0, owner).ok() && owner == id; });
  assert(reader.CachedWriterMembers(0, &member, 1).ok());
  assert(member.sdk_id == id && !member.shard_id);
  assert(reader.PublishPosition(0, 5, KYTESTORE_POSITION_READY).code == KYTESTORE_INVALID_ARGUMENT);
  assert(writer.PublishPosition(0, 0, KYTESTORE_POSITION_READY).code == KYTESTORE_INVALID_ARGUMENT);
  assert(writer.PublishPosition(1, 5, KYTESTORE_POSITION_READY).code == KYTESTORE_INVALID_ARGUMENT);
  uint64_t revision = 0;
  auto expect = [&](uint64_t epoch, uint8_t state) {
    assert(writer.PublishPosition(0, epoch, state).ok());
    Until([&] {
      PeerPlacementView fresh;
      if (!reader.CachedPlacement(revision, fresh).ok() || !fresh.position_count) return false;
      assert(fresh.position_count == 1 && fresh.positions[0].sdk_id == id);
      assert(fresh.writers[0].sdk_id == id && fresh.shard_count == 1);
      if (fresh.positions[0].epoch != epoch || fresh.positions[0].state != state) return false;
      assert(fresh.revision > revision);
      revision = fresh.revision;
      assert(reader.CachedPlacement(0, fresh).code == KYTESTORE_INVALID_ARGUMENT);
      return true;
    });
    PeerPlacementView same;
    assert(reader.CachedPlacement(revision, same).ok() && same.revision == revision && !same.writers &&
           !same.positions && !same.position_count);
  };
  expect(5, KYTESTORE_POSITION_READY);
  expect(5, KYTESTORE_POSITION_WITHDRAWN);
  assert(writer.PublishPosition(0, 5, KYTESTORE_POSITION_READY).code == KYTESTORE_CONFLICT);
  expect(7, KYTESTORE_POSITION_READY);
  std::string out = "untouched";
  assert(reader.Call(999, "missing", out).code == KYTESTORE_UNAVAILABLE && out == "untouched");
  assert(reader.Call(id, "active", out).ok() && out == "active" && handled == 1);

  fail_list = true;
  Until([&] { return reader.CachedWriter(0, owner).code == KYTESTORE_UNAVAILABLE; });
  assert(reader.CachedTopology(view).code == KYTESTORE_UNAVAILABLE && !view.Writer(0));
  assert(reader.CachedWriters(0, &owner, 1).code == KYTESTORE_UNAVAILABLE && owner == id);
  assert(reader.CachedWriterMembers(0, &member, 1).code == KYTESTORE_UNAVAILABLE && member.sdk_id == id);
  assert(reader.Call(id, "expired", out).code == KYTESTORE_UNAVAILABLE && handled == 1 && out == "active");
  fail_list = false;
  Until([&] { return reader.CachedWriter(0, owner).ok() && writer.CachedWriter(0, owner).ok(); });
  assert(reader.Call(id, "resumed", out).ok() && out == "resumed" && handled == 2);

  assert(successor.OpenWithBackgroundRoutes(sdk, scope, o, echo, {{0}}).code == KYTESTORE_CONFLICT);
  // The peer handle stays open for diagnostics, but Coordinator must eventually free its registration.
  assert(writer.Call(reader.Info().sdk_id, "outbound", out).ok() && handled == 3);
  assert(writer.Info().pooled_outbound == 1);
  writer.StopHeartbeat();
  writer.StopHeartbeat();
  assert(!writer.Info().pooled_outbound);
  assert(writer.CachedWriter(0, owner).code == KYTESTORE_CLOSED);
  assert(writer.Call(reader.Info().sdk_id, "late", out).code == KYTESTORE_CLOSED);
  assert(!reader.Call(id, "late", out).ok() && handled == 3);
  Until([&] { return reader.CachedWriter(0, owner).code == KYTESTORE_NOT_FOUND; });
  assert(successor.OpenWithBackgroundRoutes(sdk, scope, o, echo, {{0}}).ok());
  Until([&] { return reader.CachedWriter(0, owner).ok() && owner == successor.Info().sdk_id; });
  assert(reader.CachedWriterMembers(0, &member, 1).ok());
  assert(member.sdk_id == owner && !member.read_only);
  writer.Close();  // A late leave from the retired peer cannot release its replacement.
  writer.StopHeartbeat();
  assert(reader.Call(owner, "moved", out).ok() && out == "moved" && handled == 4);

  // Independent work queues leave a shard unserved until its own writer registers.
  TopologyScope queues{1, "queues", 3};
  PeerConnection a, b;
  assert(a.OpenWithBackgroundRoutes(sdk, queues, o, echo, {{0}}).ok());
  assert(b.OpenWithBackgroundRoutes(sdk, queues, o, echo, {{1}}).ok());
  const auto first = a.Info().sdk_id, second = b.Info().sdk_id;
  uint64_t ids[3]{};
  assert(b.CachedWriters(0, ids, 3).ok() && ids[0] == first && ids[1] == second && !ids[2]);
  assert(b.CachedWriter(2, owner).code == KYTESTORE_NOT_FOUND && owner == successor.Info().sdk_id);
  assert(b.CachedWriters(1, ids, 3).code == KYTESTORE_OUT_OF_RANGE && ids[0] == first && ids[1] == second);
  assert(b.CachedWriters(1, ids, 2).ok() && ids[0] == second && !ids[1]);
  a.Close();
  Until([&] { return b.CachedWriters(0, ids, 3).ok() && !ids[0] && ids[1] == second && !ids[2]; });
  TopologyMember batch[3]{member, member, member};
  assert(b.CachedWriterMembers(1, batch, 3).code == KYTESTORE_OUT_OF_RANGE && batch[0].sdk_id == member.sdk_id);
  assert(b.CachedWriterMembers(0, batch, 3).ok() && !batch[0].sdk_id && batch[1].sdk_id == second && !batch[2].sdk_id);
  assert(b.CachedWriter(0, owner).code == KYTESTORE_NOT_FOUND);
  assert(b.CachedWriter(1, owner).ok() && owner == second);
  assert(a.OpenWithBackgroundRoutes(sdk, queues, o, echo, {{2, 0}}).ok());
  Until([&] { return b.CachedWriterMembers(0, batch, 3).ok() && batch[2].sdk_id == a.Info().sdk_id; });
  assert(batch[0].sdk_id == batch[2].sdk_id && batch[1].sdk_id == second);
  assert(b.CachedTopology(view).ok() && view.Writer(0)->sdk_id == view.Writer(2)->sdk_id);
  assert(view.Shards(a.Info().sdk_id) == std::vector<uint16_t>({0, 2}));
  assert(batch[2].shard_id == 2);
}
static void EndpointReuse(Sdk& sdk, PeerOptions o, std::atomic<unsigned>& collisions) {
  const TopologyScope group{1, "recycled-endpoints", 1};
  const auto handler = [](uint64_t, std::string_view, std::string&) -> Status { return {}; };
  PeerConnection peer;
  collisions = 2;
  assert(peer.OpenWithBackgroundRoutes(sdk, group, o, handler, {{0}}).ok());
  assert(!collisions && peer.Info().sdk_id == 1);
  const auto port = peer.Info().port;
  peer.Close();
  collisions = 4;
  assert(peer.Open(sdk, group, o, handler, {{0}}).code == KYTESTORE_ALREADY_EXISTS);
  assert(collisions == 1 && !peer.Info().sdk_id);
  // An explicit port is part of the caller's contract. Do not silently register another address.
  o.port = port;
  assert(peer.Open(sdk, group, o, handler, {{0}}).code == KYTESTORE_ALREADY_EXISTS);
  assert(!collisions && !peer.Info().sdk_id);
  assert(peer.Open(sdk, group, o, handler, {{0}}).ok() && peer.Info().port == port && peer.Info().sdk_id == 2);
}

void Run(uint16_t coordinator, std::function<void()> expire, std::atomic<bool>& fail_list,
         std::atomic<unsigned>& collisions) {
  // An older sweep timestamp must not evict a connection that just finished an RPC.
  using blob::peer::Listener;
  assert(!Listener::IdleExpired(999, 1000, 250));
  assert(!Listener::IdleExpired(1249, 1000, 250));
  assert(Listener::IdleExpired(1250, 1000, 250));
  kytestore_peer_bytes_t invalid{};
  assert(kytestore_blob_peer_call(nullptr, 0, {}, &invalid).code == KYTESTORE_CLOSED);
  assert(kytestore_blob_peer_reply_set(nullptr, {}).code == KYTESTORE_INVALID_ARGUMENT);
  kytestore_blob_peer_bytes_free(nullptr);
  kytestore_blob_peer_close(nullptr);
  std::string address = "127.0.0.1:" + std::to_string(coordinator);
  Sdk first, second;
  assert(first.Initialize({address, 2000}).ok() && second.Initialize({address, 2000}).ok());
  TopologyScope scope{0, "generic-peer-test", 2};
  PluginTopology directory(first, scope);
  TopologySnapshot snapshot;
  // Creating plain SDKs leaves the opt-in directory absent.
  assert(directory.List(snapshot).code == KYTESTORE_NOT_FOUND);
  PeerOptions o{};
  o.advertise_ipv4 = 0x7f000001;
  o.bind_ipv4 = o.advertise_ipv4;
  o.max_outbound = 1;
  o.idle_ms = 250;
  o.route_cache_ms = 25;
  o.timeout_ms = 600;
  o.lease_ms = 1200;
  EndpointReuse(first, o, collisions);
  ExplicitPlacement(first, o);
  PeerConnection a, b, c;
  const auto echo = [](uint64_t sender, std::string_view req, std::string& out) -> Status {
    assert(sender);
    out.assign(req);
    return {};
  };
  assert(a.Open(first, scope, {}, echo, {{0}}).code == KYTESTORE_INVALID_ARGUMENT);
  auto invalid_options = o;
  invalid_options.max_per_peer = 2;
  assert(a.Open(first, scope, invalid_options, echo, {{0}}).code == KYTESTORE_INVALID_ARGUMENT);
  invalid_options = o;
  invalid_options.workers = 33;
  assert(a.Open(first, scope, invalid_options, echo, {{0}}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(a.Open(first, {1, "bad\tname", 2}, o, echo, {{0}}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(a.Open(first, scope, o, echo, {{0}}).ok() && a.Info().sdk_id == 1);
  uint64_t owner = 9;
  assert(a.CachedWriter(0, owner).code == KYTESTORE_UNSUPPORTED && owner == 9);
  BackgroundRoutes(first, o, fail_list);
  std::atomic<unsigned> calls{0};
  std::mutex mutex;
  std::condition_variable changed;
  bool blocked = false, release = false;
  o.read_only = 1;
  assert(b.Open(second, scope, o,
                [&](uint64_t sender, std::string_view req, std::string& out) -> Status {
                  ++calls;
                  if (req == "hold") {
                    std::unique_lock lock(mutex);
                    blocked = true;
                    changed.notify_all();
                    changed.wait(lock, [&] { return release; });
                  }
                  if (req == "fail") return {KYTESTORE_CONFLICT};
                  if (req == "exhausted") throw std::bad_alloc{};
                  if (req == "unexpected") throw std::runtime_error("plugin handler failed");
                  if (req == "large") {
                    out.resize((1u << 20) + 1);
                    return {};
                  }
                  return echo(sender, req, out);
                },
                {{1}})
             .ok());
  assert(b.Info().sdk_id == 2 && b.Info().shard_id == 1);
  assert(b.Open(second, scope, o, echo, {{0}}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(c.Open(second, {19, scope.group, 2}, o, echo, {{0}}).ok() && c.Info().sdk_id == 1);
  std::string value("a\0b", 3), out;
  assert(a.Call(2, value, out).ok() && value == out);
  assert(a.Call(2, "", out).ok() && out.empty() && a.Info().connections_opened == 1);
  assert(a.Call(0, value, out).code == KYTESTORE_INVALID_ARGUMENT);
  assert(a.Call(2, "fail", out).code == KYTESTORE_CONFLICT);
  assert(a.Call(2, "exhausted", out).code == KYTESTORE_OUT_OF_MEMORY);
  assert(a.Call(2, "unexpected", out).code == KYTESTORE_INTERNAL);
  assert(a.Call(2, "large", out).code == KYTESTORE_REQUEST_TOO_LARGE);
  assert(a.Call(2, std::string((1u << 20) + 1, 'x'), out).code == KYTESTORE_REQUEST_TOO_LARGE);
  assert(b.Call(1, "reverse", out).ok() && out == "reverse");
  assert(c.Call(2, "isolated", out).code == KYTESTORE_NOT_FOUND);
  auto before = calls.load();
  RejectFrame(b.Info().port, "KPP1\t42\t19\tgeneric-peer-test\t1\t2\t5\t0");
  RejectFrame(b.Info().port, "KPP1\t42\t1\tgeneric-peer-test\t1\t9\t5\t0");
  RejectFrame(b.Info().port, "KPP1\t42\t1\tgeneric-peer-test\t1\t2\t6\t4294967295");
  assert(calls == before);
  auto held = std::async(std::launch::async, [&] {
    std::string reply;
    return a.Call(2, "hold", reply);
  });
  {
    std::unique_lock lock(mutex);
    assert(changed.wait_for(lock, 2s, [&] { return blocked; }));
  }
  assert(a.Call(2, "cap", out).code == KYTESTORE_BUSY);
  const auto lost = held.get();
  assert(lost.code == KYTESTORE_OUTCOME_UNKNOWN && calls == before + 1);
  {
    std::lock_guard lock(mutex);
    release = true;
    changed.notify_all();
  }
  assert(a.Call(2, "after-timeout", out).ok() && out == "after-timeout");
  Until([&] { return a.Info().pooled_outbound == 0; });
  LostReply(a, directory);
  const auto opened = a.Info().connections_opened;
  assert(a.Call(2, value, out).ok() && a.Info().connections_opened == opened + 1);
  b.Close();
  Until([&] { return a.Call(2, "late", out).code == KYTESTORE_NOT_FOUND; });
  expire();
  Until([&] { return a.Call(1, "expired", out).code == KYTESTORE_CLOSED; });
  a.Close();
  a.Close();
  c.Close();
  assert(!a.Info().sdk_id && a.Call(1, value, out).code == KYTESTORE_CLOSED);
}
}  // namespace kytestore::tests::peer_connection
