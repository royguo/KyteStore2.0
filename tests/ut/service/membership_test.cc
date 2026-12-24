#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <cassert>

#include "chunkserver/chunk_journal.h"
#include "chunkserver/file_chunk_fs.h"
#include "protocol/chunk_rpc.h"
#include "service/chunkserver_membership.h"
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"

namespace kytestore::tests::membership {
using namespace kyte::v2::local;
class MembershipTest {
 public:
  static inline uint64_t now = 0;
  static uint64_t Clock() { return now; }
  static ChunkServerReport Report() { return {std::string(32, 'a'), {"127.0.0.1", 19001}, {std::string(32, 'b')}, 60}; }
  static void DashboardReceipt() {
    now = 100;
    MockCoordinatorClient coordinator(Clock);
    auto r = Report();
    r.attempt_id = std::string(32, 'c');
    r.dashboard = "127.0.0.1:80/" + std::string(32, 'd');
    const auto first = coordinator.Report(r, 0);
    assert(first.status.ok() && first.session);
    now += first.remaining_lease_us - 1;
    const auto replay = coordinator.Report(r, 0);
    assert(replay.status.ok() && replay.session == first.session && replay.remaining_lease_us == 1);
    r.dashboard.clear();
    assert(coordinator.Report(r, first.session).status.code == Code::kConflict);
    ++r.heartbeat_sn;
    const auto renewed = coordinator.Report(r, first.session);
    assert(renewed.status.ok() && renewed.remaining_lease_us == first.remaining_lease_us);
    r.dashboard = "invalid";
    assert(coordinator.Report(r, first.session).status.code == Code::kInvalidArgument);
  }
  static void Arbitration() {
    MockCoordinatorClient coordinator(Clock);
    auto first = Report(), second = first;
    second.endpoint.port++;
    second.interval_seconds = 1;
    const auto reg = coordinator.Report(first, 0);
    assert(reg.status.ok() && reg.session);
    auto fresh = coordinator.Report(first, 0);
    assert(fresh.status.ok() && fresh.session != reg.session);
    assert(coordinator.Report(first, reg.session).status.code == Code::kConflict);
    now = 50000000;
    ++first.heartbeat_sn;
    assert(coordinator.Report(first, fresh.session).status.ok());
    auto waiting = coordinator.Report(second, 0);
    assert(waiting.status.code == Code::kBusy && waiting.retry_after_us == 120000001);
    now = 170000000;
    assert(coordinator.NodeAlive(first.node_id) && coordinator.Report(second, 0).retry_after_us == 1);
    ChunkServerEndpoint resolved;
    assert(coordinator.Resolve(first.node_id, first.disk_ids[0], resolved).ok() && resolved == first.endpoint);
    // The list and the C target resolver must agree at the exact lease boundary.
    std::vector<kyte::coordinator::LiveDisk> page;
    assert(coordinator.ListDisks({}, page).ok() && page.size() == 1 && page[0].session == fresh.session &&
           !page[0].remaining_lease_us);
    assert(coordinator.ListDisks({}, page, 0).code == Code::kDeadlineExceeded && page.size() == 1);
    assert(coordinator.ListDisks({"", 0}, page).code == Code::kInvalidArgument && page.size() == 1);
    kytestore_target_endpoint_t target{};
    kytestore_error_t error{};
    auto lookup = [&] {
      return ChunkServerMembership::ResolveTarget(static_cast<kyte::coordinator::Membership*>(&coordinator),
                                                  first.node_id.c_str(), first.disk_ids[0].c_str(), 500000, &target,
                                                  &error);
    };
    assert(lookup() == KYTESTORE_OK && target.port == first.endpoint.port && target.ip == first.endpoint.ip);
    ++now;
    assert(lookup() == KYTESTORE_UNAVAILABLE && error.message[0]);
    assert(coordinator.ListDisks({}, page).ok() && page.empty());
    assert(!coordinator.NodeAlive(first.node_id) &&
           coordinator.Resolve(first.node_id, first.disk_ids[0], resolved).code == Code::kUnavailable);
    auto changed = coordinator.Report(second, 0);
    assert(changed.status.ok() && changed.session != fresh.session);
    assert(coordinator.Report(first, fresh.session).status.code == Code::kConflict);
    assert(coordinator.Report(first, 0).status.code == Code::kBusy);
    assert(coordinator.Resolve(first.node_id, first.disk_ids[0], resolved).ok() && resolved == second.endpoint);

    auto sibling = first;
    sibling.disk_ids[0] = std::string(32, 'c');
    assert(coordinator.Report(sibling, 0).status.ok());
    assert((coordinator.LiveDisks(first.node_id) == std::vector<std::string>{first.disk_ids[0], sibling.disk_ids[0]}));
    assert(coordinator.ListDisks({first.disk_ids[0], 1}, page).ok() && page.size() == 1 &&
           page[0].disk_id == sibling.disk_ids[0]);
    auto other_host = second;
    other_host.endpoint.ip = "127.0.0.2";
    now += 2000001;  // The first disk expired, its sibling is still alive at the old IP.
    assert(!coordinator.Resolve(second.node_id, second.disk_ids[0], resolved).ok() &&
           coordinator.NodeAlive(second.node_id));
    assert(coordinator.LiveDisks(first.node_id) == std::vector<std::string>{sibling.disk_ids[0]});
    assert(coordinator.Report(other_host, 0).status.code == Code::kBusy);
    auto wrong_owner = sibling;
    wrong_owner.node_id = std::string(32, 'd');
    assert(coordinator.Report(wrong_owner, 0).status.code == Code::kConflict);
    auto invalid = sibling;
    invalid.interval_seconds = 0;
    assert(coordinator.Report(invalid, 0).status.code == Code::kInvalidArgument);
    now += 118000000;
    assert(!coordinator.NodeAlive(second.node_id) && coordinator.Report(other_host, 0).status.ok());
    other_host.interval_seconds = 10;
    auto renewed = coordinator.Report(other_host, 0);
    assert(renewed.status.ok());
    now += 9000000;
    other_host.interval_seconds = 1;
    ++other_host.heartbeat_sn;
    assert(coordinator.Report(other_host, renewed.session).status.ok());
    now += 2000000;
    assert(coordinator.Report(second, 0).retry_after_us == 1);  // Only the holder can shorten its own lease.
    ++now;
    assert(coordinator.Report(second, 0).status.ok());
  }
  class CoordinatorLink final : public kyte::coordinator::Membership {
   public:
    static constexpr uint64_t kClusterId = UINT64_MAX;
    uint64_t cluster_id() const noexcept override { return kClusterId; }
    MockCoordinatorClient coordinator;
    bool online = true, lose_reply = false;
    kyte::coordinator::DiskPolicy policy;  // Administrative policy returned by the test authority.
    uint64_t lease_cap = UINT64_MAX;
    CoordinatorHeartbeatReply Report(const ChunkServerReport& r, uint64_t s) override {
      if (!online) return {{Code::kUnavailable, "coordinator unavailable"}};
      auto reply = coordinator.Report(r, s);
      reply.policy = policy;
      reply.remaining_lease_us = std::min(lease_cap, reply.remaining_lease_us);
      if (lose_reply) return {{Code::kIoTimeout, "reply lost"}};
      return reply;
    }
    Result ListDisks(const kyte::coordinator::DiskPage& page, std::vector<kyte::coordinator::LiveDisk>& out,
                     uint64_t timeout) const override {
      return coordinator.ListDisks(page, out, timeout);
    }
    Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& ep, uint64_t timeout_us,
                   uint64_t* session) const override {
      return coordinator.Resolve(node, disk, ep, timeout_us, session);
    }
  };
  static void TwoReporters() {
    now = 100;
    MockCoordinatorClient coordinator(Clock);
    MockMetaServerClient meta;
    CoordinatorLink brief;
    brief.lease_cap = 100000;
    ChunkServerMembership replay({brief, meta}, Report());
    assert(replay.CoordinatorHeartbeat().ok() && replay.NextCoordinatorDelayUs() > 0 &&
           replay.NextCoordinatorDelayUs() <= 50000);
    assert(!replay.MayServe(kytestore::SystemUtil::MonotonicMicros() + 100001));
    auto old = Report(), next = old;
    ++next.endpoint.port;
    next.interval_seconds = 1;
    ChunkServerMembership incumbent({coordinator, meta}, old), contender({coordinator, meta}, next);
    assert(incumbent.CoordinatorHeartbeat().ok() && incumbent.MetaHeartbeat().ok());
    assert(contender.CoordinatorHeartbeat().code == Code::kBusy);
    assert(contender.NextCoordinatorDelayUs() == MembershipOptions::LeaseMicros(old.interval_seconds) + 1);
    now += MembershipOptions::LeaseMicros(old.interval_seconds);
    assert(contender.CoordinatorHeartbeat().code == Code::kBusy && contender.NextCoordinatorDelayUs() == 1);
    assert(contender.MetaHeartbeat().code == Code::kUnavailable && meta.reports == 1);
    ++now;
    assert(contender.CoordinatorHeartbeat().ok() && contender.MetaHeartbeat().ok());
    assert(incumbent.CoordinatorHeartbeat().code == Code::kConflict && !incumbent.MayServe(0));
    assert(incumbent.MetaHeartbeat().code == Code::kUnavailable && meta.reports == 2);
    assert(incumbent.CoordinatorHeartbeat().code == Code::kConflict && contender.CoordinatorHeartbeat().ok());
  }
  static void ReusePort() {
    MockCoordinatorClient coordinator(Clock);
    auto old = Report(), replacement = old;
    replacement.disk_ids[0] = std::string(32, 'e');
    auto first = coordinator.Report(old, 0);
    auto next = coordinator.Report(replacement, 0);
    assert(first.status.ok() && next.status.ok());
    ChunkServerEndpoint endpoint;
    assert(coordinator.LiveDisks(old.node_id) == std::vector<std::string>{replacement.disk_ids[0]});
    assert(coordinator.Resolve(old.node_id, old.disk_ids[0], endpoint).code == Code::kUnavailable);
    assert(coordinator.Report(old, first.session).status.code == Code::kConflict);
    assert(coordinator.Resolve(old.node_id, replacement.disk_ids[0], endpoint).ok() &&
           endpoint == replacement.endpoint);
  }
  class MetaLink final : public MetaServerClient {
   public:
    bool online = true;
    MockMetaServerClient target;
    Result Heartbeat(std::string_view node, std::string_view disk, uint64_t session, unsigned free_percent) override {
      if (!online) return {Code::kUnavailable, "meta unavailable"};
      return target.Heartbeat(node, disk, session, free_percent);
    }
  };
  static void RpcGate(const char* path) {
    CoordinatorLink link;
    MetaLink meta;
    auto report = Report();
    report.interval_seconds = 1;
    ChunkServerMembership membership({link, meta}, report);
    PhotonFileChunkFS fs(path);
    assert(fs.Ready().ok());
    PhotonChunkJournal journal(path, fs.disk_id());
    assert(journal.Ready().ok());
    LocalChunkStore store(fs);
    store.SetLifecycle(&journal);
    PhotonChunkServerOptions options;
    options.node_id = report.node_id;
    options.disk_id = report.disk_ids.front();
    PhotonChunkServer server(store, options);
    server.SetMembership(&membership);
    assert(server.StartListener().ok());
    membership.SetBoundPort(server.port());
    PhotonChunkClient client;
    assert(client.Connect("127.0.0.1", server.port(), 2'000'000, {options.node_id, options.disk_id}).ok());
    std::string bytes;
    assert(client.Create(42).code == Code::kUnavailable);
    assert(client.Read(42, 0, 1, bytes).code == Code::kUnavailable);
    assert(membership.MetaHeartbeat().code == Code::kUnavailable && !meta.target.reports);
    meta.online = false;
    assert(membership.CoordinatorHeartbeat().ok() && membership.MetaHeartbeat().code == Code::kUnavailable);
    assert(!meta.target.reports);
    meta.online = true;
    assert(membership.MetaHeartbeat(7).ok() && meta.target.last_free_percent == 7);
    assert(meta.target.last_node == report.node_id && meta.target.last_disk == report.disk_ids[0] &&
           meta.target.last_session);
    assert(client.Create(42).ok());
    assert(client.Create(45).ok());
    const protocol::DiskSeal seal{1, 45, kytestore::tests::ObservedUid(client, 45), 1, 123456, 0};
    const auto body = wire::FrameCodec::EncodeSealBatch({&seal, 1});
    const auto before = journal.LastChunkJournalSn();
    uint64_t confirmed = UINT64_MAX;
    assert(client.SealBatch(45, 1, body, &confirmed).code == Code::kClusterMismatch);
    assert(!confirmed && journal.LastChunkJournalSn() == before);
    assert(client.SealBatch(45, CoordinatorLink::kClusterId, body, &confirmed).ok());
    assert(confirmed == 1 && journal.LastChunkJournalSn() > before);
    meta.online = false;
    assert(!membership.MetaHeartbeat().ok() && membership.CoordinatorHeartbeat().ok());
    link.online = false;
    membership.SetInterval(60);
    assert(!membership.CoordinatorHeartbeat().ok() &&
           client.Append(42, kytestore::tests::ObservedUid(client, 42), 0, "data").ok());
    assert(membership.NextCoordinatorDelayUs() == 500000);
    photon::thread_usleep(2100000);
    assert(client.Append(42, 1, 4, "bad").code == Code::kUnavailable);
    assert(client.Read(42, 0, 4, bytes).code == Code::kUnavailable);
    assert(!membership.MetaHeartbeat().ok() && meta.target.reports == 1);
    link.online = true;
    meta.online = true;
    assert(membership.CoordinatorHeartbeat().ok() && membership.MetaHeartbeat().ok());
    assert(client.Read(42, 0, 4, bytes).ok() && bytes == "data");
    assert(client.Append(42, kytestore::tests::ObservedUid(client, 42), 4, "good").ok());
    link.policy = {kyte::coordinator::DiskAccess::NoAllocate, 1};
    assert(membership.CoordinatorHeartbeat().ok() && client.Create(44).code == Code::kUnavailable);
    assert(client.Read(42, 4, 4, bytes).ok() && bytes == "good");
    link.policy = {kyte::coordinator::DiskAccess::Offline, 2};
    assert(membership.CoordinatorHeartbeat().ok() && client.Read(42, 4, 4, bytes).code == Code::kUnavailable);
    assert(client.Append(42, 1, 8, "blocked").code == Code::kUnavailable);
    link.policy = {kyte::coordinator::DiskAccess::Active, 3};
    assert(membership.CoordinatorHeartbeat().ok() && client.Read(42, 4, 4, bytes).ok() && bytes == "good");
    membership.SetInterval(1);
    link.lose_reply = true;
    assert(membership.CoordinatorHeartbeat().code == Code::kIoTimeout);
    assert(!membership.MayServe(kytestore::SystemUtil::MonotonicMicros() + 2000001));
    link.lose_reply = false;
    // Another incarnation at this exact address supersedes the older token immediately.
    report.endpoint.port = server.port();
    ChunkServerMembership reboot({link, meta}, report);
    assert(reboot.CoordinatorHeartbeat().ok());
    assert(membership.CoordinatorHeartbeat().code == Code::kConflict && client.Create(43).code == Code::kUnavailable);
    assert(membership.CoordinatorHeartbeat().code == Code::kConflict && reboot.CoordinatorHeartbeat().ok());
  }
};
int Entry(int argc, char** argv) {
  assert(argc == 2);
  assert(photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  MembershipTest::RpcGate(argv[1]);
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::membership

namespace kytestore::tests::membership_policy {
int Entry(int, char**) {
  using membership::MembershipTest;
  MembershipTest::Arbitration();
  MembershipTest::TwoReporters();
  MembershipTest::ReusePort();
  MembershipTest::DashboardReceipt();
  return 0;
}
}  // namespace kytestore::tests::membership_policy
