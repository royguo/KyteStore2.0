#pragma once
#include <atomic>
#include <map>

#include "chunkserver/chunk_result.h"
#include "client/control_endpoint_pool.h"
#include "common/system_util.h"
#include "service/chunkserver_options.h"

namespace kyte::v2::local {
using coordinator::ChunkServerReport;
using coordinator::CoordinatorHeartbeatReply;
using kytestore::ChunkServerEndpoint;
class MetaServerClient {
 public:
  virtual ~MetaServerClient() = default;
  virtual Result Heartbeat(std::string_view node, std::string_view disk, uint64_t session,
                           unsigned free_percent = 100) = 0;
};
class NetworkMetaServerClient final : public MetaServerClient {
 public:
  explicit NetworkMetaServerClient(coordinator::CoordinatorService& coordinators, control::RetryOptions retries = {})
      : coordinators_(coordinators), peers_(control::Service::Meta, retries) {}
  control::RetryStats Stats() const { return peers_.Stats(); }
  Result Heartbeat(std::string_view node, std::string_view disk, uint64_t session,
                   unsigned free_percent = 100) override;

 private:
  coordinator::CoordinatorService& coordinators_;
  control::ControlEndpointPool peers_;
};
struct MembershipClients {
  coordinator::Membership& coordinator;  // Coordinator membership interface.
  MetaServerClient& meta;                // MetaServer heartbeat interface.
};

// Owner-local mock of the Coordinator endpoint. Share one instance across reporters in a test.
class MockCoordinatorClient final : public coordinator::Membership {
 public:
  using Clock = uint64_t (*)();
  explicit MockCoordinatorClient(Clock clock = kytestore::SystemUtil::MonotonicMicros) : clock_(clock) {}
  CoordinatorHeartbeatReply Report(const ChunkServerReport&, uint64_t session) override;
  Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint,
                 uint64_t timeout_us = UINT64_MAX, uint64_t* session = nullptr) const override;
  Result ListDisks(const coordinator::DiskPage&, std::vector<coordinator::LiveDisk>&,
                   uint64_t timeout_us = UINT64_MAX) const override;
  bool NodeAlive(std::string_view node) const;
  std::vector<std::string> LiveDisks(std::string_view node) const;

 private:
  struct Registration {
    std::string node;                 // Stable identity of the reporting node.
    ChunkServerEndpoint endpoint;     // Current advertised service address.
    uint64_t session = 0;             // Coordinator-issued registration session.
    uint64_t expires_us = 0;          // Lease expiry in microseconds.
    uint64_t heartbeat_sn = 0;        // Monotonic heartbeat number.
    uint64_t period = 0;              // Advertised heartbeat interval in seconds.
    std::string dashboard;            // Process dashboard route last accepted in this session.
    bool accepts_new_groups = false;  // Placement may allocate new groups on this registration.
  };
  struct Receipt {
    std::string disk;  // Disk identity accepted by MetaServer.
    uint64_t session;  // Registration session acknowledged for this disk.
  };
  std::map<std::string, Receipt, std::less<>> receipts_;
  Clock clock_;
  uint64_t generation_ = 0;
  std::map<std::string, Registration, std::less<>> disks_;
};
class MockMetaServerClient final : public MetaServerClient {
 public:
  Result Heartbeat(std::string_view node, std::string_view disk, uint64_t session,
                   unsigned free_percent = 100) override;
  uint64_t reports = 0, last_session = 0;
  unsigned last_free_percent = 100;  // Last free-space hint delivered by the host.
  std::string last_node, last_disk;
};
class ChunkServerMembership {
 public:
  ChunkServerMembership(MembershipClients clients, ChunkServerReport report)
      : clients_(clients), report_(std::move(report)) {}
  static kytestore_status_t ResolveTarget(void* context, const char* node, const char* disk, uint64_t timeout_us,
                                          kytestore_target_endpoint_t* endpoint, kytestore_error_t* error);
  Result CoordinatorHeartbeat(bool accepts_new_groups = true);
  Result MetaHeartbeat(unsigned free_percent = 100);
  void SetBoundPort(uint16_t tcp, uint16_t rdma = 0) {
    report_.endpoint.port = tcp;
    report_.endpoint.rdma_port = rdma;
  }
  void SetInterval(uint64_t seconds) { report_.interval_seconds = seconds; }
  bool HasLease(uint64_t now_us) const noexcept {
    const auto expiry = expires_us_.load();
    return expiry && now_us <= expiry;
  }
  bool MatchesCluster(uint64_t cluster_id) const noexcept {
    const uint64_t bound = clients_.coordinator.cluster_id();
    return cluster_id && (!bound || cluster_id == bound);
  }
  bool MayServe(uint64_t now_us, bool allocation = false) const noexcept {
    return HasLease(now_us) && (access_ == coordinator::DiskAccess::Active ||
                                (!allocation && access_ == coordinator::DiskAccess::NoAllocate));
  }
  const char* Rejection(uint64_t now_us) const noexcept {
    if (!HasLease(now_us)) return "awaiting Coordinator registration";
    if (access_ == coordinator::DiskAccess::Offline) return "disk is administratively offline";
    if (access_ == coordinator::DiskAccess::NoAllocate) return "disk disallows new allocation";
    return "awaiting Coordinator registration";
  }
  uint64_t IntervalUs() const noexcept { return report_.interval_seconds * 1000000; }
  uint64_t NextCoordinatorDelayUs() const noexcept { return next_coordinator_us_; }

 private:
  std::atomic<coordinator::DiskAccess> access_ = coordinator::DiskAccess::Active;
  MembershipClients clients_;
  ChunkServerReport report_;
  std::atomic<uint64_t> expires_us_{0};  // All data VCPUs test the published local lease.
  uint64_t session_ = 0, last_heartbeat_sn_ = 0;
  uint64_t confirmed_interval_us_ = 0, next_coordinator_us_ = 0;
};
}  // namespace kyte::v2::local
