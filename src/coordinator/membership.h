#pragma once

#include <array>
#include <optional>
#include <vector>

#include "client/result.h"
#include "kytestore/chunk_options.h"

namespace kyte::control {
struct RetryBudget;
}

namespace kyte::coordinator {
using kytestore::ChunkServerEndpoint;
using kytestore::client::Code;
using kytestore::client::Result;

// The operator policy belongs to the stable disk in this cluster. Heartbeats never reset it.
enum class DiskAccess : uint8_t { Active = 0, NoAllocate = 1, Offline = 2 };
struct DiskPolicy {
  DiskAccess access = DiskAccess::Active;  // Admission mode applied to this disk.
  uint64_t revision = 0;                   // Increased on each policy change, including reactivation.
  static std::string_view Name(DiskAccess);
  static std::optional<DiskAccess> Parse(std::string_view);
  static Result ReadToken(std::string_view path, std::string& token);
};
struct DiskPolicyRequest {
  std::string disk_id;                // Stable disk to inspect or change.
  std::string ip;                     // Expected current IPv4 address; optional if node_id is supplied.
  std::string node_id;                // Expected permanent node binding; optional if ip is supplied.
  std::optional<DiskAccess> desired;  // Empty queries the durable policy.
  uint64_t expected_revision = 0;     // Required compare-and-set generation when changing policy.
  std::string token;                  // Operator credential; never log or persist it.
};
struct LeasePolicy {
  static constexpr uint64_t kRpcTimeoutUs = 3000000;
  static constexpr uint64_t kDefaultIntervalSeconds = 60, kMaxIntervalSeconds = 86400;
  static constexpr uint64_t LeaseMicros(uint64_t seconds) { return 2 * seconds * 1000000; }
};
struct ChunkServerReport {
  std::string node_id;           // Stable node identity shared by disk processes.
  ChunkServerEndpoint endpoint;  // Advertised disk service address.
  // Each process reports just its own disk, even on a multi-disk node.
  std::array<std::string, 1> disk_ids;                               // Disk managed by this registration.
  uint64_t interval_seconds = LeasePolicy::kDefaultIntervalSeconds;  // Advertised heartbeat period in seconds.
  std::string attempt_id;                                            // Identity of this registration attempt.
  uint64_t heartbeat_sn = 1;                                         // Monotonic sequence within the registration.
  std::optional<ChunkServerEndpoint> observer;                       // Local affinity for an address takeover.
  bool accepts_new_groups = true;                                    // Whether this disk accepts new placement.
  std::string dashboard;  // Optional IPv4:port/boot-id for the process management listener.
};
// remaining_lease_us is the confirmed time left at the primary, including on a replay.
struct CoordinatorHeartbeatReply {
  Result status;                                // Result of the membership update.
  uint64_t session = 0;                         // Granted registration session.
  uint64_t retry_after_us = 0;                  // Suggested retry delay in microseconds.
  uint64_t remaining_lease_us = 0;              // Lease duration remaining in microseconds.
  std::optional<ChunkServerEndpoint> observer;  // Observer endpoint returned for affinity.
  DiskPolicy policy;                            // Current administrative admission policy for this disk.
};
struct LiveDisk {
  std::string node_id;           // Stable owner node.
  std::string disk_id;           // Stable disk identifier.
  ChunkServerEndpoint endpoint;  // Current address of the disk service.
  uint64_t session = 0;          // Registration generation for this binding.
  // Placement eligibility and the remaining lease at the time of the directory query.
  bool accepts_new_groups = true;            // Disk is eligible for new group placement.
  uint64_t remaining_lease_us = UINT64_MAX;  // Remaining validity of this route in microseconds.
  DiskAccess access = DiskAccess::Active;    // Effective operator restriction, independent of reported capacity.
  uint64_t policy_revision = 0;              // Durable generation of the operator policy in this cluster.
};
// Each page reads one snapshot. A full page can be continued after its last disk ID.
struct DiskPage {
  static constexpr size_t kDefaultEntries = 64, kMaxEntries = 1024;
  std::string after_disk_id;         // Exclusive disk-ID cursor, empty for the first page.
  uint64_t limit = kDefaultEntries;  // Maximum entries requested.
  enum class View : uint8_t { Live, WithOffline, Restricted };
  View view = View::Live;  // Live leases, the MS directory, or all durable restrictions including expired disks.
};
// A discovery result is published only after every page has been read.
struct ServiceDirectory {
  uint64_t cluster_id = 0;                       // Immutable physical cluster ID shared by Coordinator, MS and CS.
  std::vector<ChunkServerEndpoint> metaservers;  // Live MS addresses available for discovery.
};
struct ControlServiceReport {
  ChunkServerEndpoint endpoint;  // Advertised business address for a Coordinator or MS instance.
  std::string instance_id;       // Random identity of this running control service.
  uint64_t heartbeat_sn = 0;     // Monotonic sequence of its heartbeat.
  uint64_t interval_seconds = LeasePolicy::kDefaultIntervalSeconds;  // Advertised renewal period in seconds.
  std::string dashboard;  // Optional IPv4:port/boot-id for the process management listener.
};
// The wire role and the SQL/FDB service key are a shared two-byte identifier.
// Keep it stable when changing display names, metrics or command-line options.
inline constexpr char kCoordinatorRole[] = "rs";
struct InventoryPage {
  std::string role;         // Wire role, one of cs, ms or kCoordinatorRole.
  std::string after;        // Exclusive disk ID for CS or IP address for control services; empty starts a scan.
  uint16_t after_port = 0;  // RPC port of the last control service; zero for a disk cursor.
  uint64_t limit = 128;     // Maximum records to return from this cluster and role.
};
struct InventoryEntry {
  std::string node;           // Stable node ID for a disk process; empty for control services.
  std::string disk;           // Stable disk ID; empty for control services.
  ChunkServerEndpoint rpc;    // Advertised business endpoint; may be empty for a superseded disk.
  std::string dashboard;      // Management address and boot ID from the same lease.
  uint64_t remaining_us = 0;  // Remaining database lease at query time; zero means expired or superseded.
  uint64_t seen_us = 0;       // Unix microseconds of the last accepted heartbeat.
  std::string access;         // Administrative disk policy; empty for control services.
  bool accepts = false;       // Whether the disk reported that it can accept new placements.
};
class Membership {
 public:
  virtual ~Membership() = default;
  // Physical cluster pinned by discovery, or zero for standalone membership.
  virtual uint64_t cluster_id() const noexcept { return 0; }
  virtual CoordinatorHeartbeatReply Report(const ChunkServerReport&, uint64_t session) = 0;
  virtual Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t timeout_us = UINT64_MAX) const = 0;
  virtual Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint,
                         uint64_t timeout_us = UINT64_MAX, uint64_t* session = nullptr) const = 0;
};
class CoordinatorService : public Membership {
 public:
  virtual Result Discover(ServiceDirectory&, uint64_t timeout_us = UINT64_MAX) const = 0;
  virtual Result Discover(ServiceDirectory&, control::RetryBudget&) const;
  virtual Result PublishMeta(const ControlServiceReport&) = 0;
};
class MembershipPolicy {
 public:
  static Result Validate(const DiskPolicyRequest&);
  static Result Validate(const DiskPage&);
  static Result Validate(const ControlServiceReport&);
  static bool ValidDashboard(std::string_view);
  static Result Validate(const InventoryPage&);
  static bool ValidEndpoint(const ChunkServerEndpoint&);
  static Result CheckHeartbeat(const ChunkServerReport&, uint64_t previous_sn, uint64_t previous_period,
                               bool previous_accepts_new_groups, std::string_view previous_dashboard);
  static Result Validate(const ChunkServerReport&);
  static bool Conflicts(const ChunkServerReport& incoming, std::string_view disk, const ChunkServerEndpoint& old);
  static Result CheckSession(uint64_t requested, uint64_t current, bool same_endpoint);
  static Result ValidateEndpoints(const std::vector<ChunkServerEndpoint>&);
  static Result ParseEndpoints(std::string_view list, std::vector<ChunkServerEndpoint>& endpoints);
};
}  // namespace kyte::coordinator
