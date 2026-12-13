#pragma once
#include "common/crc32c.h"
#include "coordinator/membership.h"
#include "metastore/fdb/database.h"

namespace kyte::metastore::fdb {
// The key owns the role and identity. Disk ownership survives the retirement of its endpoint.
struct RegistryRecord {
  std::string owner;                       // Disk's node ID or control endpoint's process instance ID.
  coordinator::ChunkServerEndpoint route;  // Last advertised address. An empty route is a retired disk binding.
  std::string dashboard;                   // Optional diagnostic endpoint and boot identity.
  uint64_t session = 0;                    // Monotonic registration token. Zero is a retired disk or control endpoint.
  uint64_t heartbeat = 0;                  // Last accepted request sequence for this registration.
  uint64_t period = 0;                     // Advertised heartbeat period in seconds.
  uint64_t expiry = 0;                     // Lease end on the shared catalog clock in microseconds.
  uint64_t fence = 0;                      // End of the last lease issued before an operator isolation decision.
  coordinator::DiskPolicy policy;          // Durable admission mode and revision, belonging to the disk ID.
  bool accepts = true;                     // Whether the disk advertises capacity for new Groups.

  std::string Encode(std::string_view key) const;
  static RegistryRecord Decode(std::string_view key, std::string_view bytes);

 private:
  static void String(std::string& bytes, std::string_view s) {
    bytes += Database::Number(s.size());
    bytes += s;
  }
};
inline std::string RegistryRecord::Encode(std::string_view key) const {
  std::string out(1, 2);
  String(out, owner);
  String(out, route.ip);
  String(out, dashboard);
  for (auto n : {uint64_t(route.port), uint64_t(route.rdma_port), session, heartbeat, period, expiry, fence,
                 uint64_t(policy.access), policy.revision, uint64_t(accepts)})
    out += Database::Number(n);
  using kyte::v2::local::ExtendCrc32c;
  return out + Database::Number(ExtendCrc32c(ExtendCrc32c(0, key), out));
}
inline RegistryRecord RegistryRecord::Decode(std::string_view key, std::string_view bytes) {
  using kyte::v2::local::ExtendCrc32c;
  auto corrupt = [] { throw Failure{{Code::kCorruption, "invalid FDB directory record"}}; };
  if (bytes.size() < 9 || bytes.front() != 2 ||
      Database::DecodeNumber(bytes.substr(bytes.size() - 8)) !=
          ExtendCrc32c(ExtendCrc32c(0, key), bytes.substr(0, bytes.size() - 8)))
    corrupt();
  bytes.remove_suffix(8);
  bytes.remove_prefix(1);
  auto number = [&] {
    if (bytes.size() < 8) corrupt();
    auto n = Database::DecodeNumber(bytes.substr(0, 8));
    bytes.remove_prefix(8);
    return n;
  };
  auto string = [&] {
    auto n = number();
    if (n > bytes.size()) corrupt();
    std::string s(bytes.substr(0, n));
    bytes.remove_prefix(n);
    return s;
  };
  RegistryRecord row;
  row.owner = string();
  row.route.ip = string();
  row.dashboard = string();
  auto port = number(), rdma = number();
  row.session = number();
  row.heartbeat = number();
  row.period = number();
  row.expiry = number();
  row.fence = number();
  auto mode = number();
  row.policy.revision = number();
  auto yes = number();
  if (row.owner.empty() || !row.period || row.period > coordinator::LeasePolicy::kMaxIntervalSeconds ||
      row.expiry < coordinator::LeasePolicy::LeaseMicros(row.period) || port > UINT16_MAX || rdma > UINT16_MAX ||
      mode > unsigned(coordinator::DiskAccess::Offline) || yes > 1 || !bytes.empty())
    corrupt();
  row.route.port = port;
  row.route.rdma_port = rdma;
  row.policy.access = static_cast<coordinator::DiskAccess>(mode);
  row.accepts = yes;
  return row;
}
}  // namespace kyte::metastore::fdb
