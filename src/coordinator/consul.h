#pragma once
#include "coordinator/membership.h"

namespace kyte::coordinator {
// Optional publication of a ready Coordinator to a Consul agent. The agent probes the advertised RPC socket.
struct ConsulRegistration {
  std::string url;                // Agent HTTP(S) origin. Empty disables all registry traffic.
  std::string service_name;       // DNS label shared by the cluster. Empty derives kytestore-coordinator-<cluster-id>.
  std::string advertise_address;  // Reachable IPv4 address. Empty uses the Coordinator listen address.
  std::string token_file;         // Optional file containing the Consul ACL token.
  std::string ca_file;            // Optional CA bundle for HTTPS. Empty uses the host trust store.
  uint32_t refresh_seconds = 30;  // Seconds between registrations, including outage retries.
  std::string ServiceName(uint64_t cluster_id) const {
    return service_name.empty() ? "kytestore-coordinator-" + std::to_string(cluster_id) : service_name;
  }
  Result Validate(const std::string& listen_address) const;
  Result Update(uint64_t cluster_id, const std::string& listen_address, uint16_t bound_port, bool deregister) const;
};
}  // namespace kyte::coordinator
