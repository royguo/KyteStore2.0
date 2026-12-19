#pragma once
#include "coordinator/coordinator.h"
#include "kytestore/config/registry.h"
namespace kyte::coordinator {
inline void RegisterOptions(kytestore::config::Registry& r, v2::CoordinatorOptions& o) {
  auto& d = o.discovery;
  r.Bind("cluster-id", o.cluster_id, "membership", "Physical cluster identifier")
      .Required()
      .Range(1, UINT64_MAX)
      .Env("KYTE_COORDINATOR_CLUSTER_ID");
  r.Bind("disk-admin-token-file", o.disk_admin_token_file, "membership", "Credential for disk policy changes")
      .Sensitive()
      .Env("KYTE_COORDINATOR_DISK_ADMIN_TOKEN_FILE");
  r.Bind("listen", o.listen_address, "network", "RPC listener IPv4 address");
  r.Bind("port", o.port, "network", "RPC port, zero binds an available port").Range(0, UINT16_MAX);
  r.Bind("workers", o.workers, "network", "Control RPC workers").Range(1, o.kMaxWorkers);
  r.Bind("advertise-address", d.advertise_address, "discovery", "Published Coordinator address")
      .DependsOn({"listen"})
      .Effective(
          [&o] { return o.discovery.advertise_address.empty() ? o.listen_address : o.discovery.advertise_address; },
          "listen");
  r.Bind("discovery-consul-url", d.url, "discovery", "Consul HTTP origin for service registration");
  r.Bind("discovery-service-name", d.service_name, "discovery", "Name of the service in Consul")
      .DependsOn({"cluster-id"})
      .Effective([&o] { return o.discovery.ServiceName(o.cluster_id); }, "cluster-id");
  r.Bind("discovery-token-file", d.token_file, "discovery", "Consul credential file").Sensitive();
  r.Bind("discovery-ca-file", d.ca_file, "discovery", "Consul CA file").Sensitive();
  r.Bind("discovery-refresh-seconds", d.refresh_seconds, "discovery", "Consul publication refresh period")
      .Range(1, 86400)
      .Unit("s");
}
}  // namespace kyte::coordinator
