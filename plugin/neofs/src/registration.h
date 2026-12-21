#pragma once
#include <arpa/inet.h>

#include "kytestore/config/registry.h"
#include "resources.h"

namespace neofs::registration {
using kytestore::config::Registry;
inline void Address(Registry& r, const char* key, uint32_t& address, const char* help) {
  r.Custom(
       key, "network", help,
       [&address] {
         char text[INET_ADDRSTRLEN]{};
         in_addr ip{htonl(address)};
         return std::string(inet_ntop(AF_INET, &ip, text, sizeof(text)));
       },
       [&address](std::string_view s) -> std::string {
         in_addr ip{};
         if (s.find('\0') != s.npos || inet_pton(AF_INET, std::string(s).c_str(), &ip) != 1)
           return "invalid IPv4 address";
         address = ntohl(ip.s_addr);
         return {};
       })
      .Type("IPv4");
}

// Both the client and NM report the actual output of SizeResources. Keep the
// requested budget intact so a cgroup cap is visible to operators.
inline void Common(Registry& r, Options& o, const Resources& plan, bool server = false) {
  r.Bind("coordinator", o.coordinator_endpoints, "network", "Coordinator seed list.").Required();
  r.Bind("namespace", o.namespace_id, "filesystem", "Filesystem namespace ID.").Range(1, UINT16_MAX);
  Address(r, "ip", o.ipv4, "Peer bind and advertised IPv4 address.");
  r.Bind("port", o.port, "network", "Peer port. Zero requests an ephemeral port.");
  r.Bind("cpus", o.resources.cpu_cores, "resources", "CPU budget in logical cores.")
      .Required()
      .Range(1, UINT32_MAX)
      .Effective([&plan] { return std::to_string(plan.cores); }, "available CPU cores");
  r.Custom(
       "memory-mib", "resources", "Managed memory budget.",
       [&o] { return std::to_string(o.resources.memory_bytes / kMiB); },
       [&o](std::string_view v) -> std::string {
         uint32_t n;
         if (!kytestore::config::Parse(v, n) || !n) return "invalid memory budget";
         o.resources.memory_bytes = n * kMiB;
         return {};
       })
      .Type("integer")
      .Required()
      .Unit("MiB")
      .Range(1, UINT32_MAX)
      .Effective([&plan] { return std::to_string(plan.bytes / kMiB); }, "available memory");
  auto connection = [&](const char* name, uint32_t sdk::ConnectionSettings::*field, const char* text) {
    r.Bind(name, o.connections.*field, "connections", text)
        .Range(1, UINT32_MAX)
        .Default("auto")
        .DependsOn({"cpus", "memory-mib"})
        .Effective([&plan, field] { return std::to_string(plan.connections.*field); }, "resource budget");
  };
  if (!server)
    connection("peer-workers", &sdk::ConnectionSettings::peer_workers,
               "Maximum concurrent inbound Peer handlers on Blob IO workers.");
  connection("connections-per-peer", &sdk::ConnectionSettings::per_peer, "Connections to one peer.");
  connection("peer-max-outbound", &sdk::ConnectionSettings::max_outbound, "Outgoing peer connection limit.");
  connection("peer-max-inbound", &sdk::ConnectionSettings::max_inbound, "Incoming peer connection limit.");
  if (server) {
    connection("max-inflight-rpcs", &sdk::ConnectionSettings::blob_max_inflight_rpcs, "Maximum physical Blob RPCs.");
    return;
  }
  connection("blob-io-threads", &sdk::ConnectionSettings::blob_io_threads, "Blob network threads.");
  connection("blob-max-inflight-rpcs", &sdk::ConnectionSettings::blob_max_inflight_rpcs, "Maximum physical Blob RPCs.");
  connection("blob-connections-per-disk", &sdk::ConnectionSettings::blob_connections_per_disk,
             "Blob streams per disk.");
}
}  // namespace neofs::registration
