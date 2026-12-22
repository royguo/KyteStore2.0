#pragma once

#include <algorithm>

#include "kytestore/c/peer.h"
#include "registry.h"

namespace kytestore::config {
// Admission ceiling, never a preallocation. Parked network exchanges
// consume stacks and may each carry a multi-MiB frame. This window must
// remain independent of the physical CS slots needed by those handlers.
inline uint32_t CooperativePeerLimit(uint32_t threads, uint64_t memory, uint32_t inbound) {
  return std::max<uint64_t>(1, std::min<uint64_t>({uint64_t{threads} * 8, memory >> 24, 32, inbound ? inbound : 4096}));
}

// Keep plugin diagnostics and the SDK's connection pool on one sizing policy.
// This function only fills defaults. Runtime validates the resulting limits.
inline kytestore_peer_options_t ResolvePeer(kytestore_peer_options_t o, bool background) {
  if (!o.lease_ms) o.lease_ms = 9000;
  if (!o.timeout_ms) o.timeout_ms = 1000;
  if (!o.idle_ms) o.idle_ms = 30000;
  if (!o.route_cache_ms) o.route_cache_ms = background ? 2 * (o.lease_ms / 3) : 1000;
  o.route_cache_ms = std::min(o.route_cache_ms, o.lease_ms);
  if (!o.max_outbound) o.max_outbound = 32;
  if (!o.max_per_peer) o.max_per_peer = std::min<uint32_t>(2, o.max_outbound);
  if (!o.max_inbound) o.max_inbound = 64;
  if (!o.workers) o.workers = std::min<uint32_t>(4, o.max_inbound);
  if (!o.max_message_bytes) o.max_message_bytes = KYTESTORE_PEER_DEFAULT_MESSAGE_BYTES;
  return o;
}

inline void RegisterPeer(Registry& r, const kytestore_peer_options_t& input, bool background) {
  auto resolved = ResolvePeer(input, background);
  auto ipv4 = [](uint32_t ip) {
    return std::to_string(ip >> 24) + "." + std::to_string((ip >> 16) & 255) + "." + std::to_string((ip >> 8) & 255) +
           "." + std::to_string(ip & 255);
  };
  r.Observe("peer-advertise-ip", ipv4(input.advertise_ipv4), ipv4(0), "peer", "Advertised IPv4 address.").Required();
  r.Observe("peer-bind-ip", ipv4(input.bind_ipv4), ipv4(0), "peer", "Local IPv4 bind address.");
  r.Observe("peer-port", input.port, uint16_t{0}, "peer", "Local TCP port. Zero requests an ephemeral port.");
  r.Observe("peer-read-only", bool(input.read_only), false, "peer", "Register a shared reader.");
  auto add = [&](const char* name, uint32_t kytestore_peer_options_t::*field, const char* help) -> Registry::Field& {
    auto& row = r.Observe(name, input.*field, 0u, "peer", help);
    auto value = std::to_string(resolved.*field);
    row.Default("auto").Effective([value] { return value; }, "peer connection policy");
    return row;
  };
  add("peer-lease-ms", &kytestore_peer_options_t::lease_ms, "Coordinator membership lifetime.").Unit("ms");
  add("peer-idle-ms", &kytestore_peer_options_t::idle_ms, "Socket retention when idle.").Unit("ms");
  add("peer-timeout-ms", &kytestore_peer_options_t::timeout_ms, "End-to-end peer request budget.").Unit("ms");
  add("peer-route-cache-ms", &kytestore_peer_options_t::route_cache_ms,
      "Reuse interval for routes bounded by membership lifetime.")
      .Unit("ms")
      .DependsOn({"peer-lease-ms"});
  add("peer-max-outbound", &kytestore_peer_options_t::max_outbound, "Pooled connections across all peers.");
  add("peer-max-per-peer", &kytestore_peer_options_t::max_per_peer, "Concurrent connections to one peer.")
      .DependsOn({"peer-max-outbound"});
  add("peer-max-inbound", &kytestore_peer_options_t::max_inbound, "Admitted sockets including idle connections.");
  add("peer-workers", &kytestore_peer_options_t::workers, "Concurrent inbound handlers.")
      .DependsOn({"peer-max-inbound"});
  add("peer-max-message-bytes", &kytestore_peer_options_t::max_message_bytes, "Maximum request or response length.")
      .Unit("bytes");
}
}  // namespace kytestore::config
