#include <algorithm>
#include <cassert>

#include "coordinator/registration.h"
#include "metaserver/registration.h"

namespace kytestore::tests::control_plane_config {
using namespace kytestore::config;

static const Setting& Find(const Snapshot& rows, std::string_view key) {
  const auto it = std::find_if(rows.begin(), rows.end(), [&](const auto& r) { return r.name == key; });
  assert(it != rows.end());
  return *it;
}

static void Coordinator() {
  for (bool explicit_name : {false, true}) {
    kyte::v2::CoordinatorOptions options;
    Registry registry;
    kyte::coordinator::RegisterOptions(registry, options);
    Values file{{"cluster-id", "3"}, {"listen", "127.0.0.1"}, {"discovery-ca-file", "/private/ca"}};
    Values flags{{"listen", "192.0.2.4"}, {"port", "0"}, {"discovery-token-file", "/private/consul"}};
    if (explicit_name) {
      flags["discovery-service-name"] = "custom-co";
      flags["advertise-address"] = "192.0.2.5";
    }
    auto env = [](const auto& key) -> std::optional<std::string> {
      if (key == "KYTE_COORDINATOR_CLUSTER_ID") return "74";
      if (key == "KYTE_COORDINATOR_DISK_ADMIN_TOKEN_FILE") return "/private/admin";
      return {};
    };
    assert(registry.Resolve(file, flags, env).empty());
    const auto rows = registry.Rows();
    assert(options.cluster_id == 74 && options.port == 0 && options.disk_admin_token_file == "/private/admin");
    assert(Find(rows, "cluster-id").source == "environment");
    const auto& address = Find(rows, "advertise-address");
    assert(address.value == (explicit_name ? "192.0.2.5" : "192.0.2.4"));
    assert(address.source == (explicit_name ? "command-line" : "derived"));
    assert(Find(rows, "discovery-service-name").value == (explicit_name ? "custom-co" : "kytestore-coordinator-74"));
    for (auto name : {"disk-admin-token-file", "discovery-token-file", "discovery-ca-file"}) {
      const auto& row = Find(rows, name);
      assert(row.sensitive && row.value == "configured (redacted)" && row.requested == row.value);
    }
    for (auto action : {Action::Dump, Action::Json, Action::Generate, Action::Help})
      assert(Report(action, rows).find("/private/") == std::string::npos);
    assert(!registry.Resolve().empty());
  }
  for (auto bad : {Values{}, Values{{"cluster-id", "0"}}, Values{{"cluster-id", "1"}, {"workers", "129"}},
                   Values{{"cluster-id", "1"}, {"discovery-refresh-seconds", "0"}}}) {
    kyte::v2::CoordinatorOptions options;
    Registry registry;
    kyte::coordinator::RegisterOptions(registry, options);
    assert(!registry.Resolve(bad, {}, {}).empty());
  }
}

static void MetaServer() {
  kyte::v2::MetaServerNetworkOptions network;
  kyte::meta::ServiceOptions service;
  std::string seeds;
  Registry registry;
  kyte::meta::RegisterOptions(registry, network, service, seeds);
  Values file{{"coordinator-endpoints", "192.0.2.1:9700"},
              {"physical-max-inflight", "16"},
              {"physical-claim-workers", "8"},
              {"session-lease-ms", "3000"},
              {"writer-group-disk-reuse", "false"}};
  const auto largest = UINT64_MAX / 1000;
  Values flags{{"listen", "192.0.2.2"},
               {"physical-workers", "4"},
               {"missing-chunk-grace-ms", std::to_string(largest)},
               {"placement-refresh-ms", "1"},
               {"read-map-cache-bytes", "0"}};
  assert(registry.Resolve(file, flags, {}).empty());
  assert(seeds == "192.0.2.1:9700" && !service.grant_placement.reuse_disks && !service.read_map_cache_bytes);
  assert(service.session_lease_us == 3000000 && service.placement_refresh_us == 1000);
  assert(service.missing_chunk_grace_us == largest * 1000);
  const auto rows = registry.Rows();
  assert(Find(rows, "advertise-address").value == "192.0.2.2");
  assert(Find(rows, "session-lease-ms").unit == "ms" && Find(rows, "session-lease-ms").value == "3000");
  const auto& workers = Find(rows, "physical-claim-workers");
  assert(workers.requested == "8" && workers.value == "4" && workers.reason == "physical-max-inflight");
  assert(service.ClaimWorkers() == 4 && Find(rows, "physical-max-inflight").source == "command-line");

  // Apply bad values to fresh instances. An invalid override must never fall through to a valid file value.
  for (auto bad :
       {Values{{"physical-workers", "1"}, {"physical-max-inflight", "2"}}, Values{{"session-lease-ms", "2999"}},
        Values{{"missing-chunk-grace-ms", std::to_string(largest + 1)}}, Values{{"writer-group-disk-reuse", "maybe"}},
        Values{{"coordinator-endpoints", ""}}, Values{{"placement-candidates-per-slot", "1"}}}) {
    kyte::v2::MetaServerNetworkOptions candidate;
    kyte::meta::ServiceOptions settings;
    std::string address;
    Registry check;
    kyte::meta::RegisterOptions(check, candidate, settings, address);
    assert(!check.Resolve(file, bad, {}).empty());
  }
}

int Entry(int, char**) {
  Coordinator();
  MetaServer();
  return 0;
}
}  // namespace kytestore::tests::control_plane_config
