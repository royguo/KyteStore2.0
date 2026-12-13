#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <thread>

#include "../../src/metaserver/blob_rpc.h"
#include "../arguments.h"
#include "client/coordinator_client.h"

namespace kytestore::tools {
static constexpr std::string_view kUsage = R"(admin_tool COMMAND [--coordinator HOST:PORT,...] [options]
  health [--min-writable N]        Probe registered MS endpoints and count placement-eligible disk leases.
  disk --node-id NODE --disk-id ID Resolve the current CS address and registration session.
  inventory --node-id NODE --disk-id ID [--limit 1..128] [--incarnation N --position N --ceiling N]
                                   Read one physical directory page, including on placement-ineligible disks.
  chunk-info|chunk-verify|chunk-repair --node-id NODE --disk-id ID --chunk N
                                   Resolve the live disk and run identity-bound chunk_tools (JSON).
                                   Verify accepts --offset/--length. Repair requires --kind and may take
                                   --first-page/--page-count. All three accept --trace-id.
  topology                         Discover MS endpoints and stream all live disk pages.
  disks [--after DISK] [--limit N] [--restricted 1]  Page through live disks or persistent restrictions.
  disk-policy --disk ID (--ip IP | --node ID) [--mode active|no-allocate|offline]
              [--revision N] [--wait-ms N] [--token-file PATH]  Inspect or change one disk's persistent operator policy.
  metrics --endpoint HOST:PORT     Read OpenMetrics from one registered MS.
  logs --file PATH [--bytes N]     Show the tail of a local service log (up to 1 MiB).
)";
static void Tail(const Arguments& args) {
  args.Only({"--file", "--bytes"});
  const auto bytes = args.Number<unsigned>("--bytes", 65536);
  if (!bytes || bytes > (1U << 20)) throw std::invalid_argument("expected --bytes in 1..1048576");
  std::ifstream file(std::string(args.Required("--file")), std::ios::binary | std::ios::ate);
  if (!file || file.tellg() < 0) throw std::runtime_error("cannot open or seek the log");
  auto n = std::min<std::streamoff>(file.tellg(), bytes);
  file.seekg(-n, std::ios::end);
  std::string tail(static_cast<size_t>(n), '\0');
  if (!file.read(tail.data(), n)) throw std::runtime_error("log changed while reading");
  std::cout << tail;
}
static void Check(const auto& s) {
  if (!s.ok())
    throw std::runtime_error(std::string(kytestore_status_label(static_cast<kytestore_status_t>(s.code))) + " " +
                             s.message);
}
// Bind the physical command to both registered identities. The CS handshake checks them again
// after resolution, including when a different process has taken over the network address.
static int OnDisk(std::string_view cmd, const Arguments& args, kyte::coordinator::CoordinatorClient& coordinator) {
  const auto node = args.Required("--node-id"), disk = args.Required("--disk-id");
  kyte::coordinator::ChunkServerEndpoint endpoint;
  uint64_t session = 0;
  Check(coordinator.Resolve(node, disk, endpoint, UINT64_MAX, &session));
  const std::string address = endpoint.ip + ":" + std::to_string(endpoint.port);
  if (cmd == "disk") {
    std::cout << "disk=" << disk << " node=" << node << " cs=" << (endpoint.port ? address : "-");
    if (endpoint.rdma_port) std::cout << " rdma=" << endpoint.ip << ':' << endpoint.rdma_port;
    std::cout << " session=" << session << '\n';
    return 0;
  }
  const auto path = std::filesystem::read_symlink("/proc/self/exe").parent_path() / "chunk_tools";
  const bool inventory = cmd == "inventory";
  std::vector<std::string> keys{"chunk_tools",
                                inventory ? "disk" : "chunk",
                                inventory ? "inventory" : std::string(cmd.substr(6)),
                                "--rpc",
                                address,
                                "--node-id",
                                std::string(node),
                                "--disk-id",
                                std::string(disk),
                                "--json"};
  if (endpoint.rdma_port) {
    keys.emplace_back("--rdma-port");
    keys.emplace_back(std::to_string(endpoint.rdma_port));
  }
  if (!inventory) {
    keys.emplace_back("--chunk");
    keys.emplace_back(args.Required("--chunk"));
  }
  for (const auto key : {"--kind", "--offset", "--length", "--first-page", "--page-count", "--trace-id", "--limit",
                         "--incarnation", "--position", "--ceiling"})
    if (auto value = args.Get(key); !value.empty()) {
      keys.emplace_back(key);
      keys.emplace_back(value);
    }
  std::vector<char*> argv;
  for (auto& key : keys) argv.push_back(key.data());
  argv.push_back(nullptr);
  execv(path.c_str(), argv.data());
  throw std::system_error(errno, std::generic_category(), path.string());
}
static void ManageDiskPolicy(kyte::coordinator::CoordinatorClient& coordinator, const Arguments& args) {
  using namespace kyte::coordinator;
  DiskPolicyRequest request;
  request.disk_id = args.Required("--disk");
  request.ip = args.Get("--ip");
  request.node_id = args.Get("--node");
  const auto mode = args.Get("--mode");
  const auto desired = DiskPolicy::Parse(mode);
  const uint64_t wait_ms = args.Number<uint64_t>("--wait-ms", 0);
  if ((!mode.empty() && !desired) || (wait_ms && desired == DiskAccess::Active))
    throw std::invalid_argument("expected active, no-allocate or offline; only restrictive modes accept --wait-ms");
  if (!desired && !args.Get("--revision").empty()) throw std::invalid_argument("--revision requires --mode");
  const auto* env = std::getenv("KYTE_COORDINATOR_DISK_ADMIN_TOKEN_FILE");
  Check(DiskPolicy::ReadToken(args.Get("--token-file", env ? env : ""), request.token));
  auto state = coordinator.ManageDisk(request);
  Check(state.status);
  if (desired) {
    request.desired = desired;
    request.expected_revision = args.Number<uint64_t>("--revision", state.policy.revision);
    state = coordinator.ManageDisk(request);
    Check(state.status);
  }
  if (wait_ms) {
    if (state.policy.access == DiskAccess::Active) throw std::invalid_argument("--wait-ms requires a restriction");
    const auto revision = state.policy.revision;
    const auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(std::min<uint64_t>(wait_ms, LeasePolicy::kMaxIntervalSeconds * 2000 + 1000));
    request.desired.reset();
    while (state.retry_after_us) {
      const auto left =
          std::chrono::duration_cast<std::chrono::microseconds>(deadline - std::chrono::steady_clock::now()).count();
      if (left <= 0) throw std::runtime_error("disk policy committed, prior lease has not been confirmed expired");
      std::this_thread::sleep_for(
          std::chrono::microseconds(std::min<uint64_t>({uint64_t(left), state.retry_after_us, 1'000'000})));
      const auto remaining =
          std::chrono::duration_cast<std::chrono::microseconds>(deadline - std::chrono::steady_clock::now()).count();
      if (remaining <= 0) throw std::runtime_error("disk policy committed, wait deadline expired");
      state = coordinator.ManageDisk(request, remaining);
      Check(state.status);
      if (state.policy.revision != revision) throw std::runtime_error("disk policy changed while waiting");
    }
  }
  std::cout << "disk=" << request.disk_id << " mode=" << DiskPolicy::Name(state.policy.access)
            << " revision=" << state.policy.revision << " prior_lease_remaining_us=" << state.retry_after_us << '\n';
}
static int Run(std::string_view cmd, const Arguments& args) {
  using namespace kyte::coordinator;
  if (cmd == "logs") {
    Tail(args);
    return 0;
  }
  if (cmd == "health")
    args.Only({"--min-writable"});
  else if (cmd == "disk")
    args.Only({"--node-id", "--disk-id"});
  else if (cmd == "inventory")
    args.Only({"--node-id", "--disk-id", "--limit", "--incarnation", "--position", "--ceiling"});
  else if (cmd == "chunk-info")
    args.Only({"--node-id", "--disk-id", "--chunk", "--trace-id"});
  else if (cmd == "chunk-verify")
    args.Only({"--node-id", "--disk-id", "--chunk", "--trace-id", "--offset", "--length"});
  else if (cmd == "chunk-repair")
    args.Only({"--node-id", "--disk-id", "--chunk", "--trace-id", "--kind", "--first-page", "--page-count"});
  else if (cmd == "topology")
    args.Only({});
  else if (cmd == "disks")
    args.Only({"--limit", "--after", "--restricted"});
  else if (cmd == "disk-policy")
    args.Only({"--disk", "--ip", "--node", "--mode", "--revision", "--token-file", "--wait-ms"});
  else if (cmd == "metrics")
    args.Only({"--endpoint"});
  else
    throw std::invalid_argument("unknown command");
  std::vector<ChunkServerEndpoint> seeds;
  if (!MembershipPolicy::ParseEndpoints(args.Coordinators(), seeds).ok())
    throw std::invalid_argument("invalid Coordinator seeds");
  CoordinatorClient coordinator(seeds);
  if (cmd == "disk" || cmd == "inventory" || cmd.starts_with("chunk-")) return OnDisk(cmd, args, coordinator);
  size_t writable = 0, total = 0, responsive = 0, registered = 0;
  if (cmd == "disk-policy") {
    ManageDiskPolicy(coordinator, args);
    return 0;
  }
  if (cmd != "disks") {
    ServiceDirectory view;
    Check(coordinator.Discover(view));
    if (cmd == "metrics") {
      std::vector<ChunkServerEndpoint> target;
      if (!MembershipPolicy::ParseEndpoints(args.Required("--endpoint"), target).ok() || target.size() != 1)
        throw std::invalid_argument("expected one MS endpoint");
      const auto& ep = target.front();
      if (std::none_of(view.metaservers.begin(), view.metaservers.end(),
                       [&](const auto& x) { return x.ip == ep.ip && x.port == ep.port; }))
        throw std::runtime_error("MS endpoint is absent from the live directory");
      std::string output;
      Check(kyte::meta::BlobRpc::ReadWorkMetrics(view.cluster_id, ep, output));
      std::cout << output;
      return 0;
    }
    std::cout << "cluster_id=" << view.cluster_id << '\n';
    for (const auto& s : seeds) std::cout << "coordinator_seed=" << s.ip << ':' << s.port << '\n';
    registered = view.metaservers.size();
    for (const auto& m : view.metaservers) {
      std::cout << "ms=" << m.ip << ':' << m.port;
      if (cmd == "health") {
        std::string metrics;
        const auto s = kyte::meta::BlobRpc::ReadWorkMetrics(view.cluster_id, m, metrics);
        const bool reached = s.ok() && metrics.ends_with("# EOF\n");
        responsive += reached;
        std::cout << " metrics=" << (reached ? "ok" : "unavailable");
        if (!reached) std::cout << " detail=" << s.message;
      }
      std::cout << '\n';
    }
  }
  DiskPage page{std::string(args.Get("--after")), args.Number<uint64_t>("--limit", DiskPage::kDefaultEntries)};
  const auto restricted = args.Number<unsigned>("--restricted", 0);
  if (restricted > 1) throw std::invalid_argument("--restricted must be 0 or 1");
  if (restricted) page.view = DiskPage::View::Restricted;
  if (!MembershipPolicy::Validate(page).ok()) throw std::invalid_argument("invalid disk cursor or limit");
  for (;;) {
    std::vector<LiveDisk> disks;
    Check(coordinator.ListDisks(page, disks));
    for (const auto& d : disks) {
      ++total;
      writable += d.accepts_new_groups;
      if (cmd == "health") continue;
      std::cout << "disk=" << d.disk_id << " node=" << d.node_id << " cs=";
      if (d.endpoint.port)
        std::cout << d.endpoint.ip << ':' << d.endpoint.port;
      else
        std::cout << '-';
      if (d.endpoint.rdma_port) std::cout << " rdma=" << d.endpoint.ip << ':' << d.endpoint.rdma_port;
      std::cout << " session=" << d.session << " placement=" << unsigned(d.accepts_new_groups)
                << " access=" << DiskPolicy::Name(d.access) << " lease_us=" << d.remaining_lease_us << '\n';
    }
    if (disks.size() < page.limit) break;
    if (disks.back().disk_id <= page.after_disk_id) throw std::runtime_error("nonadvancing disk cursor");
    page.after_disk_id = disks.back().disk_id;
    if (cmd == "disks") {
      std::cout << "after=" << page.after_disk_id << '\n';
      break;
    }
  }
  if (cmd == "health") {
    const bool ok = responsive && responsive == registered && writable >= args.Number<unsigned>("--min-writable", 1);
    std::cout << "health=" << (ok ? "ok" : "degraded") << " responsive_ms=" << responsive
              << " registered_ms=" << registered << " disk_leases=" << total << " writable_disks=" << writable << '\n';
    return ok ? 0 : 4;
  }
  return 0;
}
}  // namespace kytestore::tools
int main(int argc, char** argv) try {
  using namespace kytestore::tools;
  if (argc < 2 || std::string_view(argv[1]) == "--help") {
    std::cout << kUsage;
    return argc < 2 ? 2 : 0;
  }
  return Run(argv[1], Arguments(argc, argv));
} catch (const std::invalid_argument& e) {
  std::cerr << e.what() << '\n';
  return 2;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
