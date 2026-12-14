#include "catalog.h"

#include <curl/curl.h>

#include <cstdio>

#include "protocol/control_socket.h"
#include "protocol/coordinator_rpc.h"

namespace kyte::admin {
using namespace std::chrono;
using coordinator::CoordinatorWire;
using std::runtime_error;

std::string Timestamp(Time at) {
  auto seconds_at = floor<seconds>(at);
  time_t time = Clock::to_time_t(seconds_at);
  std::tm utc{};
  gmtime_r(&time, &utc);
  char text[48];
  auto n = strftime(text, sizeof(text), "%Y-%m-%dT%H:%M:%S", &utc);
  snprintf(text + n, sizeof(text) - n, ".%06uZ",
           static_cast<unsigned>(duration_cast<microseconds>(at - seconds_at).count()));
  return text;
}
static Time ReadTime(std::string text) {
  std::tm utc{};
  auto tail = strptime(text.c_str(), "%Y-%m-%dT%H:%M:%S", &utc);
  if (!tail) throw runtime_error("invalid catalog timestamp");
  std::string_view fraction(tail);
  if (!fraction.ends_with('Z')) throw runtime_error("expected UTC timestamp");
  fraction.remove_suffix(1);
  uint64_t ns = 0;
  if (!fraction.empty()) {
    if (!fraction.starts_with('.') || fraction.size() > 10 ||
        !kytestore::SystemUtil::ParseUnsigned(fraction.substr(1), ns))
      throw runtime_error("invalid catalog time fraction");
    for (size_t i = fraction.size(); i < 10; ++i) ns *= 10;
  }
  auto sec = timegm(&utc);
  if (sec < 0 || sec >= duration_cast<seconds>(Time::max().time_since_epoch()).count())
    throw runtime_error("invalid time range");
  return Clock::from_time_t(sec) + duration_cast<Clock::duration>(nanoseconds(ns));
}
std::string RoleName(std::string_view role) {
  if (role == "coordinator") return "Coordinator";
  if (role == "ms") return "MetaServer";
  if (role == "cs") return "ChunkServer";
  return "";
}
bool Target::SameOwner(const Target* current, Time now) const {
  return current && !route.empty() && current->route == route && current->node == node && current->expires > now;
}
json::object Target::Json(bool persisted) const {
  json::object obj{{"role", persisted && role == "coordinator" ? coordinator::kCoordinatorRole : role},
                   {"expires", Timestamp(expires)},
                   {"seen", Timestamp(seen)},
                   {"accepts", accepts}};
  if (!node.empty()) obj["node"] = node;
  if (!disk.empty()) obj["disk"] = disk;
  if (!rpc.empty()) obj["rpc"] = rpc;
  if (!rdma.empty()) obj["rdma"] = rdma;
  if (!route.empty()) obj["route"] = route;
  if (!policy.empty()) obj["policy"] = policy;
  return obj;
}
void Catalog::Add(Target target) {
  if (!index.emplace(target.Key(), targets.size()).second) throw runtime_error("repeated inventory cursor");
  targets.push_back(std::move(target));
}
const Target* Catalog::Find(const std::string& key) const {
  auto i = index.find(key);
  return i == index.end() ? nullptr : &targets[i->second];
}
Millis Catalog::Delay(Time now, Millis interval) const {
  for (auto& t : targets)
    if (t.expires > at) interval = std::min(interval, duration_cast<Millis>((t.expires - now) / 2));
  return std::max(250ms, interval);
}
json::object Catalog::Json(json::array rows) const {
  return {{"cluster", cluster}, {"at", Timestamp(at)}, {"targets", std::move(rows)}};
}
std::string Catalog::Serialize() const {
  json::array rows;
  rows.reserve(targets.size());
  for (auto& t : targets) rows.emplace_back(t.Json(true));
  return json::serialize(Json(std::move(rows)));
}
Catalog Catalog::Restore(std::string_view snapshot, std::string_view cluster) {
  auto doc = json::parse(snapshot);
  auto& obj = doc.as_object();
  uint64_t id;
  if (!kytestore::SystemUtil::ParseCanonicalUnsigned(cluster, id) || !id || obj.at("cluster").as_string() != cluster)
    throw runtime_error("invalid saved cluster identity");
  Catalog cat;
  cat.cluster = cluster;
  cat.at = ReadTime(json::value_to<std::string>(obj.at("at")));
  for (auto& row : obj.at("targets").as_array()) {
    auto get = [&](const char* k) {
      auto v = row.as_object().if_contains(k);
      return v ? json::value_to<std::string>(*v) : "";
    };
    auto role = get("role");
    if (role == coordinator::kCoordinatorRole) role = "coordinator";
    if (RoleName(role).empty()) throw runtime_error("invalid saved role");
    cat.Add({role, get("node"), get("disk"), get("rpc"), get("rdma"), get("route"), ReadTime(get("expires")),
             ReadTime(get("seen")), get("policy"), row.as_object().at("accepts").as_bool()});
  }
  return cat;
}

static void Check(const kytestore::client::Result& status) {
  if (!status.ok()) throw runtime_error(status.message);
}
// The connection owns a single page. Bound connect, header and all rows by
// one deadline so a partially responsive seed cannot stall the whole walk.
static bool FetchPage(const std::string& seed, CoordinatorWire::Request& req, Catalog& cat) {
  CoordinatorWire::Frame frame;
  Check(CoordinatorWire::Encode(req, frame));
  auto start = Clock::now();
  v2::local::IoDeadline deadline(3000000);
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> conn(curl_easy_init(), curl_easy_cleanup);
  if (!conn) throw runtime_error("cannot create inventory connection");
  curl_easy_setopt(conn.get(), CURLOPT_CONNECT_ONLY, 1L);
  curl_easy_setopt(conn.get(), CURLOPT_URL, ("http://" + seed).c_str());
  curl_easy_setopt(conn.get(), CURLOPT_PROXY, "");
  curl_easy_setopt(conn.get(), CURLOPT_NOSIGNAL, 1L);
  curl_easy_setopt(conn.get(), CURLOPT_TIMEOUT_MS, 3000L);
  curl_socket_t fd;
  if (curl_easy_perform(conn.get()) != CURLE_OK ||
      curl_easy_getinfo(conn.get(), CURLINFO_ACTIVESOCKET, &fd) != CURLE_OK ||
      !protocol::ControlSocket::Transfer(fd, frame, true, deadline) ||
      !protocol::ControlSocket::Transfer(fd, frame, false, deadline))
    throw runtime_error("Coordinator request failed");
  size_t count;
  auto& page = req.inventory;
  Check(CoordinatorWire::DecodeInventoryReply(frame, req.cluster_id, page.limit, count));
  for (size_t i = 0; i < count; ++i) {
    if (!protocol::ControlSocket::Transfer(fd, frame, false, deadline))
      throw runtime_error("incomplete inventory page");
    coordinator::InventoryEntry e;
    Check(CoordinatorWire::Decode(frame, page.role, e));
    if (e.seen_us > static_cast<uint64_t>(duration_cast<microseconds>(Time::max().time_since_epoch()).count()))
      throw runtime_error("heartbeat timestamp too large");
    auto addr = [&](uint16_t port) { return port ? e.rpc.ip + ":" + std::to_string(port) : ""; };
    cat.Add({page.role == coordinator::kCoordinatorRole ? "coordinator" : page.role, e.node, e.disk, addr(e.rpc.port),
             addr(e.rpc.rdma_port), e.dashboard, start + microseconds(e.remaining_us), Time(microseconds(e.seen_us)),
             e.access, e.accepts});
    page.after = page.role == "cs" ? e.disk : e.rpc.ip;
    page.after_port = page.role == "cs" ? 0 : e.rpc.port;
  }
  return count == page.limit;
}
Catalog Catalog::Discover(const std::string& seed, const std::string& scope, const std::atomic<bool>& stopping) {
  Catalog cat;
  CoordinatorWire::Request req{};
  req.op = CoordinatorWire::Request::Inventory;
  if (!scope.empty() && !kytestore::SystemUtil::ParseUnsigned(scope, req.cluster_id))
    throw runtime_error("invalid cluster ID");
  // Start over on failover. No partial role or page from one seed can be
  // published alongside a different seed's view.
  for (const char* role : {coordinator::kCoordinatorRole, "ms", "cs"}) {
    req.inventory = {};
    req.inventory.role = role;
    do {
      if (stopping) throw runtime_error("stopping");
    } while (FetchPage(seed, req, cat));
  }
  cat.at = Clock::now();
  cat.cluster = std::to_string(req.cluster_id);
  return cat;
}
}  // namespace kyte::admin
