#include <fstream>

#include "../../plugin/common/neofs_inspection.h"
#include "api.h"

namespace kyte::admin {
// Consult the same local file as Prometheus. Changes to plugin-targets
// take effect without restarting AdminServer or trusting a scrape label.
static std::string Registered(const Path& state, const std::string& endpoint) {
  if (endpoint.empty() || endpoint.size() > 128) throw HttpError(400, "Invalid NM target");
  std::ifstream file;
  if (!state.empty()) file.open(PluginFile(state, Plugin::NeoFS), std::ios::binary);
  std::string body(128 << 10, 0);
  if (!file || file.read(body.data(), body.size()) || !file.eof())
    throw HttpError(503, "Cannot read NeoFS monitoring targets");
  body.resize(file.gcount());
  boost::system::error_code ec;
  auto groups = json::parse(body, ec);
  if (ec || !groups.is_array()) throw HttpError(503, "Invalid NeoFS monitoring targets");
  for (const auto& group : groups.as_array()) {
    const auto* targets = group.is_object() ? group.as_object().if_contains("targets") : nullptr;
    if (!targets || !targets->is_array()) continue;
    for (const auto& target : targets->as_array()) {
      if (!target.is_string() || target.as_string() != endpoint) continue;
      try {
        if (ManagementAddress(endpoint) == endpoint) return endpoint;
      } catch (const std::runtime_error&) {
        throw HttpError(503, "Invalid NeoFS monitoring address");
      }
    }
  }
  throw HttpError(409, "NM target is no longer registered. Refresh monitoring.");
}

// Read a bounded matrix for one filesystem. No arbitrary PromQL, label
// selectors or client timestamps cross the console's monitoring boundary.
Response Api::NeoFSHistory(const Query& args) {
  uint64_t cluster = 0, fs = 0;
  uint16_t ns = 0;
  uint32_t window = 0;
  auto field = [&](const char* name, auto& n) {
    auto it = args.find(name);
    return it != args.end() && neofs::inspection::Number(it->second, n) && n;
  };
  static constexpr uint32_t windows[] = {300, 900, 3600, 21600, 86400, 604800};
  if (args.size() != 4 || !field("cluster", cluster) || !field("ns", ns) || !field("filesystem", fs) ||
      !field("window", window) || std::find(std::begin(windows), std::end(windows), window) == std::end(windows))
    throw HttpError(400, "Invalid NeoFS history selection");
  const auto end = std::chrono::duration_cast<std::chrono::seconds>(Clock::now().time_since_epoch()).count();
  const auto step = (window + 119) / 120;
  const auto labels = "job=\"kytestore-neofs\",kyte_plugin=\"neofs\"";
  const std::string query =
      "{__name__=~\"kytestore_neofs_(space_complete|space_fence|user_bytes|physical_bytes|gc_backlog_bytes|"
      "nm_gc_completed_bytes_total)\",cluster_id=\"" +
      std::to_string(cluster) + "\",namespace_id=\"" + std::to_string(ns) + "\",filesystem_id=\"" + std::to_string(fs) +
      "\"," + labels + "} and on(instance) (up{" + labels + "} == 1)";
  auto url = "http://" + Loopback(console_.Settings().prom_port) +
             "/api/v1/query_range?start=" + std::to_string(end - window) + "&end=" + std::to_string(end) +
             "&step=" + std::to_string(step) + "&query=" + Escape(query);
  auto r = Fetch(url, 8 << 20, 4s);
  boost::system::error_code ec;
  auto doc = json::parse(r.body, ec);
  if (r.status != 200 || ec || !doc.is_object() || doc.as_object()["status"] != "success")
    throw HttpError(502, "Cannot read NeoFS capacity history");
  return {200, std::move(r.body), "application/json"};
}

Response Api::InspectNeoFS(const Query& args) {
  using neofs::inspection::Number;
  neofs::inspection::Query q;
  std::string target;
  for (const auto& [key, v] : args) {
    if (key == "target")
      target = v;
    else if (key == "view")
      q.view = v;
    else if (key == "path")
      q.path = v;
    else if (key == "cursor") {
      if (!neofs::inspection::Unhex(v, q.cursor, 255)) throw HttpError(400, "Invalid directory cursor");
    } else if ((key == "cluster" && Number(v, q.cluster)) || (key == "ns" && Number(v, q.ns)) ||
               (key == "filesystem" && Number(v, q.filesystem)) || (key == "nm" && Number(v, q.nm)) ||
               (key == "shard" && Number(v, q.shard)) || (key == "inode" && Number(v, q.inode)) ||
               (key == "after" && Number(v, q.after)) || (key == "fence" && Number(v, q.fence)))
      continue;
    else
      throw HttpError(400, "Invalid NeoFS lookup parameter");
  }
  if (!q.Valid() || (q.view != "path" && !args.contains("shard"))) throw HttpError(400, "Invalid NeoFS lookup");
  auto r = Fetch("http://" + Registered(state_, target) + q.Target(), 256 << 10, 2400ms);
  switch (r.status) {
    case 200:
      break;
    case 400:
      throw HttpError(400, "Check the absolute path, inode and shard.");
    case 404:
      if (r.body == R"({"error":"not_found"})") throw HttpError(404, "Path or inode not found.");
      throw HttpError(503, "Inspection unavailable. Check --inspect=on on the selected NM.");
    case 409:
      throw HttpError(409, "Filesystem or ownership changed. Refresh and repeat the lookup.");
    case 414:
      throw HttpError(414, "Path exceeds the inspection limit of 256 components.");
    case 429:
      throw HttpError(429, "NM busy. Retry the lookup.");
    case 500:
      throw HttpError(502, "NM could not decode the index. Check the shard logs.");
    default:
      throw HttpError(503, "NM or shard unavailable. Check topology and retry.");
  }
  boost::system::error_code ec;
  auto result = json::parse(r.body, ec);
  const auto matches = [&](const char* name, uint64_t value) {
    auto* field = result.as_object().if_contains(name);
    return field && field->is_string() && field->as_string() == std::to_string(value);
  };
  if (ec || !result.is_object() || !matches("cluster", q.cluster) || !matches("ns", q.ns) ||
      !matches("filesystem", q.filesystem) || !matches("nm", q.nm) ||
      (q.view != "path" &&
       (!matches("owner", q.nm) || !matches("shard", q.shard) || (q.fence && !matches("fence", q.fence)))))
    throw HttpError(502, "Unexpected NM identity or response. Refresh topology.");
  return {200, std::move(r.body), "application/json"};
}
}  // namespace kyte::admin
