#include "api.h"

#include "assets.h"

namespace kyte::admin {
static constexpr std::string_view kHistory = "/api/v1/plugins/neofs/history";
static constexpr std::string_view kNeoFS = "/api/v1/plugins/neofs/inspect";
static std::string Decode(std::string_view encoded) {
  std::string result;
  for (size_t i = 0; i < encoded.size(); ++i) {
    char c = encoded[i];
    if (c == '%') {
      auto hex = [](char d) {
        if (d >= '0' && d <= '9') return d - '0';
        if (d >= 'a' && d <= 'f') return d - 'a' + 10;
        if (d >= 'A' && d <= 'F') return d - 'A' + 10;
        throw HttpError(400, "invalid URL encoding");
      };
      if (i + 2 >= encoded.size()) throw HttpError(400, "truncated URL escape");
      c = static_cast<char>(16 * hex(encoded[i + 1]) + hex(encoded[i + 2]));
      i += 2;
    } else if (c == '+')
      c = ' ';
    if (static_cast<unsigned char>(c) < 32) throw HttpError(400, "invalid URL character");
    result += c;
  }
  return result;
}
static Query ParseQuery(std::string_view text, bool unique) {
  Query query;
  while (!text.empty()) {
    auto end = text.find('&');
    auto field = text.substr(0, end);
    auto eq = field.find('=');
    if (!query.emplace(Decode(field.substr(0, eq)), eq == text.npos ? "" : Decode(field.substr(eq + 1))).second &&
        unique)
      throw HttpError(400, "Duplicate lookup parameter");
    if (end == text.npos) break;
    text.remove_prefix(end + 1);
  }
  return query;
}
// Keep interactive diagnostics bounded independently of the background sampler.
class Slot {
 public:
  explicit Slot(std::atomic<int>& active) : active_(active) {
    if (active_.fetch_add(1) >= 16) {
      --active_;
      throw HttpError(429, "Diagnostic requests busy");
    }
  }
  ~Slot() { --active_; }

 private:
  std::atomic<int>& active_;
};
Response Api::Process(const std::string& process, Query& q) {
  static const std::map<std::string, std::string> paths{{"logs", "/api/logs"},
                                                        {"config", "/api/config"},
                                                        {"config-details", "/api/config/details"},
                                                        {"metrics", "/metrics"},
                                                        {"status", "/api/status"}};
  auto pos = process.rfind('/');
  auto key = process.substr(0, pos);
  auto kind = paths.find(process.substr(pos + 1));
  if (pos == std::string::npos || kind == paths.end()) throw HttpError(404, "Unknown diagnostic");
  auto path = kind->second;
  auto& before = q["before"];
  if (!before.empty()) {
    if (kind->first != "logs" || before.size() > 2048 ||
        before.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-=_;:") != before.npos)
      throw HttpError(400, "invalid log cursor");
    path += "?before=" + before;
  }
  const auto age = console_.Settings().Freshness();
  auto original = console_.Read();
  auto& t = original->Route(key, Clock::now(), age);
  if (!before.empty() && q["instance"] != t.Instance()) throw HttpError(409, "Log source restarted. Refresh the tail.");
  Slot slot(active_);
  auto r = Remote(t, path, 2 << 20);
  // A restart, move or loss of authority while fetching must never return
  // the former process's body, even if the new process reused its address.
  auto latest = console_.Read();
  auto now = Clock::now();
  auto& current = latest->Route(key, now, age);
  if (latest->interrupted != original->interrupted || !t.SameOwner(&current, now))
    throw HttpError(409, "Process changed during the request. Refresh the page.");
  r.headers.emplace("X-Kyte-Dashboard-Instance", t.Instance());
  r.headers.emplace("X-Kyte-Received-At", Timestamp(now));
  return r;
}
Response Api::PluginMetrics(Plugin plugin) {
  Slot slot(active_);
  // A browser cannot select scrape endpoints, forward cookies or supply PromQL.
  auto url = "http://" + Loopback(console_.Settings().prom_port) + "/api/v1/query?query=" +
             Escape(kAssets.at(plugin == Plugin::NeoFS ? "monitoring/neofs.promql" : "monitoring/kitecache.promql"));
  auto r = Fetch(url, 8 << 20);
  boost::system::error_code ec;
  json::parse(r.body, ec);
  if (r.status != 200 || ec) throw HttpError(502, "Cannot read current plugin metrics");
  return {200, std::move(r.body), "application/json"};
}
Response Api::Grafana(const Request& request) {
  auto r = Fetch("http://" + Loopback(console_.Settings().graf_port) + request.target, 64 << 20, 15s, &request);
  std::erase_if(r.headers, [](const auto& h) {
    auto& k = h.first;
    return k != "set-cookie" && k != "cache-control" && k != "location" && k != "vary" && k != "etag" &&
           k != "last-modified" && k != "content-disposition" && k != "content-encoding";
  });
  return r;
}
Response Api::Dispatch(const Request& req, const std::string& path, Query& query) {
  auto& cfg = console_.Settings();
  if (req.method != "GET" && req.method != "HEAD")
    return {405, "Method not allowed", "text/plain", {{"Allow", "GET, HEAD"}}};
  if (path == "/grafana" && cfg.monitoring) return {301, "", "text/plain", {{"Location", "/grafana/"}}};
  if (path == kHistory && cfg.monitoring) {
    Slot slot(active_);
    return NeoFSHistory(query);
  }
  if (path == kNeoFS && cfg.monitoring) {
    Slot slot(active_);
    return InspectNeoFS(query);
  }
  if (path == "/api/v1/blobs/inspect") {
    Slot slot(active_);
    return Blob(query);
  }
  if (path == "/api/v1/config") return {200, kytestore::config::Json(cfg.startup), "application/json"};
  if (path == "/api/v1/cluster") return Response::Json(console_.Summary(query));
  if (path == "/metrics") return {200, console_.View()->Metrics(), "text/plain; version=0.0.4; charset=utf-8"};
  if (path == "/api/v1/prometheus/targets")
    return Response::Json(console_.Read()->ScrapeTargets(Clock::now(), cfg.Freshness()));
  if (path.starts_with("/api/v1/process/"))
    return Process(path.substr(std::string_view("/api/v1/process/").size()), query);
  if (path == "/api/v1/plugins/kitecache" && cfg.monitoring) return PluginMetrics(Plugin::KiteCache);
  if (path == "/api/v1/plugins/neofs" && cfg.monitoring) return PluginMetrics(Plugin::NeoFS);
  auto file = path == "/blobs"               ? "/blobs.html"
              : path == "/"                  ? "/index.html"
              : path == "/plugins/kitecache" ? "/kitecache.html"
              : path == "/plugins/neofs"     ? "/neofs.html"
                                             : path;
  auto it = kAssets.find("web" + file);
  if (it == kAssets.end()) throw HttpError(404, "Not found");
  return {200, std::string(it->second),
          file.ends_with(".html")  ? "text/html; charset=utf-8"
          : file.ends_with(".css") ? "text/css; charset=utf-8"
                                   : "text/javascript; charset=utf-8"};
}
Response Api::Handle(const Request& req) {
  Response r;
  bool grafana = console_.Settings().monitoring && req.target.starts_with("/grafana/");
  try {
    if (grafana)
      r = Grafana(req);
    else {
      auto pos = req.target.find('?');
      auto path = Decode(std::string_view(req.target).substr(0, pos));
      Query q = pos == std::string::npos
                    ? Query{}
                    : ParseQuery(std::string_view(req.target).substr(pos + 1),
                                 path == "/api/v1/blobs/inspect" || path == kNeoFS || path == kHistory);
      r = Dispatch(req, path, q);
    }
  } catch (const HttpError& e) {
    r = {e.status, grafana ? "Grafana is starting or unavailable" : e.what()};
  } catch (const std::exception&) {
    r = {500, "AdminServer request failed"};
  }
  r.headers.emplace("X-Content-Type-Options", "nosniff");
  r.headers.emplace("X-Frame-Options", grafana ? "SAMEORIGIN" : "DENY");
  r.headers.emplace("Content-Security-Policy",
                    grafana ? "frame-ancestors 'self'"
                            : "default-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'");
  if (req.target.starts_with("/api/") || req.target.starts_with("/metrics"))
    r.headers.emplace("Cache-Control", "no-store");
  return r;
}
}  // namespace kyte::admin
