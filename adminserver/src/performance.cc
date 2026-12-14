#include <cmath>

#include "console.h"
#include "http_client.h"

namespace kyte::admin {
std::string Performance::QueryFor(const std::string& cluster) {
  // Scope comes from validated numeric cluster identity only. Rate before
  // aggregation handles independent process counter resets.
  auto scope = "job=\"kytestore\",kyte_role=\"cs\",kyte_cluster=\"" + cluster + "\"";
  auto series = [&](const std::string& name) {
    return "rate(kytestore_chunkserver_" + name + "{" + scope + ",operation=~\"read|append\"}[5m])";
  };
  std::string query;
  auto add = [&](const std::string& key, const std::string& expr) {
    if (!query.empty()) query += " or ";
    query += "label_replace(" + expr + ", \"stat\", \"" + key + "\", \"\", \"\")";
  };
  add("up", "sum(up{" + scope + "})");
  add("advertised", "count(up{" + scope + "})");
  for (std::string name : {"bytes", "completed", "failed"})
    add(name, "sum by(operation)(" + series(name == "bytes" ? "io_bytes_total" : name + "_total") + ")");
  add("p99", "histogram_quantile(0.99, sum by(le,operation)(" + series("request_duration_seconds_bucket") + "))");
  return query;
}
Performance Performance::Parse(const std::string& cluster, std::string_view body, Time now) {
  auto reply = json::parse(body);
  auto& data = reply.at("data");
  if (reply.at("status") != "success" || data.at("resultType") != "vector")
    throw std::runtime_error("invalid Prometheus vector");
  json::object operations{{"read", json::object{}}, {"append", json::object{}}}, scrapes;
  for (auto& row : data.at("result").as_array()) {
    auto& values = row.at("value").as_array();
    if (values.size() != 2) throw std::runtime_error("invalid Prometheus sample");
    auto& num = values.at(1).as_string();
    char* end;
    double n = std::strtod(num.c_str(), &end);
    if (num.empty() || end != num.data() + num.size() || !std::isfinite(n) || n < 0) continue;
    auto& metric = row.at("metric").as_object();
    auto& stat = metric.at("stat").as_string();
    if (stat == "up" || stat == "advertised")
      scrapes[stat] = n;
    else if (auto* op = metric.if_contains("operation")) {
      if (auto* target = operations.if_contains(op->as_string())) target->as_object()[stat] = n;
    }
  }
  return {cluster,
          now,
          {{"cluster", cluster},
           {"at", Timestamp(now)},
           {"operations", std::move(operations)},
           {"scrapes", std::move(scrapes)}}};
}
json::value Performance::Current(std::string_view scope, Time now) const {
  if (cluster.empty() || scope != cluster || now - at >= 45s) return nullptr;
  return data;
}
void Console::UpdatePerformance() {
  auto cluster = Read()->catalog->cluster;
  if (cluster.empty()) return;
  Performance next;
  try {
    auto r =
        Fetch("http://" + Loopback(config_.prom_port) + "/api/v1/query?query=" + Escape(Performance::QueryFor(cluster)),
              32 << 10);
    if (r.status == 200) next = Performance::Parse(cluster, r.body, Clock::now());
  } catch (const std::exception&) { /* Withdraw rates without affecting discovery. */
  }
  std::lock_guard guard(state_mutex_);
  if (current_->catalog->cluster == cluster) {
    prom_failed_ = next.cluster.empty();
    performance_ = std::move(next);
  }
}
}  // namespace kyte::admin
