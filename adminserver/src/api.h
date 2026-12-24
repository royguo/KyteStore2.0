#pragma once
#include "console.h"
#include "http_client.h"

namespace kyte::admin {
class Api {
 public:
  explicit Api(Console& console, Path state = {}) : console_(console), state_(std::move(state)) {}
  Response Handle(const Request&);
  int LivePort() const { return console_.Settings().monitoring ? console_.Settings().graf_port : 0; }

 private:
  Response Dispatch(const Request&, const std::string& path, Query&);
  Response Process(const std::string& process, Query&);
  Response InspectNeoFS(const Query&);
  Response NeoFSHistory(const Query&);
  Response Blob(const Query&);
  Response PluginMetrics(Plugin plugin);
  Response Grafana(const Request&);
  Console& console_;
  const Path state_;
  std::atomic<int> active_{0};
};
}  // namespace kyte::admin
