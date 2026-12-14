#pragma once
#include <condition_variable>
#include <mutex>
#include <thread>

#include "inventory.h"
#include "store.h"

namespace kyte::admin {
struct Performance {
  std::string cluster;  // Scope of the Prometheus query.
  Time at{};            // Local response receipt, independent of the Coordinator clock.
  json::object data;    // Per-operation rates and scrape health.
  static Performance Parse(const std::string& cluster, std::string_view body, Time now);
  static std::string QueryFor(const std::string& cluster);
  json::value Current(std::string_view scope, Time now) const;
};

// Directory discovery, sampling and Prometheus polling have separate clocks.
// Only immutable publications cross into the HTTP request path.
class Console {
 public:
  explicit Console(Config config) : config_(std::move(config)), store_(config_.postgres) {}
  ~Console();
  const Config& Settings() const { return config_; }
  void Bootstrap();
  void Start();
  Publication Read() const;
  std::shared_ptr<const Inventory> View();
  json::object Summary(Query);
  void Install(Catalog, bool live);
  void Withdraw(const std::string& problem);
  void SampleRound();
  void UpdatePerformance();

 private:
  void Discover();
  void RunSampler();
  bool Wait(Millis);
  void Publish(Publication);
  const Config config_;
  Store store_;
  bool bootstrapped_ = false;
  size_t next_disk_ = 0;
  std::atomic<bool> stopping_{false};
  std::vector<std::thread> threads_;
  std::mutex wake_mutex_, publish_mutex_, view_mutex_;
  std::condition_variable wake_;
  bool resume_ = false;
  mutable std::mutex state_mutex_;
  Publication current_ = std::make_shared<Snapshot>();
  std::shared_ptr<const Inventory> view_;
  Performance performance_;
  bool prom_failed_ = false;
};
}  // namespace kyte::admin
