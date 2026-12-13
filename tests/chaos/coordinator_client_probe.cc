#include <unistd.h>

#include <cstdio>
#include <iostream>
#include <map>
#include <mutex>
#include <thread>

#include "common/system_util.h"
#include "metaserver/metaserver.h"
#include "metaserver/placement_directory.h"

namespace kytestore::tests {
using namespace kyte::coordinator;
class CoordinatorClientProbe {
 public:
  static Result Send(const ChunkServerEndpoint& target, CoordinatorCall& call) {
    auto result = NativeCoordinatorTransport(target, call);
    if (result.ok()) {
      std::lock_guard lock(mutex_);
      ++completed_[target.port];
    }
    return result;
  }
  static Result DirectoryTransport(const ChunkServerEndpoint& target, CoordinatorCall& call) {
    if (!pages_before_disconnect_) return {Code::kUnavailable, "injected directory page loss"};
    auto result = NativeCoordinatorTransport(target, call);
    if (result.ok() && pages_before_disconnect_ > 0) --pages_before_disconnect_;
    return result;
  }
  static int CheckScaleDirectory(const char* targets, bool interrupt) {
    std::vector<ChunkServerEndpoint> endpoints;
    if (!MembershipPolicy::ParseEndpoints(targets, endpoints).ok()) return 1;
    CoordinatorClient coordinators(std::move(endpoints), DirectoryTransport);
    ServiceDirectory services;
    if (!coordinators.Discover(services).ok()) return 1;
    const kyte::meta::ServiceOptions options;
    kyte::meta::PlacementDirectory directory(coordinators, options.placement_refresh_us);
    std::shared_ptr<const kyte::meta::PlacementPolicy> topology;
    const kyte::meta::Call call{services.cluster_id, options.PlacementWalkBudgetUs()};
    auto transient = [](const kyte::meta::Status& s) {
      return s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_DEADLINE_EXCEEDED;
    };
    if (interrupt) {
      // Let a real page through, lose every retry at the next cursor, then restore the same client.
      pages_before_disconnect_ = 1;
      auto failed = directory.Get(call, 14, topology);
      if (pages_before_disconnect_ || !transient(failed) || topology) return 1;
      pages_before_disconnect_ = -1;
      std::this_thread::sleep_for(std::chrono::microseconds(options.placement_refresh_us));
    }
    unsigned attempts = 0;
    const auto before = SystemUtil::MonotonicMicros();
    for (;;) {
      ++attempts;
      auto status = directory.Get(call, 14, topology);
      if (status.ok()) break;
      std::cerr << "cold placement attempt " << attempts << " failed: " << status.message << '\n';
      if (!transient(status) || topology || attempts == 3) return 1;
      std::this_thread::sleep_for(std::chrono::microseconds(options.placement_refresh_us));
    }
    const auto elapsed = SystemUtil::MonotonicMicros() - before;
    if (topology->NodeCount() != 8192 || topology->DiskCount() != 131072) return 1;
    std::vector<LiveDisk> placement;
    if (!topology->Select(14, 37, placement).ok()) return 1;
    std::cout << "{\"nodes\":" << topology->NodeCount() << ",\"disk_rows\":" << topology->DiskCount()
              << ",\"cold_refresh_us\":" << elapsed << ",\"cold_attempts\":" << attempts
              << ",\"page_loss_injected\":" << (interrupt ? "true" : "false") << "}\n";
    return 0;
  }
  static int AwaitCoordinator(const char* targets, const char* disk) {
    std::vector<ChunkServerEndpoint> endpoints;
    kyte::v2::MetaServer ms;
    kyte::v2::ControlPlaneOptions options;
    options.cluster_file = "discovery-only.cluster";
    if (!MembershipPolicy::ParseEndpoints(targets, endpoints).ok() || !ms.Initialize(options, endpoints).ok() ||
        !ms.Start().ok())
      return 1;
    std::vector<LiveDisk> page;
    if (ms.ListLiveDisks({}, page).code != Code::kUnavailable) return 1;
    std::cout << "waiting" << std::endl;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (std::chrono::steady_clock::now() < deadline) {
      auto status = ms.ListLiveDisks({}, page);
      if (status.ok()) {
        for (const auto& record : page)
          if (record.disk_id == disk && record.session) return 0;
      } else if (status.code != Code::kUnavailable && status.code != Code::kDeadlineExceeded)
        return 1;
      std::this_thread::sleep_for(std::chrono::milliseconds(40));
    }
    return 1;
  }
  static int Run(const char* targets, const char* node, const char* disk, unsigned healthy) {
    std::vector<ChunkServerEndpoint> endpoints;
    if (!MembershipPolicy::ParseEndpoints(targets, endpoints).ok() || !healthy || healthy > endpoints.size()) return 1;
    CoordinatorClient client(endpoints, Send);
    char attempt[33];
    std::snprintf(attempt, sizeof(attempt), "%016llx%016llx", static_cast<unsigned long long>(getpid()),
                  static_cast<unsigned long long>(kytestore::SystemUtil::MonotonicMicros()));
    ChunkServerReport report{std::string(32, 'c'), {"127.0.0.1", 31260}, {std::string(32, 'd')}, 60, attempt};
    const auto registration = client.Report(report, 0);
    if (!registration.status.ok()) return 1;
    completed_.clear();
    for (size_t i = 0; i < 4 * endpoints.size(); ++i) {
      ++report.heartbeat_sn;
      if (!client.Report(report, registration.session).status.ok()) return 1;
    }
    const auto writes = std::move(completed_);
    completed_.clear();
    if (writes.size() != healthy) return 1;
    std::atomic<bool> valid = true;
    std::vector<std::thread> threads;
    for (size_t i = 0; i < 4; ++i)
      threads.emplace_back([&] {
        for (size_t j = 0; j < 3 * endpoints.size(); ++j) {
          ChunkServerEndpoint ep;
          if (!client.Resolve(node, disk, ep).ok() || !ep.port) valid = false;
        }
      });
    for (auto& thread : threads) thread.join();
    if (!valid || completed_.size() != healthy) return 1;
    for (const auto& [port, n] : completed_) {
      if (!writes.contains(port) || (healthy == endpoints.size() && (n != 12 || writes.at(port) != 4))) return 1;
      std::cout << port << " reads=" << n << " renewals=" << writes.at(port) << "\n";
    }
    // MS can be initialized before Coordinator. Its discovery call uses the same library on a native thread.
    kyte::v2::MetaServer ms;
    kyte::v2::ControlPlaneOptions options;
    options.cluster_file = "discovery-only.cluster";
    if (!ms.Initialize(options, endpoints).ok() || !ms.Start().ok()) return 1;
    DiskPage query;
    query.limit = 7;
    for (;;) {
      std::vector<LiveDisk> page;
      if (!ms.ListLiveDisks(query, page).ok()) return 1;
      for (const auto& d : page)
        if (d.disk_id == disk) return d.node_id == node && d.session ? 0 : 1;
      if (page.size() < query.limit) return 1;
      query.after_disk_id = page.back().disk_id;
    }
  }

 private:
  static inline int pages_before_disconnect_ = -1;
  static inline std::mutex mutex_;
  static inline std::map<uint16_t, size_t> completed_;
};
}  // namespace kytestore::tests
int main(int argc, char** argv) {
  if (argc == 3 &&
      (std::string_view(argv[1]) == "--scale-directory" || std::string_view(argv[1]) == "--interrupted-directory"))
    return kytestore::tests::CoordinatorClientProbe::CheckScaleDirectory(
        argv[2], std::string_view(argv[1]) == "--interrupted-directory");
  if (argc == 4 && std::string_view(argv[1]) == "--await-coordinator")
    return kytestore::tests::CoordinatorClientProbe::AwaitCoordinator(argv[2], argv[3]);
  if (argc != 5) return 2;
  return kytestore::tests::CoordinatorClientProbe::Run(argv[1], argv[2], argv[3], std::stoul(argv[4]));
}
