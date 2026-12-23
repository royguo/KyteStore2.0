#include <cstdio>
#include <string_view>

#include "suites.h"

int main(int argc, char** argv) {
  using namespace kytestore::kitecache::tests;
  if (argc > 2) return 2;
  const auto selected = argc > 1 ? std::string_view(argv[1]) : std::string_view{};
  bool ran = false;
  const auto run = [&](std::string_view name, void (*suite)()) {
    if (!selected.empty() && selected != name) return;
    suite();
    std::printf("PASS KiteCache %s\n", name.data());
    ran = true;
  };
  run("resources", ResourceTests);
  run("entry", EntryTests);
  run("follower", FollowerTests);
  run("monitoring", MonitoringTests);
  run("metrics_endpoint", MetricsEndpointTests);
  run("house_cleaner", HouseCleanerTests);
  run("wire", WireTests);
  run("ownership", OwnershipTests);
  run("placement", PlacementTests);
  run("encoding", EncodingTests);
  run("bucket", BucketTests);
  run("recovery", RecoveryTests);
  return ran ? 0 : 2;
}
