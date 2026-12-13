#include "driver.h"
#include "kytestore/cpp/sdk.h"

int main(int argc, char** argv) try {
  using namespace kytestore;
  using namespace kytestore::bench;
  if (argc < 2 || std::string_view(argv[1]) == "--help") {
    std::cout << "ms_bench create|lookup|stat --coordinator IP:PORT [--prefix NAME] " << kLoadUsage << '\n';
#ifdef KYTE_BENCH_GROUPS
    std::cout << "ms_bench groups LAYOUT CALLERS BLOBS [--drain-seals] (standalone MS and disposable PostgreSQL)\n";
#endif
    return argc < 2 ? 2 : 0;
  }
  std::string_view mode = argv[1];
#ifdef KYTE_BENCH_GROUPS
  if (mode == "groups") return LocalDriver("metaserver_group_bench", argc, argv);
#endif
  if (mode != "create" && mode != "lookup" && mode != "stat") throw std::invalid_argument("unknown MS workload");
  Arguments a(argc, argv);
  Load load(a);
  a.Only({"--workers", "--operations", "--fault-ppm", "--delay-ppm", "--delay-us", "--seed", "--prefix"});
  Sdk sdk;
  Check(sdk.Initialize({a.Coordinators()}));
  const auto prefix = RunName(a);
  std::vector<std::vector<BlobId>> owned(load.workers);
  std::vector<std::string> names;
  // Only delete IDs returned by a successful Create. Leave ambiguous outcomes to the catalog.
  auto cleanup = [&] {
    bool success = true;
    for (auto& lane : owned)
      for (auto id : lane) {
        auto s = sdk.DeleteBlob(id);
        if (!s.ok()) {
          std::cerr << "cleanup: " << s.message << '\n';
          success = false;
        }
      }
    return success;
  };
  try {
    for (unsigned w = 0; w < load.workers; ++w) {
      names.push_back(prefix + "/" + std::to_string(w));
      owned[w].reserve(mode == "create" ? load.operations : 1);
      if (mode != "create") {
        BlobId id;
        Check(sdk.CreateBlob({65536, ReplicaType::Replica, names.back(), {}, 1}, id));
        owned[w].push_back(id);
      }
    }
    Measure(load, mode, [&](unsigned w, unsigned i) -> size_t {
      if (mode == "create") {
        BlobId id;
        auto name = names[w] + "/" + std::to_string(i);
        Check(sdk.CreateBlob({65536, ReplicaType::Replica, name, {}, 1}, id));
        owned[w].push_back(id);
      } else if (mode == "lookup") {
        BlobId found;
        Check(sdk.LookupBlobId(names[w], found));
        auto id = owned[w][0];
        if (found.high != id.high || found.low != id.low) throw std::runtime_error("wrong Blob ID");
      } else {
        BlobStat state;
        Check(sdk.StatBlob(owned[w][0], state));
        if (state.capacity_bytes != 65536) throw std::runtime_error("invalid Blob stat");
      }
      return 0;
    });
  } catch (...) {
    cleanup();
    throw;
  }
  return cleanup() ? 0 : 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
