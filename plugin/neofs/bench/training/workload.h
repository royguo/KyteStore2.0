#pragma once

#include <algorithm>
#include <numeric>
#include <random>
#include <string_view>
#include <vector>

#include "../trial_sample.h"

namespace neofs::training {
using sdk::bench::Clock;
using sdk::bench::Sample;

struct Workload {
  std::string engine = "sdk";  // sdk and fuse open files. named reads by name without acquiring a handle.
  std::string mount;           // Root of the same filesystem for Linux openat.
  uint32_t files = 4096;       // Independent files, each visited once per epoch and engine.
  uint32_t bytes = 4096;       // Bytes per file, up to one native positioned read.
  uint32_t workers = 4;        // Concurrent synchronous callers of one SDK or mount.
  uint32_t batch = 8;          // Consecutive samples assigned to a worker before the next batch.
  uint32_t epochs = 2;         // Passes on this dataset, without clearing caches.
  uint32_t seed = 42;          // Base for a distinct permutation per epoch.
  bool lookup = true;          // Explicit Stat or fstatat before the natural open path.
  bool stat_on_open = false;   // Obtain FileInfo from the SDK reader open, timed as one operation.
  bool striped = true;         // Place the private directory on all formatted shards or only its home.
  bool barrier = false;        // Handshake with the external NM counter sampler.

  bool Mounted() const { return engine == "fuse" || engine == "both" || engine == "all"; }
  std::vector<std::string> Engines(uint32_t epoch) const {
    if (engine != "both" && engine != "all" && engine != "sdk-pair") return {engine};
    std::vector<std::string> engines{"sdk", engine == "sdk-pair" ? "named" : "fuse"};
    if (epoch % 2 == 0) std::reverse(engines.begin(), engines.end());
    if (engine == "all") engines.push_back("named");
    return engines;
  }
  std::string Validate() const {
    if (!Mounted() && engine != "sdk" && engine != "named" && engine != "sdk-pair")
      return "expected --engine=sdk, fuse, both, named, sdk-pair or all";
    if (stat_on_open && (engine != "sdk" || lookup))
      return "--stat-on-open=true requires --engine=sdk and --lookup=false";
    if (Mounted() && !mount.starts_with('/')) return "mounted comparisons require an absolute --mount-target";
    if (!files || !batch || !workers || (files - 1) / batch + 1 < workers)
      return "provide at least one batch per worker";
    if (bytes < 64 || bytes > sdk::kMaxRangeBytes) return "file size outside 64..262144";
    return {};
  }

  bool MatchesOpen(sdk::Inode inode, const sdk::FileInfo& info) const {
    return inode && inode == info.inode && info.size == bytes && !info.directory && !info.symlink &&
           info.special.kind == sdk::NodeKind::kNone;
  }

  // Like a shuffled map-style DataLoader, batch assignment is independent of IO completion order.
  std::vector<uint32_t> Order(uint32_t epoch) const {
    std::vector<uint32_t> ids(files);
    std::iota(ids.begin(), ids.end(), 0u);
    std::shuffle(ids.begin(), ids.end(), std::mt19937(seed + epoch - 1));
    return ids;
  }
  template <typename F>
  void Batches(uint32_t lane, F visit) const {
    for (uint64_t start = uint64_t{lane} * batch; start < files; start += uint64_t{workers} * batch)
      visit(start, std::min<uint64_t>(files, start + batch));
  }
};

enum Stage { kLookup, kOpen, kRead, kClose, kFile, kBatch, kStages };
using Timings = std::array<Sample, kStages>;

// Report the lower edge of trial_sample.h's bucket, not a percentile of per-worker percentiles.
inline uint64_t Percentile(const Sample& sample, unsigned percent) {
  uint64_t seen = 0;
  for (size_t i = 0; i < sample.hist.size(); ++i) {
    if ((seen += sample.hist[i]) * 100 < sample.calls * percent) continue;
    const unsigned shift = i < 32 ? 0 : i / 16 - 1;
    return (i - 16 * shift) << shift;
  }
  return 0;
}
}  // namespace neofs::training
