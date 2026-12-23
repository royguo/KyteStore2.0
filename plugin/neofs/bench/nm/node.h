#pragma once

#include <stdexcept>

#include "components/runtime_call.h"
#include "kytestore/tree/blob.h"
#include "kytestore/tree/tree.h"
#include "server/service.h"
#include "server/sizing.h"
#include "storage.h"
#include "storage/blob.h"

namespace neofs::bench {
using Clock = std::chrono::steady_clock;
using Batch = direct::AlignedBatch;

inline void Require(bool ok, const std::string& what) {
  if (!ok) throw std::runtime_error(what);
}
inline void Check(const Status& s, const std::string& what) {
  if (!s.ok())
    throw std::runtime_error(what + " status=" + std::to_string(s.code) + " cause=" + std::to_string(s.cause_code) +
                             " " + s.message);
}

struct Settings {
  std::string tree = "off";              // Replay verified PublishData frames against local, blob or both tree stores.
  std::string directory = "/tmp";        // Parent directory of disposable local trees.
  kytestore::tree::Options index;        // Page and checkpoint geometry shared by both tree replays.
  kytestore::tree::BlobOptions blob;     // Lease duration and data protection on the real Blob backend.
  std::string backend = "memory";        // memory, delay or an isolated loopback Blob deployment.
  std::string workload = "overwrite";    // One operation family per measured interval.
  uint32_t file_mib = 2048;              // Fully populated logical length per writer.
  uint32_t operations = 262144;          // Logical blocks or namespace requests per stream.
  uint32_t batch = Batch::kBurstBlocks;  // Descriptors per deferred PublishData, including duplicates.
  uint32_t writers = 1;                  // Independent submitting peers, one file and ordered stream each.
  uint32_t seed = 7289;                  // Base PRNG seed, stable across storage backends.
  uint32_t memory_mib = 2048;            // NM sizing input, excludes workload and in-memory disk images.
  uint32_t window = 0;                   // Optional hot region in logical blocks. Zero selects the whole file.
  uint32_t interval = 0;        // Optional per-stream operations per observation window. Zero reports one window.
  uint32_t sample = 128;        // Number of logical positions verified per file, before and after restart.
  bool probe_failures = false;  // Check a rejected append and lost sync response after measurement.
  bool restart = true;          // Remount the same journal and validate the acknowledged state.
  Delays delays;                // Enabled only for the simulated storage run.
  Config config;                // Production filesystem geometry and effective per-shard cache budget.
  Resources resources{};        // Resolved server / Blob runtime sizing.
  uint64_t Blocks() const { return uint64_t(file_mib) * kMiB / kMaxFileBytes; }
  bool Writes() const { return workload == "overwrite" || workload == "sequential"; }
  bool FileIO() const { return Writes() || workload == "read"; }
};

// A self-contained set of owners. Only discovery, space reporting and Peer
// transport are outside the replay boundary. No endpoint is registered in CO.
class Node {
 public:
  explicit Node(const Settings& settings);
  const kytestore::BlobSdkRuntime& Runtime() const { return runtime_; }
  // Keep setup and verification on the production runtime without changing
  // how a failed benchmark propagates diagnostics to its native caller.
  void OnRuntime(auto operation) const {
    std::exception_ptr failure;
    Check(components::RuntimeCall(runtime_,
                                  [&] {
                                    try {
                                      operation();
                                    } catch (...) {
                                      failure = std::current_exception();
                                    }
                                    return Status{};
                                  }),
          "runtime call");
    if (failure) std::rethrow_exception(failure);
  }
  void Mount();
  void ProbeFailures();
  void Timing(Delays delay);
  Status Receive(uint64_t sender, std::string_view frame, std::string& reply);
  Reply Call(uint64_t sender, uint16_t shard, const Request& req, kytestore_status_t expected = KYTESTORE_OK);
  std::vector<Stats> Snapshot();
  std::unique_ptr<Segment> Data(uint16_t shard, SegmentId id);
  std::shared_ptr<const kytestore::Sdk> Client() const { return sdk_; }
  const WalBudget& Budget() const { return wal_; }
  const Telemetry::Scheduling& Scheduling() const { return telemetry_.scheduling; }

 private:
  struct Owner {
    Owner(Config config, LeasedBackend& backend, Telemetry::Scheduling& stats, components::Fanout helpers,
          WalBudget& wal)
        : service(config, backend, std::move(helpers), &stats, &wal) {}
    Service service;  // Fresh FIFO, FileSystem and Journal for each mount.
  };
  static constexpr uint64_t kOwner = 1;
  const Settings& settings_;                           // Immutable after configuration resolution.
  WalBudget wal_;                                      // Same shared admission budget as the NM process.
  Telemetry telemetry_;                                // Scheduling totals across all mounted shards.
  std::shared_ptr<kytestore::Sdk> sdk_;                // All modes borrow the SDK scheduler.
  kytestore::BlobSdkRuntime runtime_;                  // Owns every measured issuer coroutine.
  components::Fanout helpers_;                         // Shared across shards and recovery.
  std::unique_ptr<ShardLeases> leases_;                // Same lease heartbeat as the NM.
  std::vector<std::unique_ptr<LeasedBackend>> disks_;  // Per-shard images survive service restart.
  std::vector<std::shared_ptr<Owner>> owners_;         // Fixed during a run. Mount replaces it after all callers join.
};

void Run(const Settings& settings);
}  // namespace neofs::bench
