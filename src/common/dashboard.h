#pragma once
#include <array>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/metrics/queue.h"
#include "common/status.h"
#include "kytestore/config/snapshot.h"

namespace kyte::dashboard {
struct Options {
  std::string address = "127.0.0.1";  // IPv4 management interface, separate from the RPC listener.
  std::optional<uint16_t> port;       // Unset disables the listener. Zero requests an ephemeral port.
  std::string log_file;               // Operator-selected regular file. Empty discovers stderr or the service journal.
  static constexpr unsigned kHttpWorkers = 2;  // Native workers shared between snapshots and bounded log reads.
  static constexpr std::string_view kAddress = "dashboard-address", kPort = "dashboard-port",
                                    kLog = "dashboard-log-file";
  static bool Owns(std::string_view key) { return key == kAddress || key == kPort || key == kLog; }
  bool Assign(std::string_view key, std::string_view value);
};
using Setting = kytestore::config::Setting;
struct Queue {
  const char* name = nullptr;         // Static display name. Null marks an unused slot.
  const char* source = nullptr;       // Owning subsystem and scope of this measurement.
  uint64_t depth = 0;                 // Entries currently waiting or in flight at this stage.
  std::optional<uint64_t> limit;      // Configured ceiling in entries, when one exists for this queue.
  std::optional<uint64_t> peak;       // Maximum depth since process start, when measured.
  std::optional<uint64_t> bytes;      // Bytes represented by current entries, when measured.
  std::optional<uint64_t> oldest_us;  // Age of the oldest current entry in microseconds, when measured.
  static Queue Tracked(const char* name, const char* source, const kytestore::metrics::QueueSnapshot&,
                       std::optional<uint64_t> limit = {});
};
struct Sample {
  static constexpr size_t kQueues = 12;
  std::array<Queue, kQueues> queues{};       // Live queues in stable module-defined order.
  std::optional<uint64_t> usable_bytes;      // Device capacity managed by the backend allocation units.
  std::optional<uint64_t> free_bytes;        // Bytes in backend allocation units that can still be allocated.
  std::optional<uint64_t> logical_bytes;     // Total logical bytes in live Chunks on this disk.
  std::optional<uint64_t> used_bytes;        // Physical bytes in allocated backend units, including their overhead.
  std::optional<uint64_t> allocation_bytes;  // Disk allocation quantum in bytes for a dedicated backend.
  std::optional<uint64_t> reclaim_bytes;     // Previous logical lengths still waiting for physical removal.
  std::optional<uint64_t> reclaim_pending;   // Logically deleted Chunks awaiting local reclamation.
  bool writes_fenced = false;                // True when the storage owner has fenced local mutations.
  uint64_t timestamp_ms = 0;                 // Unix milliseconds when the owner sampled this state. Zero means pending.
};
class ProcessDashboard {
 public:
  static constexpr unsigned kIntervalSeconds = 5, kHistorySamples = 120;
  using Collect = std::function<void(Sample&, std::string&, std::string&)>;
  // Optional read-only diagnostic. Returns HTTP status and replaces the JSON body.
  using Inspect = std::function<int(std::string_view, std::string&)>;
  ProcessDashboard();
  ~ProcessDashboard();
  // A control module can supply a process-local collector. The storage owner uses Offer and PublishMetrics.
  v2::Status Start(const Options&, std::string role, std::vector<Setting> settings, Collect collect = {},
                   Inspect inspect = {});
  void Stop() noexcept;
  // Returns the reachable listener address and its boot identity for cluster discovery.
  std::string Advertisement(std::string_view advertised_ip) const;
  void SetIdentity(std::string node, std::string disk);
  void SetPhase(std::string phase);
  void SetSettings(std::vector<Setting>);
  // Single owner copies fixed-width measurements. A busy management reader drops a sample instead of stalling RTC.
  void Offer(const Sample&) noexcept;
  void PublishMetrics(std::shared_ptr<const std::string>);
  static std::string Quote(std::string_view value);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace kyte::dashboard
