#pragma once

#include <condition_variable>
#include <deque>
#include <mutex>
#include <optional>

#include "components/runtime_loop.h"
#include "components/timed_worker.h"
#include "server/isolation.h"
#include "server/node_options.h"
#include "server/service.h"
#include "server/telemetry.h"
#include "shard_routes.h"
#include "space/registry.h"
#include "storage/blob.h"
#include "transaction/authority.h"

namespace neofs {
namespace inspection {
struct Query;
}
// The ownership coroutine changes placement. Peer workers take a reference to just
// their shard. Quiescing a departing shard never holds the table lock over I/O.
class ShardManager {
 public:
  ShardManager(const kytestore::Sdk& sdk, const Config& config, const NodeOptions& node, uint64_t memory);
  ~ShardManager();
  Status Open(kytestore::PeerOptions options);
  Status Inspect(const FilesystemInfo&, const inspection::Query&, std::string&);
  Status Metrics(const FilesystemInfo& info, std::string& text);
  Status Tick(std::chrono::milliseconds& delay);

 private:
  using Clock = std::chrono::steady_clock;
  struct Shard {
    Shard(const kytestore::Sdk& sdk, ShardLeases& leases, const Config& c, const components::Fanout& helpers,
          Telemetry::Scheduling& counters, WalBudget& budget)
        : backend(sdk, leases, c), service(c, backend, helpers, &counters, &budget) {}
    BlobBackend backend;                        // Released only after the service and the last active RPC have drained.
    std::unique_ptr<space::Registry> registry;  // Only for the mounted shard zero.
    std::mutex sample_mutex;                    // Guards the metrics cache below, never held over a storage call.
    Stats snapshot;                             // Published for HTTP scrapes by the single reporting worker.
    uint64_t backlog_since = 0;     // First consecutive nonempty GC sample in steady milliseconds, zero when clear.
    uint64_t sampled = 0;           // Time of the local snapshot in steady milliseconds.
    Service service;                // Independent journal, FIFO, directory transactions and cache.
    Clock::time_point maintain{};   // Updated by one maintenance coroutine per pass.
    Clock::time_point report{};     // Next GC report.
    Clock::time_point error_log{};  // Limit repeated maintenance diagnostics.
  };
  void ScheduleReport();
  void ReportSpace(uint64_t target);
  Status ReceiveSpace(uint64_t sender, std::string_view frame, std::string& response);
  Status HandlePeer(uint64_t sender, std::string_view frame, std::string& response);
  Status Receive(uint64_t sender, std::string_view frame, std::string& response);
  Status Call(uint16_t shard, const Request& req, Reply& reply, uint64_t coordinator = 0);
  std::shared_ptr<Shard> Lookup(uint16_t id);
  Status Reconcile();
  Status Mount(uint16_t id, bool preferred);
  void Retire(uint16_t id, bool announce = true);
  void Notify();
  struct Notice {
    uint16_t id;
    uint64_t fence;
    uint8_t state;
  };
  std::deque<Notice> notices_;  // Only the ownership coroutine. Retry after a CO outage.
  void Isolate(uint16_t id, uint64_t fence, const char* reason, kytestore_status_t error);
  void Maintain(uint16_t id, Shard& shard);
  const kytestore::Sdk& sdk_;                        // One Blob client and one memory budget for the process.
  const Config& config_;                             // Resolved geometry and total cache budget.
  const NodeOptions& node_;                          // Validated, sorted preferred shards.
  WalBudget wal_;                                    // Shared admission for every local owner.
  kytestore::BlobSdkRuntime runtime_;                // Borrowed from sdk_ once at Open, also used for local metrics.
  components::Fanout helpers_;                       // Constructed once, shared by every preferred and takeover shard.
  kytestore::PeerConnection peer_;                   // One CO registration and listener on runtime_.
  ShardLeases leases_;                               // One MS renewal worker for all acquired shards.
  transaction::CoordinatorFence coordinator_fence_;  // Shared by local transaction participants only.
  ShardRoutes routes_;                               // Same resolver as SDK foreground requests.
  kytestore::PeerInfo info_{};                       // Stable identity after successful Open.
  // A Photon handler can yield while another handler enters on the same
  // thread. Only serialize admission and retirement, never an RPC.
  std::mutex admission_;                        // Protects accepting_ and active_.
  std::condition_variable drained_;             // Only the native shutdown thread waits.
  uint64_t runtime_calls_ = 0;                  // Incoming requests admitted on this runtime, protected by admission_.
  size_t active_ = 0;                           // Admitted handlers, including suspended cross-shard calls.
  bool accepting_ = false;                      // Guarded by admission_.
  std::mutex table_;                            // Protects publication and lookup of shard references.
  Telemetry telemetry_;                         // Monotonic operation counters for the lifetime of the process.
  std::vector<std::shared_ptr<Shard>> shards_;  // Indexed by logical shard. Only Tick mutates the table.
  ShardMap election_;                           // Reuse assignment across unchanged CO snapshots.
  ShardIsolation isolation_;                    // Permanent until this NM registers again with a new peer ID.
  std::vector<uint16_t> due_;                   // Reused by Tick, immutable until all maintenance callbacks finish.
  std::vector<Clock::time_point> retry_;        // First eligible takeover or lease retry per shard.
  std::optional<components::TimerQueue<components::RuntimeLoop>>
      reporter_;                           // A blocked peer cannot stall ownership checks or GC.
  Clock::time_point next_report_{};        // Scheduled by Tick only.
  uint64_t target_ = 0;                    // Last observed owner of shard zero.
  uint64_t sequence_ = 0;                  // Single reporting worker, scoped by MS fence.
  std::atomic<bool> retry_report_{false};  // A failed send shortens the next reporting delay.
  Clock::time_point refresh_{};            // Next local CO snapshot check, never a foreground network call.
};
}  // namespace neofs
