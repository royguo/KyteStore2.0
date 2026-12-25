#pragma once
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>

#include "components/batch_queue.h"
#include "components/runtime_loop.h"
#include "components/timed_worker.h"
#include "kytestore/cpp/sdk.h"
#include "protocol.h"
#include "sdk/runtime/queue_workers.h"
#include "shard_routes.h"

namespace neofs {
struct Resources;
}
namespace neofs::sdk::internal {
class TokenRenewal;
// Append borrows caller bytes until the CS acknowledgement. Only exclusive
// full-block writes may leave a bounded descriptor batch for the publisher.
class DataWriter {
 public:
  using Send = std::function<Status(uint16_t, const Request&, Reply&, std::span<const Inode>, uint64_t)>;
  DataWriter(const kytestore::BlobSdkRuntime& runtime, const kytestore::Sdk& sdk, const FilesystemInfo& fs,
             const ShardRoutes& routes, TokenRenewal&, const Resources&, Send send);
  ~DataWriter();
  static bool External(const Request&);
  std::optional<Status> TryAppend(uint16_t shard, std::span<const Request> rows);
  Status Write(uint16_t shard, const Request&, Reply&, std::span<const Inode> targets = {}, bool defer = false,
               bool more = false);
  Status Flush(uint16_t shard, OpenToken, const Request* ranges = nullptr);
  Status Flush(uint16_t shard, const Request& r) {
    return Flush(shard, OpenToken{r.parent, r.token}, r.handle_ranges ? &r : nullptr);
  }
  void Statistics(ClientStats&) const;

 private:
  Status WriteOnRuntime(uint16_t, const Request&, Reply&, std::span<const Inode>, bool, bool);
  Status FlushOnRuntime(uint16_t, OpenToken, const Request*);
  struct Stream;
  struct Job;
  struct Lane;
  bool Trace() const;
  Status Append(uint16_t, Stream&, uint64_t begin, std::span<const std::string_view> slices);
  Status Sync(uint16_t, Stream&, uint64_t expected);
  Status Commit(uint16_t, const Request&, Reply&, uint64_t blob, uint64_t end, size_t count, std::span<const Inode>,
                uint64_t epoch);
  Status Submit(uint16_t, Lane&, std::span<Job*>, bool inspect);
  Status Start(uint16_t, Lane&, uint64_t epoch, bool durable = false);
  struct Flight;
  struct Delivery;
  using Timers = components::TimerQueue<components::RuntimeLoop>;
  using Publishers = components::BatchQueue<Delivery, QueueWorkers, true>;
  void CompleteSync(uint16_t, Flight&) noexcept;
  void Publish(uint16_t, std::span<Flight*>) noexcept;
  Status Seal(uint16_t, Lane&);
  Status Collect(Lane&, bool all = false);
  Status AppendRecords(uint16_t, Lane&, std::span<const Request* const>, size_t count, bool more);
  Status AppendAligned(uint16_t, Lane&, std::span<const Request* const>, size_t count, bool more);
  void Abort(Lane&, kytestore_status_t);
  Status Drain(uint16_t, Lane&);
  void Schedule(uint16_t, Lane&);
  void IdleClose(uint16_t, Lane&);
  Status Open(uint16_t, uint64_t epoch, std::unique_ptr<Stream>&, bool durable);
  void Prefetch(uint16_t, Lane&);
  void Release(uint16_t, Stream&);
  kytestore::BlobSdkRuntime runtime_;              // Same worker for nested append, publication and recovery IO.
  const kytestore::Sdk& sdk_;                      // Same namespace and resource budget as reads.
  const FilesystemInfo& fs_;                       // Verified superblock, immutable.
  const ShardRoutes& routes_;                      // Cached grant only, no additional CO RPC.
  TokenRenewal& opens_;                            // Grant lifetime and sticky errors, shared with the renewal loop.
  std::atomic<bool> deferred_{false};              // Read-only clients never need to look up a writer lane.
  Send send_;                                      // Metadata-only RPC through the existing peer pool.
  Timers background_;                              // One lazy worker shared by all shard streams.
  std::unique_ptr<Publishers> publishers_;         // Per-shard FIFO with a shared SDK budget.
  std::atomic<uint64_t> prefetched_{0}, used_{0};  // Speculative opens and useful rollovers.
  std::atomic<uint64_t> idle_closes_{0};           // Idle append streams retired while the client remains open.
  std::mutex mutex_;                               // Only guards the lane map.
  std::unordered_map<uint16_t, std::shared_ptr<Lane>> lanes_;  // One FIFO per active shard.
  std::atomic<uint64_t> bytes_{0}, appends_{0}, syncs_{0}, commits_{0},
      errors_{0};  // Physical record bytes and operation counts.
  std::atomic<uint64_t> append_us_{0}, sync_us_{0}, publish_us_{0},
      metadata_{0};  // Cumulative microseconds and control bytes.
};
}  // namespace neofs::sdk::internal
