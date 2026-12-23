#pragma once

#include <atomic>
#include <functional>
#include <mutex>

#include "components/fanout.h"
#include "index/filesystem.h"
#include "server/group.h"
#include "server/reader_history.h"
#include "server/telemetry.h"
#include "server/wal_budget.h"

namespace neofs {
class Service {
 public:
  Service(const Config& c, LeasedBackend& backend, components::Fanout helpers = {},
          Telemetry::Scheduling* counters = nullptr, WalBudget* budget = nullptr)
      : helpers_(std::move(helpers)),
        counters_(counters),
        budget_(budget),
        shard_(c.shard),
        count_(c.options.shard_count),
        backend_(backend),
        config_(c),
        directory_(std::make_unique<FileSystem>(c, backend, helpers_, lease_clock_)),
        // A small experimental segment may have insufficient room for a second batch.
        policy_(c.capacity < 2 * kSegmentIoBytes ? kMaxBatch : c.commit_items, c.commit_bytes, c.read_group_items,
                budget && c.capacity >= 2 * kSegmentIoBytes ? WalBudget::GroupItems(budget->Bytes()) : 0) {}
  using ConfirmRemote = std::function<Status(Inode)>;
  using SendCommand = std::function<Status(uint16_t, const Request&, Reply&)>;
  Status Start(uint64_t owner, ConfirmRemote confirm, SendCommand exchange = {});
  // The manager holds one shared reference per call. Withdraw closes
  // admission without waiting for storage or a suspended peer confirmation.
  void Withdraw();
  void Stop();
  kytestore_status_t Failure() const { return failure_.load(); }
  Status Snapshot(Stats& out);
  Status Maintain(bool* more = nullptr, bool* contended = nullptr);
  bool Healthy() const { return ready_ && backend_.Live(); }
  Status Handle(std::string_view bytes, std::string& response, bool coordinator = false, uint64_t sender = 0);

 private:
  Status Submit(Job&, bool* contended = nullptr);
  Status Exchange(uint16_t shard, const Request&, Reply&);
  Status Save(const NamespaceEdit&);
  Status Finish(NamespaceEdit&);
  // Caller owns one coordinator slot through decision recovery and participant release.
  Status Coordinate(size_t slot, const Request*, Inode expected = 0, uint32_t admission = 0);
  Status Broadcast(const NamespaceEdit&, Phase, uint32_t admission = 0);
  // Decision ownership crosses RPC and journal waits. A second coroutine
  // on the same OS thread must be able to try the slot without reentering
  // a native mutex. Contention is reported before the first participant.
  struct SlotGate {
    bool try_lock() noexcept { return !busy.test_and_set(std::memory_order_acquire); }
    void unlock() noexcept { busy.clear(std::memory_order_release); }
    std::atomic_flag busy{};  // Protects one pending binding through release.
  };
  struct CoordinatorSlot {
    SlotGate gate;  // Try only, never park a peer behind another edit.
    // Source name of an unresolved decision, cleared only after durable release.
    std::optional<directory_transaction::Binding> pending;
  };
  std::array<CoordinatorSlot, kEditSlots> edits_;  // Slot zero orders moves, the others serve concurrent removals.
  components::Fanout helpers_;  // One NM-wide reservation counter for reads and transaction participants.
  SendCommand exchange_;        // Authenticated NM peer calls. Immutable after Start.
  bool Recover(const Status& reason, PublishedPrefix expected);
  void RejectPendingLocked();
  void Run(Job** jobs, size_t n) noexcept;
  struct Publication {
    ChangedInodes published{};                  // For the reader proof after the durability barrier.
    size_t count = 0;                           // Consecutive jobs already applied, never replied.
    uint32_t mutations = 0;                     // Successful requests, including exact retries.
    uint64_t apply_us = 0;                      // Staging time borrowed from the previous WAL wait.
    kytestore_status_t failure = KYTESTORE_OK;  // Fatal staging error, handled on this group's turn.
  };
  void StagePublication(Job&, Publication&);
  Status CommitPublications(size_t count, uint32_t mutations);
  Publication ahead_;                     // At most one dependent prefix, owned by the current FIFO leader.
  size_t discarded_ = 0;                  // Suffix to complete with unknown outcome after failed publication.
  kytestore::BlobSdkCondition wal_wake_;  // New FIFO work or WAL completion.
  bool awaiting_jobs_ = false;            // Protected by mutex_.
  Status Confirm(Inode id, Job&, std::unique_lock<std::mutex>&);
  void Revoke(Inode id);
  Job* checking_ = nullptr;  // Single outstanding remote confirmation, protected by mutex_.
  bool UpdatesReadView(const Request&) const;
  ReaderProof Proof(const PublishedPrefix& p) const { return {shard_, p.head.high, p.head.low, p.length}; }
  void RecordChanges(std::span<Job*> jobs, ChangedInodes& published, const PublishedPrefix& previous);
  Telemetry::Scheduling* const counters_;  // Process lifetime. Optional on standalone in-memory backends.
  WalBudget* const budget_;                // Shared across all shards on the node, including takeover shards.
  const uint16_t shard_;                   // Local writer partition.
  const uint16_t count_;                   // Fixed shard count for validation before contacting another owner.
  kytestore::BlobSdkCondition confirmed_;  // Stop waits for checking_ to clear before releasing the callback.
  ConfirmRemote confirm_;                  // Validates a remote striped directory through the host's peer connection.
  LeasedBackend& backend_;                 // Checks local expiry without an MS round trip.
  const Config config_;                    // Rebuild the entire directory with the original geometry and limits.
  std::deque<std::chrono::steady_clock::time_point> recoveries_;  // Recent attempts, accessed only by the leader.
  components::LeaseClock lease_clock_;     // FIFO time survives a transient reopen under this MS grant.
  std::unique_ptr<FileSystem> directory_;  // FIFO-owned directory with separately synchronized confirmations.
  ReaderHistory readers_;                  // Committed changes only, owned by the shard FIFO.
  std::atomic<kytestore_status_t> failure_{KYTESTORE_OK};  // Terminal error before withdrawing this owner.
  std::atomic<bool> ready_{false};      // Permanently false after losing ownership or failing recovery.
  std::mutex mutex_;                    // Guards the queue and confirmations, never held over storage I/O.
  bool foreground_since_tick_ = false;  // Under mutex_. Remember traffic between maintenance passes.
  GroupPolicy policy_;                  // Fixed per-shard publication and read budgets.
  size_t claimed_ = 0;                  // FIFO prefix borrowed by Run or speculative WAL staging, under mutex_.
  std::deque<Job*> queue_;              // FIFO includes the in-flight group, bounded by peer worker count.
};
}  // namespace neofs
