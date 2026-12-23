#pragma once

#include "storage/format.h"

namespace kytestore::tree::detail {
// A permit serializes a logical operation, not a worker thread. In particular,
// never hold the condition mutex while the owner is suspended on storage.
class Gate {
 public:
  struct Guard {
    explicit Guard(Gate& gate) : gate(gate) {
      std::unique_lock lock(gate.mutex_);
      // A producer may immediately submit another commit after a wake-up.
      // Reserve arrival order so it cannot indefinitely delay manifest publication.
      const auto ticket = gate.next_++;
      gate.changed_.wait(lock, [&] { return gate.serving_ == ticket; });
    }
    ~Guard() {
      {
        std::lock_guard lock(gate.mutex_);
        ++gate.serving_;
      }
      gate.changed_.notify_all();
    }
    Guard(const Guard&) = delete;
    Gate& gate;  // Permit released on every return path.
  };

 private:
  uint64_t next_ = 0, serving_ = 0;  // Next ticket and current owner in FIFO order.
  std::mutex mutex_;                 // Only protects the two ticket counters.
  BlobSdkCondition changed_;         // Waiters park without blocking an SDK worker.
};
class Engine : public std::enable_shared_from_this<Engine> {
 public:
  Engine(BlobSdkRuntime runtime, std::shared_ptr<Context> context, bool sequenced)
      : context(std::move(context)), runtime_(std::move(runtime)), sequenced_(sequenced) {}
  Status Recover();
  Status Submit(const Rows& rows, std::optional<uint64_t> expected, PreparedCommit* prepare = nullptr);
  Status Finish(PreparedCommit& pending);
  Status Checkpoint(bool compact, bool exclusive = false);
  Status Flush();
  Status Close();
  Statistics Stats() const;
  Snapshot Read() const;
  std::shared_ptr<Context> context;  // Also retained by readers beyond the writer lifetime.
 private:
  Status State() const;  // Caller holds mutex_.
  Status Unknown(Status error);
  Status Install(Snapshot next, std::string_view frame);  // Requires the writer permit.
  void Schedule();
  void Done(Status status);
  void Collect();
  BlobSdkRuntime runtime_;                 // Supplied by the upper layer.
  const bool sequenced_;                   // The caller owns all checkpoint IO on a serial executor.
  Gate writer_, maintenance_;              // If both are needed, acquire maintenance first.
  mutable std::mutex mutex_;               // Protects snapshots, status, WAL length and statistics.
  BlobSdkCondition drained_;               // Shutdown joins the last accepted maintenance job.
  bool pending_ = false, closed_ = false;  // No new submissions after close begins.
  Status failure_, background_;            // Unknown durability stops all future writes until reopen.
  Snapshot live_, anchor_;                 // Latest in-memory root and last durable manifest respectively.
  uint64_t tail_ = 0;                      // WAL bytes that are physically present, including skipped batches.
  uint64_t generation_ = 0;                // Last allocated metadata segment identifier.
  Segments segments_;                      // Owned by maintenance. Weak refs protect in-flight readers.
  Statistics stats_;                       // Cumulative I/O counts and latest durable checkpoint.
};
}  // namespace kytestore::tree::detail
