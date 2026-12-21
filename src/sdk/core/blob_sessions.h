#pragma once
#include <atomic>
#include <map>

#include "blob_directory.h"
#include "sdk/runtime/blob_condition.h"
#include "sdk/runtime/blob_scheduler.h"

namespace kytestore::blob {
class BlobHandleState;
struct BlobWriterLease {
  std::weak_ptr<BlobHandleState> handle;  // Published under the registry lock after Open succeeds.
  BlobId id{};                            // Blob whose owner is being renewed.
  kyte::meta::SessionLease lease;         // MS-issued session and acknowledged renewal sequence.
  std::atomic<uint64_t> expires{0};       // Local monotonic lease expiry in microseconds.
  uint64_t renew_at = 0;                  // Next scheduled renewal in microseconds.
  uint64_t reported_end = 0;              // Group-relative end already reported to MS.
  uint64_t reported_group = 0;            // Group for which that end was reported.
  std::mutex mutex;                       // Protects progress shared with background check-in.
  kyte::meta::WriterProgress progress;    // Last writer position and receipt evidence.
  // Foreground ownership is serialized by the handle. Publication skips a
  // transition until its writes become visible under the short snapshot lock.
  struct Updating {
    explicit Updating(BlobWriterLease& w) : writer(w) {
      std::lock_guard lock(w.mutex);
      w.updating = true;
    }
    ~Updating() {
      std::lock_guard lock(writer.mutex);
      writer.updating = false;
    }
    BlobWriterLease& writer;  // Writer lease whose update flag this scope holds.
  };
  bool updating = false;            // Foreground mutation is changing the progress snapshot.
  bool ready = false;               // Writer setup completed and check-in may run.
  std::atomic<bool> closed{false};  // Stop renewing this session.
};

// Renewal and optional progress publication share a clock across this SDK's
// writers. The scheduler never holds the writer lock during a metadata RPC.
class BlobSessions {
 public:
  BlobSessions(BlobDirectory& directory, memory::InstanceBudget& memory, BlobScheduler& scheduler)
      : directory_(directory), scheduler_(scheduler), stack_(memory) {}
  ~BlobSessions();
  void Attach(BlobWriterLease& lease, std::weak_ptr<BlobHandleState> owner);
  std::shared_ptr<BlobHandleState> Find(BlobId);
  Status Start(BlobId, const std::shared_ptr<BlobWriterLease>&);

 private:
  void Run();
  void Maintain(BlobWriterLease&);
  BlobDirectory& directory_;
  BlobScheduler& scheduler_;  // Owns the lease timer coroutine.
  memory::InstanceBudget::Lease stack_;
  std::mutex mutex_;
  BlobCondition wake_;
  std::multimap<uint64_t, std::weak_ptr<BlobWriterLease>> writers_;
  bool starting_ = false, running_ = false;  // First writer waits for successful coroutine admission.
  std::atomic<bool> stopping_{false};
};
}  // namespace kytestore::blob
