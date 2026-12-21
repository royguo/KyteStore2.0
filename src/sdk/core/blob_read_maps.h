#pragma once
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <tuple>

#include "blob_directory.h"
#include "blob_metrics.h"
#include "sdk/runtime/blob_condition.h"

namespace kytestore::blob {
// Handles keep independent views. Only concurrent fault-driven lookups from the
// same published view share the new immutable map and its memory reservation.
class BlobReadMaps {
 public:
  struct Snapshot {
    BlobDirectory::Lease charge;  // SDK memory charge retained by the snapshot.
    kyte::meta::BlobReadMap map;  // Immutable published Blob routing map.
  };
  using View = std::shared_ptr<const Snapshot>;

  BlobReadMaps(BlobDirectory& directory, BlobMetrics& metrics, memory::InstanceBudget& memory)
      : directory_(directory), metrics_(metrics), memory_(memory) {}
  Status Open(BlobId id, View& out) { return Fetch(id, out, Request::Open); }
  Status Refresh(BlobId, BlobMetrics::Refresh, View&, bool empty_suffix = false);
  static bool RetryAfterRefresh(BlobMetrics::Refresh reason, const kyte::meta::ReadMapInfo& old, const View& current) {
    const auto& now = current->map.info;
    return reason == BlobMetrics::StaleSource || !old.map_version || old.map_version != now.map_version ||
           old.eof != now.eof || old.first != now.first;
  }

 private:
  enum class Request { Open, Compare, Reload };
  Status Fetch(BlobId, View&, Request);
  struct Pending {
    explicit Pending(BlobDirectory::Lease reservation) : charge(std::move(reservation)) {}
    BlobDirectory::Lease charge;  // Memory held by this shared refresh.
    BlobCondition ready;          // Notifies callers waiting on the same refresh.
    View snapshot;                // Validated map returned to waiting readers.
    Status status;                // Final refresh status.
    bool done = false;            // The lookup has completed.
  };
  using Key = std::tuple<uint64_t, uint64_t, uint64_t, uint64_t>;  // Blob ID, map version, published EOF.
  BlobDirectory& directory_;
  BlobMetrics& metrics_;
  memory::InstanceBudget& memory_;
  std::mutex mutex_;
  std::map<Key, std::shared_ptr<Pending>> pending_;
};
}  // namespace kytestore::blob
