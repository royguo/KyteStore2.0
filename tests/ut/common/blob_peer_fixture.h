#pragma once

#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>

#include "coordinator/membership.h"
#include "kytestore/cpp/sdk.h"
#include "protocol/control_listener.h"
#include "protocol/meta_io.h"

namespace kytestore::tests::blob_peer {
enum class Fault {
  Discovery,
  CreateReply,
  MapReply,
  ReadCrc,
  AllReadCrc,
  HandleBudget,
  AppendReply,
  CrcAndBusy,
  SlowDisk,
  PendingRemoval,
  NamePage,
  SyncReply,
  CloseReply,
  SparseFrameCrc,
  SparseBadSize,
  SparseBadStatus,
  SparseTwoStalls,
  MultiReadCrc,
  MultiReadNewMap,
  LateWriteReceipt,
  PartialWriteReceipt,
  RejectedWrite,
  DiskRetryStorm,
  CorruptWriteReceipt,
  MixedWriteRejection,
  ResizeReplyLost,
  Healthy,
  CreateBeforeCommit,
  CreateAndReceiptUnavailable,
  IssuerReplyLost,
  NameCollision,
  UnknownCreateCommit,
  BadMapRefresh,
  MissingDiskRoute,
  UnlinkRace
};
// Independently scripted disk endpoints and one serialized metadata peer.
// The optional hook runs after the peer has received and validated the entire append payload.
class BlobPeers {
 public:
  using Acknowledge = std::function<bool(size_t)>;
  struct CodedImage {
    EcLayout geometry;               // Coded stripe geometry advertised in the map.
    std::vector<std::string> units;  // Physical bytes per slot, supplied by the test oracle.
    uint64_t bad_crc = 0;            // Bit per slot whose read reply has an invalid payload checksum.
  };
  using Header = kyte::protocol::MetaIoWire::Header;
  struct PrivateGroups {
    size_t group_bytes;  // Each group ID starting at one selects a successive slice of the supplied Blob image.
    std::function<bool(const BlobPeers&, const Header&, kyte::meta::RowReader&, kyte::meta::RowWriter&)>
        reply;  // Returns true after writing the scripted response to a writer operation.
  };
  kyte::meta::ChunkPlan WritePlan(BlobId, kyte::meta::ChunkKey, bool committed, bool offline = false) const;
  unsigned Issuers() const { return issued_.load(); }
  unsigned CreateAttempts() const { return catalog_creates_.load(); }
  unsigned ReceiptQueries() const { return receipt_queries_.load(); }
  std::vector<kyte::meta::OperationId> CatalogIds() {
    std::lock_guard lock(observation_mutex_);
    return catalog_ids_;
  }
  unsigned CreateCalls() const { return creates_.load(); }
  BlobPeers(Fault, std::string data, Acknowledge acknowledge = {}, std::optional<CodedImage> image = {},
            std::optional<PrivateGroups> groups = {}, uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID);
  // Install before opening a client to gate chosen offsets without relying on replica affinity.
  void SetMapHook(std::function<void()> hook) {
    std::lock_guard lock(gate_mutex_);
    map_hook_ = std::move(hook);
  }
  void SetReadHook(std::function<void(uint64_t)> hook) {
    std::lock_guard lock(gate_mutex_);
    read_hook_ = std::move(hook);
  }
  unsigned SparseReads() const { return sparse_reads_.load(); }
  unsigned SparseRanges() const { return sparse_ranges_.load(); }
  unsigned DiskReads() const { return disk_reads_.load(); }
  uint64_t ReadSlots() const { return read_slots_.load(); }
  // Configure before opening the reader. Bind the pair to the SDK's actual affinity order, including retries.
  void SetReplicaReplies(uint64_t offset, kytestore_status_t first, kytestore_status_t alternate, uint64_t length = 1) {
    reply_length_ = length;
    first_reply_ = first;
    alternate_reply_ = alternate;
    reply_offset_ = offset;
  }
  std::string CoordinatorAddress() const { return "127.0.0.1:" + std::to_string(coordinator_.port()); }
  // Direct the mock read map to an external single-replica CS and independently control Coordinator enumeration.
  void SetReadDisk(kyte::coordinator::LiveDisk disk, uint64_t uid) {
    std::lock_guard lock(routes_mutex_);
    read_disk_.emplace(std::move(disk), uid);
  }
  void SetDiskListing(std::vector<kyte::coordinator::LiveDisk> disks) {
    std::lock_guard lock(routes_mutex_);
    listing_ = std::move(disks);
  }
  bool OperationChanged() const { return operation_changed_.load(); }
  unsigned Hits() const { return hits_.load(); }
  unsigned RemovalCalls() const { return removals_.load(); }
  unsigned AppendCalls(size_t disk) const { return append_calls_.at(disk).load(); }
  unsigned MetaRequests() const { return meta_requests_.load(); }
  unsigned CoordinatorRequests() const { return coordinator_requests_.load(); }
  unsigned ReadMapRequests() const { return map_reads_.load(); }
  unsigned ConditionalMapRequests() const { return conditional_reads_.load(); }
  unsigned ForcedMapRequests() const { return forced_reads_.load(); }
  void Recover() { enabled_ = false; }
  static constexpr BlobId kId{7, (uint64_t{KYTESTORE_DEFAULT_NAMESPACE_ID} << KYTESTORE_BLOB_SEQUENCE_BITS) | 41};

 protected:
  static constexpr unsigned kStormCallers = 8;
  static constexpr unsigned kHealthyBlob = 3 + kStormCallers;
  static constexpr unsigned kStormCooldownMs = 700;
  ChunkServerTarget Target(size_t) const;

 private:
  using Deadline = kyte::v2::local::IoDeadline;
  void Discover(int);
  void Meta(int);
  void NamespaceReply(int, const Header&, std::string_view, const Deadline&);
  void WriterReply(int, const Header&, std::string_view, const Deadline&);
  void Disk(int, size_t);
  const BlobId blob_id_;                           // Fixture Blob in the selected business catalog.
  std::atomic<unsigned> forced_reads_{0};          // OpenRead requests that must bypass the MS cache.
  std::atomic<unsigned> conditional_reads_{0};     // RefreshReadMap requests carrying the reader's cached stamp.
  std::atomic<unsigned> meta_requests_{0};         // All received MS frames, including failed attempts.
  std::atomic<unsigned> coordinator_requests_{0};  // Coordinator discovery and disk resolution calls.
  const Acknowledge acknowledge_;
  const std::optional<CodedImage> image_;
  const std::optional<PrivateGroups> groups_;
  std::atomic<unsigned> creates_{0};
  std::atomic<uint64_t> read_slots_{0};
  std::atomic<uint64_t> reply_offset_{UINT64_MAX};             // Byte covered by scripted reads, disabled by default.
  std::atomic<uint64_t> reply_length_{1};                      // Length in bytes of the scripted interval.
  std::atomic<int> first_slot_{-1};                            // First replica asked for that byte, -1 before arrival.
  std::atomic<kytestore_status_t> first_reply_{KYTESTORE_OK};  // Response on the first selected replica.
  std::atomic<kytestore_status_t> alternate_reply_{KYTESTORE_OK};  // Response on its sibling.

 protected:
  std::function<void()> map_hook_;           // Hold a scripted MS reply without delaying other peer endpoints.
  std::function<void(uint64_t)> read_hook_;  // Optional read barrier invoked with the physical offset.
  std::mutex gate_mutex_;
  std::condition_variable gate_;
  bool hold_disk_ = false;        // Keep the slow disk blocked until the test releases it.
  unsigned slow_arrived_ = 0;     // Physical RPCs received by the blocked disk under the gate.
  bool healthy_arrived_ = false;  // The healthy disk obtained a permit while its peer was blocked.
  Fault fault_;
  const std::string data_;
  std::atomic<bool> enabled_{true}, operation_changed_{false};
  std::atomic<unsigned> hits_{0};
  std::atomic<unsigned> sparse_ranges_{0};  // Number of requested runs, including retries.
  std::atomic<unsigned> sparse_reads_{0};   // Valid MultiReadChunk requests observed across all replica peers.
  std::atomic<unsigned> map_reads_{0}, disk_reads_{0};
  std::atomic<bool> reject_stat_{false};
  std::atomic<unsigned> disk_probes_{0}, check_hints_{0};
  std::atomic<unsigned> replacements_{0}, notified_{0};
  std::atomic<unsigned> merged_crc_{0};
  std::atomic<bool> publish_last_byte_{false};
  std::atomic<int> bad_disk_{-1}, short_disk_{-1};
  std::atomic<uint64_t> short_end_{0};
  std::atomic<bool> short_all_{false};
  std::atomic<unsigned> short_reports_{0};
  std::vector<std::atomic<unsigned>> append_calls_;
  // Catalog requests are serialized by the single mock MS listener worker.
  std::atomic<unsigned> issued_{0}, catalog_creates_{0}, receipt_queries_{0};
  std::mutex observation_mutex_;
  std::mutex routes_mutex_;
  std::vector<kyte::coordinator::LiveDisk> listing_;
  std::optional<std::pair<kyte::coordinator::LiveDisk, uint64_t>> read_disk_;
  std::vector<kyte::meta::OperationId> catalog_ids_;
  bool created_ = false;
  kyte::protocol::MetaIoWire::Op removal_op_ = kyte::protocol::MetaIoWire::Op::DeleteBlob;
  kyte::meta::OperationId removal_id_{}, sync_operation_{}, resize_operation_{};
  kyte::meta::OperationId close_operation_{};  // First lost close decision, reused by all retries.
  std::string close_request_;                  // Serialized writer evidence required for that decision.
  std::atomic<unsigned> removals_{0};
  std::pair<uint64_t, uint64_t> operation_{};
  std::vector<kyte::protocol::ControlListener> disks_;
  kyte::protocol::ControlListener meta_, coordinator_;
};
}  // namespace kytestore::tests::blob_peer
