#pragma once

#include "metaserver/record_format.h"
#include "protocol/control_socket.h"

namespace kyte::protocol {
// The fixed envelope bounds the binary body before allocation. The header and body
// have independent checksums. Replies echo the request identity across MS failover.
class MetaIoWire {
 public:
  enum class Op : uint8_t {
    Session,
    Renew,
    EndSession,
    OpenRead,  // Blob ID. A trailing true byte forces an authoritative reload after a data-source failure.
    GetChunks,
    Stat,
    OpenWrite,
    PrepareChunkGroup,
    CommitChunkGroup,
    Checkin,
    Close,
    RepairTopology,
    WatchInstallation,
    MaintenanceMetrics,
    RequestChunkCheck,
    AuthorizeInstall,
    ListNames,
    HardLink,
    Rename,
    Unlink,
    DeleteBlob,
    QueryOperation,
    Sync,
    Truncate,
    FTruncate,
    ConfirmSync,
    RefreshReadMap,
    ListBlobs,  // Prefix, exclusive name cursor, limit and an optional trailing uint16_t namespace ID (default 1).
    RefillGroups,
    CloseHandle,
    GetTailCutGuard,
    AcquireOperationIssuer,
    CreateNamespace,
    RenameNamespace,
    SoftDeleteNamespace,
    ListNamespaces,
    ChangeLease,
    InspectLease,
    ChangeLeaseHeads,   // Bind an ordered batch of slots or publish one under a named lease.
    NamespaceUsage,     // Namespace ID and exclusive sequence cursor. Read-only aggregate over a bounded ID range.
    RenewNamedLease,    // Header ID is a heartbeat issuer and sequence scoped to the live grant.
    InspectLeaseHeads,  // Read a consistent batch of published pointers without acquiring or binding a grant.
    BatchRenewLeases,   // One heartbeat identity, independent decisions in request order.
    Last = BatchRenewLeases
  };
  struct Header {
    Op op{};                  // Metadata data-path opcode.
    uint64_t cluster_id = 0;  // Physical cluster ID from Coordinator discovery.
    uint64_t timeout_us = 0;  // Remaining RPC budget in microseconds.
    meta::OperationId id{};   // Stable control operation ID.
    uint32_t size = 0;        // Serialized body size in bytes.
    uint32_t crc = 0;         // CRC32C of the serialized body, checked separately from the header CRC.
  };
  static constexpr size_t kMaxBody = meta::RecordFormat::kMaxBytes;
  // These catalog requests carry no Blob ID. ListBlobs selects one business namespace in its body.
  static bool CatalogWithoutBlobId(Op op) {
    return op == Op::ListBlobs || op == Op::CreateNamespace || op == Op::RenameNamespace ||
           op == Op::SoftDeleteNamespace || op == Op::ListNamespaces || op == Op::ChangeLease ||
           op == Op::InspectLease || op == Op::ChangeLeaseHeads || op == Op::NamespaceUsage ||
           op == Op::RenewNamedLease || op == Op::InspectLeaseHeads || op == Op::BatchRenewLeases;
  }
  static bool Mutation(Op op) {
    return op != Op::InspectLeaseHeads && op != Op::NamespaceUsage && op != Op::InspectLease &&
           op != Op::AcquireOperationIssuer && op != Op::ListNamespaces && op != Op::GetTailCutGuard &&
           op != Op::MaintenanceMetrics && op != Op::RepairTopology && op != Op::Checkin && op != Op::Renew &&
           op != Op::OpenRead && op != Op::GetChunks && op != Op::Stat && op != Op::ListNames &&
           op != Op::QueryOperation && op != Op::ConfirmSync && op != Op::RefreshReadMap && op != Op::ListBlobs;
  }
  static bool Matches(const ControlFrame::Frame& frame);
  static void Encode(Header, std::string_view, ControlFrame::Frame&);
  static bool Decode(const ControlFrame::Frame&, Header&);
  static bool Receive(ControlChannel fd, const Header&, std::string&, const v2::local::IoDeadline&);
  // One RPC transfers a committed snapshot. Block zero shares the status frame.
  static bool SendReadMap(int fd, const Header&, const meta::BlobReadMap&, const v2::local::IoDeadline&);
  static kytestore::client::Result ReceiveReadMap(ControlChannel fd, const Header&, meta::RowReader& first,
                                                  meta::BlobId expected, meta::BlobReadMap&,
                                                  const v2::local::IoDeadline&,
                                                  kytestore::memory::InstanceBudget::Lease* retained = nullptr);

 private:
  // Version 23 uses scoped lease heartbeats. Batch renewal appends an opcode without changing prior frames.
  static constexpr std::string_view kMagic = "KBI23";
};
}  // namespace kyte::protocol
