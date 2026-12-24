#pragma once
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

#include "client/types.h"
#include "common/crc32c.h"
#include "kytestore/c/io_limits.h"
#include "protocol/disk_seal.h"
namespace kytestore::wire {
inline constexpr uint64_t kMagic = 0x4b59544500000018ULL;
inline constexpr size_t kHardLimit = KYTESTORE_IO_HARD_LIMIT;
inline constexpr size_t kMaxErrorBytes = 4096;
inline constexpr size_t kWorkQuantum = 1U << 20;
using Header = std::array<unsigned char, 80>;
// Append replies use header slot 2 for the byte count of this prefix plus node/disk names.
using AppendFields = std::array<unsigned char, 32>;
enum class AppendSlot : size_t {
  Chunk = 0,        // Physical Chunk ID named by the receipt.
  ObservedEof = 1,  // Local logical EOF observed by CS in bytes.
  UniqueId = 2,     // Disk-local physical incarnation.
  NodeBytes = 3,    // Bytes of node ID following this prefix, with disk ID in the remaining identity bytes.
};
inline constexpr size_t kMaxAppendPrefix = AppendFields{}.size() + KYTESTORE_NODE_ID_MAX + KYTESTORE_DISK_ID_MAX;
using InstanceFields = std::array<unsigned char, 8>;
enum class InstanceSlot : size_t { UniqueId };
// Delete stores its delivery mode in the Offset word. The UID remains in the CRC-protected request body.
enum class DeleteMode : uint64_t { Confirm, Notify };
enum class SealMode : uint64_t { FinalizeAtSize, FreezeAtLocalEnd, PhysicalBatch, NotifyBatch };
using SealFields = std::array<unsigned char, 40>;
enum class SealSlot : size_t {
  Revision,           // Authority revision of the seal decision.
  Time,               // Authority-supplied seal timestamp.
  UniqueId,           // Disk-local incarnation to change.
  WriterEpoch,        // Writer epoch contained in the freeze token.
  FreezeOperationId,  // Persistent freeze decision consumed by final seal.
};
using DiskSealFields = std::array<unsigned char, protocol::kDiskSealBytes>;
enum class DiskSealSlot : size_t { Task, Chunk, Uid, Revision, Time, End };
using RepairFields = std::array<unsigned char, 32>;
using RepairReply = std::array<unsigned char, 24>;
enum class RepairSlot : size_t {
  Kind,       // Range repair or whole-instance replacement.
  FirstPage,  // First physical data page of the range.
  PageCount,  // Number of consecutive pages.
  TimeoutUs,  // Repair call budget in microseconds.
};
enum class RepairReplySlot : size_t {
  UniqueId,       // Repaired disk-local incarnation.
  VerifiedBytes,  // Byte count verified by repair.
  Published,      // Nonzero if the repaired instance was installed.
};
using ReplicaFields = std::array<unsigned char, 64>;
enum class ReplicaSlot : size_t {
  UniqueId,      // Disk-local physical incarnation.
  Eof,           // Observed logical EOF in bytes.
  SealTime,      // Local seal timestamp.
  Disposition,   // Lifecycle phase and health bits.
  Capacity,      // Configured logical capacity in bytes.
  Profile,       // Encoded allocation policy and diagnostic layout.
  ReadableEnd,   // Exclusive end of the readable prefix in bytes.
  SealRevision,  // Authority revision of the seal.
};
using InfoFields = std::array<unsigned char, 128 + KYTESTORE_MAX_DAMAGE_RANGES * 16>;
enum class Operation : uint64_t {
  Create = 1,
  Append = 2,
  Read = 3,
  Sync = 4,
  Delete = 5,
  Trim = 6,
  Info = 7,
  Inventory = 8,
  MarkReadOnly = 9,
  OpenReplica = 10,
  Repair = 11,
  ReplicaInfo = 12,
  ScheduleInstall = 13,
  Quarantine = 14,
  Seal = 15,
  BindTarget = 16,
  MultiReadChunk = 17,  // UID-bound sparse read. Offset holds the range count and Length the sum of payload bytes.
  BatchRead = 18,       // One RTC, independent Chunk identities and status words in request order.
  TrimRanges = 19,      // One sealed UID, an array of complete-cluster page ranges.
};
// The fixed header contains ten big-endian 64-bit words. Several replies reuse request slots. Interpret each
// word only after checking direction and operation. The CRC calculation first zeros the checksum word.
enum class HeaderSlot : size_t {
  Magic = 0,              // Protocol family and version signature.
  OperationOrStatus = 1,  // Request opcode with origin flags, or the primary response status.
  ChunkId = 2,            // Request Chunk ID, or the append-observation prefix length in a reply.
  Offset = 3,             // Operation-specific byte offset or the assigned append offset in a reply.
  CreatedUid = 3,         // Create reply alias for the new physical incarnation.
  Length = 4,             // Operation-specific request length or total reply body size in bytes.
  Tag = 5,                // Correlation tag echoed by the response.
  Crc = 6,               // CRC32C over the canonical frame. Append also carries a separate header CRC in the high word.
  UniqueId = 7,          // Physical identity or operation-specific request argument.
  SealMode = 7,          // Seal request variant carried in the same word as UniqueId.
  BindCapabilities = 7,  // Negotiated optional features, only on a successful TCP bind response.
  ResponseCause = 7,     // Underlying cause code in a response.
  TraceId = 8,           // Optional end-to-end trace identifier, zero disables tracing.
  MaxTimeoutMs = 9,      // Slow-trace threshold in milliseconds with the high bit selecting forced logging.
};
enum class InfoSlot : size_t {
  Length = 0,          // Observed local EOF in bytes.
  Capacity = 1,        // Configured logical capacity in bytes.
  Disposition = 2,     // Encoded lifecycle phase and replica health.
  SealTime = 3,        // Timestamp of the local seal.
  ChunkJournalSn = 4,  // Latest durable Chunk lifecycle journal sequence.
  RecoveryFlags = 5,   // Recovery observations as a bitmask.
  Preallocate = 6,     // Nonzero if preallocation was requested.
  ReadableEnd = 7,     // Exclusive end of the safely readable prefix in bytes.
  SealRevision,        // Revision of the authoritative seal decision.
  FinalSize,           // Logical EOF requested by the seal decision.
  TargetTime,          // Seal timestamp requested by the authority.
  DamageReasons,       // Bitmask of recorded damage reasons.
  RangeCount,          // Number of populated page ranges.
  UniqueId,            // Physical incarnation on this disk.
  FirstRange,          // First (page index, page count) pair in the fixed-size range area.
  WriterEpoch = FirstRange + 2 * KYTESTORE_MAX_DAMAGE_RANGES,  // Writer generation in the applied freeze token.
  FreezeOperationId,                                           // Persistent MS freeze decision identifier.
};
// Protocol layouts and canonical CRC rules; independent of Photon or sockets.
class FrameCodec {
 public:
  static kytestore_trace_options_t TraceOptions(const Header& h) noexcept {
    const auto id = Decode(h, HeaderSlot::TraceId);
    if (!id) return {};
    const auto word = Decode(h, HeaderSlot::MaxTimeoutMs);
    return {id, word & (kForceLog - 1), word >> 63};
  }
  static constexpr uint64_t kForceLog = uint64_t{1} << 63;
  static void SetTraceOptions(Header& h, kytestore_trace_options_t trace) noexcept {
    Encode(h, HeaderSlot::TraceId, trace.trace_id);
    const auto timeout = std::min(trace.max_timeout_ms, kForceLog - 1);
    Encode(h, HeaderSlot::MaxTimeoutMs, trace.trace_id ? timeout | (trace.force_log ? kForceLog : 0) : 0);
  }
  static Header ResponseHeader(const Header& request) noexcept {
    Header reply{};
    Encode(reply, HeaderSlot::Magic, kMagic);
    Encode(reply, HeaderSlot::Tag, Decode(request, HeaderSlot::Tag));
    const auto id = Decode(request, HeaderSlot::TraceId);
    if (id) {
      Encode(reply, HeaderSlot::TraceId, id);
      Encode(reply, HeaderSlot::MaxTimeoutMs, Decode(request, HeaderSlot::MaxTimeoutMs));
    }
    return reply;
  }
  static Header RequestInlineHeader(const Header& request) {
    auto reply = ResponseHeader(request);
    Encode(reply, HeaderSlot::OperationOrStatus, kRequestInline);
    Encode(reply, HeaderSlot::Crc, HeaderCrc(reply));
    return reply;
  }
  static constexpr bool RequiresInstance(Operation op) {
    return op == Operation::Delete || op == Operation::Trim || op == Operation::Sync;
  }
  static constexpr bool IsRead(Operation op) {
    return op == Operation::Read || op == Operation::MultiReadChunk || op == Operation::BatchRead;
  }
  static constexpr uint64_t BodyBytes(Operation op, uint64_t length, uint64_t offset = 0) {
    if (op == Operation::BatchRead) return offset * 4 * sizeof(uint64_t);
    if (op == Operation::TrimRanges) return length;
    if (op == Operation::MultiReadChunk) return offset * 2 * sizeof(uint64_t);
    if (RequiresInstance(op)) return InstanceFields{}.size();
    return op == Operation::Append || op == Operation::Repair || op == Operation::Seal ? length : 0;
  }
  static constexpr size_t kMaxTargetBytes = 2 + KYTESTORE_NODE_ID_MAX + KYTESTORE_DISK_ID_MAX;
  static std::string EncodeTarget(const ChunkServerTarget& target) {
    std::string body;
    body.reserve(2 + target.node_id.size() + target.disk_id.size());
    body.push_back(static_cast<char>(target.node_id.size()));
    body.push_back(static_cast<char>(target.disk_id.size()));
    body.append(target.node_id).append(target.disk_id);
    return body;
  }
  static bool DecodeTarget(std::string_view body, ChunkServerTarget& target) {
    if (body.size() < 2) return false;
    const size_t node = static_cast<unsigned char>(body[0]), disk = static_cast<unsigned char>(body[1]);
    if (!node || !disk || disk > KYTESTORE_DISK_ID_MAX || body.size() != 2 + node + disk ||
        body.find('\0', 2) != body.npos)
      return false;
    target.node_id = body.substr(2, node);
    target.disk_id = body.substr(2 + node, disk);
    return true;
  }
  // Bits 16..22 advertise the number of registered SDK ranges after this header on a negotiated RDMA stream.
  static constexpr unsigned kMaxDirectRanges = 64;
  static constexpr uint64_t kDirectCountMask = 0x7fULL << 16;
  static unsigned DirectCount(uint64_t word) { return unsigned((word & kDirectCountMask) >> 16); }
  static void SetDirectCount(Header& h, unsigned count) {
    Encode(h, HeaderSlot::OperationOrStatus, Decode(h, HeaderSlot::OperationOrStatus) | (uint64_t(count) << 16));
  }
  static constexpr uint64_t kDirectReadComplete = 0x4b445201;  // Successful read reply Offset after DMA completion.
  static constexpr uint64_t kRequestInline = 0x4b494e01;       // Intermediate status asking for the same Append body.
  static constexpr uint64_t kGroupedAppend = 1ULL << 8;
  template <size_t N, class Slot>
  static void Encode(std::array<unsigned char, N>& h, Slot slot, uint64_t value) {
    for (size_t i = 0; i < 8; ++i)
      h[static_cast<size_t>(slot) * 8 + i] = static_cast<unsigned char>(value >> (56 - i * 8));
  }
  template <size_t N, class Slot>
  static uint64_t Decode(const std::array<unsigned char, N>& h, Slot slot) {
    uint64_t value = 0;
    for (size_t i = 0; i < 8; ++i) value = (value << 8) | h[static_cast<size_t>(slot) * 8 + i];
    return value;
  }
  static uint32_t HeaderCrc(const Header& h) {
    Header canonical = h;
    Encode(canonical, HeaderSlot::Crc, 0);
    return kyte::v2::local::Crc32c({reinterpret_cast<const char*>(canonical.data()), canonical.size()});
  }
  static uint64_t OperationWord(Operation op, client::RequestOrigin source, bool grouped = false) {
    return static_cast<uint64_t>(op) | (static_cast<uint64_t>(source) << 56) | (grouped ? kGroupedAppend : 0);
  }
  static Operation GetOperation(uint64_t word) { return static_cast<Operation>(word & 0xff); }
  static uint64_t GetSource(uint64_t word) { return word >> 56; }
  static constexpr bool RequiresInternalSource(Operation op) {
    return op == Operation::TrimRanges || op == Operation::Inventory || op == Operation::OpenReplica ||
           op == Operation::ReplicaInfo || op == Operation::Repair || op == Operation::Quarantine ||
           op == Operation::ScheduleInstall;
  }
  static bool OneWay(const Header& request) {
    const auto op = GetOperation(Decode(request, HeaderSlot::OperationOrStatus));
    return (op == Operation::Seal && Decode(request, HeaderSlot::SealMode) == uint64_t(SealMode::NotifyBatch)) ||
           (op == Operation::Delete && Decode(request, HeaderSlot::Offset) == uint64_t(DeleteMode::Notify));
  }
  static bool ValidOperation(uint64_t word) {
    const auto op = GetOperation(word);
    if (GetSource(word) > 1 || (word & 0x00ffffffffffff00ULL & ~(kGroupedAppend | kDirectCountMask)) ||
        op < Operation::Create ||
        (op > Operation::Seal && op != Operation::MultiReadChunk && op != Operation::BatchRead &&
         op != Operation::TrimRanges) ||
        ((op == Operation::MultiReadChunk || op == Operation::BatchRead) &&
         GetSource(word) != uint64_t(client::RequestOrigin::Sdk)))
      return false;
    if (DirectCount(word) &&
        (DirectCount(word) > kMaxDirectRanges || GetSource(word) != uint64_t(client::RequestOrigin::Sdk) ||
         (op != Operation::Append && op != Operation::Read)))
      return false;
    return op == Operation::Append || !(word & kGroupedAppend);
  }
  static ReplicaFields EncodeReplica(const client::ReplicaDescriptor& descriptor) {
    ReplicaFields f{};
    Encode(f, ReplicaSlot::UniqueId, descriptor.unique_id);
    Encode(f, ReplicaSlot::Eof, descriptor.length);
    Encode(f, ReplicaSlot::SealTime, descriptor.seal_time);
    Encode(f, ReplicaSlot::Capacity, descriptor.options.capacity);
    Encode(f, ReplicaSlot::Profile, descriptor.options.Flags());
    Encode(f, ReplicaSlot::Disposition, descriptor.disposition.Encode());
    Encode(f, ReplicaSlot::ReadableEnd, descriptor.readable_end);
    Encode(f, ReplicaSlot::SealRevision, descriptor.seal_revision);
    return f;
  }
  static bool ValidSealBatchSize(size_t bytes) {
    return bytes && bytes <= sizeof(DiskSealFields) * protocol::kDiskSealBatch && bytes % sizeof(DiskSealFields) == 0;
  }
  static std::string EncodeSealBatch(std::span<const protocol::DiskSeal> seals) {
    if (seals.empty() || seals.size() > protocol::kDiskSealBatch) return {};
    std::string body(seals.size() * sizeof(DiskSealFields), 0);
    size_t at = 0;
    for (const auto& s : seals) {
      DiskSealFields fields;
      Encode(fields, DiskSealSlot::Task, s.task);
      Encode(fields, DiskSealSlot::Chunk, s.chunk);
      Encode(fields, DiskSealSlot::Uid, s.uid);
      Encode(fields, DiskSealSlot::Revision, s.revision);
      Encode(fields, DiskSealSlot::Time, s.time);
      Encode(fields, DiskSealSlot::End, s.end);
      std::memcpy(body.data() + at, fields.data(), fields.size());
      at += fields.size();
    }
    return body;
  }
  static protocol::DiskSeal DecodeDiskSeal(const char* bytes) {
    DiskSealFields f;
    std::memcpy(f.data(), bytes, f.size());
    return {Decode(f, DiskSealSlot::Task),     Decode(f, DiskSealSlot::Chunk), Decode(f, DiskSealSlot::Uid),
            Decode(f, DiskSealSlot::Revision), Decode(f, DiskSealSlot::Time),  Decode(f, DiskSealSlot::End)};
  }
  static SealFields EncodeSeal(uint64_t uid, uint64_t revision, uint64_t time, ChunkFreezeToken token) {
    SealFields fields{};
    Encode(fields, SealSlot::UniqueId, uid);
    Encode(fields, SealSlot::Revision, revision);
    Encode(fields, SealSlot::Time, time);
    Encode(fields, SealSlot::WriterEpoch, token.writer_epoch);
    Encode(fields, SealSlot::FreezeOperationId, token.freeze_operation_id);
    return fields;
  }
  static bool DecodeReplica(const ReplicaFields& f, client::ReplicaDescriptor& d) {
    client::ReplicaDescriptor decoded = {Decode(f, ReplicaSlot::UniqueId),   Decode(f, ReplicaSlot::Eof),
                                         Decode(f, ReplicaSlot::SealTime),   {},
                                         {Decode(f, ReplicaSlot::Capacity)}, Decode(f, ReplicaSlot::ReadableEnd)};
    if (!decoded.unique_id || !decoded.options.SetFlags(Decode(f, ReplicaSlot::Profile)) ||
        !ValidView(decoded, Decode(f, ReplicaSlot::Disposition)))
      return false;
    decoded.seal_revision = Decode(f, ReplicaSlot::SealRevision);
    d = decoded;
    return true;
  }
  static InfoFields EncodeInfo(const client::ChunkInfo& info) {
    InfoFields fields{};
    Encode(fields, InfoSlot::Length, info.length);
    Encode(fields, InfoSlot::Capacity, info.capacity);
    Encode(fields, InfoSlot::SealTime, info.seal_time);
    Encode(fields, InfoSlot::ChunkJournalSn, info.chunk_journal_sn);
    Encode(fields, InfoSlot::RecoveryFlags, info.recovery_flags);
    Encode(fields, InfoSlot::Preallocate, info.preallocate);
    Encode(fields, InfoSlot::Disposition, info.disposition.Encode());
    Encode(fields, InfoSlot::ReadableEnd, info.readable_end);
    Encode(fields, InfoSlot::SealRevision, info.seal_revision);
    Encode(fields, InfoSlot::FinalSize, info.final_size);
    Encode(fields, InfoSlot::TargetTime, info.target_seal_time);
    Encode(fields, InfoSlot::UniqueId, info.unique_id);
    Encode(fields, InfoSlot::WriterEpoch, info.freeze.writer_epoch);
    Encode(fields, InfoSlot::FreezeOperationId, info.freeze.freeze_operation_id);
    Encode(fields, InfoSlot::DamageReasons, info.damage_reasons);
    Encode(fields, InfoSlot::RangeCount, info.damage_range_count);
    for (size_t i = 0; i < info.damage_range_count; ++i) {
      Encode(fields, size_t(InfoSlot::FirstRange) + 2 * i, info.damaged_pages[i].first);
      Encode(fields, size_t(InfoSlot::FirstRange) + 2 * i + 1, info.damaged_pages[i].count);
    }
    return fields;
  }
  static bool DecodeInfo(const InfoFields& fields, uint64_t id, client::ChunkInfo& info) {
    const auto flags = Decode(fields, InfoSlot::RecoveryFlags);
    constexpr uint64_t known_flags = client::kRecovered | client::kTailRolledBack | client::kWriteRecoveryRequired |
                                     client::kRecoveryRetryPending | KYTESTORE_REPAIR_INSTALLED;
    const auto preallocate = Decode(fields, InfoSlot::Preallocate);
    if ((flags & ~known_flags) || preallocate > 1) return false;
    client::ChunkInfo decoded = {id,
                                 Decode(fields, InfoSlot::Length),
                                 Decode(fields, InfoSlot::Capacity),
                                 Decode(fields, InfoSlot::SealTime),
                                 Decode(fields, InfoSlot::ChunkJournalSn),
                                 {},
                                 static_cast<uint32_t>(flags),
                                 bool(preallocate),
                                 Decode(fields, InfoSlot::ReadableEnd)};
    if (!ValidView(decoded, Decode(fields, InfoSlot::Disposition)) ||
        ((flags & client::kRecoveryRetryPending) && decoded.disposition.health != ReplicaHealth::BrokenReadOnly))
      return false;
    decoded.unique_id = Decode(fields, InfoSlot::UniqueId);
    if (!decoded.unique_id) return false;
    decoded.seal_revision = Decode(fields, InfoSlot::SealRevision);
    decoded.freeze = {Decode(fields, InfoSlot::WriterEpoch), Decode(fields, InfoSlot::FreezeOperationId)};
    if (!decoded.disposition.ValidFreezeOperationIdentity(decoded.freeze, decoded.seal_revision)) return false;
    decoded.final_size = Decode(fields, InfoSlot::FinalSize);
    decoded.target_seal_time = Decode(fields, InfoSlot::TargetTime);
    const auto reasons = Decode(fields, InfoSlot::DamageReasons), ranges = Decode(fields, InfoSlot::RangeCount);
    if ((reasons & ~uint64_t(KYTESTORE_DAMAGE_ALL)) || ranges > KYTESTORE_MAX_DAMAGE_RANGES ||
        (ranges && !(reasons & KYTESTORE_DAMAGE_PAGE_CRC)) ||
        (!decoded.seal_revision && (decoded.final_size || decoded.target_seal_time)))
      return false;
    decoded.damage_reasons = reasons;
    decoded.damage_range_count = ranges;
    uint64_t end = 0;
    for (size_t i = 0; i < ranges; ++i) {
      const auto first = Decode(fields, size_t(InfoSlot::FirstRange) + i * 2),
                 count = Decode(fields, size_t(InfoSlot::FirstRange) + i * 2 + 1);
      if (!count || first > UINT64_MAX - count || (i && first <= end)) return false;
      decoded.damaged_pages[i] = {first, count};
      end = first + count;
    }
    info = decoded;
    return true;
  }

 private:
  template <class View>
  static bool ValidView(View& view, uint64_t axes) {
    if (!view.disposition.Decode(axes)) return false;
    return view.disposition.health == ReplicaHealth::BrokenReadOnly
               ? view.readable_end <= view.length
               : view.readable_end == view.disposition.ReadableEnd(view.length, UINT64_MAX);
  }
};
}  // namespace kytestore::wire
