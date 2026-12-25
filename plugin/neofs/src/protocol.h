#pragma once

#include <optional>
#include <span>
#include <utility>

#include "format/open.h"
#include "format/reader_proof.h"
#include "index/placement.h"
#include "kytestore/cpp/peer.h"
#include "model.h"

namespace neofs {
inline constexpr uint32_t kNameLimit = 255;
// Bound both request dimensions. The largest component names still fit in a single peer frame.
inline constexpr size_t kCreateItems = kMaxIngestRpcFiles;
inline constexpr size_t kCreateBytes = kMaxIngestRpcBytes;
// One upload frame still has one reply. Cap it at the existing byte
// budget for a create batch, and use the older limit on legacy owners.
inline constexpr uint32_t kLegacyUploadBytes = 4 * kMaxRangeBytes;
inline constexpr uint32_t kUploadBytes = kMaxIngestRpcBytes;
inline constexpr uint32_t kRangeReplyBytes = 4 * kMaxRangeBytes;
inline constexpr size_t kCreateHeaderBytes = 35;  // Fixed prefix, empty name and data, limits and count.
inline constexpr size_t kMessageBytes = kCreateBytes + kCreateItems * (kNameLimit + 8) + kCreateHeaderBytes;
inline constexpr size_t kResultHeaderBytes =
    45;  // Status, inode, type, size, links, two timestamps and payload length.
inline constexpr size_t kPeerBytes = kMessageBytes + 16;
static_assert(kPeerBytes <= 16u << 20);  // Blob Peer transport limit.
static_assert(kRangeReplyBytes + kResultHeaderBytes * kMaxReadRpcItems + 19 <= kMessageBytes);
static_assert(19 + (kMaxFileBytes + kResultHeaderBytes) * kMaxReadRpcItems <= kMessageBytes);
static_assert(kCreateHeaderBytes + (kNameLimit + 8) * kMaxReadRpcItems <= kMessageBytes);
static_assert(kCreateHeaderBytes + (kNameLimit + 8) * kMaxLookupRpcItems <= kMessageBytes);
static_assert(19 + kResultHeaderBytes * kMaxLookupRpcItems <= kMessageBytes);
static_assert(kUploadBytes + kNameLimit + 51 <= kMessageBytes);
inline constexpr uint32_t kTimeoutMs = 15000;
// Owner capability in the NeoFS topology scope. Old owners advertise zero.
inline constexpr uint8_t kHandleRangesV1 = 1u << 0;
inline constexpr uint8_t kLargeUpload = 1u << 1;
inline constexpr uint8_t kReadExtentsV1 = 1u << 2;    // Owner may return immutable Data Blob ranges.
inline constexpr uint8_t kReaderTokensV1 = 1u << 3;   // Pull-only grants and reusable extent runs.
inline constexpr uint8_t kReaderChangesV1 = 1u << 6;  // Accept a previous proof on the existing heartbeat.
inline constexpr uint8_t kOpenInfoV1 = 1u << 7;       // Read-only Open can project attributes at the grant.
enum class Op : uint8_t {
  Lookup = 1,
  List,
  Read,
  Stats,
  CheckDirectory,
  PRead,
  ReadRanges,
  Mkdir,
  MkdirStriped,
  Create,
  Write,
  Unlink,
  Rmdir,
  Link,
  Rename,
  Replace,
  Append,
  PWrite,
  Truncate,
  OpenFile,
  RenewFile,
  CloseFile,
  Ingest,
  SetTimes,
  Maintain,
  Transaction,
  Coordinate,
  SeekExtent,
  GetWriterLease,
  RecoverLease,
  SyncTokens,
  FreezeDirectory,  // Guarded recursive delete, nested in Coordinate only.
  AllocateData,
  InspectData,
  PublishData,
  ReleaseData,
  Symlink,
  ReadLink,
  AllocateRange,
  GetAttributes,
  SetAttributes,
  GetLock,
  SetLock,
  MakeNode,
  StatNode,
  DirectoryActivity
};
inline constexpr auto kLastOperation = Op::DirectoryActivity;
inline bool ValidAllocation(uint64_t offset, uint64_t length, sdk::RangeMode mode) {
  return length && offset <= INT64_MAX && length <= INT64_MAX - offset && mode >= sdk::RangeMode::kExtend &&
         mode <= sdk::RangeMode::kZeroKeepSize;
}
inline bool DataOperation(Op op) { return op >= Op::AllocateData && op <= Op::ReleaseData; }
inline bool ValidLinkTarget(std::string_view target) {
  return !target.empty() && target.size() <= sdk::kMaxSymlinkBytes && target.find('\0') == target.npos;
}
// The direct-address bit is orthogonal to the operation, including in RPC telemetry.
inline constexpr uint8_t kDirectFlag = 0x80;
static_assert(static_cast<uint8_t>(kLastOperation) < kDirectFlag);
constexpr Op DecodeOperation(uint8_t tag) { return static_cast<Op>(tag & ~kDirectFlag); }
// Lookup flags in the request limit field. Identity-only requests resolve
// a path component without an inode fetch or an owner redirect.
inline constexpr uint32_t kSymlinkOwner = 1;     // Symlink only. Numeric UID and GID occupy the destination slot.
inline constexpr uint32_t kLookupDirectory = 1;  // Direct directory attributes at its home.
inline constexpr uint32_t kLookupIdentity = 2;   // Name, inode and type only.
// Listing flags share the existing item limit. Normal streams pay no extra
// metadata reads and the server only joins requests with identical flags.
inline constexpr uint32_t kListWithAttributes = 1u << 31;
inline constexpr uint32_t kSeekData = 1;
inline constexpr uint32_t kSeekHole = 2;
inline constexpr uint32_t kShrinkOnly = 1;  // Truncate rejects extension in the inode owner's edit.
inline constexpr size_t BatchLimit(Op op) {
  if (op == Op::Read || op == Op::ReadRanges) return kMaxReadRpcItems;
  if (op == Op::Lookup) return kMaxLookupRpcItems;
  return op == Op::Create ? kCreateItems : kMaxBatch;
}
inline bool IsRename(Op op) { return op == Op::Rename || op == Op::Replace; }
inline bool HasTargetName(Op op) { return op == Op::Link || IsRename(op); }
inline bool RangeIO(Op op) { return op == Op::PRead || op == Op::Append || op == Op::PWrite || op == Op::Truncate; }
inline bool WriterLeaseOp(Op op) { return op == Op::GetWriterLease || op == Op::RecoverLease; }
inline bool Addressable(Op op) {
  return op == Op::ReadLink || WriterLeaseOp(op) || op == Op::SetTimes || op == Op::SeekExtent || op == Op::OpenFile ||
         op == Op::RenewFile || op == Op::CloseFile || RangeIO(op) || op == Op::Lookup || op == Op::Read ||
         op == Op::Write || op == Op::AllocateRange || op == Op::StatNode;
}
inline bool HandleWrite(Op op) { return op == Op::PWrite || op == Op::Append || op == Op::Write || op == Op::Truncate; }
// The durable mode is reserved for exclusive, block-aligned positioned writes.
inline constexpr uint32_t kDeferred = 1;
inline bool Mutates(Op op) {
  return op == Op::Symlink || op == Op::AllocateData || op == Op::ReleaseData || op == Op::PublishData ||
         (op >= Op::Mkdir && op <= Op::Coordinate) || op == Op::RecoverLease || op == Op::AllocateRange ||
         op == Op::SetAttributes || op == Op::SetLock || op == Op::MakeNode;
}

// Include changes to attributes returned with range batches. Pure opens
// create no positive mappings and a close cannot leave a live local ticket.
inline bool ChangesReadView(Op op, uint32_t flags) {
  if (op == Op::AllocateData || op == Op::ReleaseData) return false;
  if (op == Op::OpenFile) return flags & (kOpenReplace | kOpenTruncate);
  return Mutates(op) && op != Op::Rmdir && op != Op::RenewFile && op != Op::CloseFile;
}

// The synchronous server borrows create batches and range write payloads
// from incoming Peer frames. The owning decoder always copies data. Moving
// a request into a commit group must not take a view into a moved string.
struct BatchItem {
  BatchItem() = default;
  BatchItem(std::string key, std::string value = {}) : name(std::move(key)), data(std::move(value)) {}
  BatchItem(FileInput file) : BatchItem(std::move(file.name), std::move(file.data)) {}
  static BatchItem Borrow(std::string name, std::string_view value) {
    BatchItem item(std::move(name));
    item.frame_ = value;
    return item;
  }
  std::string_view Bytes() const { return frame_.data() ? frame_ : std::string_view(data); }
  std::string name;  // Owned component or encoded lookup key.
  std::string data;  // Empty when an accepted create or write borrows its input.
 private:
  std::string_view frame_;  // Only valid until Service::Handle returns.
};

struct Request {
  Op op;                           // Single metadata operation on the addressed shard.
  Inode parent = kRoot;            // Parent directory or the listing target.
  std::string name{};              // Component name, or the last name for List.
  Inode destination = 0;           // Target directory, IO offset or expected inode for RecoverLease.
  std::string data{};              // File bytes, Rename target or expected grant for RecoverLease.
  uint32_t limit = 0;              // List entries, read bytes, OpenFile flags or SeekExtent kind.
  std::vector<BatchItem> batch{};  // One owner and operation. For rename, data carries the target component.
  uint16_t stripe_count = 0;       // MkdirStriped only. Zero selects all formatted shards.
  uint64_t token = 0;              // Open token for direct IO, or a hidden inode for a continued ingest.
  bool direct = false;             // Address the inode owner for a handle or a moved file.
  bool handle_ranges = false;      // Direct ReadRanges with one encoded OpenToken per row, never a name lookup.
  uint64_t input_size = 0;         // Ingest only. Total bytes promised across all chunks.
  bool WriteBatch() const { return op == Op::PWrite && !batch.empty(); }
  std::string_view frame{};  // Borrowed Ingest, Append or PWrite payload, valid until Submit returns.
  bool locate = false;       // Return Data Blob locations for this read only. Never applies to an edit.
  uint64_t sender = 0;       // Authenticated Peer identity supplied by the listener, never serialized.
  bool reusable = false;     // Negotiate the run-aware reply with this owner, never a persisted flag.
  uint64_t reader_base = 0;  // Last known reader offset on a mapped miss. Zero requests the fixed proof.
  std::string_view Bytes() const { return frame.data() ? frame : std::string_view(data); }
};
inline bool EditsOneFile(const Request& r) {
  return r.direct && r.token && (HandleWrite(r.op) || r.op == Op::AllocateRange);
}
inline bool CanLocate(Op op) { return op == Op::Read || op == Op::PRead || op == Op::ReadRanges; }

// A fragment of one read. Only complete blocks can carry a contiguous run.
// The receiver still fills gaps in this result with zeros.
struct ReadExtent {
  uint16_t row;         // Position in the owner reply, zero for a single read.
  uint32_t size;        // Total result bytes after clipping at the observed EOF.
  uint32_t target;      // Offset in that result, in bytes.
  uint64_t cluster;     // High half of the immutable Data Blob ID.
  uint64_t blob;        // Low half, scoped to the filesystem namespace.
  uint64_t offset;      // Absolute Blob byte offset after the record header.
  uint32_t length;      // Non-empty slice of one data record.
  uint16_t before = 0;  // Complete preceding blocks in this same logical and physical run.
  uint16_t after = 0;   // Complete following blocks. Never includes a short last block.
};
struct Reply {
  std::vector<Entry> entries;         // Directory entries, or a single Lookup/Create result.
  bool more = false;                  // More names remain on this shard.
  std::string data;                   // ReadFile bytes or a serialized Stats.
  std::vector<BatchResult> results;   // Exactly one outcome per batch input, owner-local order.
  std::vector<ReadExtent> extents{};  // Sorted by row and destination. Mapped rows carry no inline bytes.
  std::string mapping_proof{};        // Revision observed by the FIFO for reusable mapped reads only.
};

// The recovery condition never carries an open token. A zero grant means
// that no exclusive writer was observed and cannot match a live writer.
struct WriterLease {
  Inode inode = 0;            // Stable identity across moves and hard links.
  uint64_t grant = 0;         // Unique sequence of the exclusive open, unchanged by renewal.
  uint64_t remaining_ms = 0;  // Longest remaining writer lifetime, including shared opens.
};
std::string EncodeWriterLease(const WriterLease&);
bool DecodeWriterLease(std::string_view bytes, uint16_t shards, WriterLease& out);
std::string EncodeGrant(uint64_t grant);
bool DecodeGrant(std::string_view bytes, uint64_t& grant);
bool ValidLeaseReply(uint16_t shard, uint16_t count, const Request& request, const Reply& reply);

// A checked removal carries a single expected inode in the otherwise empty
// payload. Ordinary Unlink and Rmdir continue to send no bytes.
std::string RemovalGuard(Inode id);
Inode ExpectedInode(std::string_view bytes);
bool ValidRemovalGuard(std::string_view bytes, uint16_t count, bool directory = false);
bool ValidName(std::string_view name);
uint16_t Route(Inode parent, std::string_view name, uint16_t shards);
// The local rename command cannot edit another journal. The SDK routes those moves to shard zero.
Status ValidateMoveTarget(Inode destination, std::string_view target, uint16_t owner, uint16_t shards);
Status Validate(const Request& req, uint16_t shard, uint16_t count);
std::string EncodeRequest(const Request& req, bool locate = false, bool reusable = false, uint64_t base = 0);
class Encoder;
void BeginUpload(Encoder&, const Request& req, uint32_t count);
void EndUpload(Encoder&);
// Reserve once. Only files successfully read are included in the final count.
size_t BeginCreate(Encoder&, Inode parent, size_t body_bytes);
void EndCreate(Encoder&, size_t count_offset, uint16_t files);
bool DecodeRequest(std::string_view bytes, Request& req);
// Borrowed write inputs require bytes to outlive the request and its entire queue residence.
bool DecodePeerRequest(std::string_view bytes, Request& req);
// Peer envelope v1 stores the destination in the fixed header. Journal
// records and nested transaction commands keep their unaddressed encoding.
void AddressRequest(uint16_t shard, std::string& frame);
// Peer-only envelope. Neither the persisted commands nor the WAL contain
// these transient grants. Only transactions also carry the shard-zero grant.
void BindGrant(std::string& frame, uint64_t target, uint64_t coordinator = 0);
bool TakeGrant(std::string_view& frame, uint64_t& target, uint64_t& coordinator);
bool RequestShard(std::string_view frame, uint16_t count, uint16_t& shard);
std::string EncodeForShard(uint16_t shard, const Request& r, bool locate = false, bool reusable = false,
                           uint64_t base = 0);
bool IsParticipantCommand(std::string_view bytes);
std::string EncodeReply(const Reply& reply, kytestore_status_t status, bool reusable = false);
// Count successful release receipts without allocating another Reply for telemetry.
size_t ClosedTokens(std::string_view close_reply);
// Successful StatNode frames count all result slots, including per-name misses.
size_t StatNodes(std::string_view stat_reply);
Status DecodeReply(std::string_view bytes, Reply& reply, size_t max_items = kMaxBatch, bool ranges = false,
                   bool allow_extents = false, uint32_t reader_proof = 0, bool stat_nodes = false);
inline bool ValidHandle(OpenToken handle, uint16_t shards) {
  return handle.token && handle.token != kOrphanPin && Sequence(handle.inode) && !IsStriped(handle.inode) &&
         static_cast<uint16_t>(handle.inode) < shards;
}
// Only kOpenAtEnd appends the size. All queued reads and renewals use the original token.
std::string EncodeHandle(OpenToken handle, std::optional<uint64_t> eof = std::nullopt);
bool DecodeHandle(std::string_view bytes, OpenToken& handle, uint64_t* eof = nullptr);
// Validate the exact grant requested by OpenFile before publishing any of
// its fields. A page-cache revision is scoped to the inode owner.
bool DecodeOpenReply(std::string_view bytes, uint16_t shards, uint32_t flags, OpenToken& out, uint64_t* eof = nullptr,
                     ReaderProof* revision = nullptr);
// Inode metadata follows the opaque token and precedes the committed revision.
// The name is already known to the caller and is never trusted as identity.
struct OpenLayout;
std::string EncodeOpenInfo(const Entry& info, std::string_view header);
bool DecodeOpenInfo(std::string_view bytes, uint16_t shards, uint32_t flags, OpenToken& out, ReaderProof& revision,
                    Entry& info, sdk::InodeAttributes* attributes, OpenLayout* layout = nullptr);
std::string WriteOffset(uint64_t offset);
uint64_t WriteOffset(const BatchItem& item);  // After Validate has checked the encoded key.
std::string RangeSpec(uint64_t offset, uint32_t length);
bool DecodeRangeSpec(std::string_view bytes, uint64_t& offset, uint32_t& length);
std::string EncodeStats(const Stats& stats);
bool DecodeStats(std::string_view bytes, Stats& out);
inline kytestore::TopologyScope Scope(const Options& o) { return {o.namespace_id, "neofs", o.shard_count}; }
inline Status Error(kytestore_status_t code) { return {code, kytestore_status_label(code)}; }
}  // namespace neofs
