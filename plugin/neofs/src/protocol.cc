#include "protocol.h"

#include <algorithm>

#include "codec.h"
#include "format/advisory_lock.h"
#include "format/attributes.h"
#include "format/open_layout.h"

namespace neofs {
static constexpr uint32_t kWire = 0x1a4f454e;  // NEO, version 26 includes inode timestamps.
// Only the direct range request changes. Ordinary requests and the ordered
// range reply keep their existing layout. Never infer a lease from key length.
static constexpr uint32_t kHandleRangeWire = 0x1b4f454e;  // NEO, version 27.
// A single lease and one status cover all offsets. An older owner cannot
// mistake this frame for a positioned write with an empty payload.
static constexpr uint32_t kHandleWriteWire = 0x1c4f454e;  // NEO, version 28.
// An older peer cannot interpret a location as user bytes. Replies containing
// only resident bytes or errors retain the ordinary wire format.
static constexpr uint32_t kExtentWire = 0x1d4f454e;        // Version 29, also used for mapped replies.
static constexpr uint32_t kHandleExtentWire = 0x1e4f454e;  // Version 30, one open token per input.
static constexpr uint32_t kRunWire = 0x1f4f454e;           // Owner may include adjacent full blocks.
static constexpr uint32_t kHandleRunWire = 0x204f454e;
// A cache miss can observe a newer commit before the next reader heartbeat.
// These versions request an exact change list without another round trip.
static constexpr uint32_t kChangeWire = 0x214f454e;
static constexpr uint32_t kHandleChangeWire = 0x224f454e;
static constexpr size_t kExtentBytes = 2 + 4 + 4 + 8 + 8 + 8 + 4;
// An unaligned range can touch two partial blocks in addition to its full blocks.
static constexpr size_t kExtentLimit = 2 * kMaxReadRpcItems + kRangeReplyBytes / kMaxFileBytes;
static_assert(23 + ReaderProof::kMaxBytes + kExtentLimit * (kExtentBytes + 4) + kRangeReplyBytes +
                  kMaxReadRpcItems * kResultHeaderBytes <=
              kMessageBytes);
bool ValidName(std::string_view name) {
  return !name.empty() && name.size() <= kNameLimit && name != "." && name != ".." && name.find('/') == name.npos &&
         name.find('\0') == name.npos;
}
// Stable byte hash. Split on low hash bits by sorting the reversed bits, then the original name for ties.
uint64_t sdk::DirectoryHash(std::string_view name) {
  uint64_t x = 14695981039346656037ULL;
  for (unsigned char c : name) x = (x ^ c) * 1099511628211ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  x ^= x >> 31;
  x = ((x & 0x5555555555555555ULL) << 1) | ((x >> 1) & 0x5555555555555555ULL);
  x = ((x & 0x3333333333333333ULL) << 2) | ((x >> 2) & 0x3333333333333333ULL);
  x = ((x & 0x0f0f0f0f0f0f0f0fULL) << 4) | ((x >> 4) & 0x0f0f0f0f0f0f0f0fULL);
  return __builtin_bswap64(x);
}
uint16_t Route(Inode parent, std::string_view name, uint16_t shards) {
  return RouteRank(parent, IsStriped(parent) ? DirectoryHash(name) : 0, shards);
}
Status ValidateMoveTarget(Inode destination, std::string_view target, uint16_t owner, uint16_t shards) {
  if (!ValidDirectory(destination, shards) || !ValidName(target)) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto to = Route(destination, target, shards);
  if (to == owner) return {};
  return {KYTESTORE_UNSUPPORTED, "NeoFS namespace edit requires coordination between shards " + std::to_string(owner) +
                                     " and " + std::to_string(to)};
}
std::string EncodeWriterLease(const WriterLease& lease) {
  Encoder e;
  e.U64(lease.inode);
  e.U64(lease.grant);
  e.U64(lease.remaining_ms);
  return std::move(e.bytes);
}
bool DecodeWriterLease(std::string_view bytes, uint16_t shards, WriterLease& out) {
  Decoder d(bytes);
  WriterLease lease{d.U64(), d.U64(), d.U64()};
  if (!d.Done() || !ValidDirectory(lease.inode, shards) || IsStriped(lease.inode) || lease.grant >= kSequenceLimit ||
      (lease.grant && !lease.remaining_ms))
    return false;
  out = lease;
  return true;
}
std::string EncodeGrant(uint64_t grant) {
  Encoder e;
  e.U64(grant);
  return std::move(e.bytes);
}
bool DecodeGrant(std::string_view bytes, uint64_t& grant) {
  Decoder d(bytes);
  grant = d.U64();
  return d.Done() && grant < kSequenceLimit;
}
bool ValidLeaseReply(uint16_t shard, uint16_t count, const Request& r, const Reply& reply) {
  if (reply.more || !reply.results.empty()) return false;
  if (!reply.entries.empty()) {
    // Only the name owner can redirect, and only to one foreign regular file.
    const auto& e = reply.entries.front();
    return !r.direct && reply.entries.size() == 1 && reply.data.empty() && e.name == r.name && !e.directory &&
           ValidDirectory(e.inode, count) && !IsStriped(e.inode) && static_cast<uint16_t>(e.inode) != shard &&
           (r.op != Op::RecoverLease || e.inode == r.destination);
  }
  if (r.op == Op::RecoverLease) return reply.data.empty() && static_cast<uint16_t>(r.destination) == shard;
  WriterLease lease;
  return DecodeWriterLease(reply.data, count, lease) && static_cast<uint16_t>(lease.inode) == shard &&
         (!r.direct || lease.inode == r.parent);
}
std::string EncodeHandle(OpenToken handle, std::optional<uint64_t> eof) {
  Encoder e;
  e.U64(handle.inode);
  e.U64(handle.token);
  if (eof) e.U64(*eof);
  return std::move(e.bytes);
}
bool DecodeHandle(std::string_view bytes, OpenToken& handle, uint64_t* eof) {
  Decoder d(bytes);
  const OpenToken value{d.U64(), d.U64()};
  const auto size = eof ? d.U64() : 0;
  if (!d.Done() || !value.token || size > INT64_MAX) return false;
  handle = value;
  if (eof) *eof = size;
  return true;
}
bool DecodeOpenReply(std::string_view bytes, uint16_t shards, uint32_t flags, OpenToken& out, uint64_t* eof,
                     ReaderProof* revision) {
  if (bool(flags & kOpenAtEnd) != bool(eof) || bool(flags & kOpenRevision) != bool(revision)) return false;
  ReaderProof stamp;
  if (revision) {
    if (flags != (kOpenReader | kOpenRevision) || bytes.size() < kReaderProofBytes ||
        !stamp.Decode(bytes.substr(bytes.size() - kReaderProofBytes)))
      return false;
    bytes.remove_suffix(kReaderProofBytes);
  }
  OpenToken h;
  uint64_t size;
  if (!DecodeHandle(bytes, h, eof ? &size : nullptr) || !ValidHandle(h, shards) ||
      (h.token & ~(kSequenceLimit - 1)) != LeaseTag(flags) || !(h.token & (kSequenceLimit - 1)) ||
      (revision && static_cast<uint16_t>(h.inode) != stamp.shard))
    return false;
  if (revision) *revision = stamp;
  if (eof) *eof = size;
  out = h;
  return true;
}
std::string RangeSpec(uint64_t offset, uint32_t length) {
  Encoder e;
  e.U64(offset);
  e.U32(length);
  return std::move(e.bytes);
}
bool DecodeRangeSpec(std::string_view bytes, uint64_t& offset, uint32_t& length) {
  Decoder d(bytes);
  offset = d.U64();
  length = d.U32();
  return d.Done() && offset <= INT64_MAX && length <= kMaxRangeBytes;
}
static Status ValidateRanges(const Request& r, uint16_t shard, uint16_t count) {
  if (r.batch.empty() || r.batch.size() > BatchLimit(r.op) || !r.name.empty() || !r.data.empty() || r.limit ||
      r.stripe_count || r.destination || r.input_size || r.token || !ValidDirectory(r.parent, count))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  uint64_t bytes = 0;
  for (const auto& item : r.batch) {
    if (r.handle_ranges) {
      OpenToken handle;
      if (!DecodeHandle(item.name, handle) || !ValidHandle(handle, count) ||
          static_cast<uint16_t>(handle.inode) != shard)
        return Error(KYTESTORE_INVALID_ARGUMENT);
    } else if (r.direct) {
      Decoder d(item.name);
      auto id = d.U64();
      if (!d.Done() || !Sequence(id) || IsStriped(id) || static_cast<uint16_t>(id) != shard)
        return Error(KYTESTORE_INVALID_ARGUMENT);
    } else if (!ValidName(item.name) || Route(r.parent, item.name, count) != shard)
      return Error(KYTESTORE_INVALID_ARGUMENT);
    uint64_t p;
    uint32_t n;
    if (!DecodeRangeSpec(item.data, p, n)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if ((bytes += n) > kRangeReplyBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  }
  return {};
}
std::string RemovalGuard(Inode id) {
  Encoder e;
  e.U64(id);
  return std::move(e.bytes);
}
Inode ExpectedInode(std::string_view bytes) { return Decoder(bytes).U64(); }
bool ValidRemovalGuard(std::string_view bytes, uint16_t count, bool directory) {
  if (bytes.size() != sizeof(Inode)) return false;
  auto id = ExpectedInode(bytes);
  return Sequence(id) && (directory || !IsStriped(id)) && ValidDirectory(id, count);
}
std::string WriteOffset(uint64_t offset) {
  Encoder e;
  e.U64(offset);
  return std::move(e.bytes);
}
uint64_t WriteOffset(const BatchItem& item) { return Decoder(item.name).U64(); }
static Status ValidateWrites(const Request& r, uint16_t shard, uint16_t count) {
  if (!r.direct || !ValidHandle({r.parent, r.token}, count) || static_cast<uint16_t>(r.parent) != shard ||
      r.name != "_" || r.limit || r.destination || r.stripe_count || !r.Bytes().empty() || r.batch.size() > kMaxBatch)
    return Error(KYTESTORE_INVALID_ARGUMENT);
  size_t total = 0;
  for (const auto& item : r.batch) {
    const auto size = item.Bytes().size();
    if (size > kMaxRangeBytes - total) return Error(KYTESTORE_REQUEST_TOO_LARGE);
    if (!size || item.name.size() != sizeof(uint64_t) || WriteOffset(item) > INT64_MAX - size)
      return Error(KYTESTORE_INVALID_ARGUMENT);
    total += size;
  }
  return {};
}
Status Validate(const Request& r, uint16_t shard, uint16_t count) {
  if (!count || shard >= count || !r.parent || r.op < Op::Lookup || r.op == Op::FreezeDirectory ||
      r.op > kLastOperation)
    return Error(KYTESTORE_INVALID_ARGUMENT);
  if (r.locate && !CanLocate(r.op)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (r.op == Op::DirectoryActivity) {
    if (!r.direct || !ValidDirectory(r.parent, count) || !IsStriped(r.parent) ||
        !Placement(r.parent, count).Contains(shard) || r.token || r.name != "_" || r.stripe_count || r.input_size ||
        r.handle_ranges || r.limit || r.destination || !r.batch.empty() || !r.Bytes().empty())
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (r.op == Op::StatNode) {
    // Only path lookups can share a projection. A descriptor or a redirected
    // inode has its own token, identity and failure boundary.
    if ((!r.batch.empty() && (r.direct || r.batch.size() > BatchLimit(r.op))) || !r.Bytes().empty() ||
        r.limit > kLookupDirectory || r.destination)
      return Error(KYTESTORE_INVALID_ARGUMENT);
    auto lookup = r;
    lookup.op = Op::Lookup;
    return Validate(lookup, shard, count);
  }
  if (r.op == Op::GetLock || r.op == Op::SetLock) {
    sdk::AdvisoryLock l;
    if (!r.direct || !ValidHandle({r.parent, r.token}, count) || uint16_t(r.parent) != shard ||
        (r.token & kSingleWriterToken) || r.name != "_" || r.stripe_count || r.input_size || r.handle_ranges ||
        r.limit || r.destination || !r.batch.empty() || !locks::Decode(r.Bytes(), l) ||
        (r.op == Op::GetLock && l.type == sdk::LockType::kUnlock) ||
        (r.op == Op::SetLock && !l.whole_file && l.type == sdk::LockType::kWrite && (r.token & kReadOnlyPin) &&
         !IsWritePin(r.token)))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (r.op == Op::GetAttributes || r.op == Op::SetAttributes) {
    if (!r.direct || !ValidDirectory(r.parent, count) || (r.parent == kRoot ? 0 : uint16_t(r.parent)) != shard ||
        r.token || r.name != "_" || r.stripe_count || r.input_size || r.handle_ranges || r.limit || r.destination ||
        !r.batch.empty() || r.Bytes().size() > attributes::kMaxBytes + attributes::kMaxName + 10 ||
        ((r.op == Op::GetAttributes) != r.Bytes().empty()))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (r.op == Op::AllocateRange) {
    if (!r.direct || !ValidHandle({r.parent, r.token}, count) || static_cast<uint16_t>(r.parent) != shard ||
        (r.token & kReadOnlyPin) || r.name != "_" || r.stripe_count || r.input_size || r.handle_ranges ||
        !r.batch.empty() || r.Bytes().size() != sizeof(uint64_t) ||
        !ValidAllocation(r.destination, Decoder(r.Bytes()).U64(), static_cast<sdk::RangeMode>(r.limit)))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (r.handle_ranges && (r.op != Op::ReadRanges || !r.direct || r.parent != kRoot))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  if (r.op == Op::MakeNode) {
    sdk::CreationAttributes owner;
    sdk::SpecialNode node{static_cast<sdk::NodeKind>(r.limit), static_cast<uint32_t>(r.destination)};
    if (!ValidName(r.name) || !ValidDirectory(r.parent, count) || r.direct || r.token || r.stripe_count ||
        !r.batch.empty() || r.input_size || Route(r.parent, r.name, count) != shard || r.limit > UINT8_MAX ||
        r.destination > UINT32_MAX || !node.Valid() || !attributes::DecodeCreation(r.Bytes(), owner))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (r.op == Op::Symlink || r.op == Op::ReadLink) {
    const bool owner = r.op == Op::Symlink && r.limit == kSymlinkOwner && uint32_t(r.destination >> 32) != UINT32_MAX &&
                       uint32_t(r.destination) != UINT32_MAX;
    if (!ValidName(r.name) || !ValidDirectory(r.parent, count) || r.token || (r.limit && !owner) || r.stripe_count ||
        !r.batch.empty() || r.input_size || (!r.direct && Route(r.parent, r.name, count) != shard))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    if (r.op == Op::Symlink)
      return !r.direct && (owner || !r.destination) && ValidLinkTarget(r.Bytes()) ? Status{}
                                                                                  : Error(KYTESTORE_INVALID_ARGUMENT);
    if (!r.Bytes().empty() ||
        (r.direct && (!Sequence(r.parent) || IsStriped(r.parent) || static_cast<uint16_t>(r.parent) != shard)))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (DataOperation(r.op)) {
    if (r.limit && (r.limit != kDeferred || r.parent != kRoot)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!ValidDirectory(r.parent, count) || r.direct || r.token || r.stripe_count || r.destination || !r.name.empty() ||
        !r.batch.empty() || r.Bytes().size() > kMaxRangeBytes || ((r.op == Op::AllocateData) != r.Bytes().empty()))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  const auto heartbeat = [&] {
    if (r.limit != kRenewChanges)
      return r.Bytes().empty() && (!r.limit || (r.op == Op::RenewFile && r.limit == kRenewReader));
    ReaderProof base;
    return base.Decode(r.Bytes()) && base.shard == shard;
  };
  if (r.op == Op::SyncTokens)
    return r.parent == kRoot && !r.direct && !r.token && heartbeat() && !r.stripe_count && !r.destination &&
                   r.name.empty() && r.batch.empty()
               ? Status{}
               : Error(KYTESTORE_INVALID_ARGUMENT);
  if (r.op == Op::ReadRanges) return ValidateRanges(r, shard, count);
  if (r.op == Op::Ingest) {
    const uint64_t offset = r.destination;
    if (r.direct || r.limit || r.stripe_count || !r.batch.empty() || !ValidName(r.name) ||
        !ValidDirectory(r.parent, count) || Route(r.parent, r.name, count) != shard || !r.input_size ||
        r.input_size > INT64_MAX || offset >= r.input_size || offset % kMaxRangeBytes ||
        bool(offset) != bool(r.token) ||
        (r.token && (!Sequence(r.token) || IsStriped(r.token) || static_cast<uint16_t>(r.token) != shard)) ||
        r.Bytes().empty() || r.Bytes().size() > kUploadBytes || r.Bytes().size() > r.input_size - offset ||
        (r.Bytes().size() != r.input_size - offset && r.Bytes().size() % kMaxRangeBytes))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (r.input_size) return Error(KYTESTORE_INVALID_ARGUMENT);
  // Forwarded directory attributes name an immutable directory identity.
  if (r.op == Op::SetTimes || (r.direct && r.op == Op::Lookup && r.limit == kLookupDirectory)) {
    if (!ValidDirectory(r.parent, count) || !ValidName(r.name) || r.destination > INT64_MAX ||
        (r.op == Op::Lookup && r.destination) || !r.Bytes().empty() || r.stripe_count || r.token || !r.batch.empty() ||
        r.limit > kLookupDirectory ||
        (r.direct
             ? (!Sequence(r.parent) || static_cast<uint16_t>(r.parent) != shard || (IsStriped(r.parent) && !r.limit))
             : (r.limit || Route(r.parent, r.name, count) != shard)))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (r.op == Op::Lookup && r.limit == kLookupIdentity) {
    if (r.direct || !ValidDirectory(r.parent, count) || !ValidName(r.name) || Route(r.parent, r.name, count) != shard ||
        r.token || r.destination || r.stripe_count || !r.batch.empty() || !r.Bytes().empty())
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (WriterLeaseOp(r.op)) {
    if (r.token || r.limit || r.stripe_count || !r.batch.empty() || !ValidName(r.name) ||
        !ValidDirectory(r.parent, count) ||
        (r.direct ? IsStriped(r.parent) || static_cast<uint16_t>(r.parent) != shard
                  : Route(r.parent, r.name, count) != shard))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    if (r.op == Op::GetWriterLease)
      return !r.destination && r.Bytes().empty() ? Status{} : Error(KYTESTORE_INVALID_ARGUMENT);
    uint64_t grant;
    if (!ValidDirectory(r.destination, count) || IsStriped(r.destination) || (r.direct && r.parent != r.destination) ||
        !DecodeGrant(r.Bytes(), grant))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (r.op == Op::SeekExtent) {
    if (!r.direct || !ValidHandle({r.parent, r.token}, count) || static_cast<uint16_t>(r.parent) != shard ||
        r.name != "_" || (r.limit != kSeekData && r.limit != kSeekHole) || r.destination > INT64_MAX ||
        !r.batch.empty() || r.stripe_count || !r.Bytes().empty())
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if ((r.op == Op::RenewFile || r.op == Op::CloseFile) && !r.batch.empty()) {
    const bool close = r.op == Op::CloseFile;
    if (!r.direct || r.batch.size() > kMaxBatch || r.token || !r.name.empty() || r.destination || r.stripe_count ||
        (close ? (r.limit || !r.Bytes().empty()) : !heartbeat()))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    for (const auto& item : r.batch) {
      OpenToken key;
      if (!DecodeHandle(item.name, key) || !ValidHandle(key, count) || static_cast<uint16_t>(key.inode) != shard ||
          (&item == &r.batch.front() && r.parent != key.inode) || !item.Bytes().empty() ||
          (close && !IsReaderToken(key.token)))
        return Error(KYTESTORE_INVALID_ARGUMENT);
    }
    return {};
  }
  // Reopen the pinned identity, even after rename or unlink. No name lookup,
  // creation, truncation or replacement is legal in this request.
  if (r.op == Op::OpenFile && r.token) {
    if (!r.direct || !ValidHandle({r.parent, r.token}, count) || uint16_t(r.parent) != shard || !IsWritePin(r.token) ||
        r.name != "_" || r.destination || r.stripe_count || !r.batch.empty() || !r.Bytes().empty() ||
        (r.limit && r.limit != kOpenSingleWriter))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  // A reader can coexist with a single writer. Its lease can never authorize
  // a mutation, including a grouped positioned write sent directly to the owner.
  if ((r.token & kReadOnlyPin) && RangeIO(r.op) && r.op != Op::PRead) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (r.WriteBatch()) return ValidateWrites(r, shard, count);
  if (r.token && (!r.direct || !r.batch.empty() ||
                  (!RangeIO(r.op) && r.op != Op::Lookup && r.op != Op::RenewFile && r.op != Op::CloseFile)))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  if (r.direct && !r.batch.empty()) {
    if ((r.op != Op::Read && r.op != Op::Lookup) || r.batch.size() > BatchLimit(r.op) || !r.name.empty() ||
        !r.data.empty() || r.limit || r.stripe_count || r.destination)
      return Error(KYTESTORE_INVALID_ARGUMENT);
    for (auto& item : r.batch) {
      Decoder d(item.name);
      auto id = d.U64();
      const bool directory = d.Left() && r.op == Op::Lookup && d.U8() == 1;
      if (!d.Done() || (!directory && item.name.size() != 8) || !item.data.empty() || !Sequence(id) ||
          (IsStriped(id) && !directory) || static_cast<uint16_t>(id) != shard)
        return Error(KYTESTORE_INVALID_ARGUMENT);
    }
    return {};
  }
  if (r.direct && (!Addressable(r.op) || !r.batch.empty() || !Sequence(r.parent) || IsStriped(r.parent) ||
                   static_cast<uint16_t>(r.parent) != shard))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  if (r.op == Op::OpenFile || r.op == Op::RenewFile || r.op == Op::CloseFile) {
    const bool flags = r.op == Op::OpenFile ? ValidOpenFlags(r.limit, r.direct) : !r.limit;
    sdk::CreationAttributes owner;
    if (!r.Bytes().empty() &&
        (r.op != Op::OpenFile || !(r.limit & kOpenExclusive) || !attributes::DecodeCreation(r.Bytes(), owner)))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!ValidName(r.name) || !ValidDirectory(r.parent, count) || !flags || r.destination || !r.batch.empty() ||
        r.stripe_count || (!r.direct && Route(r.parent, r.name, count) != shard) ||
        ((r.op == Op::OpenFile) == bool(r.token)))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    return {};
  }
  if (RangeIO(r.op)) {
    if (!ValidDirectory(r.parent, count) || !ValidName(r.name) || !r.batch.empty() || r.stripe_count ||
        (!r.direct && Route(r.parent, r.name, count) != shard) || r.destination > INT64_MAX ||
        (r.op != Op::PRead && r.limit && !(r.op == Op::Truncate && r.limit == kShrinkOnly)) ||
        (r.op == Op::Append && r.destination) || ((r.op == Op::Truncate || r.op == Op::PRead) && !r.data.empty()))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    if (r.limit > kMaxRangeBytes || r.Bytes().size() > kMaxRangeBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
    return {};
  }
  if (r.op > Op::Replace) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (r.stripe_count && (r.op != Op::MkdirStriped || r.stripe_count < 2 || r.stripe_count > count))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!ValidDirectory(r.parent, count) || (r.op != Op::List && r.limit) || (!HasTargetName(r.op) && r.destination))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!r.batch.empty()) {
    if (r.batch.size() > BatchLimit(r.op) || !r.name.empty() || !r.data.empty() ||
        (r.op != Op::Create && r.op != Op::Write && r.op != Op::Lookup && r.op != Op::Read && r.op != Op::Unlink &&
         !IsRename(r.op)))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    size_t payload = 0;
    for (const auto& item : r.batch) {
      if (!ValidName(item.name) || Route(r.parent, item.name, count) != shard ||
          ((r.op == Op::Lookup || r.op == Op::Read) && !item.data.empty()) ||
          (r.op == Op::Unlink && !item.data.empty() && !ValidRemovalGuard(item.data, count)))
        return Error(KYTESTORE_INVALID_ARGUMENT);
      if (IsRename(r.op)) {
        auto s = ValidateMoveTarget(r.destination, item.data, shard, count);
        if (!s.ok()) return s;
      }
      payload += item.Bytes().size();
      if (item.Bytes().size() > (r.op == Op::Create ? kMaxRpcMergeFileSizeUpperLimit : kMaxFileBytes) ||
          payload > kCreateBytes)
        return Error(KYTESTORE_REQUEST_TOO_LARGE);
    }
    return {};
  }
  if (r.op == Op::Stats || r.op == Op::CheckDirectory) {
    bool valid = r.op == Op::Stats ? r.parent == kRoot
                                   : (Placement(r.parent, count).Contains(shard) ||
                                      (r.parent != kRoot && static_cast<uint16_t>(r.parent) == shard));
    return valid && r.name.empty() && r.data.empty() ? Status{} : Error(KYTESTORE_INVALID_ARGUMENT);
  }
  if (r.op == Op::List) {
    const auto items = r.limit & ~kListWithAttributes;
    if (!items || items > kMaxList || (!r.name.empty() && !ValidName(r.name))) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!r.data.empty()) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (r.name.empty())
      return Placement(r.parent, count).Contains(shard) ? Status{} : Error(KYTESTORE_INVALID_ARGUMENT);
  } else if (!ValidName(r.name))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  if (Route(r.parent, r.name, count) != shard) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (HasTargetName(r.op)) return ValidateMoveTarget(r.destination, r.data, shard, count);
  if ((r.op == Op::Mkdir || r.op == Op::MkdirStriped) && !r.Bytes().empty()) {
    sdk::CreationAttributes owner;
    return attributes::DecodeCreation(r.Bytes(), owner) ? Status{} : Error(KYTESTORE_INVALID_ARGUMENT);
  }
  if ((r.op == Op::Unlink || r.op == Op::Rmdir) && ValidRemovalGuard(r.data, count, r.op == Op::Rmdir)) return {};
  if (r.op != Op::Write && r.op != Op::Create && !r.data.empty()) return Error(KYTESTORE_INVALID_ARGUMENT);
  return r.data.size() > kMaxFileBytes ? Error(KYTESTORE_REQUEST_TOO_LARGE) : Status{};
}
static void EncodePrefix(Encoder& e, const Request& r, bool locate = false, bool reusable = false, uint64_t base = 0) {
  if (base)
    e.U32(r.handle_ranges ? kHandleChangeWire : kChangeWire);
  else if ((locate || r.locate) && (reusable || r.reusable))
    e.U32(r.handle_ranges ? kHandleRunWire : kRunWire);
  else if (locate || r.locate)
    e.U32(r.handle_ranges ? kHandleExtentWire : kExtentWire);
  else
    e.U32(r.WriteBatch() ? kHandleWriteWire : r.handle_ranges ? kHandleRangeWire : kWire);
  e.U8(static_cast<uint8_t>(r.op) | (r.direct ? kDirectFlag : 0));
  e.U64(r.parent);
  if (r.direct || r.op == Op::Ingest) e.U64(r.token);
  if (r.op == Op::Ingest) e.U64(r.input_size);
  if (r.op == Op::MkdirStriped) e.U16(r.stripe_count);
  e.String(r.name);
  e.U64(r.destination);
  if (base) e.U64(base);
}
static void EncodeHeader(Encoder& e, const Request& r, uint16_t count, bool locate = false, bool reusable = false,
                         uint64_t base = 0) {
  EncodePrefix(e, r, locate, reusable, base);
  e.String(r.Bytes());
  e.U32(r.limit);
  e.U16(count);
}
void BeginUpload(Encoder& e, const Request& r, uint32_t count) {
  e.bytes.clear();
  // Leave room for the Peer grant trailer while building a large upload.
  // Otherwise appending eight bytes can copy the entire user buffer.
  e.bytes.reserve(count + 51 + r.name.size() + sizeof(uint64_t));
  EncodePrefix(e, r);
  e.U32(count);
}
void EndUpload(Encoder& e) {
  e.U32(0);
  e.U16(0);
}
std::string EncodeRequest(const Request& r, bool locate, bool reusable, uint64_t base) {
  Encoder e;
  if (r.op == Op::PWrite || r.op == Op::Append) {
    size_t bytes = kCreateHeaderBytes + (r.direct ? sizeof(r.token) : 0) + r.name.size() + r.Bytes().size();
    for (const auto& item : r.batch) bytes += 8 + item.name.size() + item.Bytes().size();
    e.bytes.reserve(bytes + sizeof(uint64_t));
  }
  EncodeHeader(e, r, r.batch.size(), locate, reusable, base ? base : r.reader_base);
  for (const auto& item : r.batch) {
    e.String(item.name);
    e.String(item.Bytes());
  }
  return std::move(e.bytes);
}
size_t BeginCreate(Encoder& e, Inode parent, size_t body_bytes) {
  e.bytes.reserve(kCreateHeaderBytes + body_bytes + sizeof(uint64_t));
  EncodeHeader(e, {Op::Create, parent}, 0);
  return e.bytes.size() - 2;
}
void EndCreate(Encoder& e, size_t count_offset, uint16_t files) {
  e.bytes[count_offset] = static_cast<char>(files);
  e.bytes[count_offset + 1] = static_cast<char>(files >> 8);
}
// Replace the three-byte NEO magic in the network header only. The high
// byte remains the version of the payload. This avoids another allocation
// or payload copy even for a full-sized ingest frame.
static constexpr uint8_t kShardEnvelopeV1 = 'S';
static constexpr uint8_t kGrantEnvelope = 'G';
void AddressRequest(uint16_t shard, std::string& frame) {
  frame[0] = static_cast<char>(shard);
  frame[1] = static_cast<char>(shard >> 8);
  frame[2] = kShardEnvelopeV1;
}
bool RequestShard(std::string_view frame, uint16_t count, uint16_t& shard) {
  if (frame.size() < 5 || (frame[2] != kShardEnvelopeV1 && frame[2] != kGrantEnvelope)) return false;
  Decoder d(frame);
  shard = d.U16();
  return shard < count;
}
std::string EncodeForShard(uint16_t shard, const Request& r, bool locate, bool reusable, uint64_t base) {
  auto frame = EncodeRequest(r, locate, reusable, base);
  AddressRequest(shard, frame);
  return frame;
}
static uint32_t PeerVersion(uint32_t wire) {
  const auto tag = static_cast<uint8_t>(wire >> 16);
  return tag == kShardEnvelopeV1 || tag == kGrantEnvelope ? (wire & 0xff000000) | (kWire & 0xffffff) : wire;
}
bool IsParticipantCommand(std::string_view bytes) {
  Decoder d(bytes);
  return PeerVersion(d.U32()) == kWire && d.U8() == static_cast<uint8_t>(Op::Transaction);
}
void BindGrant(std::string& frame, uint64_t target, uint64_t coordinator) {
  frame[2] = kGrantEnvelope;
  auto put = [&](uint64_t v) {
    for (unsigned i = 0; i < 8; ++i) frame.push_back(static_cast<char>(v >> (8 * i)));
  };
  put(target);
  if (IsParticipantCommand(frame)) put(coordinator);
}
bool TakeGrant(std::string_view& frame, uint64_t& target, uint64_t& coordinator) {
  if (frame.size() < 5 || frame[2] != kGrantEnvelope) return false;
  const bool command = IsParticipantCommand(frame);
  const size_t bytes = command ? 16 : 8;
  if (frame.size() < 5 + bytes) return false;
  Decoder d(frame.substr(frame.size() - bytes));
  target = d.U64();
  coordinator = command ? d.U64() : 0;
  if (!target || (command && !coordinator)) return false;
  frame.remove_suffix(bytes);
  return true;
}
static bool DecodeFrame(std::string_view bytes, Request& r, bool borrow_writes) {
  if (bytes.size() > kMessageBytes) return false;
  Decoder d(bytes);
  auto wire = d.U32();
  if (borrow_writes) wire = PeerVersion(wire);
  const bool changes = wire == kChangeWire || wire == kHandleChangeWire;
  r.reusable = wire == kRunWire || wire == kHandleRunWire || changes;
  r.handle_ranges =
      wire == kHandleRangeWire || wire == kHandleExtentWire || wire == kHandleRunWire || wire == kHandleChangeWire;
  r.locate = r.reusable || wire == kExtentWire || wire == kHandleExtentWire;
  const bool writes = wire == kHandleWriteWire;
  if (!r.locate && !r.handle_ranges && !writes && wire != kWire) return false;
  auto tag = d.U8();
  r.direct = tag & kDirectFlag;
  r.op = DecodeOperation(tag);
  if (r.locate && !CanLocate(r.op)) return false;
  r.parent = d.U64();
  if (r.handle_ranges && (r.op != Op::ReadRanges || !r.direct || r.parent != kRoot)) return false;
  r.token = r.direct || r.op == Op::Ingest ? d.U64() : 0;
  r.input_size = r.op == Op::Ingest ? d.U64() : 0;
  r.stripe_count = r.op == Op::MkdirStriped ? d.U16() : 0;
  r.name = d.String(kNameLimit);
  r.destination = d.U64();
  r.reader_base = changes ? d.U64() : 0;
  if (changes && (!r.reader_base || (r.op != Op::PRead && r.op != Op::ReadRanges))) return false;
  auto payload = d.String(r.op == Op::Ingest ? kUploadBytes : kMaxRangeBytes);
  r.frame = {};
  if (borrow_writes && (r.op == Op::Ingest || r.op == Op::PWrite || r.op == Op::Append)) {
    r.frame = payload;
    r.data.clear();
  } else {
    r.data = payload;
  }
  r.limit = d.U32();
  auto count = d.U16();
  if (count > BatchLimit(r.op) || writes != (r.op == Op::PWrite && count != 0) || (writes && !r.direct)) return false;
  r.batch.clear();
  r.batch.reserve(count);
  for (uint16_t i = 0; i < count; ++i) {
    std::string name(d.String(kNameLimit));
    auto data = d.String(writes ? kMaxRangeBytes : r.op == Op::Create ? kMaxRpcMergeFileSizeUpperLimit : kMaxFileBytes);
    if (borrow_writes && (writes || r.op == Op::Create))
      r.batch.push_back(BatchItem::Borrow(std::move(name), data));
    else
      r.batch.emplace_back(std::move(name), std::string(data));
  }
  return d.Done();
}
bool DecodeRequest(std::string_view bytes, Request& r) { return DecodeFrame(bytes, r, false); }
bool DecodePeerRequest(std::string_view bytes, Request& r) { return DecodeFrame(bytes, r, true); }
// Listings and per-row results use the same attributes on the wire.
// The caller validates the row identity. Only a batch may omit an inode.
static void EncodeAttributes(Encoder& e, const Entry& x) {
  e.U64(x.inode);
  // Non-data nodes reuse the size slot for the device number. Ordinary
  // replies retain the original width and encoding.
  const bool special = x.special.kind != sdk::NodeKind::kNone;
  e.U8(special ? 2 + static_cast<uint8_t>(x.special.kind) : x.symlink ? 2 : x.directory);
  e.U64(special ? x.special.device : x.size);
  e.U32(x.nlink);
  e.U64(x.creation_time_ms);
  e.U64(x.modification_time_ms);
}
static bool DecodeAttributes(Decoder& d, Entry& x) {
  x.inode = d.U64();
  auto kind = d.U8();
  x.directory = kind == 1;
  x.symlink = kind == 2;
  x.size = d.U64();
  x.nlink = d.U32();
  x.creation_time_ms = static_cast<int64_t>(d.U64());
  x.modification_time_ms = static_cast<int64_t>(d.U64());
  x.special = {};
  if (kind > 2) {
    if (x.size > UINT32_MAX || !x.nlink || IsStriped(x.inode)) return false;
    x.special = {static_cast<sdk::NodeKind>(kind - 2), static_cast<uint32_t>(x.size)};
    if (!x.special.Valid()) return false;
    x.size = 0;
  }
  return x.size <= INT64_MAX && (!x.directory || (!x.size && !x.nlink)) &&
         (!x.symlink || (x.nlink && x.size && x.size <= sdk::kMaxSymlinkBytes && !IsStriped(x.inode))) &&
         x.creation_time_ms >= -1 && x.modification_time_ms >= -1;
}
std::string EncodeOpenInfo(const Entry& info, std::string_view header) {
  Encoder e;
  e.U8(1);
  EncodeAttributes(e, info);
  if (!header.empty()) e.String(header);
  return std::move(e.bytes);
}

bool DecodeOpenInfo(std::string_view bytes, uint16_t shards, uint32_t flags, OpenToken& out, ReaderProof& revision,
                    Entry& info, sdk::InodeAttributes* fields, OpenLayout* layout) {
  if (bool(flags & kOpenLayout) != bool(layout) || !(flags & kOpenInfo) || !ValidOpenFlags(flags, false) ||
      bool(flags & kOpenAttributes) != bool(fields))
    return false;
  Decoder d(bytes);
  OpenToken key;
  ReaderProof stamp;
  Entry entry;
  if (!DecodeOpenReply(d.Take(16), shards, kOpenReader, key) || d.U8() != 1 || !DecodeAttributes(d, entry) ||
      entry.inode != key.inode || entry.directory || entry.symlink || entry.special.kind != sdk::NodeKind::kNone ||
      !entry.nlink)
    return false;
  sdk::InodeAttributes header;
  if (fields && (!attributes::DecodeReply(d.String(attributes::kMaxBytes + 8), header) || !header.extended.empty() ||
                 header.subdirectories))
    return false;
  OpenLayout hint;
  if (layout && !hint.Decode(d, entry.size)) return false;
  if (!stamp.Decode(d.Take(kReaderProofBytes)) || stamp.shard != static_cast<uint16_t>(key.inode)) return false;
  if (layout &&
      (!hint.proof.Decode(d.Take(kReaderProofBytes)) || !hint.proof.SameHead(stamp) || hint.proof.end < stamp.end))
    return false;
  if (!d.Done()) return false;
  if (layout) *layout = std::move(hint);
  if (fields) *fields = std::move(header);
  info = std::move(entry);
  out = key;
  revision = stamp;
  return true;
}

std::string EncodeReply(const Reply& r, kytestore_status_t status, bool reusable) {
  Encoder e;
  // Reserve the exact frame once. Growing a string geometrically copies
  // already packed file contents again for each reallocation.
  size_t bytes = 19 + r.data.size() + kResultHeaderBytes * r.results.size();
  for (const auto& entry : r.entries) bytes += 41 + entry.name.size();
  for (const auto& row : r.results) bytes += row.data.size();
  const bool mapped = !status && !r.extents.empty();
  reusable = mapped && reusable && r.mapping_proof.size() >= kReaderProofBytes &&
             r.mapping_proof.size() <= ReaderProof::kMaxBytes;
  const bool changes = reusable && r.mapping_proof.size() > kReaderProofBytes;
  if (reusable) bytes += r.mapping_proof.size() + 2 * changes;
  e.bytes.reserve(bytes + (mapped ? 2 + (kExtentBytes + 4 * reusable) * r.extents.size() : 0));
  e.U32(changes ? kChangeWire : mapped ? (reusable ? kRunWire : kExtentWire) : kWire);
  e.U32(status);
  e.U8(r.more);
  e.U32(r.entries.size());
  for (const auto& x : r.entries) {
    e.String(x.name);
    EncodeAttributes(e, x);
  }
  e.String(r.data);
  e.U16(r.results.size());
  for (const auto& result : r.results) {
    e.U32(result.status.code);
    EncodeAttributes(e, result.entry);
    e.String(result.data);
  }
  if (mapped) {
    if (changes) e.U16(r.mapping_proof.size());
    if (reusable) e.bytes.append(r.mapping_proof);
    e.U16(r.extents.size());
    for (auto& x : r.extents) {
      e.U16(x.row);
      e.U32(x.size);
      e.U32(x.target);
      e.U64(x.cluster);
      e.U64(x.blob);
      e.U64(x.offset);
      e.U32(x.length);
      if (reusable) {
        e.U16(x.before);
        e.U16(x.after);
      }
    }
  }
  return std::move(e.bytes);
}
size_t StatNodes(std::string_view stat_reply) {
  // A scalar reply has one named entry. A batch has no entries or
  // top-level payload, so the number of rows is at a fixed offset.
  Decoder d(stat_reply);
  if (d.U32() != kWire || d.U32() || d.U8()) return 0;
  const auto entries = d.U32();
  if (entries) return entries == 1 && d.Left() >= kResultHeaderBytes ? 1 : 0;
  if (d.U32()) return 0;
  const auto count = d.U16();
  return count <= BatchLimit(Op::StatNode) && d.Left() >= count * kResultHeaderBytes ? count : 0;
}
size_t ClosedTokens(std::string_view close_reply) {
  // The owner's CloseFile reply has no entries, top-level payload or
  // per-token payload. A scalar close omits the entire row array.
  Decoder d(close_reply);
  if (d.U32() != kWire || d.U32() || d.U8() || d.U32() || d.U32()) return 0;
  const auto count = d.U16();
  if (!count) return d.Done() ? 1 : 0;
  if (count > kMaxBatch || d.Left() != count * kResultHeaderBytes) return 0;
  size_t closed = 0;
  for (uint16_t i = 0; i < count; ++i) {
    if (!d.U32()) ++closed;
    d.Take(kResultHeaderBytes - sizeof(uint32_t));
  }
  return closed;
}
Status DecodeReply(std::string_view bytes, Reply& r, size_t max_items, bool ranges, bool allow_extents,
                   uint32_t reader_proof, bool stat_nodes) {
  Decoder d(bytes);
  const auto wire = d.U32();
  const bool changes = wire == kChangeWire;
  const bool reusable = wire == kRunWire || changes;
  const bool mapped = allow_extents && (wire == kExtentWire || reusable);
  if (!mapped && wire != kWire) return Error(KYTESTORE_PROTOCOL_ERROR);
  auto status = d.U32();
  auto more = d.U8();
  auto n = d.U32();
  if (n > kMaxList || more > 1 || (!n && more)) return Error(KYTESTORE_PROTOCOL_ERROR);
  r.more = more;
  for (uint32_t i = 0; i < n; ++i) {
    auto name = d.String(kNameLimit);
    Entry entry;
    if (!ValidName(name) || !DecodeAttributes(d, entry) || entry.inode <= kRoot) return Error(KYTESTORE_PROTOCOL_ERROR);
    entry.name = name;
    r.entries.push_back(std::move(entry));
  }
  r.data = d.String(kMaxRangeBytes);
  auto count = d.U16();
  constexpr auto max_batch = std::max({BatchLimit(Op::Create), BatchLimit(Op::Lookup), BatchLimit(Op::Read)});
  // Only a negotiated heartbeat may combine a reader proof with per-handle results.
  if (reader_proof && !status && (mapped || n || !ReaderProof::Valid(r.data, reader_proof == kRenewChanges)))
    return Error(KYTESTORE_PROTOCOL_ERROR);
  if (count > std::min(max_batch, max_items) || (count && (status || n || (!reader_proof && !r.data.empty()))))
    return Error(KYTESTORE_PROTOCOL_ERROR);
  r.results.reserve(count);
  uint64_t returned = 0;
  for (uint16_t i = 0; i < count; ++i) {
    auto code = d.U32();
    Entry entry;
    if (!DecodeAttributes(d, entry) || std::string_view(kytestore_status_label(code)) == "unknown_status" ||
        (code && entry.inode) || entry.inode == kRoot ||
        (!entry.inode && (entry.directory || entry.size || entry.nlink || entry.creation_time_ms != -1 ||
                          entry.modification_time_ms != -1)))
      return Error(KYTESTORE_PROTOCOL_ERROR);
    auto contents = d.String(ranges ? kMaxRangeBytes : kMaxFileBytes);
    // A named StatNode batch carries one fixed header per local inode.
    // Keep the ordinary file-size checks for every other operation.
    if (stat_nodes) {
      if ((!code && !entry.inode) || (code && !contents.empty())) return Error(KYTESTORE_PROTOCOL_ERROR);
    } else if (!contents.empty() && (!entry.inode || entry.directory ||
                                     (ranges ? entry.size < contents.size() : entry.size != contents.size())))
      return Error(KYTESTORE_PROTOCOL_ERROR);
    if (ranges && (returned += contents.size()) > kRangeReplyBytes) return Error(KYTESTORE_PROTOCOL_ERROR);
    r.results.push_back({code ? Error(code) : Status{}, std::move(entry), std::string(contents)});
  }
  if (mapped) {
    if (changes) {
      const auto size = d.U16();
      if (size <= kReaderProofBytes || size > ReaderProof::kMaxBytes) return Error(KYTESTORE_PROTOCOL_ERROR);
      r.mapping_proof = d.Take(size);
      if (!ReaderProof::Valid(r.mapping_proof, true)) return Error(KYTESTORE_PROTOCOL_ERROR);
    } else if (reusable)
      r.mapping_proof = d.Take(kReaderProofBytes);
    const auto parts = d.U16();
    if (status || n || more || !r.data.empty() || !parts || parts > kExtentLimit ||
        d.Left() != parts * (kExtentBytes + 4 * reusable))
      return Error(KYTESTORE_PROTOCOL_ERROR);
    r.extents.reserve(parts);
    for (size_t i = 0; i < parts; ++i) {
      ReadExtent x{d.U16(), d.U32(), d.U32(), d.U64(), d.U64(), d.U64(), d.U32()};
      if (reusable) {
        x.before = d.U16();
        x.after = d.U16();
        if ((x.before || x.after) && x.length != kMaxFileBytes) return Error(KYTESTORE_PROTOCOL_ERROR);
      }
      if (x.row >= std::max<uint16_t>(1, count) || !x.length || x.length > kMaxFileBytes || x.size > kMaxRangeBytes ||
          x.target >= x.size || x.length > x.size - x.target)
        return Error(KYTESTORE_PROTOCOL_ERROR);
      if (count) {
        const auto& item = r.results[x.row];
        if (!item.status.ok() || !item.entry.inode || item.entry.directory || !item.data.empty() ||
            (!ranges && x.size > kMaxFileBytes) || (ranges ? item.entry.size < x.size : item.entry.size != x.size))
          return Error(KYTESTORE_PROTOCOL_ERROR);
      }
      if (!i || r.extents.back().row != x.row) {
        if ((i && r.extents.back().row > x.row) || (returned += x.size) > kRangeReplyBytes)
          return Error(KYTESTORE_PROTOCOL_ERROR);
      } else {
        const auto& last = r.extents.back();
        if (last.size != x.size || last.target + last.length > x.target) return Error(KYTESTORE_PROTOCOL_ERROR);
      }
      r.extents.push_back(x);
    }
  }
  if (!d.Done() || (status && (n || !r.data.empty())) ||
      std::string_view(kytestore_status_label(status)) == "unknown_status")
    return Error(KYTESTORE_PROTOCOL_ERROR);
  return status ? Error(status) : Status{};
}
std::string EncodeStats(const Stats& s) {
  Encoder e;
  e.U64(s.pages);
  e.U64(s.tail_bytes);
  e.U64(s.live_bytes);
  e.U64(s.page_reads);
  e.U64(s.read_ranges);
  e.U64(s.gap_bytes);
  e.U64(s.read_calls);
  e.U64(s.page_hits);
  e.U64(s.appends);
  e.U64(s.syncs);
  e.U64(s.mutations);
  e.U64(s.collections);
  e.U64(s.copied_bytes);
  e.U64(s.replay_bytes);
  e.U64(s.segments);
  e.U64(s.storage_bytes);
  e.U64(s.checkpoint_bytes);
  e.U64(s.recovery_page_bytes);
  e.U64(s.relocated_bytes);
  e.U64(s.appended_bytes);
  e.U64(s.delta_pages);
  e.U64(s.delta_records);
  e.U64(s.delta_bytes);
  e.U64(s.append_us);
  e.U64(s.sync_us);
  e.U64(s.read_us);
  e.U64(s.recovery_us);
  e.U64(s.relocation_read_bytes);
  e.U64(s.content_hits);
  e.U64(s.content_ranges);
  e.U64(s.data_appends);
  e.U64(s.data_syncs);
  e.U64(s.data_bytes);
  e.U64(s.data_gc_bytes);
  e.U64(s.data_gc_scanned);
  e.U64(s.data_gc_retired);
  e.U64(s.data_segments);
  e.U64(s.data_storage_bytes);
  e.U64(s.data_live_bytes);
  e.U64(s.sparse_segments);
  e.U64(s.reclaimed_bytes);
  e.U64(s.cleaning_us);
  e.U64(s.pending_unlinks);
  e.U64(s.data_gc_read_bytes);
  e.U64(s.data_gc_skipped);
  e.U64(s.data_gc_pending);
  e.U64(s.data_gc_catalog_scans);
  e.U64(s.meta_physical_bytes);
  e.U64(s.data_physical_bytes);
  e.U64(s.data_gc_pending_bytes);
  e.U64(s.data_gc_retired_bytes);
  e.U64(s.data_gc_steps);
  e.U64(s.data_gc_errors);
  e.U64(s.data_gc_us);
  e.U64(s.gc_sweep_unlinks);
  e.U64(s.gc_sweep_errors);
  e.U32(0x014d4244);  // DBM reservation counters, version 1.
  e.U64(s.data_ready);
  e.U64(s.data_unpublished);
  e.U64(s.data_writing);
  e.U32(0x0150534e);  // Namespace totals, version 1.
  e.U64(s.file_count);
  e.U64(s.directory_count);
  e.U64(s.user_bytes);

  return std::move(e.bytes);
}
bool DecodeStats(std::string_view bytes, Stats& s) {
  Decoder d(bytes);
  s.pages = d.U64();
  s.tail_bytes = d.U64();
  s.live_bytes = d.U64();
  s.page_reads = d.U64();
  s.read_ranges = d.U64();
  s.gap_bytes = d.U64();
  s.read_calls = d.U64();
  s.page_hits = d.U64();
  s.appends = d.U64();
  s.syncs = d.U64();
  s.mutations = d.U64();
  s.collections = d.U64();
  s.copied_bytes = d.U64();
  s.replay_bytes = d.U64();
  s.segments = d.U64();
  s.storage_bytes = d.U64();
  s.checkpoint_bytes = d.U64();
  s.recovery_page_bytes = d.U64();
  s.relocated_bytes = d.U64();
  s.appended_bytes = d.U64();
  s.delta_pages = d.U64();
  s.delta_records = d.U64();
  s.delta_bytes = d.U64();
  s.append_us = d.U64();
  s.sync_us = d.U64();
  s.read_us = d.U64();
  s.recovery_us = d.U64();
  s.relocation_read_bytes = d.U64();
  s.content_hits = d.U64();
  s.content_ranges = d.U64();
  s.data_appends = d.U64();
  s.data_syncs = d.U64();
  s.data_bytes = d.U64();
  s.data_gc_bytes = d.U64();
  s.data_gc_scanned = d.U64();
  s.data_gc_retired = d.U64();
  s.data_segments = d.U64();
  s.data_storage_bytes = d.U64();
  s.data_live_bytes = d.U64();
  s.sparse_segments = d.U64();
  s.reclaimed_bytes = d.U64();
  s.cleaning_us = d.U64();
  s.pending_unlinks = d.U64();
  s.data_gc_read_bytes = d.U64();
  s.data_gc_skipped = d.U64();
  s.data_gc_pending = d.U64();
  s.data_gc_catalog_scans = d.U64();
  s.meta_physical_bytes = d.U64();
  s.data_physical_bytes = d.U64();
  s.data_gc_pending_bytes = d.U64();
  s.data_gc_retired_bytes = d.U64();
  s.data_gc_steps = d.U64();
  s.data_gc_errors = d.U64();
  s.data_gc_us = d.U64();
  s.gc_sweep_unlinks = d.U64();
  s.gc_sweep_errors = d.U64();
  if (d.U32() != 0x014d4244) return false;
  s.data_ready = d.U64();
  s.data_unpublished = d.U64();
  s.data_writing = d.U64();
  if (s.data_unpublished > s.data_writing || d.U32() != 0x0150534e) return false;
  s.file_count = d.U64();
  s.directory_count = d.U64();
  s.user_bytes = d.U64();

  return d.Done() && s.data_live_bytes <= s.data_storage_bytes;
}
}  // namespace neofs
