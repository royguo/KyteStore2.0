#include "format/aligned_batch.h"
#include "index/filesystem.h"

namespace neofs {
using direct::AlignedBatch;

// Install the last occurrence of each logical block. The same private edit
// advances the durable cursor, charges live bytes and removes old mappings.
// A failed admission cannot advance the acknowledged prefix.
Status FileSystem::InstallAligned(SegmentId id, uint64_t begin, std::span<const BackPointer> blocks, bool replay) {
  auto& stream = journal_.blobs.writing.at(id);
  if (!stream.durable || stream.end != begin || blocks.empty()) return Error(KYTESTORE_CONFLICT);
  const auto now = Now();
  Tables t(journal_, Tables::Access::Edit, now);
  Files files(t, data_, config_.inlined_filesize_upper_limit);
  struct Updates {
    uint64_t token = 0;                   // Same exclusive writer throughout the window.
    std::map<uint64_t, Payload> offsets;  // Last address for each logical block index.
  };
  std::map<Inode, Updates> updates;
  uint64_t end = begin;
  for (const auto& b : blocks) {
    if (!Local(b.inode) || !b.grant || b.length != kMaxFileBytes) return Error(KYTESTORE_CORRUPTION);
    auto& u = updates[b.inode];
    const auto token = kSingleWriterToken | b.grant;
    if (u.token && u.token != token) return Error(KYTESTORE_CONFLICT);
    u.token = token;
    u.offsets[b.index] = {id, end + kDataHeader, kMaxFileBytes};
    end += AlignedBatch::kStride;
  }
  uint64_t live = 0;
  for (auto& [inode, u] : updates) {
    std::string bytes;
    auto s = t.Get(kOpenFiles, inode, u.token, bytes);
    if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Error(KYTESTORE_CLOSED) : s;
    Decoder d(bytes);
    auto until = d.U64();
    if (d.U64() != stream.peer || !d.Done()) return Error(KYTESTORE_CONFLICT);
    if (!replay && until <= now) return Error(KYTESTORE_CLOSED);
    File file;
    s = files.Load(inode, file);
    if (!s.ok()) return s;
    std::vector<DataLog::Pending> refs;
    refs.reserve(u.offsets.size());
    for (auto& [block, payload] : u.offsets) refs.push_back({inode, block, {}, &payload});
    s = files.Install(inode, file, refs, (refs.back().index + 1) * kMaxFileBytes, false, begin);
    if (!s.ok()) return s;
    live += refs.size() * AlignedBatch::kStride;
  }
  UsageRecord usage;
  if (begin) {
    std::string bytes;
    auto s = t.Get(kDataCatalog, id.low, id.high, bytes);
    if (!s.ok()) return s;
    if (!usage.Decode(bytes) || usage.discarded || usage.end != begin) return Error(KYTESTORE_CORRUPTION);
  }
  usage.end = end;
  usage.live += live;
  auto s = t.Put(kDataCatalog, id.low, id.high, usage.Encode());
  if (s.ok()) s = t.Stage(config_.capacity);
  if (!s.ok()) return s;
  stream.end = end;
  stream.until = now + kFileLeaseMs;
  data_.Evict(id);
  if (live < end - begin) data_.ReconsiderGarbage();
  auto& stats = journal_.Metrics();
  stats.data_bytes += end - begin;
  ++stats.data_appends;
  ++stats.data_syncs;
  return {};
}

Status FileSystem::PublishAligned(const Request& r, ChangedInodes* published) {
  AlignedBatch batch;
  if (!batch.Decode(r.Bytes(), config_.capacity, config_.shard)) return Error(KYTESTORE_INVALID_ARGUMENT);
  auto& writing = journal_.blobs.writing;
  auto it = writing.find(batch.id);
  if (it == writing.end() || !it->second.durable || it->second.peer != r.sender) return Error(KYTESTORE_CONFLICT);
  auto& stream = it->second;
  // A transport retry carries exactly the same header list. Never acknowledge
  // a different descriptor merely because its byte count matches.
  if (stream.end == batch.End() && stream.receipt == r.Bytes()) return {};
  if (stream.end != batch.begin || (!stream.resumable && (stream.draining || stream.until <= Now())))
    return Error(KYTESTORE_CONFLICT);
  // The owning SDK orders each SyncBlobMeta after its last descriptor.
  // A later sync can already have advanced MS beyond this prefix. Opening
  // the Blob here would reject valid pipelined writes. Recovery and final
  // release still verify the actual EOF independently of this receipt.
  if (batch.published_end != batch.End()) return Error(KYTESTORE_OFFSET_MISMATCH);
  auto s = InstallAligned(batch.id, batch.begin, batch.blocks, false);
  if (s.ok()) {
    if (published) published->Collect(batch.blocks);
    stream.receipt = r.Bytes();
    stream.resumable = stream.draining = false;
    stream.retry = 0;
  }
  return s;
}

Status FileSystem::RetireStream(SegmentId id) {
  Tables t(journal_);
  auto s = t.Drop(kWritingBlobs, id.low, id.high);
  if (s.ok()) s = t.Stage(config_.capacity);
  if (s.ok()) {
    journal_.blobs.writing.erase(id);
    data_.ReconsiderGarbage();
  }
  return s;
}
}  // namespace neofs
