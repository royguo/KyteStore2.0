#include "format/aligned_batch.h"
#include "index/filesystem.h"

namespace neofs {
// The durable lease carries an SDK identity, never a per-file Data Blob.
// One SDK may have unreported writes to several inodes on its shard.
bool FileSystem::DrainWriter(uint64_t peer) {
  if (!peer) return false;
  bool pending = false;
  for (auto& [id, grant] : journal_.blobs.writing) {
    if (grant.peer != peer || !grant.durable) continue;
    pending = true;
    grant.draining = true;
    grant.resumable = false;
  }
  return pending;
}

// Advance one bounded prefix per owner turn. Open-for-append fences the old
// Blob session before inspecting the final length. A stale StatBlob alone
// could otherwise discard an entire acknowledged but unsynced suffix.
Status FileSystem::RecoverStreams(bool& changed) {
  using direct::AlignedBatch;
  changed = false;
  const auto now = Now();
  // Pick untouched streams first, then the oldest retry. A busy first
  // Blob cannot starve the next peer when the timer interval exceeds 1 s.
  auto& streams = journal_.blobs.writing;
  auto next = streams.end();
  for (auto it = streams.begin(); it != streams.end(); ++it) {
    const auto& g = it->second;
    if (!g.durable || !g.draining || g.retry > now) continue;
    if (next == streams.end() || g.retry < next->second.retry) next = it;
    if (!g.retry) break;
  }
  if (next == streams.end()) return {};
  auto& [id, grant] = *next;
  const auto begin = grant.end;
  std::unique_ptr<Segment> source;
  auto s = journal_.Storage().RecoverData(id, source);
  if (!s.ok()) {
    if (s.code == KYTESTORE_NOT_FOUND) return Corrupt();
    if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_CRC_FAILED) return s;
    if (!grant.retry || s.code != KYTESTORE_BUSY)
      std::fprintf(stderr, "NeoFS recovery_wait shard=%u blob=%lu peer=%lu ack=%lu status=%d cause=%d\n", config_.shard,
                   id.low, grant.peer, begin, s.code, s.cause_code);
    grant.retry = now + 1000;
    return {};  // At most one fence attempt per maintenance turn.
  }
  if (!source || source->Id() != id || source->Size() < begin || source->Size() > config_.capacity) return Corrupt();
  grant.resumable = false;
  auto remaining = source->Size() - begin;
  if (!remaining) {
    auto key = id;
    source.reset();
    s = RetireStream(key);
    changed = s.ok();
    return s;
  }
  // An incomplete last record has no valid mapping. Never advance an
  // acknowledgement across a torn or foreign record.
  if (remaining % AlignedBatch::kStride) return Corrupt();
  const auto count = std::min<uint64_t>(kMaxBatch, remaining / AlignedBatch::kStride);
  std::string bytes;
  s = source->Read(begin, count * AlignedBatch::kStride, bytes);
  if (!s.ok()) return s;
  std::vector<BackPointer> blocks(count);
  for (size_t i = 0; i < count; ++i) {
    auto header = std::string_view(bytes).substr(i * AlignedBatch::kStride, kDataHeader);
    if (!blocks[i].Decode(header) || !blocks[i].grant || !Local(blocks[i].inode)) return Corrupt();
  }
  s = InstallAligned(id, begin, blocks, true);
  std::fprintf(stderr, "NeoFS recovery_stage shard=%u blob=%lu peer=%lu from=%lu through=%lu eof=%lu status=%d\n",
               config_.shard, id.low, grant.peer, begin, grant.end, source->Size(), s.code);
  changed = s.ok();
  return s;
}
}  // namespace neofs
