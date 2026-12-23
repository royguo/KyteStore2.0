#include "sdk/io/extent_cache.h"

#include <optional>

#include "codec.h"
#include "format/records.h"

namespace neofs::sdk::internal {
static constexpr uint64_t kStride = kDataHeader + kMaxFileBytes;
uint64_t ExtentCache::Run::Offset(uint64_t block) const {
  return (location_ & ((1ULL << kBits) - 1)) + (block - block_) * kStride;
}
bool ExtentCache::Run::Merge(const Run& other) {
  if (blob_ != other.blob_ || End() < other.Begin() || other.End() < Begin()) return false;
  const auto common = std::max(Begin(), other.Begin());
  if (Offset(common) != other.Offset(common)) return false;
  const auto& first = Begin() <= other.Begin() ? *this : other;
  *this = Run(first.Begin(), std::max(End(), other.End()), blob_, first.Offset(first.Begin()));
  return true;
}
bool ExtentCache::File::Add(Run run, const Entry* entry) {
  if (attributes) {
    if (run.End() * kMaxFileBytes > attributes->size) return false;
    if (entry && (entry->inode != attributes->inode || entry->size != attributes->size)) return false;
  } else if (entry) {
    if (runs.End() * kMaxFileBytes > entry->size) return false;
    attributes = std::make_unique<Attributes>(*entry);
  }
  return runs.Add(run);
}
void ExtentCache::Revoke(Grant& grant) {
  if (grant.proof.end) ++invalidations_;
  grant.proof = {};
  grant.until = {};
  grant.cluster = grant.observed = 0;
  grant.handles = grant.edits = grant.generation = ++sequence_;
}
void ExtentCache::Release(OpenToken key) {
  // The open sequence is never reused. Even after an owner change there
  // is at most one mapping for it, and a separate open keeps its own slot.
  std::lock_guard lock(mutex_);
  files_.Erase(Identity({key.inode, key.token, {}}));
}
void ExtentCache::EraseHandles(Grant& g, std::span<const Inode> files) {
  // Remove all open tokens for this inode. Fence path lookups and fills
  // in flight without invalidating the other handles on this shard.
  for (auto id : files) files_.EraseRange(Identity({id, 1, {}}), Identity({id + 1, 0, {}}));
  g.edits = ++sequence_;
}
// No logical edit occurred. Drop just the tokens that referenced the failed
// Blob, even when a single RPC read ranges from several different handles.
// A delayed failure must not remove an already relocated mapping.
void ExtentCache::FailedRead(uint16_t shard, const Request& r, std::span<const ReadExtent> failed) {
  std::lock_guard lock(mutex_);
  auto it = grants_.find(shard);
  if (it == grants_.end() || !it->second.proof.end) return;
  auto& g = it->second;
  for (const auto& part : failed) {
    Address key;
    uint64_t offset;
    uint32_t length;
    if (!Identify(r, part.row, key, offset, length) || !key.token || part.cluster != g.cluster) continue;
    const Identity id(key);
    auto* file = files_.Peek(id);
    if (!file || file->revision != g.handles) continue;
    auto* run = file->runs.Find((offset + part.target) / kMaxFileBytes);
    if (run && run->Blob() == part.blob) files_.Erase(id);
  }
  // Reject fills in flight and name-based entries without an open token.
  g.edits = ++sequence_;
}
void ExtentCache::Edited(uint16_t shard, std::span<const Inode> files) {
  std::lock_guard lock(mutex_);
  auto it = grants_.find(shard);
  if (it == grants_.end()) return;
  if (files.empty()) return Revoke(it->second);
  // Do not advance the renewal proof on a local acknowledgement. An earlier
  // remote write may be waiting for the same heartbeat.
  EraseHandles(it->second, files);
}
ExtentCache::Grant& ExtentCache::Route(uint16_t shard, uint64_t owner) {
  auto& g = grants_[shard];
  if (g.owner != owner || !g.generation) {
    Revoke(g);
    g.owner = owner;
  }
  return g;
}
ExtentCache::Poll ExtentCache::Begin(uint16_t shard, uint64_t owner, std::string* previous) {
  std::lock_guard lock(mutex_);
  auto& g = Route(shard, owner);
  if (previous) {
    Encoder e;
    if (g.proof.end) g.proof.Encode(e);
    *previous = std::move(e.bytes);
  }
  return {g.generation, g.handles, previous ? g.proof.end : 0};
}
// Both a heartbeat and a miss can carry a complete delta. Applying it may move
// the cursor forward but only Confirm can extend the original time bound.
bool ExtentCache::Advance(Grant& g, const ReaderProof& next, std::string_view bytes, uint64_t expected_base) {
  ChangedInodes changes;
  uint64_t base;
  if (!next.SameHead(g.proof) || !next.Changes(bytes.substr(kReaderProofBytes), base, changes) ||
      base != expected_base || base > g.proof.end)
    return false;
  EraseHandles(g, changes.Files());
  g.generation = g.edits;
  g.observed = 0;
  g.proof = next;
  return true;
}
bool ExtentCache::Confirm(uint16_t shard, uint64_t owner, Poll poll, std::string_view bytes, Time sent, Time now) {
  std::lock_guard lock(mutex_);
  auto& g = grants_[shard];
  if (poll.handles != g.handles || owner != g.owner) return false;
  const bool advanced = poll.generation != g.generation;
  if (advanced && (!poll.base || g.observed || g.until <= now)) return false;
  ReaderProof next;
  if (!owner || !next.Decode(bytes.substr(0, kReaderProofBytes)) || next.shard != shard || now >= sent + kLifetime) {
    Revoke(g);
    return false;
  }
  // A busy stream of misses may advance the same head ahead of every
  // heartbeat. An already covered poll renews time only, never an older
  // mapping. A newer reply covers the whole interval from the sent base.
  if (advanced && next.SameHead(g.proof) && next.end <= g.proof.end) {
    if (next.end < poll.base || !ReaderProof::Valid(bytes, true)) return false;
    g.until = std::max(g.until, sent + kLifetime);
    return true;
  }
  if (next.SameHead(g.proof) && next.end < std::max(g.observed, g.proof.end)) {
    Revoke(g);
    return false;
  }
  if (bytes.size() > kReaderProofBytes) {
    if (!Advance(g, next, bytes, poll.base)) {
      Revoke(g);
      return false;
    }
    if (g.until <= now) Revoke(g);
  } else if (g.proof != next || g.until <= now) {
    Revoke(g);
  }
  g.proof = next;
  g.until = std::max(g.until, sent + kLifetime);
  return true;
}
void ExtentCache::Forget(uint16_t shard) {
  std::lock_guard lock(mutex_);
  auto it = grants_.find(shard);
  if (it != grants_.end()) Revoke(it->second);
}
void ExtentCache::ForgetAll() {
  std::lock_guard lock(mutex_);
  for (auto& [_, grant] : grants_) Revoke(grant);
}
bool ExtentCache::Identify(const Request& r, uint16_t row, Address& key, uint64_t& offset, uint32_t& length) {
  if (r.op == Op::PRead) {
    key.parent = r.parent;
    key.token = r.token;
    if (!r.direct) key.name = r.name;
    offset = r.destination;
    length = r.limit;
  } else if (r.op == Op::ReadRanges && row < r.batch.size()) {
    const auto& item = r.batch[row];
    if (!DecodeRangeSpec(item.data, offset, length)) return false;
    if (r.handle_ranges) {
      OpenToken h;
      if (!DecodeHandle(item.name, h)) return false;
      key.parent = h.inode;
      key.token = h.token;
    } else {
      key.parent = r.parent;
      key.name = item.name;
    }
  } else
    return false;
  // Redirects without an open description still need the name owner's lookup.
  return length && offset <= uint64_t{INT64_MAX} - length && (!r.direct || key.token);
}
bool ExtentCache::Lookup(const Request& r, const Grant& grant, const TokenRenewal& leases, Reply& out,
                         MissingRanges* missing) {
  const size_t count = std::max<size_t>(1, r.batch.size());
  // One probe holds the cache lock throughout. Consecutive rows for the exact
  // same open description share the token check and LRU lookup. Release
  // drops that description under this lock before it can be reused.
  const File* previous = nullptr;
  OpenToken live;
  for (uint16_t i = 0; i < count; ++i) {
    Address key;
    uint64_t offset;
    uint32_t length;
    if (!Identify(r, i, key, offset, length)) return false;
    const auto mark = out.extents.size();
    const bool repeat = previous && key.token && live.inode == key.parent && live.token == key.token;
    auto locate = [&](const File& f) {
      if (f.revision != (key.token ? grant.handles : grant.edits) || (!r.batch.empty() && !f.attributes)) return false;
      const Run* run = f.runs.Find(offset / kMaxFileBytes);
      if (!run || (!repeat && key.token && !leases.Live({key.parent, key.token}))) return false;
      // Estimate equal-width rows from the first hit. Bound mixed batches
      // by the reply budget plus unaligned edges, even for a large first row.
      if (i == 0) {
        const auto records = (offset % kMaxFileBytes + length + kMaxFileBytes - 1) / kMaxFileBytes;
        out.extents.reserve(std::min<size_t>(count * records, kRangeReplyBytes / kMaxFileBytes + 2 * count));
        out.results.reserve(r.batch.size());
      }
      // Same file and grant throughout. A physical discontinuity needs a
      // new address. A gap invalidates the entire row, including any
      // preceding fragments already added to the private reply.
      for (uint32_t done = 0; done < length;) {
        const auto block = (offset + done) / kMaxFileBytes;
        if (block == run->End()) {
          run = f.runs.Find(block);
          if (!run) return false;
        }
        const auto within = static_cast<uint32_t>((offset + done) % kMaxFileBytes);
        const auto n = std::min(length - done, kMaxFileBytes - within);
        out.extents.push_back({i, length, done, grant.cluster, run->Blob(), run->Offset(block) + within, n});
        done += n;
      }
      return true;
    };
    const File* file = repeat ? (locate(*previous) ? previous : nullptr) : files_.GetIf(key, locate);
    previous = file;
    live = {key.parent, key.token};
    if (!file) {
      if (!missing) return false;
      out.extents.resize(mark);
      missing->rows.push_back(i);
      out.results.emplace_back();
      continue;
    }
    if (!r.batch.empty()) out.results.push_back({{}, file->attributes->Restore(), {}});
  }
  return true;
}
ExtentTicket ExtentCache::Probe(uint16_t shard, uint64_t owner, const Request& r, const TokenRenewal& leases,
                                Reply& out, Time now, MissingRanges* missing) {
  if (missing) missing->rows.clear();
  if (!r.handle_ranges || r.batch.size() < 2) missing = nullptr;
  std::lock_guard lock(mutex_);
  auto& g = Route(shard, owner);
  auto count = std::max<size_t>(1, r.batch.size());
  if (g.until <= now && g.proof.end) Revoke(g);
  if (g.proof.end && !g.observed) {
    Reply mapped;
    if (Lookup(r, g, leases, mapped, missing)) {
      if (!missing || missing->rows.empty()) {
        hits_ += count;
        out = std::move(mapped);
        return {g.edits, true};
      }
      if (missing->rows.size() < count) {
        Encoder proof;
        g.proof.Encode(proof);
        mapped.mapping_proof = std::move(proof.bytes);
        out = std::move(mapped);
        hits_ += count - missing->rows.size();
        misses_ += missing->rows.size();
        return {g.edits, false, g.proof.end};
      }
    }
    if (missing) missing->rows.clear();
  }
  misses_ += count;
  return {g.proof.end && !g.observed ? g.edits : 0, false, g.observed ? 0 : g.proof.end};
}
void ExtentCache::Learn(uint16_t shard, ExtentTicket ticket, const Request& r, const Reply& reply,
                        uint64_t segment_bytes, const TokenRenewal& leases, std::span<const uint16_t> fetched) {
  if (ticket.hit || !ticket.generation) return;
  std::lock_guard lock(mutex_);
  auto& g = grants_.at(shard);
  if (ticket.generation != g.edits || g.observed || g.until <= Clock::now()) return;
  ReaderProof mapped;
  const std::string_view proof = reply.mapping_proof;
  if (!mapped.Decode(proof.substr(0, kReaderProofBytes)) || !mapped.SameHead(g.proof) || mapped.end < g.proof.end)
    return Revoke(g);
  if (proof.size() > kReaderProofBytes) {
    if (!Advance(g, mapped, proof, ticket.base)) return Revoke(g);
  } else if (mapped.end > g.proof.end) {
    // This reply cannot describe intervening edits. Keep the old proof as
    // the delta base, but fence both cached reads and already issued polls.
    g.observed = mapped.end;
    g.generation = g.edits = ++sequence_;
    return;
  }
  // DataReader has validated the requested slices. Independently bound
  // the optional run hints, including headers, EOF and logical wraparound.
  if (segment_bytes > KYTESTORE_BLOB_MAX_CAPACITY_BYTES) return;
  std::optional<Run> previous;
  uint16_t previous_row = 0;
  OpenToken live;
  // Rows are still in logical order here. The mapping for a hit came
  // from this cache, so do not restore a copy of it after eviction.
  const bool partial = !fetched.empty();
  for (const auto& x : reply.extents) {
    if (partial) {
      while (!fetched.empty() && fetched.front() < x.row) fetched = fetched.subspan(1);
      if (fetched.empty()) break;
      if (x.row != fetched.front()) continue;
    }
    if (x.length != kMaxFileBytes || !x.cluster || !x.blob) continue;
    Address key;
    uint64_t offset;
    uint32_t length;
    if (!Identify(r, x.row, key, offset, length) || x.target > length || x.length > length - x.target) continue;
    const auto position = offset + x.target;
    if (position % kMaxFileBytes || position / kMaxFileBytes < x.before ||
        x.offset < kDataHeader + x.before * kStride || x.offset > segment_bytes ||
        segment_bytes - x.offset < kMaxFileBytes + x.after * kStride)
      continue;
    const auto end = position / kMaxFileBytes + x.after + 1;
    if (end > INT64_MAX / kMaxFileBytes) continue;
    Run run(position / kMaxFileBytes - x.before, end, x.blob, x.offset - x.before * kStride);
    const Entry* entry = nullptr;
    if (!r.batch.empty()) {
      if (x.row >= reply.results.size()) continue;
      entry = &reply.results[x.row].entry;
      if (!entry->inode || entry->directory || entry->size < end * kMaxFileBytes) continue;
    }
    // Deregistration removes the lease before taking the cache mutex.
    // It either precedes this check or erases the entry after insertion.
    // Repeated rows for one handle have the same lifetime under this lock.
    if (key.token && (live.token != key.token || live.inode != key.parent)) {
      if (!leases.Live({key.parent, key.token})) continue;
      live = {key.parent, key.token};
    }
    if (g.cluster && g.cluster != x.cluster) {
      Revoke(g);
      return;
    }
    g.cluster = x.cluster;
    // A sequential reply repeats the full run hint for each block.
    // Skip only an identical address interval for this same request row.
    if (x.row == previous_row && previous == run) continue;
    previous = run;
    previous_row = x.row;
    const auto revision = key.token ? g.handles : g.edits;
    bool consistent = true;
    if (!files_.Update(key, [&](File& file) {
          if (file.revision != revision)
            file = File(run, entry, revision);
          else
            consistent = file.Add(run, entry);
        })) {
      files_.Put(Identity(key), File(run, entry, revision));
    } else if (!consistent) {
      // Conflicting addresses or file sizes under one proof cannot authorize
      // any more hits. Force a new heartbeat before accepting another reply.
      Revoke(g);
      return;
    }
  }
}
void ExtentCache::Statistics(ClientStats& stats) const {
  std::lock_guard lock(mutex_);
  stats.extent_cache_hits = hits_;
  stats.extent_cache_misses = misses_;
  stats.extent_cache_bytes = files_.Bytes();
  stats.extent_invalidations = invalidations_;
}
}  // namespace neofs::sdk::internal
