#include "sdk/io/data_reader.h"

#include <algorithm>
#include <cstring>
#include <tuple>

#include "format/records.h"
#include "sdk/io/batch.h"
#include "storage/read_retry.h"

namespace neofs::sdk::internal {
static bool Obsolete(kytestore_status_t code) {
  // A retired Blob can fail at open (NOT_FOUND) or on a previously opened chunk (CHUNK_DELETED).
  return code == KYTESTORE_NOT_FOUND || code == KYTESTORE_CHUNK_DELETED || code == KYTESTORE_READ_PAST_END ||
         code == KYTESTORE_CONFLICT || code == KYTESTORE_OUT_OF_RANGE;
}

// DecodeReply verified shape, ordering, overlap and aggregate size. Bind the
// physical addresses to the mounted filesystem and the original caller slots
// before opening even one Blob. Redirects cannot supply their own locations.
static bool Matches(const FilesystemInfo& fs, uint16_t shard, const Request& r, const Reply& reply) {
  if (!CanLocate(r.op) || reply.results.size() != r.batch.size()) return false;
  for (const auto& x : reply.extents) {
    if (x.cluster != fs.cluster_id || x.blob == fs.filesystem_id ||
        kytestore_blob_namespace_id({x.cluster, x.blob}) != fs.namespace_id || x.offset < kDataHeader ||
        x.offset > fs.segment_bytes || x.length > fs.segment_bytes - x.offset)
      return false;
    if (r.batch.empty()) {
      if (x.size > (r.op == Op::Read ? kMaxFileBytes : r.limit) || r.destination > INT64_MAX - x.size) return false;
      continue;
    }
    const auto& item = reply.results[x.row];
    if (static_cast<uint16_t>(item.entry.inode) != shard) return false;
    if (r.direct) {
      Decoder d(r.batch[x.row].name);
      if (d.U64() != item.entry.inode) return false;
    }
    if (r.op == Op::ReadRanges) {
      uint64_t begin;
      uint32_t length;
      if (!DecodeRangeSpec(r.batch[x.row].data, begin, length) || begin >= item.entry.size ||
          x.size != std::min<uint64_t>(item.entry.size - begin, length))
        return false;
    }
  }
  return true;
}

Status DataReader::FetchBlob(const kytestore::Sdk& sdk, kytestore::BlobId id,
                             std::span<kytestore::BlobReadRange> ranges) {
  Reader reader;
  bool opener = false;
  {
    std::lock_guard lock(mutex_);
    if (auto hit = readers_.Get(id.low)) {
      reader = *hit;
    } else {
      reader = std::make_shared<Opened>();
      opener = true;
      readers_.Put(id.low, reader);
      readers_.TrimToEntries(limit_);
    }
  }
  // The inserter owns the open. A second coroutine on the same worker must
  // yield while that open is parked, including when its leader fails.
  if (opener) {
    ++opens_;
    try {
      reader->status = sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader->handle);
    } catch (const std::bad_alloc&) {
      reader->status = {KYTESTORE_OUT_OF_MEMORY, {}};
    } catch (...) {
      reader->status = {KYTESTORE_INTERNAL, {}};
    }
    reader->opened.store(true, std::memory_order_release);
    reader->ready.Signal();
  } else if (!reader->opened.load(std::memory_order_acquire)) {
    reader->ready.Wait();
  }
  Status s = reader->status;
  if (s.ok()) {
    ++reads_;
    if (ranges.size() == 1) {
      auto& r = ranges.front();
      s = reader->handle.PRead(r.offset, r.buffer, r.length, r.bytes_read);
    } else {
      s = reader->handle.MultiPRead(ranges.data(), ranges.size());
    }
  }
  if (!reader->status.ok() || Obsolete(s.code) || s.code == KYTESTORE_CLOSED ||
      (s.ok() && std::any_of(ranges.begin(), ranges.end(),
                             [](auto& r) { return Obsolete(r.status.code) || r.bytes_read != r.length; }))) {
    // A concurrent refresh may already own a replacement. Never evict it.
    std::lock_guard lock(mutex_);
    if (auto hit = readers_.Peek(id.low); hit && *hit == reader) readers_.Erase(id.low);
  }
  return s;
}

// One MultiPRead can report both a retired source and a genuine failure.
// Never mask a failed integrity check with a different row's stale address.
static Status ReadFully(const DataReader::Fetch& fetch, const ReadExtent& first,
                        std::span<kytestore::BlobReadRange> ranges) {
  return RetryImmutableRead([&] {
    for (auto& r : ranges) {
      r.bytes_read = 0;
      r.status = {};
    }
    auto s = fetch({first.cluster, first.blob}, ranges);
    auto integrity = [](kytestore_status_t code) {
      return code == KYTESTORE_CRC_FAILED || code == KYTESTORE_CORRUPTION || code == KYTESTORE_PROTOCOL_ERROR;
    };
    if (integrity(s.code)) return s;
    if (integrity(s.cause_code)) return Error(s.cause_code);
    for (const auto& r : ranges) {
      if (integrity(r.status.code)) return Error(r.status.code);
      if (integrity(r.status.cause_code)) return Error(r.status.cause_code);
      if (r.status.code && (s.ok() || Obsolete(s.code))) s = {r.status.code, {}, r.status.cause_code};
      if (s.ok() && r.bytes_read != r.length) s = Error(KYTESTORE_READ_PAST_END);
    }
    return s;
  });
}

// Sort by physical address, retain the logical destination of every slice.
// An isolated range goes straight into the result. Only repeated, overlapping
// or adjacent records need a temporary buffer to remove headers and scatter.
static Status Gather(std::span<const ReadExtent> parts, std::span<char*> output, const DataReader::Fetch& fetch,
                     const DataReader::Reject& reject) {
  struct Run {
    size_t first;        // Start of a union in the sorted span.
    size_t end;          // Exclusive end in the same span.
    std::string buffer;  // Owns the union until all copies complete.
  };
  auto destination = [&](const auto& x) { return output[x.row] + x.target; };
  std::vector<Run> runs;
  std::vector<kytestore::BlobReadRange> ranges;
  const auto limit = std::min<size_t>(parts.size(), KYTESTORE_BLOB_MAX_READ_RANGES);
  runs.reserve(limit);
  ranges.reserve(limit);
  for (size_t i = 0; i < parts.size();) {
    runs.clear();
    ranges.clear();
    while (i < parts.size() && ranges.size() < limit) {
      const auto& x = parts[i];
      uint64_t end = x.offset + x.length;
      size_t j = i + 1;
      for (; j < parts.size(); ++j) {
        const auto& next = parts[j];
        if (next.offset > end && next.offset - end != kDataHeader) break;
        end = std::max(end, next.offset + next.length);
      }
      auto& run = runs.emplace_back(Run{i, j, {}});
      const size_t n = end - x.offset;
      if (j != i + 1) run.buffer.resize(n);
      ranges.push_back({x.offset, run.buffer.empty() ? destination(x) : run.buffer.data(), n, 0, {}});
      i = j;
    }
    auto s = ReadFully(fetch, parts.front(), ranges);
    if (!s.ok()) {
      if (!reject) return s;
      // A MultiPRead may fail only one physical range. Keep independent
      // handles on the same Blob if their ranges completed successfully.
      bool identified = false;
      for (size_t j = 0; j < runs.size(); ++j) {
        const auto& r = ranges[j];
        if (!r.status.code && !r.status.cause_code && r.bytes_read == r.length) continue;
        const auto& run = runs[j];
        reject(parts.subspan(run.first, run.end - run.first));
        identified = true;
      }
      // A request-level error can arrive without any per-range status.
      if (!identified) reject(parts.subspan(runs.front().first, i - runs.front().first));
      return s;
    }
    for (size_t j = 0; j < runs.size(); ++j) {
      const auto& r = ranges[j];
      const auto& run = runs[j];
      if (run.buffer.empty()) continue;
      for (size_t k = run.first; k < run.end; ++k) {
        const auto& x = parts[k];
        std::memcpy(destination(x), run.buffer.data() + (x.offset - r.offset), x.length);
      }
    }
  }
  return {};
}

Status DataReader::Complete(const FilesystemInfo& fs, uint16_t shard, const Request& request, Reply& reply,
                            Dispatcher& dispatcher, const Fetch& fetch, const Replay& replay, const Learn& learn,
                            const Reject& reject) {
  if (reply.extents.empty()) return {};
  if (!Matches(fs, shard, request, reply)) return Error(KYTESTORE_PROTOCOL_ERROR);
  if (learn) learn(reply);
  auto parts = std::move(reply.extents);
  if (parts.size() == 1) {
    // The common random read needs no sorting, helper tasks or staging buffers.
    const auto& x = parts.front();
    auto& data = reply.results.empty() ? reply.data : reply.results[x.row].data;
    data.resize(x.size, 0);
    kytestore::BlobReadRange range{x.offset, data.data() + x.target, x.length, 0, {}};
    auto s = ReadFully(fetch, x, {&range, 1});
    if (s.ok()) {
      bytes_ += x.length;
      return {};
    }
    if (reject) reject(parts);
    return Recover(s, reply, replay);
  }
  std::vector<char*> output(std::max<size_t>(1, reply.results.size()));
  uint64_t bytes = 0;
  for (auto& x : parts) {
    if (!output[x.row]) {
      auto& data = reply.results.empty() ? reply.data : reply.results[x.row].data;
      data.resize(x.size, 0);
      output[x.row] = data.data();
    }
    bytes += x.length;
  }
  std::sort(parts.begin(), parts.end(),
            [](auto& a, auto& b) { return std::tie(a.blob, a.offset) < std::tie(b.blob, b.offset); });
  std::vector<std::span<const ReadExtent>> groups;
  for (size_t i = 0; i < parts.size();) {
    size_t end = i + 1;
    while (end < parts.size() && parts[end].blob == parts[i].blob) ++end;
    groups.push_back(std::span(parts).subspan(i, end - i));
    i = end;
  }
  // The owner selected one committed view. Appends and relocation never
  // overwrite its records. If GC retired a source first, drain all readers
  // and throw away the entire response, including holes and inline rows.
  // Replay once under the owner's FIFO using the original tokens. Protocol,
  // integrity and transport failures are not evidence of relocation.
  std::atomic<bool> obsolete{false};
  auto status = dispatcher.Parallel(groups.size(), [&](size_t i) {
    auto s = Gather(groups[i], output, fetch, reject);
    if (!Obsolete(s.code)) return s;
    obsolete = true;
    return Status{};
  });
  if (!status.ok()) return Recover(status, reply, replay);
  if (obsolete) return Recover(Error(KYTESTORE_READ_PAST_END), reply, replay);
  bytes_ += bytes;
  return {};
}

Status DataReader::Recover(Status s, Reply& reply, const Replay& replay) {
  reply = {};
  if (!Obsolete(s.code)) return s;
  ++retries_;
  return replay(reply);
}

Status DataReader::Read(const kytestore::Sdk& sdk, const FilesystemInfo& fs, uint16_t shard, const Request& request,
                        Reply& reply, Dispatcher& dispatcher, const Replay& replay, const Learn& learn,
                        const Reject& reject) {
  return Complete(
      fs, shard, request, reply, dispatcher, [&](auto id, auto ranges) { return FetchBlob(sdk, id, ranges); }, replay,
      learn, reject);
}

void DataReader::Statistics(ClientStats& stats) const {
  stats.data_blob_opens = opens_.load();
  stats.data_blob_reads = reads_.load();
  stats.data_blob_bytes = bytes_.load();
  stats.data_blob_retries = retries_.load();
}
}  // namespace neofs::sdk::internal
