#include <algorithm>

#include "storage/journal.h"
#include "storage/reads.h"

namespace neofs {
// One large positioned read can overlap a few resident random blocks. Cutting
// out every hit would replace a single contiguous range with many small ones.
// Never bridge an unrequested record, a logical hole, or a different reply.
static size_t ScanLength(std::span<const ContentRead> items) {
  size_t n = 1;
  for (; n < items.size(); ++n) {
    const auto& prev = items[n - 1];
    const auto& next = items[n];
    if (next.admit || !next.count || next.out != prev.out || next.target != prev.target + prev.count ||
        next.ref.segment != prev.ref.segment || next.ref.offset != prev.ref.offset + prev.ref.length + kDataHeader)
      break;
  }
  return n;
}

// Retain the span between the first and last misses only when it costs at
// most 20% more than their combined payload, including intervening headers.
// Cache-only prefixes and suffixes never need IO. No cache ownership escapes.
static auto ScanMisses(std::span<const ContentRead> items, const ContentCache& cache) {
  size_t first = items.size(), end = 0;
  uint64_t needed = 0;
  for (size_t i = 0; i < items.size(); ++i) {
    if (cache.Contains(items[i].ref)) continue;
    first = std::min(first, i);
    end = i + 1;
    needed += items[i].ref.length;
  }
  if (end) {
    const auto& last = items[end - 1].ref;
    const auto bytes = last.offset - items[first].ref.offset + last.length;
    if (bytes > needed + needed / 5) end = 0;
  }
  return std::pair{first, end};
}

// Descriptors are copied out of the page cache. A subsequent metadata miss may evict the page before the
// batch reaches this point. Equal offsets are repeated input names, not additional physical reads.
std::span<ContentRead> Journal::CacheMisses(std::span<ContentRead> requests) {
  // Compact misses in place. Each result slot belongs to the caller, including repeated keys.
  if (!contents_.Bytes()) return requests;
  size_t misses = 0;
  for (size_t i = 0, scan_end = 0, first = 0, end = 0; i < requests.size(); ++i) {
    const auto& request = requests[i];
    if (i >= scan_end && !request.admit && request.count) {
      const auto n = ScanLength(requests.subspan(i));
      scan_end = i + n;
      const auto [begin, limit] = ScanMisses(requests.subspan(i, n), contents_);
      first = i + begin;
      end = i + limit;
    }
    if (i < first || i >= end) {
      if (auto hit = contents_.Find(request.ref)) {
        request.Deliver(*hit);
        ++stats_.content_hits;
        continue;
      }
    }
    requests[misses++] = request;
  }
  return requests.first(misses);
}
Status Journal::ReadContents(std::span<ContentRead> requests, bool demand, const std::map<SegmentId, Segment*>* data) {
  const size_t header = data ? kDataHeader : kItemHeader;
  // DataLog filters its misses before opening immutable Data Blobs.
  if (demand && !data) requests = CacheMisses(requests);
  if (requests.empty()) return {};
  auto start = demand ? Micros() : 0;
  std::sort(requests.begin(), requests.end(), [](const ContentRead& a, const ContentRead& b) {
    return std::tie(a.ref.segment, a.ref.offset) < std::tie(b.ref.segment, b.ref.offset);
  });
  // Bound scratch by one caller group. Keep relocation single-stream and reuse
  // the same path without cache admission or extra buffers during rotation.
  const size_t parallelism = demand ? std::max(1u, config_.read_parallelism) : 1;
  std::vector<SegmentRead> wave;
  wave.reserve(std::min(parallelism, requests.size()));
  while (!requests.empty()) {
    wave.clear();
    auto pending = requests;
    while (!pending.empty() && wave.size() < parallelism) {
      const auto id = pending.front().ref.segment;
      auto& read = wave.emplace_back(data ? *data->at(id) : Source(id));
      // Apply the window to physical ranges, not names. One contiguous run can span an entire
      // SDK batch. Bound cleaner scratch even when a checkpoint gathers across many leaves.
      auto& ranges = read.ranges;
      const size_t max_ranges = std::min<size_t>(config_.read_window, pending.size());
      ranges.reserve(max_ranges);
      size_t count = 0, bytes = 0;
      for (; count < pending.size(); ++count) {
        const auto& ref = pending[count].ref;
        if (ref.segment != id) break;
        if (count && ref.offset == pending[count - 1].ref.offset) {
          if (ref != pending[count - 1].ref) return Corrupt();
          continue;
        }
        if (!ranges.empty()) {
          auto& last = ranges.back();
          const auto end = last.offset + last.length;
          if (ref.offset < end) return Corrupt();
          if (ref.offset - end == header) {
            if (bytes + header + ref.length > kStripeBytes) break;
            if (demand) stats_.gap_bytes += header;
            last.length += header + ref.length;
            bytes += header + ref.length;
            continue;
          }
        }
        if (ranges.size() == max_ranges || bytes + ref.length > kStripeBytes) break;
        bytes += ref.length;
        ranges.push_back({ref.offset, ref.length, nullptr});
      }
      if (!count) return Corrupt();
      read.items = count;
      pending = pending.subspan(count);
      if (demand) {
        ++stats_.read_calls;
        stats_.read_ranges += ranges.size();
        stats_.content_ranges += ranges.size();
      }
      if (!pending.empty() && pending.front().ref.segment == id) break;
    }
    auto s = ReadSegments(read_pool_, parallelism, wave);
    if (!s.ok()) return s;
    for (auto& read : wave) {
      auto count = read.items;
      auto window = requests.first(count);
      requests = requests.subspan(count);
      auto& ranges = read.ranges;
      if (!demand)
        for (const auto& extent : ranges) stats_.relocation_read_bytes += extent.length;
      auto range = ranges.begin();
      for (size_t i = 0; i < count;) {
        const auto& ref = window[i].ref;
        if (ref.offset >= range->offset + range->length) ++range;
        auto bytes = std::string_view(*range->out).substr(ref.offset - range->offset, ref.length);
        if (bytes.size() != ref.length) return Corrupt();
        // Overlapping requests can need different slices of one record.
        // Validate it once and fan out before transferring any buffer ownership.
        size_t end = i + 1;
        bool admit = window[i].admit;
        while (end < count && ref == window[end].ref) admit |= window[end++].admit;
        if (demand && admit) CacheContent(ref, bytes);
        if (ref.length == range->length && end == i + 1 && !window[i].count) {
          *window[i].out = std::move(*range->out);
          ++i;
        } else {
          for (; i < end; ++i) window[i].Deliver(bytes);
        }
      }
    }
  }
  if (demand) stats_.read_us += Micros() - start;
  return {};
}
// With no victim chosen yet, a staged update only needs its new contents and page image.
// After segment selection add precisely the existing extents that must be relocated.
size_t Journal::CheckpointBytes(const PageKey& key, const Page& page, const std::set<SegmentId>* keep) {
  size_t bytes = kItemHeader + PageBytes(key, page);
  for (const auto& [pos, record] : page) {
    if (!record.External()) continue;
    const auto* ref = std::get_if<Payload>(&record.data);
    if (!ref || (keep && !keep->contains(ref->segment))) bytes += kItemHeader + record.Size();
  }
  return bytes;
}

// A foreground write preserves every immutable extent. A checkpoint moves only contents whose
// source will be retired. Keeping the descriptor never requires reading the file bytes.
size_t Journal::CollectContents(const std::set<SegmentId>* keep, Page& page, std::vector<Record*>& pending) {
  size_t bytes = 0;
  for (auto& [pos, r] : page) {
    if (!r.External()) continue;
    if (auto ref = std::get_if<Payload>(&r.data); ref && (!keep || keep->contains(ref->segment))) continue;
    pending.push_back(&r);
    bytes += kItemHeader + r.Size();
  }
  return bytes;
}
Status Journal::WriteContents(Stripe& stripe, std::vector<Record*>& pending) {
  if (pending.empty()) return {};
  // Batch creates allocate consecutive inodes. Keep their contents contiguous even across hash splits.
  std::sort(pending.begin(), pending.end(), [](auto a, auto b) { return a->inode < b->inode; });
  std::vector<ContentRead> old;
  for (auto* r : pending) {
    if (auto ref = std::get_if<Payload>(&r->data)) {
      if (keep_contents_) return Error(KYTESTORE_INTERNAL);
      auto source = *ref;
      old.push_back({source, &r->data.emplace<std::string>()});
    }
  }
  auto s = ReadContents(old, false);
  if (!s.ok()) return s;
  for (auto* r : pending) r->data = stripe.AddPayload(std::get<std::string>(r->data));
  return {};
}
}  // namespace neofs
