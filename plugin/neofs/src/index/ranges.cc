#include "components/batch_index.h"
#include "index/filesystem.h"

namespace neofs {
// A wire batch and a group of individual queued reads use the same page,
// handle and extent validation. Redirects carry inode IDs alone. Handle
// reads retain their own tokens, even for two opens of the same inode.
Status FileSystem::RangeBatch(std::span<const Request* const> batches, Reply& out) {
  // Enforce the original per-peer limit separately before sharing a page
  // lookup. The flattened rows never travel in a single wire reply.
  size_t count = 0;
  for (auto* r : batches) {
    if (r->op != Op::ReadRanges || r->direct != batches.front()->direct || r->parent != batches.front()->parent ||
        (count += r->batch.size()) > Directory::kMaxRangeItems)
      return Error(KYTESTORE_INVALID_ARGUMENT);
    auto s = Validate(*r, config_.shard, config_.options.shard_count);
    if (!s.ok()) return s;
  }
  std::vector<Request> jobs;
  std::vector<const Request*> pointers;
  jobs.reserve(count);
  pointers.reserve(count);
  for (auto* r : batches) {
    for (const auto& item : r->batch) {
      auto& job = jobs.emplace_back(Request{Op::PRead, r->parent});
      job.sender = r->sender;
      job.locate = r->locate;
      if (!DecodeRangeSpec(item.data, job.destination, job.limit)) return Error(KYTESTORE_INVALID_ARGUMENT);
      if (r->direct) {
        if (r->handle_ranges) {
          OpenToken handle;
          if (!DecodeHandle(item.name, handle)) return Error(KYTESTORE_INVALID_ARGUMENT);
          job.parent = handle.inode;
          job.token = handle.token;
        } else {
          Decoder d(item.name);
          job.parent = d.U64();
        }
        job.direct = true;
        job.name = "_";
      } else
        job.name = item.name;
      pointers.push_back(&job);
    }
  }
  auto s = ReadRanges(pointers, out);
  if (!s.ok()) return s;
  for (auto& item : out.results)
    if (!item.status.ok()) item.entry = {};
  return {};
}
// All jobs precede the next writer in the same FIFO. Collect physical
// addresses from one stable index state. No view or span survives the gather.
Status FileSystem::ReadRanges(std::span<const Request* const> requests, Reply& out) {
  if (requests.empty() || requests.size() > Directory::kMaxRangeItems) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto& first = *requests.front();
  size_t total = 0;
  for (auto r : requests) {
    if (r->op != Op::PRead || r->direct != first.direct || (total += r->limit) > kRangeReplyBytes)
      return Error(KYTESTORE_INVALID_ARGUMENT);
  }
  if (first.direct) {
    for (auto r : requests) {
      auto s = Validate(*r, config_.shard, config_.options.shard_count);
      if (!s.ok()) return s;
      out.results.push_back({{}, Entry{"", r->parent, false, 0}, {}});
    }
  } else {
    auto s = ReadNames(requests, out);
    if (!s.ok()) return s;
  }

  auto access = total <= requests.size() * kMaxFileBytes ? Tables::Access::Point : Tables::Access::Scan;
  Tables tables(journal_, access);
  std::vector<Position> keys;
  for (auto& item : out.results) {
    if (!item.status.ok()) continue;
    if (item.entry.directory) {
      item.status = Error(KYTESTORE_INVALID_ARGUMENT);
      continue;
    }
    if (Local(item.entry.inode)) keys.push_back(NumberKey(item.entry.inode));
  }
  std::vector<RowKey> tokens;
  for (auto* r : requests)
    if (r->token && !readers_.Deadline(r->parent, r->token))
      tokens.push_back({kOpenFiles, NumberKey(r->parent, r->token)});
  auto s = tables.Prefetch(kInodes, keys, tokens);
  if (!s.ok()) return s;
  Files files(tables, data_, config_.inlined_filesize_upper_limit);
  // Reuse a decoded inode only inside this stable FIFO group. Each row
  // must still pass its own lease and unlink checks, including the first
  // row for an inode if its token already expired.
  struct Image {
    size_t slot;               // First row for this inode, regardless of token.
    std::optional<File> file;  // Populated by the first authorized row.
  };
  std::vector<Image> images(requests.size());
  components::BatchIndex unique(requests.size());
  keys.clear();
  for (size_t i = 0; i < requests.size(); ++i) {
    auto& r = *requests[i];
    auto& item = out.results[i];
    auto id = item.entry.inode;
    // Low 16 bits are the shard number, common to all local files.
    auto slot = unique.First(id >> 16, [&](size_t j) { return out.results[j].entry.inode == id; });
    images[i].slot = slot;
    if (!item.status.ok() || !Local(id)) continue;
    if (r.token) {
      s = CheckOpen(tables, id, r.token, r.sender);
      if (s.code == KYTESTORE_CLOSED) {
        item.status = s;
        continue;
      }
      if (!s.ok()) return s;
    }
    auto& image = images[slot].file;
    if (!image) {
      s = files.Load(id, image.emplace());
      if (!s.ok()) {
        if (s.code != KYTESTORE_NOT_FOUND) return s;
        image.reset();
        item.status = s;
        continue;
      }
    }
    const auto& f = *image;
    if (!f.nlink && !r.token) {
      item.status = Error(KYTESTORE_NOT_FOUND);
      continue;
    }
    if (f.NonData()) {
      item.status = Error(KYTESTORE_UNSUPPORTED);
      continue;
    }
    item.entry.size = f.size;
    item.entry.nlink = f.nlink;
    f.times.Describe(item.entry);
    if (r.destination >= f.size || !r.limit) continue;
    const uint64_t end = std::min<uint64_t>(r.destination + r.limit, f.size);
    // The first extent already arrived with the inode. Never prefetch
    // another inode's leaf for requests covered by that range.
    const auto begin = std::max<uint64_t>({1, f.first.End(), r.destination / kMaxFileBytes});
    for (auto j = begin; j <= (end - 1) / kMaxFileBytes; ++j) keys.push_back(NumberKey(id, j));
  }
  s = tables.PrefetchFloors(keys);
  if (!s.ok()) return s;
  std::vector<ContentRead> reads;
  reads.reserve(total / kMaxFileBytes + requests.size() * 2);
  for (size_t i = 0; i < requests.size(); ++i) {
    auto& item = out.results[i];
    if (!item.status.ok() || !Local(item.entry.inode)) continue;
    auto& r = *requests[i];
    s = files.PlanRead(item.entry.inode, *images[images[i].slot].file, r.destination, r.limit, item.data, reads,
                       r.locate ? &out : nullptr, i);
    if (!s.ok()) return s;
  }
  return data_.Read(reads);
}
}  // namespace neofs
