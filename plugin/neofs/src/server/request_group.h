#pragma once

#include <array>
#include <span>

#include "codec.h"
#include "index/directory.h"
#include "server/group.h"

namespace neofs {
// Look only at the existing commit window. A read, namespace change,
// lease edit or partial write is a barrier. Even distinct files may
// continue the last extent from the previous commit.
inline size_t WritePrefix(std::span<Job*> jobs) {
  size_t count = 0;
  for (auto* job : jobs) {
    const auto& r = job->request;
    if (count == GroupPolicy::kMaxJobs || (r.op != Op::Append && r.op != Op::PWrite) || r.Bytes().empty() ||
        r.Bytes().size() % kMaxFileBytes || r.destination % kMaxFileBytes)
      break;
    ++count;
  }
  return count > 1 ? count : 0;
}

inline Status TryQueuedWrites(auto& fs, std::span<Job*> jobs, bool& staged) {
  std::array<const Request*, GroupPolicy::kMaxJobs> requests;
  std::array<uint64_t, GroupPolicy::kMaxJobs> offsets;
  if (jobs.size() > requests.size()) return Error(KYTESTORE_INTERNAL);
  for (size_t i = 0; i < jobs.size(); ++i) requests[i] = &jobs[i]->request;
  auto s = fs.TryWriteRanges({requests.data(), jobs.size()}, {offsets.data(), jobs.size()}, staged);
  if (!s.ok() || !staged) return s;
  for (size_t i = 0; i < jobs.size(); ++i) {
    auto& job = *jobs[i];
    if (job.request.op == Op::Append) {
      Encoder e;
      e.U64(offsets[i]);
      job.reply.data = std::move(e.bytes);
    }
    job.code = KYTESTORE_OK;
  }
  return {};
}

// Coalesce only a contiguous, homogeneous run. Never reorder jobs or span a different
// parent. Each caller retains its own wire limit, even when reading across adjacent batches.
inline size_t CompatiblePrefix(std::span<Job*> jobs, uint32_t read_group_items = kDefaultReadGroupItems) {
  const auto& first = jobs.front()->request;
  if (first.op == Op::PRead || first.op == Op::ReadRanges) {
    size_t bytes = 0, count = 0, items = 0;
    for (auto* job : jobs) {
      items += std::max<size_t>(1, job->request.batch.size());
      if (count == GroupPolicy::kMaxJobs || items > Directory::kMaxRangeItems ||
          !GroupPolicy::JoinRange(first, job->request, bytes))
        break;
      ++count;
    }
    return std::max<size_t>(1, count);
  }
  if (first.direct) return 1;
  if (first.op == Op::List) {
    size_t count = 1;
    while (count < jobs.size() && SameList(first, jobs[count]->request)) ++count;
    return count;
  }
  if (first.op != Op::Read && first.op != Op::Lookup && first.op != Op::Create && first.op != Op::Write &&
      first.op != Op::Unlink && !IsRename(first.op))
    return 1;
  const size_t limit = Mutates(first.op) ? kMaxBatch : Directory::GroupLimit(first.op, read_group_items);
  // A wide request runs alone. It cannot absorb another queued request
  // or become part of a smaller prefix immediately ahead of it.
  if (first.batch.size() > limit) return 1;
  size_t items = 0, count = 0, payload = 0;
  for (const auto* job : jobs) {
    const auto& r = job->request;
    if (r.direct || r.op != first.op || r.locate != first.locate || r.limit != first.limit ||
        r.parent != first.parent || r.destination != first.destination)
      break;
    items += std::max<size_t>(r.batch.size(), 1);
    if (items > limit) break;
    if (first.op == Op::Create) {
      payload += r.data.size();
      for (auto& item : r.batch) payload += item.Bytes().size();
      if (payload > kCreateBytes) break;
    }
    ++count;
  }
  return count;
}

// Run the normal batch path once, then restore the original response shape for each caller.
// Data changes remain private to the sequencer until the enclosing group has synced.
inline Status ApplyGroup(auto& directory, std::span<Job*> jobs, uint32_t& mutations) {
  const auto& first = jobs.front()->request;
  directory.Attach(first);
  if (first.op == Op::List) {
    // The gathered page is immutable for this FIFO prefix. Each caller owns its response
    // after the group leaves the queue, including the same "more" flag for pagination.
    Reply result;
    auto s = directory.Apply(first, result);
    if (!s.ok()) return s;
    for (auto* job : jobs) {
      job->code = KYTESTORE_OK;
      if (job == jobs.back())
        job->reply = std::move(result);
      else
        job->reply = result;
    }
    return {};
  }
  Reply result;
  Status s;
  size_t count = 0;
  for (auto* job : jobs) count += std::max<size_t>(1, job->request.batch.size());
  if (!Mutates(first.op)) {
    std::array<const Request*, GroupPolicy::kMaxJobs> requests{};
    if (jobs.size() > requests.size()) return Error(KYTESTORE_INTERNAL);
    for (size_t i = 0; i < jobs.size(); ++i) requests[i] = &jobs[i]->request;
    s = directory.ReadGroup({requests.data(), jobs.size()}, result);
  } else {
    // Mutations are never replayed by this layer. Transfer their payloads directly.
    Request combined{first.op, first.parent, "", first.destination};
    combined.batch.reserve(count);
    for (auto* job : jobs) {
      auto& r = job->request;
      if (r.batch.empty())
        combined.batch.push_back({std::move(r.name), std::move(r.data)});
      else
        combined.batch.insert(combined.batch.end(), std::make_move_iterator(r.batch.begin()),
                              std::make_move_iterator(r.batch.end()));
    }
    s = directory.Apply(combined, result);
  }
  if (!s.ok()) return s;
  if (result.results.size() != count) return Error(KYTESTORE_INTERNAL);
  if (Mutates(first.op))
    for (const auto& item : result.results) mutations += item.status.ok();
  auto it = result.results.begin();
  auto part = result.extents.begin();
  for (auto* job : jobs) {
    // A mapped row is relative to the combined FIFO group. Each wire
    // response starts at row zero, even if an earlier row failed.
    const auto base = static_cast<size_t>(it - result.results.begin());
    const auto end_row = base + std::max<size_t>(1, job->request.batch.size());
    while (part != result.extents.end() && part->row < end_row) {
      part->row -= base;
      job->reply.extents.push_back(*part++);
    }
    job->code = KYTESTORE_OK;
    if (!job->request.batch.empty()) {
      auto end = it + job->request.batch.size();
      job->reply.results.assign(std::make_move_iterator(it), std::make_move_iterator(end));
      it = end;
    } else {
      job->code = it->status.code;
      if (it->status.ok()) {
        if (first.op == Op::Read || first.op == Op::PRead) job->reply.data = std::move(it->data);
        if (first.op == Op::Create || first.op == Op::Lookup || (it->entry.inode && !directory.Local(it->entry.inode)))
          job->reply.entries.push_back(std::move(it->entry));
      }
      ++it;
    }
  }
  return {};
}
}  // namespace neofs
