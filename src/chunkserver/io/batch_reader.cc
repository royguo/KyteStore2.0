#include "chunkserver/io/batch_reader.h"

#include <algorithm>

#include "protocol/chunk_format.h"

namespace kyte::v2::local {
size_t BatchReader::Workspace(size_t count, size_t bytes, const ReadMergeOptions& options) {
  if (!options.max_bytes) return 0;
  const size_t n = bytes / kPayloadBytes + 2 * count;
  const auto percent = std::min<uint64_t>(50, options.max_hole_percent);
  // Allow for the page map, commands, temporary DP cost table and the worst permitted gap amplification.
  return n * (sizeof(uint64_t) + sizeof(Location) + sizeof(Run) + 3 * sizeof(size_t)) +
         n * percent / (100 - percent) * kPageBytes;
}

Result BatchReader::Prepare(LocalChunkStore& store, uint64_t id, uint64_t uid, std::span<const Frame::Range> ranges,
                            const ReadMergeOptions& options, IoTrace* trace, IoDeadline deadline) {
  if (store_ || !Frame::ValidCount(ranges.size()) || !uid || !store.RequestBlockPages())
    return {Code::kInvalidArgument, "invalid sparse read context"};
  store_ = &store;
  id_ = id;
  uid_ = uid;
  ranges_ = ranges;
  trace_ = trace;
  deadline_ = deadline;
  // When every gap costs at least one submission, no combination can beat independent IO.
  // Skip the extra directory lookup and planner allocations for widely scattered ranges.
  bool candidate = false;
  uint64_t previous_end = 0;
  const auto min_distance = options.max_hole_percent ? std::max<uint64_t>(options.io_cost_pages, 1) : 1;
  for (size_t i = 0; i < ranges.size(); ++i) {
    const uint64_t first = ranges[i].offset / kPayloadBytes;
    if (i && (first <= previous_end || first - previous_end < min_distance)) candidate = true;
    ranges_state_[i].count = ChunkBuffer::Pages(ranges[i].offset, ranges[i].length);
    previous_end = first + ranges_state_[i].count;
  }
  if (candidate && options.max_bytes && !deadline.Expired()) {
    auto result = store.Load(id, state_, ranges.size());
    if (!result.ok() || uid != state_.unique_id) {
      for (auto& range : ranges_state_) range.code = result.ok() ? Code::kConflict : result.code;
      merged_ = ranges.size();
      return {};
    }
    // Recovery reads and a range touching the mutable tail need their existing identity and snapshot protocol.
    if (!state_.verify_read_identity && state_.status != ChunkStatus::BrokenReadOnly) Plan(options);
  }
  if (merged_) pin_.emplace(store, state_.Object(id));
  auto result = Allocate();
  if (merged_ && (result.code == Code::kBusy || result.code == Code::kRequestTooLarge)) {
    // Gaps or block alignment can require an extra DMA block. Drop the speculative plan under pool pressure.
    pin_.reset();
    arena_.Reset();
    merged_ = 0;
    runs_.clear();
    stats_ = {};
    result = Allocate();
  }
  if (!result.ok()) pin_.reset();
  return result;
}

void BatchReader::Plan(const ReadMergeOptions& options) {
  const size_t batch = std::min(store_->fs_.BoundedBatchPages(), store_->RequestBlockPages());
  const size_t limit = std::min<size_t>(batch, options.max_bytes / kPageBytes);
  const uint64_t end = std::min(state_.ReadableEnd(), state_.length - state_.length % kPayloadBytes);
  size_t prefix = 0, independent = 0, requested = 0;
  while (prefix < ranges_.size() && ranges_[prefix].offset + ranges_[prefix].length <= end) {
    const auto count = ranges_state_[prefix].count;
    requested += count;
    independent += ChunkBuffer::Blocks(count, batch);
    ++prefix;
  }
  if (prefix < 2 || !limit) return;
  pages_.reserve(requested);
  locations_.reserve(requested);
  for (size_t i = 0; i < prefix; ++i) {
    const auto first = ranges_[i].offset / kPayloadBytes;
    auto& range = ranges_state_[i];
    // Sorted disjoint byte intervals may share a boundary page, even across many tiny ranges.
    range.first = pages_.size();
    if (!pages_.empty() && pages_.back() == first) {
      --range.first;
      // Isolate a shared boundary on EIO. Retrying it with either neighbor can incorrectly fail
      // the other range when only a private page is unreadable.
      locations_.back().retry_group = Frame::kMaxRanges + range.first;
    }
    for (size_t j = pages_.size() - range.first; j < range.count; ++j) {
      pages_.push_back(first + j);
      locations_.push_back({0, i, Code::kInternal});
    }
  }
  runs_.resize(pages_.size());
  const unsigned percent = std::min<uint64_t>(options.max_hole_percent, 50);
  const unsigned cost = std::min<uint64_t>(options.io_cost_pages, ChunkStoreOptions::kMaxIoBatchPages);
  runs_.resize(ReadMergePlanner::Plan(pages_, limit, percent, cost, runs_));
  size_t physical = 0;
  for (const auto& run : runs_) physical += run.span;
  // A configured limit smaller than the backend batch must not fragment an ordinary long read.
  if (runs_.size() > independent || (runs_.size() == independent && physical >= requested) ||
      physical + runs_.size() * cost > requested + independent * cost) {
    runs_.clear();
    return;
  }
  merged_ = prefix;
  stats_ = {independent - runs_.size(), requested - pages_.size(), physical - pages_.size()};
}

Result BatchReader::Allocate() {
  const size_t cap = store_->RequestBlockPages();
  size_t total = 0;
  auto place = [&](size_t n) {
    const auto remaining = cap - total % cap;
    if (n > remaining) total += remaining;
    const auto offset = total;
    total += n;
    return offset;
  };
  for (const auto& run : runs_) {
    const auto offset = place(run.span);
    for (size_t j = run.begin; j < run.end; ++j) locations_[j].position = offset + (pages_[j] - pages_[run.begin]);
  }
  // Pack small independent reads into the same pool allocation. Large or variable-size ordinary reads
  // retain their own allocation, including the special handling of tail snapshots.
  std::array<size_t, Frame::kMaxRanges> starts;
  for (size_t i = merged_; i < ranges_.size(); ++i) {
    const auto n = ranges_state_[i].count;
    starts[i] = cap != SIZE_MAX && cap > 1 && n <= cap ? place(n) : SIZE_MAX;
  }
  if (!total) return {};
  auto result = store_->PrepareBuffer(0, total * kPayloadBytes, arena_, trace_);
  if (!result.ok()) return result;
  if (arena_.block_pages != (cap == SIZE_MAX ? total : cap) || arena_.page_count != total)
    return {Code::kInternal, "unexpected sparse read buffer layout"};
  for (size_t i = merged_; i < ranges_.size(); ++i)
    if (starts[i] != SIZE_MAX) ranges_state_[i].loan = Slice(starts[i], ranges_state_[i].count);
  return {};
}

LocalChunkStore::ReadPagesLoan BatchReader::Slice(size_t offset, size_t count) {
  const size_t skip = offset % arena_.block_pages;
  return {arena_.blocks[offset / arena_.block_pages].pages().first(skip + count), skip};
}

Result BatchReader::Submit(size_t begin, size_t count) {
  if (deadline_.Expired()) return IoDeadline::Rejected();
  if (store_->lifecycle_failed_) return {Code::kJournalUnavailable, {}};
  if (store_->ReadUnavailable(id_)) return {Code::kChunkBroken, {}};
  const auto slice = Slice(locations_[begin].position, count);
  return store_->fs_.ReadPageSlice(pin_->key, pages_[begin], slice.block, slice.skip, trace_, deadline_);
}

void BatchReader::Complete(size_t begin, size_t end, Result result) {
  result = store_->CheckReadIO(*pin_, state_, std::move(result));
  IoStageScope page_work(trace_, IoStage::PageWork);
  // Only requested pages enter CRC verification or damage reporting. Holes may have been trimmed.
  for (size_t j = begin; j < end; ++j) {
    auto& page = locations_[j];
    page.code =
        result.ok()
            ? store_->ValidateHistoryPage(*pin_, state_, pages_[j], arena_.At(page.position), kPayloadBytes).code
            : result.code;
  }
}

void BatchReader::ReadRun(Run run) {
  IoStageScope chunk_timing(trace_, IoStage::Chunk);
  auto result = Submit(run.begin, run.span);
  // An EIO may belong only to a hole. Narrow the failed command before classifying damage, once,
  // with the original deadline, generation and buffer. Never replay admission, timeout or eviction errors.
  if (result.code != Code::kIoError || result.data_io_not_started || result.failed_eviction ||
      locations_[run.begin].retry_group == locations_[run.end - 1].retry_group || store_->lifecycle_failed_ ||
      store_->ReadUnavailable(id_)) {
    Complete(run.begin, run.end, std::move(result));
    return;
  }
  if (deadline_.Expired()) {
    Complete(run.begin, run.end, IoDeadline::Rejected());
    return;
  }
  ++stats_.split_retries;
  for (size_t i = run.begin; i < run.end;) {
    size_t end = i + 1;
    while (end < run.end && locations_[end].retry_group == locations_[i].retry_group) ++end;
    Complete(i, end, Submit(i, end - i));
    i = end;
  }
}

void BatchReader::Execute(size_t job) noexcept {
  // Start the exceptional suffix first so that the ordinary path can snapshot its tail before prefix IO.
  const size_t suffix = ranges_.size() - merged_;
  const size_t i = merged_ + job;
  Code error;
  try {
    if (job < suffix) {
      auto& range = ranges_state_[i];
      range.code =
          store_->Read(id_, ranges_[i].offset, ranges_[i].length, range.buffer, trace_, deadline_, uid_, range.loan)
              .code;
    } else {
      ReadRun(runs_[job - suffix]);
    }
    return;
  } catch (const std::bad_alloc&) {
    error = Code::kOutOfMemory;
  } catch (...) {
    error = Code::kInternal;
  }
  if (job < suffix) {
    ranges_state_[i].code = error;
  } else {
    const auto run = runs_[job - suffix];
    for (size_t j = run.begin; j < run.end; ++j) locations_[j].code = error;
  }
}

Code BatchReader::VerifyRange(size_t i) {
  const auto& range = ranges_state_[i];
  uint64_t previous = 0;
  // Sequence ordering applies within a logical interval, including across command boundaries.
  for (size_t j = range.first; j < range.first + range.count; ++j) {
    const auto& page = locations_[j];
    if (page.code != Code::kOk) return page.code;
    const auto sn = ChunkFormat::WriteSeqSn(arena_.At(page.position));
    if (sn < previous) return store_->SequenceFailure(*pin_, state_, pages_[j]).code;
    previous = sn;
  }
  return store_->FinishRead(*pin_, state_, ranges_[i].offset, ranges_[i].length, deadline_).code;
}

void BatchReader::Finish() {
  if (!pin_) return;
  for (size_t i = 0; i < merged_; ++i) ranges_state_[i].code = VerifyRange(i);
  pin_.reset();
}

std::string_view BatchReader::Payload(size_t i, size_t page) const {
  const auto& state = ranges_state_[i];
  if (i >= merged_) return state.buffer.Payload(page);
  return ChunkBuffer::PayloadSlice(arena_.At(locations_[state.first + page].position), ranges_[i].offset,
                                   ranges_[i].length, page);
}
}  // namespace kyte::v2::local
