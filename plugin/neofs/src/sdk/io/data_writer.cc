#include "sdk/io/data_writer.h"

#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <set>

#include "format/direct.h"
#include "storage/append.h"

namespace neofs::sdk::internal {
using WriteClock = std::chrono::steady_clock;
struct DataWriter::Stream {
  SegmentId id;                    // NM-issued segment, bound to a peer and shard.
  uint64_t owner = 0;              // CO identity at allocation.
  uint64_t next = 0, last = 0;     // Reserved inode sequence interval.
  uint64_t end = 0;                // Frontier published to NM.
  uint32_t limit = 0;              // Maximum bytes in an inode.
  WriteClock::time_point touched;  // Conservative start of last publication.
  kytestore::BlobHandle blob;      // Append lease, never transferred between clients.
  ~Stream() {
    if (id.low) blob.Close();
  }
};
struct DataWriter::Job {
  const Request& req;              // Borrowed through completion.
  Reply& reply;                    // Caller-owned output.
  std::span<const Inode> targets;  // Pinned name bindings for a whole-file batch, in row order.
  Status status{};                 // Metadata publication result.
  bool done = false;               // Protected by lane mutex.
};
struct DataWriter::Lane {
  std::mutex lock;                 // Queue only. The leader drops it for IO.
  std::condition_variable wake;    // Promotes the next caller without a dedicated thread.
  std::deque<Job*> queue;          // Bounded by existing SDK admission.
  std::unique_ptr<Stream> stream;  // Exclusive to the queue head.
};
DataWriter::DataWriter(const kytestore::Sdk& sdk, const FilesystemInfo& fs, const ShardRoutes& routes, Send send)
    : sdk_(sdk), fs_(fs), routes_(routes), send_(std::move(send)) {}
DataWriter::~DataWriter() = default;
bool DataWriter::External(const Request& r) {
  if (r.op == Op::Ingest) return true;
  if (r.op != Op::Create && r.op != Op::Write && r.op != Op::PWrite && r.op != Op::Append) return false;
  size_t total = r.Bytes().size();
  for (auto& x : r.batch) {
    if ((r.op == Op::Create || r.op == Op::Write) && x.Bytes().size() > kMaxInlinedFileSize) return true;
    total += x.Bytes().size();
  }
  if ((r.op == Op::Create || r.op == Op::Write) && !r.batch.empty()) return false;
  if (r.op == Op::PWrite || r.op == Op::Append) return total != 0;
  return total > kMaxInlinedFileSize;
}
void DataWriter::Statistics(ClientStats& s) const {
  s.direct_write_bytes = bytes_;
  s.direct_appends = appends_;
  s.direct_syncs = syncs_;
  s.direct_publishes = commits_;
  s.direct_errors = errors_;
  s.direct_append_us = append_us_;
  s.direct_sync_us = sync_us_;
  s.direct_publish_us = publish_us_;
  s.direct_metadata_bytes = metadata_;
}
static uint64_t ElapsedUs(WriteClock::time_point start) {
  return std::chrono::duration_cast<std::chrono::microseconds>(WriteClock::now() - start).count();
}
void DataWriter::Release(uint16_t shard, Stream& stream) {
  auto s = stream.blob.Close();
  if (!s.ok()) std::fprintf(stderr, "NeoFS direct close shard=%u blob=%lu status=%d\n", shard, stream.id.low, s.code);
  Encoder e;
  e.U32(direct::kVersion);
  e.U64(stream.id.high);
  e.U64(stream.id.low);
  stream.id = {};
  Reply ignored;
  // A lost release costs one idle timeout. It never changes a file result.
  send_(shard, {Op::ReleaseData, kRoot, "", 0, std::move(e.bytes)}, ignored);
}
Status DataWriter::Start(uint16_t shard, Lane& lane, uint64_t owner) {
  Reply reply;
  auto stream = std::make_unique<Stream>();
  stream->touched = WriteClock::now();
  auto s = send_(shard, {Op::AllocateData}, reply);
  if (!s.ok()) return s;
  Decoder d(reply.data);
  if (d.U32() != direct::kVersion) return Error(KYTESTORE_PROTOCOL_ERROR);
  auto high = d.U64(), low = d.U64();
  stream->next = d.U64();
  stream->limit = d.U32();
  if (!d.Done() || !low || high != fs_.cluster_id || low == fs_.filesystem_id ||
      kytestore_blob_namespace_id({high, low}) != fs_.namespace_id || stream->limit > kMaxInlinedFileSize ||
      !stream->next || stream->next >= kSequenceLimit - direct::kReserved)
    return Error(KYTESTORE_PROTOCOL_ERROR);
  stream->owner = owner;
  stream->last = stream->next + direct::kReserved;
  s = sdk_.OpenBlob({high, low}, kytestore::BlobOpenMode::Append, stream->blob);
  if (!s.ok()) return s;
  stream->id = {high, low};
  lane.stream = std::move(stream);
  return {};
}
static bool Joinable(const Request& r) {
  return r.op == Op::PWrite && r.direct && r.token && r.batch.empty() && r.destination % kMaxFileBytes == 0 &&
         r.Bytes().size() == kMaxFileBytes;
}
Status DataWriter::Write(uint16_t shard, const Request& req, Reply& reply, std::span<const Inode> targets) {
  std::shared_ptr<Lane> lane, idle;
  {
    std::lock_guard held(mutex_);
    // Retain a bounded number of idle append handles. Active calls hold
    // their own reference and cannot be evicted while a group is running.
    if (lanes_.size() >= 64 && !lanes_.contains(shard)) {
      auto it = std::ranges::find_if(lanes_, [](auto& x) { return x.second.use_count() == 1; });
      if (it != lanes_.end()) {
        idle = std::move(it->second);
        lanes_.erase(it);
      }
    }
    auto& found = lanes_[shard];
    if (!found) found = std::make_shared<Lane>();
    lane = found;
  }
  idle.reset();  // Closing a Blob can wait for IO.
  Job job{req, reply, targets};
  std::unique_lock guard(lane->lock);
  lane->queue.push_back(&job);
  lane->wake.wait(guard, [&] { return job.done || lane->queue.front() == &job; });
  if (job.done) return job.status;
  std::array<Job*, kMaxBatch> jobs{&job};
  size_t count = 1;
  if (Joinable(req)) {
    // Gather overlapping callers, never wait for a group or reorder an
    // overlapping overwrite. Each file token is checked independently.
    for (; count < jobs.size() && count < lane->queue.size(); ++count) {
      auto* next = lane->queue[count];
      if (!Joinable(next->req) || std::any_of(jobs.begin(), jobs.begin() + count, [&](Job* j) {
            return j->req.parent == next->req.parent && j->req.destination == next->req.destination;
          }))
        break;
      jobs[count] = next;
    }
  }
  guard.unlock();
  Status s;
  try {
    for (unsigned attempt = 0;; attempt++) {
      s = Submit(shard, *lane, {jobs.data(), count}, attempt != 0);
      if (s.ok()) {
        // Only definitively rejected rows need another plan. Successful
        // calls in the group must never be issued a second time.
        if (count > 1)
          for (size_t i = 0; i < count; i++)
            if (jobs[i]->status.code == KYTESTORE_CONFLICT) {
              jobs[i]->status = {};
              auto retried = Submit(shard, *lane, {&jobs[i], 1}, true);
              if (!retried.ok()) {
                jobs[i]->status = retried;
                lane->stream.reset();
              }
            }
        break;
      }
      lane->stream.reset();
      // Only a definitive pre-publication conflict permits another attempt.
      if (s.code != KYTESTORE_CONFLICT || attempt >= 2) break;
      reply = {};
    }
  } catch (...) {
    s = Error(KYTESTORE_OUTCOME_UNKNOWN);
    lane->stream.reset();
  }
  if (!s.ok()) {
    auto n = ++errors_;
    if (n <= 8 || !(n % 256))
      std::fprintf(stderr, "NeoFS direct write failed shard=%u op=%u status=%d cause=%d jobs=%zu errors=%lu\n", shard,
                   static_cast<unsigned>(req.op), s.code, s.cause_code, count, n);
  }
  guard.lock();
  for (size_t i = 0; i < count; i++) {
    if (!s.ok()) jobs[i]->status = s;
    jobs[i]->done = true;
    lane->queue.pop_front();
  }
  guard.unlock();
  lane->wake.notify_all();
  return job.status;
}

// Assemble only a partial block locally. The NM compares its old address
// again under the inode FIFO, so a racing GC move or overwrite is detected.
static Status Patch(const kytestore::Sdk& sdk, const FilesystemInfo& fs, const direct::Row& row,
                    std::span<const std::string_view> inputs, Op op, uint64_t block, std::span<char> dest) {
  if (!block && !row.basis.small.empty()) std::memcpy(dest.data(), row.basis.small.data(), row.basis.small.size());
  auto it = row.basis.edges.find(block);
  if (it != row.basis.edges.end()) {
    const auto& ref = it->second;
    if (ref.id.high != fs.cluster_id || ref.id.low == fs.filesystem_id || ref.length > dest.size() ||
        kytestore_blob_namespace_id({ref.id.high, ref.id.low}) != fs.namespace_id ||
        ref.offset > fs.segment_bytes - ref.length)
      return Error(KYTESTORE_PROTOCOL_ERROR);
    kytestore::BlobHandle h;
    auto s = sdk.OpenBlob({ref.id.high, ref.id.low}, kytestore::BlobOpenMode::ReadOnly, h);
    if (!s.ok()) return s;
    size_t n = 0;
    s = h.PRead(ref.offset, dest.data(), ref.length, n);
    h.Close();
    if (!s.ok()) return s;
    if (n != ref.length) return Error(KYTESTORE_CORRUPTION);
  }
  const uint64_t begin = block * kMaxFileBytes;
  for (size_t i = 0; i < inputs.size(); ++i) {
    auto from = op == Op::Append ? row.basis.size : row.slices[i].offset;
    auto l = std::max(begin, from), r = std::min(begin + dest.size(), from + inputs[i].size());
    if (l < r) std::memcpy(dest.data() + (l - begin), inputs[i].data() + (l - from), r - l);
  }
  return {};
}

Status DataWriter::Submit(uint16_t shard, Lane& lane, std::span<Job*> jobs, bool inspect) {
  const auto& req = jobs.front()->req;
  auto& reply = jobs.front()->reply;
  uint64_t owner = 0;
  auto s = routes_.Owner(shard, owner);
  if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Error(KYTESTORE_UNAVAILABLE) : s;
  const auto start = WriteClock::now();
  const bool create = req.op == Op::Create;
  const bool fresh = create || (req.op == Op::Ingest && !req.token);
  const bool named_batch = !req.batch.empty() && (create || req.op == Op::Write);
  const size_t count = named_batch ? req.batch.size() : jobs.size();
  if (named_batch && !create && jobs.front()->targets.size() != count) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (auto& p = lane.stream;
      p && (p->owner != owner || start - p->touched >= std::chrono::seconds(45) ||
            (fresh && p->next + count > p->last) || p->end + kMaxFileBytes + kDataHeader > fs_.segment_bytes)) {
    if (p->owner == owner) Release(shard, *p);
    p.reset();
  }
  if (!lane.stream) {
    s = Start(shard, lane, owner);
    if (!s.ok()) return s;
  }
  direct::Transfer t;
  t.op = req.op;
  t.total = req.input_size;
  t.many = jobs.size() > 1 || named_batch;
  t.rows.resize(count);
  const auto parent = req.direct ? kRoot : req.parent;
  auto& first = *lane.stream;
  const auto first_seq = first.next;
  std::vector<std::unique_ptr<Stream>> finished;
  Encoder payload;
  static const auto sample = []() {
    auto* value = std::getenv("NEOFS_DIRECT_TRACE_EVERY");
    return value ? std::strtoul(value, nullptr, 10) : 0ul;
  }();
  const auto trace = sample && commits_.load(std::memory_order_relaxed) % sample == 0;
  auto flush = [&]() -> Status {
    auto& stream = *lane.stream;
    const auto n = payload.bytes.size();
    auto tick = WriteClock::now();
    auto st = AppendAt(stream.end, n, [&](auto& out) { return stream.blob.Append(payload.bytes, out); });
    auto append_time = ElapsedUs(tick);
    append_us_ += append_time;
    if (!st.ok() || trace)
      std::fprintf(
          stderr,
          "NeoFS sdk_write stage=append shard=%u blob=%lu begin=%lu bytes=%zu elapsed_us=%lu status=%d cause=%d\n",
          shard, stream.id.low, stream.end, n, append_time, st.code, st.cause_code);
    if (!st.ok()) return st;
    bytes_ += n;
    ++appends_;
    uint64_t end = 0;
    tick = WriteClock::now();
    st = stream.blob.SyncBlobMeta(end);
    auto sync_time = ElapsedUs(tick);
    sync_us_ += sync_time;
    if (!st.ok() || trace)
      std::fprintf(stderr, "NeoFS sdk_write stage=sync shard=%u blob=%lu end=%lu elapsed_us=%lu status=%d cause=%d\n",
                   shard, stream.id.low, end, sync_time, st.code, st.cause_code);
    if (!st.ok()) return st;
    ++syncs_;
    if (end != stream.end + n) return Error(KYTESTORE_OFFSET_MISMATCH);
    t.parts.push_back({stream.id, stream.end, end});
    payload.bytes.clear();
    return {};
  };
  for (size_t i = 0; i < count; i++) {
    const auto& r = jobs[named_batch ? 0 : i]->req;
    auto& row = t.rows[i];
    row.name = r.direct ? "" : named_batch ? r.batch[i].name : r.name;
    row.token = r.token;
    row.inode = fresh                ? ((first_seq + i) << 16) | shard
                : r.op == Op::Ingest ? r.token
                : named_batch        ? jobs.front()->targets[i]
                                     : r.parent;
    std::vector<std::string_view> inputs;
    auto add = [&](uint64_t offset, std::string_view data) {
      row.slices.push_back({offset, static_cast<uint32_t>(data.size())});
      inputs.push_back(data);
    };
    if (r.WriteBatch()) {
      for (auto& item : r.batch) add(WriteOffset(item), item.Bytes());
    } else
      add(r.destination, named_batch ? r.batch[i].Bytes() : r.Bytes());
    if (create && inputs.front().size() <= first.limit && count <= 192) {
      row.small = inputs.front();
      continue;
    }
    if (t.Inspect(row, inspect)) {
      Reply plan;
      s = send_(shard, {Op::InspectData, parent, "", 0, t.Encode()}, plan);
      if (!s.ok()) return s;
      Decoder d(plan.data);
      row.inode = d.U64();
      if (!row.basis.Decode(d) || !d.Done() || !Sequence(row.inode) || IsStriped(row.inode) ||
          static_cast<uint16_t>(row.inode) != shard || (r.direct && row.inode != r.parent))
        return Error(KYTESTORE_PROTOCOL_ERROR);
    }
    direct::Layout layout;
    uint64_t end;
    if (!direct::Plan(r.op, row, layout, end)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (payload.bytes.empty() && count == 1)
      payload.bytes.reserve(std::min<uint64_t>(fs_.segment_bytes, layout.size() * (kMaxFileBytes + kDataHeader)));
    for (auto& [block, b] : layout) {
      if (lane.stream->end + payload.bytes.size() + kDataHeader + b.length > fs_.segment_bytes) {
        if (payload.bytes.empty()) return Error(KYTESTORE_NO_SPACE);
        s = flush();
        if (!s.ok()) return s;
        finished.push_back(std::move(lane.stream));
        s = Start(shard, lane, owner);
        if (!s.ok()) return s;
      }
      BackPointer{row.inode, block, b.length}.Append(payload);
      auto at = payload.bytes.size();
      payload.bytes.resize(at + b.length);
      s = Patch(sdk_, fs_, row, inputs, r.op, block, {payload.bytes.data() + at, b.length});
      if (!s.ok()) return s;
    }
  }
  if (payload.bytes.empty()) return Error(KYTESTORE_INVALID_ARGUMENT);
  s = flush();
  if (!s.ok()) return s;
  auto desc = t.Encode();
  if (desc.size() > kMaxRangeBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  metadata_ += desc.size();
  auto tick = WriteClock::now();
  s = send_(shard, {Op::PublishData, parent, "", 0, std::move(desc)}, reply);
  auto publish_time = ElapsedUs(tick);
  publish_us_ += publish_time;
  if (!s.ok() || trace)
    std::fprintf(stderr,
                 "NeoFS sdk_write stage=publish shard=%u blob=%lu end=%lu rows=%zu elapsed_us=%lu status=%d cause=%d\n",
                 shard, t.parts.back().id.low, t.parts.back().end, count, publish_time, s.code, s.cause_code);
  if (!s.ok()) return s;
  ++commits_;
  if (fresh) first.next += count;
  lane.stream->end = t.parts.back().end;
  lane.stream->touched = start;
  for (auto& p : finished) Release(shard, *p);
  if (jobs.size() == 1 && !t.many && !reply.results.empty()) {
    if (reply.results.size() != 1 || reply.results.front().status.ok()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
    auto status = reply.results.front().status;
    reply = {};
    // A negative row receipt already advanced this stream. Keep the
    // confirmed frontier for the next call, including duplicate creates.
    if (status.code == KYTESTORE_CONFLICT) return status;
    jobs.front()->status = status;
  }
  if (jobs.size() > 1) {
    if (reply.results.size() != count) return Error(KYTESTORE_OUTCOME_UNKNOWN);
    for (size_t i = 0; i < count; i++) jobs[i]->status = reply.results[i].status;
    reply = {};
  }
  return {};
}
}  // namespace neofs::sdk::internal
