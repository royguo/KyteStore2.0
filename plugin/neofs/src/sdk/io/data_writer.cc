#include "sdk/io/data_writer.h"

#include <cstdio>
#include <cstring>
#include <deque>
#include <future>
#include <optional>
#include <set>

#include "components/batch_queue.h"
#include "components/runtime_call.h"
#include "components/runtime_mutex.h"
#include "format/aligned_batch.h"
#include "format/direct.h"
#include "resources.h"
#include "sdk/io/blob_io.h"
#include "sdk/io/publish_window.h"
#include "sdk/io/write_prefix.h"
#include "sdk/lease/token_renewal.h"
#include "storage/publication.h"

namespace neofs::sdk::internal {
using WriteClock = std::chrono::steady_clock;
struct DataWriter::Stream {
  SegmentId id;                              // NM-issued segment, bound to a peer and shard.
  bool durable = false;                      // This stream accepts only replayable full blocks.
  uint64_t epoch = 0;                        // MS grant at allocation.
  uint64_t next = 0, last = 0;               // Reserved inode sequence interval.
  kytestore_status_t failed = KYTESTORE_OK;  // Publisher only. Never install a prefix after a failed predecessor.
  uint64_t end = 0;                          // Frontier published to NM.
  uint32_t limit = 0;                        // Maximum bytes in an inode.
  WriteClock::time_point touched;            // Conservative start of last publication.
  std::set<uint64_t> admitted;               // Tokens checked by NM after MS granted this append session.
  kytestore::BlobHandle blob;                // Append lease, never transferred between clients.
  ~Stream() {
    if (id.low) blob.Close();
  }
};
struct DataWriter::Job {
  const Request& req;              // Borrowed through completion.
  Reply& reply;                    // Caller-owned output.
  std::span<const Inode> targets;  // Pinned name bindings for a whole-file batch, in row order.
  size_t blocks;      // Eligible full blocks under a live exclusive token. Zero requires synchronous publication.
  bool more;          // Another part of this sequential Write follows immediately.
  Status status{};    // Metadata publication result.
  bool done = false;  // Protected by lane mutex.
};
// A sealed prefix owns only addresses. The Blob callback never takes
// the append gate. The publisher can retire a prefix even while the next
// CS append or an explicit barrier is waiting under that gate.
struct DataWriter::Flight {
  direct::AlignedBatch batch;         // Ordered addresses and the MS receipt filled by the publisher.
  Publication sync{false};            // Keeps the output and callback alive until the MS receipt arrives.
  WriteClock::time_point started;     // Sync submission, for latency accounting.
  WriteClock::time_point sent;        // Conservative lease start, set before sending to NM.
  Stream* stream;                     // Pinned by the lane until every delivery has completed.
  Status status{};                    // Published to the foreground by the release store to done.
  kytestore::BlobSdkEvent published;  // Read barriers must not block a worker needed by SyncBlobMetaAsync.
  std::atomic<bool> done{false};      // Release to all barriers and the foreground collector.
};
struct DataWriter::Delivery {
  std::optional<uint32_t> key;     // Shard zero is a real scheduling key.
  uint64_t weight;                 // Bytes charged to this SDK's background work budget.
  std::shared_ptr<Flight> flight;  // Owns the encoded addresses through completion.
  void Publish() {
    flight->done.store(true, std::memory_order_release);
    flight->published.Signal();
  }
};
struct DataWriter::Lane : std::enable_shared_from_this<Lane> {
  components::RuntimeMutex io;  // Foreground order, timer handoff and barriers only. Never taken by a publisher.
  std::deque<std::shared_ptr<Flight>> sealed;  // Oldest first, pinned until collection under io.
  WriteClock::time_point first;                // First successful append in the current unsealed prefix.
  bool more = false;                           // An in-progress sequential Write can coalesce up to the size cap.
  direct::AlignedBatch pending;                // Only immutable addresses survive a caller's return.
  std::atomic<bool> dirty{false};              // A pending batch pins this lane until publication or recovery.
  bool idle_check = false;                     // One delayed close check per active exclusive stream.
  bool scheduled = false;                      // At most one publication timer per lane.
  std::set<uint64_t> external;                 // Exclusive tokens known to have converted their inline prefix.
  std::mutex lock;                             // Queue only. The leader drops it for IO.
  kytestore::BlobSdkCondition wake;            // Promotes the next caller without a dedicated thread.
  std::deque<Job*> queue;                      // Bounded by existing SDK admission.
  std::future<std::unique_ptr<Stream>> ready;  // Never shared between two lanes.
  std::unique_ptr<Stream> stream;              // Exclusive to the queue head.
};
DataWriter::DataWriter(const kytestore::BlobSdkRuntime& runtime, const kytestore::Sdk& sdk, const FilesystemInfo& fs,
                       const ShardRoutes& routes, TokenRenewal& opens, const Resources& resources, Send send)
    : runtime_(runtime),
      sdk_(sdk),
      fs_(fs),
      routes_(routes),
      opens_(opens),
      send_(std::move(send)),
      background_(256, runtime) {
  // Two independent shards must be able to publish even on a one-core
  // client. These workers sleep on IO and are created only on demand.
  publishers_ = std::make_unique<Publishers>(
      resources.client.publication_workers, 512, resources.work_bytes / 8,
      [](auto first, auto last) { return ConfirmedPrefix(first, last); },
      [this](Publishers::Group& group) {
        // The lane seals at most kMaxFlights before waiting on its oldest receipt.
        std::array<Flight*, kMaxFlights> flights;
        size_t count = 0;
        for (auto& item : group) flights[count++] = item.flight.get();
        Publish(*group.front().key, {flights.data(), count});
      },
      0, components::KeyOrder::Serial, QueueWorkers(runtime));
}
DataWriter::~DataWriter() {
  background_.Stop();
  for (auto& [shard, lane] : lanes_) {
    try {
      if (Drain(shard, *lane).ok() && lane->stream) Release(shard, *lane->stream);
      if (lane->ready.valid() && lane->ready.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
        if (auto unused = lane->ready.get()) Release(shard, *unused);
      }
    } catch (...) {
      // A durable writing row lets the owner recover through process shutdown.
    }
  }
  publishers_.reset();
}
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
  s.direct_prefetches = prefetched_;
  s.direct_prefetch_hits = used_;
  s.direct_write_bytes = bytes_;
  s.direct_appends = appends_;
  s.direct_syncs = syncs_;
  s.direct_publishes = commits_;
  s.direct_errors = errors_;
  s.direct_idle_closes = idle_closes_;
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
  if (!s.ok() && stream.durable) return;
  Encoder e;
  e.U32(direct::kVersion);
  e.U64(stream.id.high);
  e.U64(stream.id.low);
  stream.id = {};
  Reply ignored;
  // A lost release costs one idle timeout. It never changes a file result.
  send_(shard, {Op::ReleaseData, kRoot, "", 0, std::move(e.bytes), stream.durable ? kDeferred : 0}, ignored, {},
        stream.epoch);
}
Status DataWriter::Start(uint16_t shard, Lane& lane, uint64_t epoch, bool durable) {
  // A foreground rollover must never wait for a timer blocked on this lane.
  if (lane.ready.valid() && lane.ready.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
    auto candidate = lane.ready.get();
    if (candidate && candidate->epoch == epoch) {
      if (candidate->durable == durable && WriteClock::now() - candidate->touched < std::chrono::seconds(45)) {
        lane.stream = std::move(candidate);
        ++used_;
        return {};
      }
      Release(shard, *candidate);
    }
  }
  return Open(shard, epoch, lane.stream, durable);
}

void DataWriter::Prefetch(uint16_t shard, Lane& lane) {
  const auto& current = *lane.stream;
  if (lane.ready.valid() || ((current.durable ? lane.pending.End() : current.end) < fs_.segment_bytes * 3 / 4 &&
                             current.next + direct::kReserved / 4 < current.last))
    return;
  auto promise = std::make_shared<std::promise<std::unique_ptr<Stream>>>();
  auto future = promise->get_future();
  if (background_.Post([this, shard, epoch = current.epoch, durable = current.durable, promise] {
        std::unique_ptr<Stream> stream;
        try {
          auto s = Open(shard, epoch, stream, durable);
          if (s.ok()) ++prefetched_;
        } catch (...) {
          stream.reset();
        }
        promise->set_value(std::move(stream));
      }))
    lane.ready = std::move(future);
}

Status DataWriter::Open(uint16_t shard, uint64_t epoch, std::unique_ptr<Stream>& out, bool durable) {
  Reply reply;
  auto stream = std::make_unique<Stream>();
  stream->touched = WriteClock::now();
  stream->durable = durable;
  auto s = send_(shard, {Op::AllocateData, kRoot, "", 0, "", durable ? kDeferred : 0}, reply, {}, epoch);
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
  stream->epoch = epoch;
  stream->last = stream->next + direct::kReserved;
  s = sdk_.OpenBlob({high, low}, kytestore::BlobOpenMode::Append, stream->blob);
  if (!s.ok()) return s;
  stream->id = {high, low};
  out = std::move(stream);
  return {};
}
// Visit scalar and gathered PWrite payloads in caller order. Never sort
// overwrites by address here. Replay uses physical order as its tie break.
static void VisitWrites(const Request& r, auto visit) {
  if (r.WriteBatch()) {
    for (const auto& item : r.batch) visit(WriteOffset(item), item.Bytes());
  } else {
    visit(r.destination, r.Bytes());
  }
}

static size_t FullBlocks(const Request& r) {
  size_t blocks = 0;
  bool aligned = true;
  VisitWrites(r, [&](uint64_t offset, std::string_view bytes) {
    aligned &= !bytes.empty() && !(offset % kMaxFileBytes) && !(bytes.size() % kMaxFileBytes);
    blocks += bytes.size() / kMaxFileBytes;
  });
  return aligned ? blocks : 0;
}

Status DataWriter::Write(uint16_t shard, const Request& req, Reply& reply, std::span<const Inode> targets, bool defer,
                         bool more) {
  return components::RuntimeCall(runtime_, [&] { return WriteOnRuntime(shard, req, reply, targets, defer, more); });
}
Status DataWriter::WriteOnRuntime(uint16_t shard, const Request& req, Reply& reply, std::span<const Inode> targets,
                                  bool defer, bool more) {
  std::shared_ptr<Lane> lane, idle;
  {
    std::lock_guard held(mutex_);
    // Retain a bounded number of idle append handles. Active calls hold
    // their own reference and cannot be evicted while a group is running.
    if (lanes_.size() >= 64 && !lanes_.contains(shard)) {
      auto it = std::ranges::find_if(lanes_, [](auto& x) { return x.second.use_count() == 1 && !x.second->dirty; });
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
  const size_t blocks = defer && req.direct ? FullBlocks(req) : 0;
  defer = blocks && blocks * direct::AlignedBatch::kStride <= fs_.segment_bytes;
  Job job{req, reply, targets, defer ? blocks : 0, more};
  std::unique_lock guard(lane->lock);
  lane->queue.push_back(&job);
  lane->wake.wait(guard, [&] { return job.done || lane->queue.front() == &job; });
  if (job.done) return job.status;
  std::array<Job*, kMaxBatch> jobs{&job};
  size_t count = WritePrefix(lane->queue, fs_.segment_bytes);
  for (size_t i = 1; i < count; ++i) jobs[i] = lane->queue[i];
  guard.unlock();
  std::unique_lock io(lane->io);
  Status s;
  // Retire completed prefixes without waiting for NM. On failure, Abort
  // marks the affected tokens, preserving unrelated callers on this shard.
  Collect(*lane);
  // A timer can fail between admission and taking the IO lock. Leave
  // unrelated callers queued if a failed token occurs in this group.
  for (size_t i = 0; i < count; ++i) {
    const auto& r = jobs[i]->req;
    if (!(r.token & kSingleWriterToken)) continue;
    if (auto code = opens_.Failure({r.parent, r.token})) {
      if (!i) s = Error(code);
      count = std::max<size_t>(1, i);
      break;
    }
  }
  try {
    // A first sparse write may have to preserve an inline prefix. Use the
    // compare-and-swap path once to convert it before enabling batch mode.
    bool aligned = defer;
    for (size_t i = 0; i < count && aligned; i++) {
      const auto& r = jobs[i]->req;
      const auto first = r.WriteBatch() ? WriteOffset(r.batch.front()) : r.destination;
      if (!first || lane->external.contains(r.token)) continue;
      // Synchronous inline conversion can only group single blocks.
      // Complete an eligible prefix first and retain the cold caller
      // at the head for its own conversion, before submitting any IO.
      if (count > 1 && std::any_of(jobs.begin(), jobs.begin() + count, [](const auto* j) { return j->blocks > 1; })) {
        count = std::max<size_t>(1, i);
        aligned = i != 0;
        break;
      }
      aligned = false;
    }
    if (s.ok() && aligned) {
      deferred_ = true;
      std::array<const Request*, kMaxBatch> requests;
      size_t total = 0;
      for (size_t i = 0; i < count; ++i) {
        requests[i] = &jobs[i]->req;
        total += jobs[i]->blocks;
      }
      s = AppendAligned(shard, *lane, {requests.data(), count}, total, jobs[count - 1]->more);
    } else if (s.ok() && (s = Drain(shard, *lane)).ok()) {
      if (lane->stream && lane->stream->durable) {
        Release(shard, *lane->stream);
        lane->stream.reset();
      }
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
    }
    if (s.ok() && defer) {
      if (lane->external.size() >= 1024) lane->external.clear();
      for (size_t i = 0; i < count; i++)
        if (jobs[i]->status.ok()) lane->external.insert(jobs[i]->req.token);
    }
  } catch (...) {
    s = Error(KYTESTORE_OUTCOME_UNKNOWN);
    Abort(*lane, s.code);
  }
  if (!s.ok()) {
    auto n = ++errors_;
    if (n <= 8 || !(n % 256))
      std::fprintf(stderr, "NeoFS direct write failed shard=%u op=%u status=%d cause=%d jobs=%zu errors=%lu\n", shard,
                   static_cast<unsigned>(req.op), s.code, s.cause_code, count, n);
  }
  io.unlock();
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

bool DataWriter::Trace() const {
  static const auto sample = []() {
    auto* value = std::getenv("NEOFS_DIRECT_TRACE_EVERY");
    return value ? std::strtoul(value, nullptr, 10) : 0ul;
  }();
  return sample && commits_.load(std::memory_order_relaxed) % sample == 0;
}

Status DataWriter::Append(uint16_t shard, Stream& stream, uint64_t begin, std::span<const std::string_view> slices) {
  size_t n = 0;
  for (auto bytes : slices) n += bytes.size();
  auto tick = WriteClock::now();
  auto st = AppendOrdered(begin, slices,
                          [&](auto bytes, auto& out, auto& done) { return stream.blob.AppendAsync(bytes, out, done); });
  auto append_time = ElapsedUs(tick);
  append_us_ += append_time;
  if (!st.ok() || Trace())
    std::fprintf(
        stderr,
        "NeoFS sdk_write stage=append shard=%u blob=%lu begin=%lu bytes=%zu elapsed_us=%lu status=%d cause=%d\n", shard,
        stream.id.low, begin, n, append_time, st.code, st.cause_code);
  if (!st.ok()) return st;
  if (!routes_.Matches(shard, stream.epoch)) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  bytes_ += n;
  appends_ += slices.size();
  return {};
}

Status DataWriter::Sync(uint16_t shard, Stream& stream, uint64_t expected) {
  uint64_t end = 0;
  auto tick = WriteClock::now();
  auto st = stream.blob.SyncBlobMeta(end);
  auto sync_time = ElapsedUs(tick);
  sync_us_ += sync_time;
  if (!st.ok() || Trace())
    std::fprintf(stderr, "NeoFS sdk_write stage=sync shard=%u blob=%lu end=%lu elapsed_us=%lu status=%d cause=%d\n",
                 shard, stream.id.low, end, sync_time, st.code, st.cause_code);
  if (!st.ok()) return st;
  ++syncs_;
  if (end != expected) return Error(KYTESTORE_OFFSET_MISMATCH);
  return {};
}

Status DataWriter::Commit(uint16_t shard, const Request& request, Reply& reply, uint64_t blob, uint64_t end,
                          size_t count, std::span<const Inode> files, uint64_t epoch) {
  metadata_ += request.Bytes().size();
  auto tick = WriteClock::now();
  auto s = send_(shard, request, reply, files, epoch);
  // Only the deferred protocol records the exact descriptor receipt.
  // Replaying a normal append on an ambiguous response could duplicate it.
  if (request.limit == kDeferred && (s.code == KYTESTORE_OUTCOME_UNKNOWN || s.code == KYTESTORE_IO_TIMEOUT)) {
    reply = {};
    s = send_(shard, request, reply, files, epoch);
  }
  auto publish_time = ElapsedUs(tick);
  publish_us_ += publish_time;
  if (!s.ok() || Trace())
    std::fprintf(stderr,
                 "NeoFS sdk_write stage=publish shard=%u blob=%lu end=%lu rows=%zu elapsed_us=%lu status=%d cause=%d\n",
                 shard, blob, end, count, publish_time, s.code, s.cause_code);
  if (!s.ok()) return s;
  ++commits_;
  return {};
}

// Each sealed prefix queues its MS sync behind its own appends. A group
// never waits for an extra receipt. A queued follower is already confirmed.
void DataWriter::CompleteSync(uint16_t shard, Flight& flight) noexcept {
  if (!flight.status.ok()) return;
  auto& batch = flight.batch;
  flight.status = flight.sync.Wait(batch.End());
  const auto elapsed =
      std::chrono::duration_cast<std::chrono::microseconds>(flight.sync.Completed() - flight.started).count();
  sync_us_ += elapsed;
  batch.published_end = flight.sync.Published();
  if (!flight.status.ok() || Trace())
    std::fprintf(stderr, "NeoFS sdk_write stage=sync shard=%u blob=%lu end=%lu elapsed_us=%ld status=%d cause=%d\n",
                 shard, batch.id.low, batch.published_end, static_cast<long>(elapsed), flight.status.code,
                 flight.status.cause_code);
  if (flight.status.ok()) ++syncs_;
}

void DataWriter::Publish(uint16_t shard, std::span<Flight*> group) noexcept {
  auto& first = *group.front();
  auto& failed = first.stream->failed;
  auto& status = first.status;
  // Drain each accepted callback even if a preceding delivery failed.
  for (auto* flight : group) {
    CompleteSync(shard, *flight);
    if (flight != &first && !flight->status.ok()) status = {flight->status.code, {}, flight->status.cause_code};
  }
  if (failed) status = {failed, {}};
  const auto& batch = first.batch;
  try {
    if (status.ok()) {
      // Flush reads the original block lists under the append gate. Only
      // concatenate descriptors on the wire, leaving those lists immutable.
      ChangedInodes changes;
      const auto end = group.back()->batch.published_end;
      Encoder e;
      const size_t rows = (end - batch.begin) / direct::AlignedBatch::kStride;
      e.bytes.reserve(direct::AlignedBatch::kHeader + rows * kDataHeader);
      batch.AppendHeader(e, end);
      for (const auto* part : group) {
        changes.Collect(part->batch.blocks);
        for (const auto& block : part->batch.blocks) block.Append(e);
      }
      Reply reply;
      first.sent = WriteClock::now();
      status = Commit(shard, {Op::PublishData, kRoot, "", 0, std::move(e.bytes), kDeferred}, reply, batch.id.low, end,
                      rows, changes.Files(), first.stream->epoch);
      if (status.ok() && (!reply.results.empty() || !reply.entries.empty() || !reply.data.empty() || reply.more))
        status = Error(KYTESTORE_PROTOCOL_ERROR);
    }
  } catch (...) {
    status = {KYTESTORE_OUTCOME_UNKNOWN, {}};
  }
  if (!status.ok()) {
    if (!failed) {
      ++errors_;
      std::fprintf(stderr, "NeoFS publish failed shard=%u blob=%lu ack=%lu synced=%lu status=%d cause=%d\n", shard,
                   batch.id.low, batch.begin, group.back()->batch.published_end, status.code, status.cause_code);
    }
    failed = status.code;
  }
  // BatchQueue signals each barrier after returning the entire group.
  for (auto* follower : group.subspan(1)) {
    follower->sent = first.sent;
    follower->status = {status.code, {}, status.cause_code};
  }
}

Status DataWriter::Seal(uint16_t shard, Lane& lane) {
  if (lane.pending.blocks.empty()) return {};
  auto flight = std::make_shared<Flight>();
  lane.sealed.push_back(flight);
  flight->stream = lane.stream.get();
  auto& batch = flight->batch;
  batch = std::move(lane.pending);
  lane.pending = {batch.id, batch.End(), {}};
  flight->started = WriteClock::now();
  try {
    flight->status = flight->sync.Start(flight->stream->blob);
  } catch (...) {
    flight->status = Error(KYTESTORE_OUTCOME_UNKNOWN);
  }
  Delivery item{shard, sizeof(Flight) + 1024 + batch.blocks.capacity() * sizeof(BackPointer), flight};
  if (flight->status.ok()) {
    try {
      if (publishers_->Push(std::move(item))) return {};
    } catch (...) {
      // The Blob callback is already owned. Fall back to inline delivery.
    }
  }
  // Admission pressure must never discard a CS acknowledgement. Join the
  // preceding job before publishing inline, preserving the per-Blob FIFO.
  if (lane.sealed.size() > 1) lane.sealed[lane.sealed.size() - 2]->published.Wait();
  auto* one = flight.get();
  Publish(shard, {&one, 1});
  item.Publish();
  return Collect(lane, true);
}

void DataWriter::Abort(Lane& lane, kytestore_status_t error) {
  // Every accepted callback must finish before its output or Blob handle
  // can be destroyed. Let NM recover the whole unconfirmed suffix.
  auto fail = [&](const direct::AlignedBatch& batch) {
    OpenToken previous;
    for (const auto& b : batch.blocks) {
      if (b.grant == previous.token && previous.inode == b.inode) continue;
      opens_.Fail({b.inode, kSingleWriterToken | b.grant}, error);
      previous = {b.inode, b.grant};
    }
  };
  for (auto& f : lane.sealed) {
    f->published.Wait();
    if (!f->status.ok()) fail(f->batch);
  }
  lane.sealed.clear();
  fail(lane.pending);
  lane.pending = {};
  lane.stream.reset();
  lane.dirty = false;
}

Status DataWriter::Collect(Lane& lane, bool all) {
  while (!lane.sealed.empty()) {
    auto& head = *lane.sealed.front();
    if (all) head.published.Wait();
    if (!head.done.load(std::memory_order_acquire)) break;
    if (!head.status.ok()) {
      auto error = head.status;
      Abort(lane, error.code);
      return error;
    }
    lane.stream->end = head.batch.End();
    lane.stream->touched = head.sent;
    lane.sealed.pop_front();
  }
  lane.dirty = !lane.sealed.empty() || !lane.pending.blocks.empty();
  return {};
}

Status DataWriter::Drain(uint16_t shard, Lane& lane) {
  try {
    auto s = Seal(shard, lane);
    return s.ok() ? Collect(lane, true) : s;
  } catch (...) {
    Abort(lane, KYTESTORE_OUTCOME_UNKNOWN);
    return Error(KYTESTORE_OUTCOME_UNKNOWN);
  }
}

Status DataWriter::Flush(uint16_t shard, OpenToken h, const Request* ranges) {
  if (!deferred_.load()) return {};
  return components::RuntimeCall(runtime_, [&] { return FlushOnRuntime(shard, h, ranges); });
}
Status DataWriter::FlushOnRuntime(uint16_t shard, OpenToken h, const Request* ranges) {
  std::shared_ptr<Lane> lane;
  {
    std::lock_guard held(mutex_);
    auto it = lanes_.find(shard);
    if (it != lanes_.end() && it->second->dirty) lane = it->second;
  }
  std::unique_lock<components::RuntimeMutex> io;
  if (lane) {
    io = std::unique_lock(lane->io);
    Collect(*lane);
  }
  // Capture only the prefix needed by this operation. Other files on
  // the same stream may continue appending while this caller waits.
  bool seal = false;
  size_t prefix = 0;
  auto check = [&](OpenToken key) -> Status {
    if (!(key.token & kSingleWriterToken)) return {};
    if (auto code = opens_.Failure(key)) return Error(code);
    if (lane && !seal) {
      auto matches = [&](const auto& b) { return b.inode == key.inode && (b.grant | kSingleWriterToken) == key.token; };
      seal = std::ranges::any_of(lane->pending.blocks, matches);
      if (!seal)
        for (size_t i = lane->sealed.size(); i > prefix; --i) {
          if (std::ranges::any_of(lane->sealed[i - 1]->batch.blocks, matches)) {
            prefix = i;
            break;
          }
        }
    }
    return {};
  };
  if (ranges) {
    for (auto& item : ranges->batch) {
      if (!DecodeHandle(item.name, h)) return Error(KYTESTORE_INVALID_ARGUMENT);
      if (auto s = check(h); !s.ok()) return s;
    }
  } else if (auto s = check(h); !s.ok())
    return s;
  if (seal) {
    try {
      auto s = Seal(shard, *lane);
      if (!s.ok()) return s;
    } catch (...) {
      Abort(*lane, KYTESTORE_OUTCOME_UNKNOWN);
      return Error(KYTESTORE_OUTCOME_UNKNOWN);
    }
    prefix = lane->sealed.size();
  }
  if (!prefix) return {};
  auto target = lane->sealed[prefix - 1];
  io.unlock();
  target->published.Wait();
  if (!target->status.ok()) {
    // Retire the failed stream before returning an error to the caller.
    // A concurrent collector may already have done this.
    io.lock();
    if (std::ranges::find(lane->sealed, target) != lane->sealed.end()) Collect(*lane, true);
  }
  return target->status;
}

void DataWriter::IdleClose(uint16_t shard, Lane& lane) {
  if (lane.idle_check) return;
  lane.idle_check = background_.Post(
      [this, shard, weak = lane.weak_from_this()] {
        auto keep = weak.lock();
        if (!keep) return;
        std::lock_guard held(keep->io);
        keep->idle_check = false;
        Collect(*keep);
        auto& stream = keep->stream;
        if (stream) {
          // Shared and partial writes also hold a renewable Blob append
          // handle. Close it before NM can expire the idle allocation
          // and try to unlink the segment during its next checkpoint.
          if (keep->dirty || WriteClock::now() - stream->touched < std::chrono::seconds(3)) {
            IdleClose(shard, *keep);
            if (keep->idle_check || keep->dirty) return;
          }
          Release(shard, *stream);
          stream.reset();
          ++idle_closes_;
        }
        // A speculative open must not pin the same SDK's recovery either.
        if (keep->ready.valid() && keep->ready.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
          if (auto unused = keep->ready.get()) Release(shard, *unused);
        }
      },
      std::chrono::seconds(3));
}

void DataWriter::Schedule(uint16_t shard, Lane& lane) {
  if (lane.scheduled) return;
  lane.scheduled = background_.Post(
      [this, shard, keep = lane.shared_from_this()] {
        std::lock_guard held(keep->io);
        keep->scheduled = false;
        if (!Collect(*keep).ok() || keep->pending.blocks.empty()) return;
        // Do not split a single large Write merely because an intermediate
        // append took 5 ms. Keep a watchdog for interrupted operations.
        const auto age = WriteClock::now() - keep->first;
        if (age < std::chrono::milliseconds(keep->more ? 100 : 5)) {
          Schedule(shard, *keep);
          if (keep->scheduled) return;
        }
        try {
          Seal(shard, *keep);
        } catch (...) {
          Abort(*keep, KYTESTORE_OUTCOME_UNKNOWN);
        }
      },
      std::chrono::milliseconds(5));
}

// Called only by the shard FIFO on this SDK runtime. Leave first-use,
// inline conversion, token errors and rollover to the per-file path.
// Never return nullopt once the first append might have been submitted.
std::optional<Status> DataWriter::TryAppend(uint16_t shard, std::span<const Request> rows) {
  using direct::AlignedBatch;
  if (rows.empty() || rows.size() > AlignedBatch::kBurstBlocks) return std::nullopt;
  std::shared_ptr<Lane> lane;
  {
    std::lock_guard held(mutex_);
    auto it = lanes_.find(shard);
    if (it == lanes_.end()) return std::nullopt;
    lane = it->second;
  }
  std::unique_lock io(lane->io);
  {
    std::lock_guard held(lane->lock);
    if (!lane->queue.empty()) return std::nullopt;
  }
  Collect(*lane);
  auto& stream = lane->stream;
  uint64_t epoch = 0;
  if (!stream || !stream->durable || !routes_.Epoch(shard, epoch).ok() || epoch != stream->epoch ||
      WriteClock::now() - stream->touched >= std::chrono::seconds(45))
    return std::nullopt;
  std::array<const Request*, AlignedBatch::kBurstBlocks> requests;
  size_t n = 0, blocks = 0;
  uint64_t previous = 0;
  for (const auto& r : rows) {
    const size_t count = FullBlocks(r);
    if (!count || count > kMaxBatch) return std::nullopt;
    blocks += count;
    if (r.token != previous && (!stream->admitted.contains(r.token) || !lane->external.contains(r.token) ||
                                opens_.Failure({r.parent, r.token})))
      return std::nullopt;
    previous = r.token;
    requests[n++] = &r;
  }
  if (blocks > AlignedBatch::kBurstBlocks || lane->pending.End() + blocks * AlignedBatch::kStride > fs_.segment_bytes)
    return std::nullopt;
  try {
    auto s = AppendRecords(shard, *lane, {requests.data(), n}, blocks, false);
    if (!s.ok()) ++errors_;
    return s;
  } catch (...) {
    ++errors_;
    Abort(*lane, KYTESTORE_OUTCOME_UNKNOWN);
    return Error(KYTESTORE_OUTCOME_UNKNOWN);
  }
}

Status DataWriter::AppendAligned(uint16_t shard, Lane& lane, std::span<const Request* const> rows, size_t count,
                                 bool more) {
  using direct::AlignedBatch;
  uint64_t epoch = 0;
  auto s = routes_.Epoch(shard, epoch);
  if (!s.ok()) return s;
  auto& batch = lane.pending;
  auto& stream = lane.stream;
  const auto bytes = count * AlignedBatch::kStride;
  if (count > AlignedBatch::kBurstBlocks || bytes > fs_.segment_bytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  if (stream &&
      (!stream->durable || stream->epoch != epoch || WriteClock::now() - stream->touched >= std::chrono::seconds(45) ||
       batch.End() + bytes > fs_.segment_bytes)) {
    s = Drain(shard, lane);
    if (!s.ok()) return s;
    Release(shard, *stream);
    stream.reset();
  }
  if (!stream) {
    s = Start(shard, lane, epoch, true);
    if (!s.ok()) return s;
    batch.id = stream->id;
    batch.begin = 0;
  }
  // A local renewal deadline can outlive RecoverLease. Check each grant
  // once after this stream opened at MS. Until it is retired, NM cannot
  // remove these writers or give the same inodes to another peer.
  Encoder check;
  for (auto* row : rows) {
    const auto& r = *row;
    if (stream->admitted.contains(r.token)) continue;
    if (check.bytes.empty()) {
      check.U32(direct::kVersion);
      check.U64(stream->id.high);
      check.U64(stream->id.low);
    }
    check.U64(r.parent);
    check.U64(r.token);
  }
  if (!check.bytes.empty()) {
    Reply confirmed;
    s = send_(shard, {Op::InspectData, kRoot, "", 0, std::move(check.bytes), kDeferred}, confirmed, {}, epoch);
    if (!s.ok()) {
      if (stream->admitted.empty()) {
        Release(shard, *stream);
        stream.reset();
      }
      return s;
    }
    if (stream->admitted.size() >= 1024) stream->admitted.clear();
    for (auto* row : rows) stream->admitted.insert(row->token);
  }
  return AppendRecords(shard, lane, rows, count, more);
}

Status DataWriter::AppendRecords(uint16_t shard, Lane& lane, std::span<const Request* const> rows, size_t count,
                                 bool more) {
  using direct::AlignedBatch;
  auto& batch = lane.pending;
  auto& stream = lane.stream;
  const auto bytes = count * AlignedBatch::kStride;
  Status s;
  if (batch.blocks.size() + count > AlignedBatch::kPublishBlocks) {
    s = Seal(shard, lane);
    if (!s.ok()) return s;
  }
  // A large burst may need more than one small receipt to retire. The
  // publisher never takes lane.io, so this wait cannot stall its own ACK.
  while (!lane.sealed.empty() &&
         PublicationFull(lane.sealed.size(), lane.sealed.front()->batch.begin, batch.End() + bytes)) {
    lane.sealed.front()->published.Wait();
    s = Collect(lane);
    if (!s.ok()) return s;
  }
  // Size all buffers before mutating the pending prefix. Split only
  // between independent calls, leaving each reverse header with its block.
  std::array<size_t, kAppendWindow> ends;
  size_t nslices = 0, base = 0;
  batch.blocks.reserve(std::max<size_t>(kMaxBatch, batch.blocks.size() + count));
  const auto start = batch.End();
  Encoder e;
  e.bytes.reserve(bytes);
  for (auto* row : rows) {
    const auto& r = *row;
    if (e.bytes.size() - base + FullBlocks(r) * AlignedBatch::kStride > kMaxBatch * AlignedBatch::kStride) {
      if (nslices + 1 >= ends.size()) {
        Abort(lane, KYTESTORE_REQUEST_TOO_LARGE);
        return Error(KYTESTORE_REQUEST_TOO_LARGE);
      }
      ends[nslices++] = e.bytes.size();
      base = e.bytes.size();
    }
    VisitWrites(r, [&](uint64_t offset, std::string_view data) {
      uint64_t index = offset / kMaxFileBytes;
      while (!data.empty()) {
        BackPointer b{r.parent, index++, kMaxFileBytes, r.token & ~kSingleWriterToken};
        b.Append(e);
        e.bytes.append(data.data(), kMaxFileBytes);
        data.remove_prefix(kMaxFileBytes);
        batch.blocks.push_back(b);
      }
    });
  }
  ends[nslices++] = e.bytes.size();
  std::array<std::string_view, kAppendWindow> slices;
  base = 0;
  for (size_t i = 0; i < nslices; ++i) {
    slices[i] = std::string_view(e.bytes).substr(base, ends[i] - base);
    base = ends[i];
  }
  s = Append(shard, *stream, start, {slices.data(), nslices});
  lane.dirty = true;
  if (!s.ok()) {
    Abort(lane, s.code);
    return s;
  }
  if (batch.blocks.size() == count) lane.first = WriteClock::now();
  lane.more = more;
  if (batch.blocks.size() == AlignedBatch::kPublishBlocks) {
    s = Seal(shard, lane);
    if (!s.ok()) return s;
  } else {
    Schedule(shard, lane);
  }
  IdleClose(shard, lane);
  Prefetch(shard, lane);
  // A saturated timer queue must not strand an unsealed prefix.
  if ((batch.blocks.empty() || lane.scheduled) && lane.idle_check) return {};
  s = Drain(shard, lane);
  if (s.ok() && !lane.idle_check) {
    Release(shard, *stream);
    stream.reset();
  }
  return s;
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
    kytestore::BlobReadRange range{ref.offset, dest.data(), ref.length, 0, {}};
    s = ReadRangesAsync(h, {&range, 1});
    h.Close();
    if (!s.ok()) return s;
    if (range.bytes_read != ref.length) return Error(KYTESTORE_CORRUPTION);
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
  uint64_t epoch = 0;
  auto s = routes_.Epoch(shard, epoch);
  if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Error(KYTESTORE_UNAVAILABLE) : s;
  const auto start = WriteClock::now();
  const bool create = req.op == Op::Create;
  const bool fresh = create || (req.op == Op::Ingest && !req.token);
  const bool named_batch = !req.batch.empty() && (create || req.op == Op::Write);
  const size_t count = named_batch ? req.batch.size() : jobs.size();
  if (named_batch && !create && jobs.front()->targets.size() != count) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (auto& p = lane.stream;
      p && (p->epoch != epoch || start - p->touched >= std::chrono::seconds(45) ||
            (fresh && p->next + count > p->last) || p->end + kMaxFileBytes + kDataHeader > fs_.segment_bytes)) {
    if (p->epoch == epoch) Release(shard, *p);
    p.reset();
  }
  if (!lane.stream) {
    s = Start(shard, lane, epoch);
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
  auto flush = [&]() -> Status {
    auto& stream = *lane.stream;
    const auto n = payload.bytes.size();
    const std::string_view bytes = payload.bytes;
    auto st = Append(shard, stream, stream.end, {&bytes, 1});
    const auto end = stream.end + n;
    if (!st.ok()) return OrdinaryAppendStatus(std::move(st), stream.end, inspect);
    st = Sync(shard, stream, end);
    if (!st.ok()) return st;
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
      VisitWrites(r, add);
    } else
      add(r.destination, named_batch ? r.batch[i].Bytes() : r.Bytes());
    if (create && inputs.front().size() <= first.limit && count <= 192) {
      row.small = inputs.front();
      continue;
    }
    if (t.Inspect(row, inspect)) {
      Reply plan;
      s = send_(shard, {Op::InspectData, parent, "", 0, t.Encode()}, plan, {}, epoch);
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
        s = Start(shard, lane, epoch);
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
  ChangedInodes changes;
  if (t.EditsHandles()) changes.Collect(t.rows);
  s = Commit(shard, {Op::PublishData, parent, "", 0, std::move(desc)}, reply, t.parts.back().id.low, t.parts.back().end,
             count, changes.Files(), epoch);
  if (!s.ok()) return s;
  if (fresh) first.next += count;
  lane.stream->end = t.parts.back().end;
  lane.stream->touched = start;
  IdleClose(shard, lane);
  if (lane.idle_check) {
    Prefetch(shard, lane);
  } else {
    // No timer slot. The synchronous commit is already confirmed.
    Release(shard, *lane.stream);
    lane.stream.reset();
  }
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
