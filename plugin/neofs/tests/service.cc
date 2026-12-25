#include "server/service.h"

#include <array>
#include <atomic>
#include <barrier>
#include <future>
#include <random>
#include <set>
#include <thread>

#include "codec.h"
#include "format/attributes.h"
#include "format/direct.h"
#include "format/open_layout.h"
#include "inspection/page.h"
#include "memory.h"
#include "sdk/io/batch.h"
#include "sdk/lease/recovery.h"
#include "sdk/rpc/dispatch.h"
#include "sdk/runtime.h"
#include "server/isolation.h"
#include "storage/append.h"

namespace neofs::test {
static Reply Call(Service& service, Request request, kytestore_status_t code = KYTESTORE_OK, uint64_t sender = 0) {
  std::string wire;
  OK(service.Handle(EncodeRequest(request), wire, false, sender));
  Reply reply;
  auto status = DecodeReply(wire, reply, BatchLimit(request.op), request.op == Op::ReadRanges, false,
                            request.op == Op::SyncTokens || (request.op == Op::RenewFile && request.limit)
                                ? std::max(request.limit, kRenewReader)
                                : 0,
                            request.op == Op::StatNode);
  if (status.code != code)
    std::fprintf(stderr, "bad op %u name %s status %d expected %d\n", (unsigned)request.op, request.name.c_str(),
                 status.code, code);
  CHECK(status.code == code);
  if (code) CHECK(reply.data.empty() && reply.entries.empty() && reply.results.empty());
  return reply;
}
static void Inspection() {
  Memory disk;
  Service service({}, disk);
  OK(service.Start(1, {}));
  inspection::Query q;
  q.cluster = UINT64_MAX;
  q.filesystem = q.nm = q.ns = 1;
  q.view = "path";
  q.path = "/x +#?/data";
  inspection::Query parsed;
  CHECK(inspection::Query::Parse(q.Target(), parsed) && parsed.path == q.path && parsed.cluster == q.cluster);
  CHECK(!inspection::Query::Parse(q.Target() + "a", parsed));
  CHECK(!inspection::Query::Parse(q.Target() + "00", parsed));
  q.path.clear();
  q.view = "directories";
  inspection::Page roots(q);
  OK(service.Inspect(roots));
  CHECK(roots.items.size() == 1 && roots.items[0].id == kRoot && roots.items[0].width == 1);
  const auto first = Call(service, {Op::Create, kRoot, "alpha", 0, "private"}).entries[0].inode;
  for (unsigned i = 0; i < inspection::kPage; ++i) Call(service, {Op::Create, kRoot, std::to_string(i)});
  q.view = "files";
  inspection::Page files(q);
  OK(service.Inspect(files));
  CHECK(files.items.size() == inspection::kPage && files.items.front().inline_bytes == 7 &&
        files.items.front().id == first);
  q.after = files.next;
  CHECK(q.after == files.items.back().id && !q.Valid());
  q.fence = 1;
  inspection::Page tail(q);
  OK(service.Inspect(tail));
  CHECK(tail.items.size() == 1 && tail.items[0].id > q.after && !tail.next);
  q.after = 0;
  q.view = "inode";
  q.inode = first;
  inspection::Page small(q);
  OK(service.Inspect(small));
  CHECK(small.items[0].inline_bytes == 7 && small.extents.empty());
  q.inode = tail.items[0].id;
  // A leading hole and a hole between every two blocks prevent coalescing.
  for (size_t i = 0; i <= inspection::kPage; ++i)
    Call(service, {Op::PWrite, kRoot, std::to_string(inspection::kPage - 1), (2 * i + 1) * kMaxFileBytes,
                   std::string(kMaxFileBytes, 'a')});
  inspection::Page page(q);
  OK(service.Inspect(page));
  CHECK(page.extents.size() == inspection::kPage && page.next == (2 * inspection::kPage + 1) * kMaxFileBytes);
  for (size_t i = 0; i < page.extents.size(); ++i) {
    const auto& e = page.extents[i];
    CHECK(e.block == 2 * i + 1 && e.length == kMaxFileBytes && e.offset >= kDataHeader &&
          e.Stored() == kMaxFileBytes + kDataHeader);
  }
  q.after = page.next + 1;
  inspection::Page end(q);
  OK(service.Inspect(end));
  CHECK(end.extents.size() == 1 && !end.next && end.extents[0].block == 2 * inspection::kPage + 1);
  q.inode += 65536;
  inspection::Page absent(q);
  CHECK(service.Inspect(absent).code == KYTESTORE_NOT_FOUND);
  CHECK(service.Healthy());
}
// All participants share one IO worker. An OS wait by a queued reader
// would keep the third coroutine from ever releasing the in-flight writer.
static void SharedFifo() {
  auto runtime = OneWorker();
  Memory disk;
  Service service({}, disk);
  OK(service.Start(1, {}));
  kytestore::BlobSdkEvent writing, reading, resume, committed, observed;
  disk.faults.before_append = [&](SegmentId, uint64_t) -> Status {
    CHECK(runtime.CurrentWorker() == 0);
    writing.Signal();
    return resume.WaitFor(std::chrono::seconds(5));
  };
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code);
    Call(service, {Op::Create, kRoot, "recent", 0, "latest"});
    committed.Signal();
  }));
  OK(writing.WaitFor(std::chrono::seconds(5)));
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code);
    reading.Signal();
    CHECK(Call(service, {Op::Read, kRoot, "recent"}).data == "latest");
    observed.Signal();
  }));
  OK(reading.WaitFor(std::chrono::seconds(5)));
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code && runtime.CurrentWorker() == 0);
    resume.Signal();
  }));
  OK(committed.WaitFor(std::chrono::seconds(5)));
  OK(observed.WaitFor(std::chrono::seconds(5)));
}

static void MakePublications(Memory& disk, Service& service, std::span<Job> jobs, std::span<Inode> files) {
  for (size_t i = 0; i < jobs.size(); ++i) {
    OpenToken file;
    auto r = Call(service, {Op::OpenFile, kRoot, std::to_string(i), 0, {}, kOpenCreate | kOpenSingleWriter},
                  KYTESTORE_OK, i + 1);
    CHECK(DecodeHandle(r.data, file));
    files[i] = file.inode;
    auto stream = Call(service, {Op::AllocateData, kRoot, "", 0, "", kDeferred}, KYTESTORE_OK, i + 1);
    Decoder d(stream.data);
    CHECK(d.U32() == direct::kVersion);
    direct::AlignedBatch batch{{d.U64(), d.U64()}, 0, {}};
    batch.blocks.push_back({file.inode, 0, kMaxFileBytes, file.token & ~kSingleWriterToken});
    Encoder e;
    batch.blocks.back().Append(e);
    e.bytes.append(kMaxFileBytes, 'a' + i);
    *disk.objects.at(batch.id) += e.bytes;
    batch.published_end = batch.End();
    jobs[i].request = {Op::PublishData, kRoot, "", 0, batch.Encode(), kDeferred};
  }
}

// A waiting publisher takes no shard lock. The same Photon worker must
// continue serving control requests and release permits held by other owners.
static void WalAdmission() {
  using namespace std::chrono_literals;
  CHECK(WalBudget::Limit(4ull << 30) == (64ull << 20));
  CHECK(WalBudget::GroupItems(8u << 20) == 256 && WalBudget::GroupItems(64u << 20) == 2048);
  CHECK(WalBudget::GroupItems(1ull << 36) == 4096);
  auto runtime = OneWorker();
  for (bool stop : {false, true}) {
    Memory disk;
    WalBudget budget(WalBudget::Charge(1));
    Service service({}, disk, components::Fanout(runtime), nullptr, &budget);
    OK(service.Start(1, {}));
    std::array<Job, 1> jobs;
    std::array<Inode, 1> files;
    MakePublications(disk, service, jobs, files);
    kytestore::BlobSdkEvent done;
    {
      WalBudget::Reservation other;
      CHECK(!other.Acquire(budget, 2));
      CHECK(budget.Stats().rejected == 1 && !budget.Stats().waiting);
      CHECK(other.Acquire(budget, 1));
      CHECK(!other.Acquire(budget, 1));
      OK(runtime.Post([&](auto code) noexcept {
        CHECK(!code);
        std::string response;
        auto s = service.Handle(EncodeRequest(jobs[0].request), response, false, 1);
        CHECK(s.code == (stop ? KYTESTORE_UNAVAILABLE : KYTESTORE_OK));
        done.Signal();
      }));
      const auto until = std::chrono::steady_clock::now() + 5s;
      while (!budget.Stats().waits && std::chrono::steady_clock::now() < until) std::this_thread::sleep_for(1ms);
      CHECK(budget.Stats().waits == 1 && budget.Stats().used == budget.Bytes());
      CHECK(budget.Stats().waiting == 1 && !budget.Stats().wait_us);
      kytestore::BlobSdkEvent read;
      OK(runtime.Post([&](auto code) noexcept {
        CHECK(!code && Call(service, {Op::Read, kRoot, "0"}).data.empty());
        read.Signal();
      }));
      OK(read.WaitFor(5s));
      if (stop) {
        service.Stop();
        // The other owner still holds the entire budget. Stop must wake
        // the cancelled request without borrowing or freeing those bytes.
        OK(done.WaitFor(5s));
        CHECK(!budget.Stats().waiting && budget.Stats().used == budget.Bytes());
      }
    }
    if (!stop) OK(done.WaitFor(5s));
    CHECK(!budget.Stats().used && budget.Stats().peak == budget.Bytes());
    CHECK(!budget.Stats().waiting && budget.Stats().wait_us > 0 && budget.Stats().rejected == 1);
    if (!stop) CHECK(Call(service, {Op::Read, kRoot, "0"}).data == std::string(kMaxFileBytes, 'a'));
  }
}

static void WithdrawBudgetWaiter() {
  using namespace std::chrono_literals;
  auto rt = OneWorker();
  WalBudget budget(WalBudget::Charge(1));
  std::array<kytestore::BlobSdkEvent, 3> done;
  std::atomic<bool> active{true};
  std::atomic<unsigned> sequence{0};
  {
    WalBudget::Reservation holder;
    CHECK(holder.Acquire(budget, 1));
    for (unsigned i = 0; i < 3; ++i) {
      OK(rt.Post([&, i](auto code) noexcept {
        CHECK(!code);
        {
          WalBudget::Reservation wait;
          CHECK(wait.Acquire(budget, 1, i == 1 ? &active : nullptr) == (i != 1));
          if (i != 1) CHECK(sequence++ == i / 2);
        }
        done[i].Signal();
      }));
      const auto limit = std::chrono::steady_clock::now() + 5s;
      while (budget.Stats().waiting <= i && std::chrono::steady_clock::now() < limit) std::this_thread::sleep_for(1ms);
      CHECK(budget.Stats().waiting == i + 1);
    }
    active = false;
    budget.WakeWaiters();
    OK(done[1].WaitFor(5s));
    CHECK(budget.Stats().waiting == 2 && !sequence);
  }
  OK(done[0].WaitFor(5s));
  OK(done[2].WaitFor(5s));
  CHECK(sequence == 2 && !budget.Stats().waiting);
}

// Sequence A, B, read, C on one file and one stream. B must see A's
// tentative catalog cursor. C may not leap over the intervening reader.
static void PublicationReadBarrier() {
  using namespace std::chrono_literals;
  auto rt = OneWorker();
  Memory disk;
  Telemetry::Scheduling stats;
  Service service({}, disk, components::Fanout(rt), &stats);
  OK(service.Start(1, {}));
  std::array<Job, 1> seed;
  std::array<Inode, 1> files;
  MakePublications(disk, service, seed, files);
  direct::AlignedBatch batch;
  CHECK(batch.Decode(seed[0].request.Bytes(), Config{}.capacity, 0));
  std::array<Request, 4> requests;
  requests[0] = seed[0].request;
  requests[2] = {Op::Read, kRoot, "0"};
  for (size_t i : {1, 3}) {
    batch.begin = batch.End();
    Encoder e;
    batch.blocks.front().Append(e);
    e.bytes.append(kMaxFileBytes, i == 1 ? 'b' : 'c');
    *disk.objects.at(batch.id) += e.bytes;
    batch.published_end = batch.End();
    requests[i] = {Op::PublishData, kRoot, "", 0, batch.Encode(), kDeferred};
  }
  std::array<kytestore::BlobSdkEvent, 4> started, done;
  std::array<kytestore::BlobSdkEvent, 2> entered, resume;
  std::atomic<unsigned> syncs = 0, replies = 0;
  disk.faults.after_sync = [&]() -> Status {
    auto i = syncs++;
    if (i >= 2) return {};
    entered[i].Signal();
    return resume[i].WaitFor(5s);
  };
  for (size_t i = 0; i < requests.size(); ++i) {
    OK(rt.Post([&, i](auto code) noexcept {
      CHECK(!code);
      started[i].Signal();
      auto reply = Call(service, requests[i], KYTESTORE_OK, 1);
      if (i == 2) CHECK(reply.data == std::string(kMaxFileBytes, 'b'));
      ++replies;
      done[i].Signal();
    }));
    OK(started[i].WaitFor(5s));
    if (!i) OK(entered[0].WaitFor(5s));
  }
  auto until = std::chrono::steady_clock::now() + 5s;
  while (!stats.overlap_jobs && std::chrono::steady_clock::now() < until) std::this_thread::sleep_for(1ms);
  CHECK(!replies && stats.overlap_jobs == 1);
  resume[0].Signal();
  OK(entered[1].WaitFor(5s));
  OK(done[0].WaitFor(5s));
  CHECK(replies == 1 && stats.overlap_jobs == 1);
  resume[1].Signal();
  for (auto& signal : done) OK(signal.WaitFor(5s));
  disk.faults.after_sync = {};
  CHECK(syncs == 3 && replies == 4 && stats.overlap_jobs == 1);
  CHECK(Call(service, {Op::Read, kRoot, "0"}).data == std::string(kMaxFileBytes, 'c'));
}

enum class Cut { None, RejectAppend, RejectSync, LoseSync, LoseOwner };

// One worker, a blocked WAL, two independent streams in the next
// group. Even if the first append succeeded, losing
// its receipt must not publish dependent rows or reply prematurely.
static void PipelinedPublications(Cut cut, bool replay) {
  using namespace std::chrono_literals;
  auto runtime = OneWorker();
  Memory disk;
  Telemetry::Scheduling stats;
  std::array<Job, 3> jobs;
  std::array<Inode, 3> files;
  disk.faults.writers_busy = !replay;
  WalBudget budget(WalBudget::Charge(1) * 3);
  {
    Service service({}, disk, components::Fanout(runtime), &stats, &budget);
    OK(service.Start(1, {}));
    MakePublications(disk, service, jobs, files);
    kytestore::BlobSdkEvent entered, resume;
    std::array<kytestore::BlobSdkEvent, 3> done;
    std::atomic<unsigned> replies = 0, appends = 0, syncs = 0;
    disk.faults.before_append = [&](SegmentId, uint64_t) -> Status {
      CHECK(runtime.CurrentWorker() == 0);
      if (++appends != 1) return {};
      entered.Signal();
      OK(resume.WaitFor(5s));
      if (cut == Cut::LoseOwner) disk.live = false;
      if (cut == Cut::RejectSync) disk.faults.reject_one_sync = true;
      return cut == Cut::RejectAppend ? Error(KYTESTORE_IO_ERROR) : Status{};
    };
    disk.faults.after_sync = [&] {
      if (++syncs == 1 && cut == Cut::LoseSync) return Error(KYTESTORE_IO_TIMEOUT);
      return Status{};
    };
    for (size_t i = 0; i < jobs.size(); ++i) {
      OK(runtime.Post([&, i](auto code) noexcept {
        CHECK(!code);
        Call(service, jobs[i].request, cut == Cut::None ? KYTESTORE_OK : KYTESTORE_OUTCOME_UNKNOWN, i + 1);
        ++replies;
        done[i].Signal();
      }));
      if (!i) OK(entered.WaitFor(5s));
    }
    const auto until = std::chrono::steady_clock::now() + 5s;
    while (stats.overlap_jobs < 2 && std::chrono::steady_clock::now() < until) std::this_thread::sleep_for(1ms);
    CHECK(stats.overlap_jobs == 2 && !replies && appends == 1 && !syncs);
    resume.Signal();
    for (auto& signal : done) OK(signal.WaitFor(5s));
    CHECK(replies == 3 && stats.overlap_groups == 1);
    CHECK(budget.Stats().peak == budget.Bytes() && budget.Stats().used == 0);
    CHECK(stats.discarded == (cut == Cut::None ? 0 : 2));
    CHECK(stats.wal_groups == (cut == Cut::None ? 2 : 1));
    CHECK(service.Healthy() == (cut != Cut::LoseOwner));
    if (cut == Cut::LoseOwner) {
      CHECK(syncs == 0 && appends == 1);
      CHECK(service.Failure() == KYTESTORE_OUTCOME_UNKNOWN);
    }
    disk.faults.before_append = {};
    disk.faults.after_sync = {};
    service.Stop();
  }
  disk.live = true;
  {
    Service reopened({}, disk, components::Fanout(runtime));
    OK(reopened.Start(2, {}));
    for (size_t i = 0; i < jobs.size(); ++i) {
      // Losing the grant before Sync does not commit the staged WAL.
      // Recovering published data streams is an independent source.
      const bool committed = replay || cut == Cut::None || (i == 0 && cut == Cut::LoseSync);
      const std::string data(kMaxFileBytes, 'a' + i);
      CHECK(Call(reopened, {Op::Read, kRoot, std::to_string(i)}).data == (committed ? data : ""));
      // Retry only the unacknowledged tail. An exact receipt retry on the
      // same owner must not append another WAL frame.
      if (!committed) {
        Call(reopened, jobs[i].request, KYTESTORE_OK, i + 1);
        const auto end = disk.head->size();
        Call(reopened, jobs[i].request, KYTESTORE_OK, i + 1);
        CHECK(disk.head->size() == end);
      }
      CHECK(Call(reopened, {Op::Read, kRoot, std::to_string(i)}).data == data);
    }
    reopened.Stop();
  }
  disk.faults.writers_busy = false;
  Service last({}, disk);
  OK(last.Start(3, {}));
  for (size_t i = 0; i < jobs.size(); ++i)
    CHECK(Call(last, {Op::Read, kRoot, std::to_string(i)}).data == std::string(kMaxFileBytes, 'a' + i));
}

// Hold an earlier journal append on the sole worker. Each publication
// reaches the same shard FIFO before the worker resumes the original edit.
static void SharedPublications() {
  auto runtime = OneWorker();
  Memory disk;
  Telemetry::Scheduling stats;
  Service service({}, disk, {}, &stats);
  OK(service.Start(1, {}));
  std::array<Job, 3> jobs;
  std::array<Inode, 3> files;
  MakePublications(disk, service, jobs, files);
  auto *a = &jobs[0], *b = &jobs[1], *c = &jobs[2];
  GroupPolicy policy;
  CHECK(policy.Count({a, b, a, c}) == 2);
  CHECK(policy.Count({a, b, c}) == 3);
  CHECK(GroupPolicy(2).Count({a, b, c}) == 2);
  CHECK(GroupPolicy(3, a->request.Bytes().size() * 2 - 1).Count({a, b, c}) == 1);
  b->revoked = true;
  CHECK(policy.Count({a, b, c}) == 1 && policy.Count({b, c}) == 1);
  b->revoked = false;
  Job barrier;
  for (auto op : {Op::Read, Op::Maintain, Op::PublishData, Op::ReleaseData, Op::RenewFile, Op::Transaction}) {
    barrier.request.op = op;
    CHECK(policy.Count({a, &barrier, c}) == 1);
  }
  barrier.request = b->request;
  barrier.request.data.pop_back();
  CHECK(policy.Count({a, &barrier, c}) == 1 && policy.Count({&barrier, c}) == 1);

  Call(service, {Op::Create, kRoot, "before"});
  auto before = Call(service, {Op::SyncTokens}).data;
  ReaderProof previous;
  CHECK(previous.Decode(before));
  kytestore::BlobSdkEvent writing, resume, committed;
  std::array<kytestore::BlobSdkEvent, 3> queued, done;
  std::atomic<unsigned> appends = 0;
  disk.faults.before_append = [&](SegmentId, uint64_t) -> Status {
    if (++appends != 1) return {};
    writing.Signal();
    return resume.WaitFor(std::chrono::seconds(5));
  };
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code);
    Call(service, {Op::OpenFile, kRoot, "gate", 0, {}, kOpenCreate});
    committed.Signal();
  }));
  OK(writing.WaitFor(std::chrono::seconds(5)));
  for (size_t i = 0; i < jobs.size(); ++i) {
    OK(runtime.Post([&, i](auto code) noexcept {
      CHECK(!code);
      queued[i].Signal();
      // The middle stream has a wrong sender. It must not advance or
      // reject either adjacent publication in the same durable commit.
      Call(service, jobs[i].request, i == 1 ? KYTESTORE_CONFLICT : KYTESTORE_OK, i == 1 ? 17 : i + 1);
      done[i].Signal();
    }));
    OK(queued[i].WaitFor(std::chrono::seconds(5)));
  }
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code && appends == 1);
    resume.Signal();
  }));
  OK(committed.WaitFor(std::chrono::seconds(5)));
  for (auto& signal : done) OK(signal.WaitFor(std::chrono::seconds(5)));
  CHECK(appends == 2);
  CHECK(stats.batches == 1 && stats.publishes == 3 && !stats.failures);
  CHECK(stats.groups + 2 == stats.jobs && stats.wait_us > 0);
  disk.faults.before_append = {};
  auto delta = Call(service, {Op::SyncTokens, kRoot, "", 0, before, kRenewChanges}).data;
  ReaderProof next;
  CHECK(next.Decode(std::string_view(delta).substr(0, kReaderProofBytes)));
  ChangedInodes changed;
  uint64_t base = 0;
  CHECK(next.Changes(std::string_view(delta).substr(kReaderProofBytes), base, changed));
  CHECK(previous.SameHead(next) && previous.end == base && next.end > base);
  CHECK(changed.Files().size() == 2 && changed.Files()[0] == files[0] && changed.Files()[1] == files[2]);
  CHECK(Call(service, {Op::Read, kRoot, "1"}).data.empty());
  for (size_t i = 0; i < jobs.size(); ++i) {
    Call(service, jobs[i].request, KYTESTORE_OK, i + 1);
    CHECK(Call(service, {Op::Read, kRoot, std::to_string(i)}).data == std::string(kMaxFileBytes, 'a' + i));
  }
}

// Revocation after durable sync but before the receipt returns. One
// speculative publication borrows a caller's frame. Two more requests
// are queued behind it and must return without waiting for the stalled IO.
static void ShardFailureBoundary() {
  using namespace std::chrono_literals;
  ShardIsolation ids;
  CHECK(!ids.StopNode(0) && !ids.Blocked(0));
  CHECK(ids.Block(0) && !ids.Block(0) && ids.Block(65534));
  CHECK(ids.StopNode(0) && !ids.StopNode(1) && !ids.Blocked(1));
  CHECK(ids.BlockedShards().size() == 2);
  CHECK(ids.Local(KYTESTORE_CRC_FAILED) && ids.Local(KYTESTORE_NO_SPACE));
  CHECK(!ids.Local(KYTESTORE_INTERNAL) && !ids.Local(KYTESTORE_PROTOCOL_ERROR));

  auto rt = OneWorker();
  Memory disk, sibling;
  Telemetry::Scheduling stats;
  WalBudget budget(WalBudget::Charge(1) * 3);
  {
    Service victim({}, disk, components::Fanout(rt), &stats, &budget);
    Service other({}, sibling, components::Fanout(rt), nullptr, &budget);
    OK(victim.Start(1, {}));
    OK(other.Start(1, {}));
    std::array<Job, 2> jobs;
    std::array<Inode, 2> files;
    MakePublications(disk, victim, jobs, files);
    kytestore::BlobSdkEvent entered, resume, isolated;
    std::array<kytestore::BlobSdkEvent, 4> started, done;
    std::atomic<unsigned> syncs = 0, delayed = 0;
    disk.faults.after_sync = [&]() -> Status {
      ++syncs;
      entered.Signal();
      return resume.WaitFor(5s);
    };
    std::array<Request, 4> requests = {jobs[0].request, jobs[1].request,
                                       Request{Op::Create, kRoot, "untouched", 0, "no"}, Request{Op::Read, kRoot, "0"}};
    for (size_t i = 0; i < requests.size(); ++i) {
      OK(rt.Post([&, i](auto code) noexcept {
        CHECK(!code);
        started[i].Signal();
        Call(victim, requests[i], i < 2 ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_UNAVAILABLE, i + 1);
        if (i < 2) ++delayed;
        done[i].Signal();
      }));
      OK(started[i].WaitFor(5s));
      if (!i) OK(entered.WaitFor(5s));
      if (i == 1) {
        const auto limit = std::chrono::steady_clock::now() + 5s;
        while (!stats.overlap_jobs && std::chrono::steady_clock::now() < limit) std::this_thread::sleep_for(1ms);
        CHECK(stats.overlap_jobs == 1);
      }
    }
    OK(rt.Post([&](auto code) noexcept {
      CHECK(!code);
      disk.live = false;
      victim.Withdraw();
      victim.Withdraw();
      std::string reply;
      CHECK(victim.Handle(EncodeRequest(requests[2]), reply).code == KYTESTORE_UNAVAILABLE && reply.empty());
      Call(other, {Op::Create, kRoot, "ok", 0, "alive"});
      CHECK(Call(other, {Op::Read, kRoot, "ok"}).data == "alive");
      isolated.Signal();
    }));
    OK(isolated.WaitFor(5s));
    OK(done[2].WaitFor(5s));
    OK(done[3].WaitFor(5s));
    CHECK(!delayed && !victim.Healthy() && other.Healthy());
    resume.Signal();
    OK(done[0].WaitFor(5s));
    OK(done[1].WaitFor(5s));
    CHECK(syncs == 1 && delayed == 2 && stats.discarded == 1 && !budget.Stats().used);
    disk.faults.after_sync = {};
    victim.Stop();
    other.Stop();
  }
  disk.live = true;
  Service reopened({}, disk, components::Fanout(rt));
  OK(reopened.Start(2, {}));
  CHECK(Call(reopened, {Op::Read, kRoot, "0"}).data == std::string(kMaxFileBytes, 'a'));
  Call(reopened, {Op::Read, kRoot, "untouched"}, KYTESTORE_NOT_FOUND);
  reopened.Stop();
}

// A parked validation must neither admit a competing cold request nor
// call into a retired shard after its confirmation finally arrives.
static void SharedConfirmation(bool isolate = false) {
  auto runtime = OneWorker();
  Memory disk;
  Config c;
  c.options.shard_count = 2;
  Service service(c, disk);
  const Inode anchor = kStriped | (Inode{1} << 16) | 1;
  std::string name = "other";
  while (Route(anchor, name, 2)) name += "x";
  auto input = EncodeRequest({Op::Create, anchor, name, 0, "value"});
  kytestore::BlobSdkEvent checking, resume, stopped, rejected, stopping;
  OK(service.Start(1, [&](Inode) -> Status {
    checking.Signal();
    return resume.WaitFor(std::chrono::seconds(5));
  }));
  auto before = disk.head->size();
  auto attempt = [&] {
    std::string reply;
    CHECK(service.Handle(input, reply).code == KYTESTORE_UNAVAILABLE && reply.empty());
  };
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code);
    attempt();
    rejected.Signal();
  }));
  OK(checking.WaitFor(std::chrono::seconds(5)));
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code);
    attempt();
    if (isolate) service.Withdraw();
    stopping.Signal();
    service.Stop();
    stopped.Signal();
  }));
  OK(stopping.WaitFor(std::chrono::seconds(5)));
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code && !service.Healthy());
    resume.Signal();
  }));
  OK(rejected.WaitFor(std::chrono::seconds(5)));
  OK(stopped.WaitFor(std::chrono::seconds(5)));
  CHECK(disk.head->size() == before);
}

// Four colocated shards, one Photon IO worker. Force both helpers to run
// before the first remote acknowledgement and drop one prepare reply. The
// abort must join every participant before retrying the same directory.
static void SharedParticipants() {
  auto runtime = OneWorker();
  components::Fanout helpers(runtime);
  std::array<Memory, 4> disks;
  std::array<std::unique_ptr<Service>, 4> owners;
  kytestore::BlobSdkEvent ready;
  std::atomic<unsigned> started{0};
  std::atomic<unsigned> prepared{0}, released{0};
  bool lose = true;
  auto exchange = [&](uint16_t id, const Request& request, Reply& out) -> Status {
    auto phase = static_cast<Phase>(request.limit);
    if (lose && phase == Phase::Prepare) {
      CHECK(runtime.CurrentWorker() == 0);
      if (++started == 3) ready.Signal();
      OK(ready.WaitFor(std::chrono::seconds(5)));
    }
    std::string bytes;
    OK(owners.at(id)->Handle(EncodeRequest(request), bytes, true));
    auto status = DecodeReply(bytes, out);
    if (phase == Phase::Prepare) ++prepared;
    if (phase == Phase::Release) ++released;
    if (lose && phase == Phase::Prepare && id == 2) return Error(KYTESTORE_IO_TIMEOUT);
    return status;
  };
  Config c;
  c.options.shard_count = c.read_parallelism = owners.size();
  for (uint16_t i = 0; i < owners.size(); ++i) {
    c.shard = i;
    owners[i] = std::make_unique<Service>(c, disks[i], helpers);
    OK(owners[i]->Start(i + 1, {}, exchange));
  }
  std::string name = "victim";
  while (Route(kRoot, name, owners.size())) name += 'x';
  auto& zero = *owners[0];
  Call(zero, {Op::MkdirStriped, kRoot, name});
  Request remove{Op::Coordinate, kRoot, "", 0, EncodeRequest({Op::Rmdir, kRoot, name})};
  kytestore::BlobSdkEvent done;
  OK(runtime.Post([&](auto code) noexcept {
    CHECK(!code);
    Call(zero, remove, KYTESTORE_IO_TIMEOUT);
    done.Signal();
  }));
  OK(done.WaitFor(std::chrono::seconds(10)));
  CHECK(prepared == 3 && released == 3);
  Call(zero, {Op::Lookup, kRoot, name});
  lose = false;
  Call(zero, remove);
  CHECK(prepared == 6 && released == 6);
  Call(zero, {Op::Lookup, kRoot, name}, KYTESTORE_NOT_FOUND);
}

// Exercise both name-based requests and direct inode requests used after a cross-owner move.
static void WideLookup() {
  Config c;
  c.cache_pages = 0;
  c.read_window = 1;
  Memory disk;
  Service service(c, disk);
  OK(service.Start(1, {}));
  Request create{Op::Create};
  for (size_t i = 0; i < kMaxLookupRpcItems; ++i) {
    auto name = std::to_string(i);
    name.resize(kNameLimit, 'x');
    create.batch.push_back({name, std::string(i, 'v')});
  }
  auto made = Call(service, create).results;
  CHECK(made.size() == kMaxLookupRpcItems);
  Request names{Op::Lookup}, direct{Op::Lookup};
  direct.direct = true;
  direct.parent = made.front().entry.inode;
  for (size_t i = 0; i < made.size(); ++i) {
    OK(made[i].status);
    names.batch.push_back({create.batch[i].name});
    Encoder e;
    e.U64(made[i].entry.inode);
    direct.batch.push_back({std::move(e.bytes)});
  }
  Call(service, {Op::Unlink, kRoot, names.batch[kMaxBatch].name});
  for (auto* r : {&names, &direct}) {
    auto result = Call(service, *r);
    CHECK(result.results.size() == made.size());
    for (size_t i = 0; i < made.size(); ++i) {
      const auto& item = result.results[i];
      CHECK(item.data.empty());
      if (i == kMaxBatch)
        CHECK(item.status.code == KYTESTORE_NOT_FOUND && !item.entry.inode);
      else
        CHECK(item.status.ok() && item.entry.inode == made[i].entry.inode && item.entry.size == i);
    }
    Request whole = *r;
    whole.op = Op::Read;
    auto contents = Call(service, whole);
    CHECK(contents.results.size() == made.size());
    for (size_t i = 0; i < made.size(); ++i) {
      const auto& row = contents.results[i];
      CHECK(row.status.code == result.results[i].status.code && row.entry.inode == result.results[i].entry.inode);
      CHECK(row.data == (i == kMaxBatch ? "" : create.batch[i].data));
    }
    Reply bad;
    CHECK(DecodeReply(EncodeReply(result, KYTESTORE_OK), bad, kMaxBatch).code == KYTESTORE_PROTOCOL_ERROR);
    // A late invalid item must be rejected before any page lookup.
    const auto reads = disk.faults.reads;
    std::string reply;
    r->batch.back().data = "unexpected";
    CHECK(service.Handle(EncodeRequest(*r), reply).code == KYTESTORE_INVALID_ARGUMENT);
    r->batch.back().data.clear();
    r->batch.push_back(r->batch.front());
    CHECK(Validate(*r, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(service.Handle(EncodeRequest(*r), reply).code == KYTESTORE_PROTOCOL_ERROR);
    r->op = Op::Read;
    r->batch.resize(kMaxReadRpcItems + 1);
    CHECK(Validate(*r, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(service.Handle(EncodeRequest(*r), reply).code == KYTESTORE_PROTOCOL_ERROR);
    CHECK(reply.empty() && reads == disk.faults.reads);
  }
}

static void Reject(Service& service, Request request) {
  std::string wire;
  CHECK(service.Handle(EncodeRequest(request), wire).code == KYTESTORE_UNAVAILABLE);
  CHECK(wire.empty());
}
static Request File(Op op, std::string data = {}) { return {op, kRoot, "sample", 0, std::move(data)}; }

struct Pair {
  Memory disks[2];                           // Distinct lease heads. No sharing of blobs across owners.
  std::unique_ptr<Service> owners[2];        // Restart independently on the same storage.
  Phase fault{};                             // Lose one participant reply, then disconnect until restart.
  std::function<void()> before_participant;  // Inject contention while the coordinator is active.
  bool offline = false;
  std::string a, b;
  Pair() {
    for (int i = 0; a.empty() || b.empty(); i++) {
      auto name = "item" + std::to_string(i);
      (Route(kRoot, name, 2) ? b : a) = name;
    }
    Start();
  }
  void Start() {
    offline = false;
    for (uint16_t i = 0; i < 2; i++) {
      Config c;
      c.options.shard_count = 2;
      c.shard = i;
      owners[i].reset();
      owners[i] = std::make_unique<Service>(c, disks[i]);
      OK(owners[i]->Start(i + 1, {}, [this](uint16_t id, const Request& r, Reply& reply) {
        if (offline) return Error(KYTESTORE_UNAVAILABLE);
        if (before_participant) before_participant();
        std::string bytes;
        auto s = owners[id]->Handle(EncodeRequest(r), bytes, true);
        if (static_cast<Phase>(r.limit) == fault) {
          fault = {};
          offline = true;
          return Error(KYTESTORE_OUTCOME_UNKNOWN);
        }
        return s.ok() ? DecodeReply(bytes, reply) : s;
      }));
    }
  }
  void EditName(Request edit, kytestore_status_t code = KYTESTORE_OK) {
    Call(*owners[0], {Op::Coordinate, kRoot, "", 0, EncodeRequest(edit)}, code);
  }
  // Read the same parent link used by the coordinator's distributed cycle check.
  Inode ParentOf(Inode id) {
    auto query = Command(Phase::Parent);
    query.parent = id;
    std::string wire;
    OK(owners[static_cast<uint16_t>(id)]->Handle(EncodeRequest(query), wire, true));
    Reply reply;
    auto s = DecodeReply(wire, reply);
    if (s.code == KYTESTORE_NOT_FOUND) return 0;
    OK(s);
    Decoder d(reply.data);
    auto parent = d.U64();
    CHECK(d.Done() && parent);
    return parent;
  }
};
static void InterruptedLinks() {
  // Lose the response from either the count owner or the new-name owner.
  for (bool reverse : {false, true}) {
    for (auto phase : {Phase::Prepare, Phase::Apply, Phase::Release}) {
      Pair p;
      const auto& src = reverse ? p.b : p.a;
      const auto& dst = reverse ? p.a : p.b;
      const auto id = Call(*p.owners[reverse], {Op::Create, kRoot, src, 0, "data"}).entries.at(0).inode;
      Request edit{Op::Link, kRoot, src, kRoot, dst};
      auto stat = [&] { return Call(*p.owners[reverse], {Op::Lookup, kRoot, src}).entries.at(0); };
      for (bool remove : {false, true}) {
        if (remove) edit = {Op::Unlink, kRoot, dst};
        p.fault = phase;
        p.EditName(edit, phase == Phase::Prepare ? KYTESTORE_UNAVAILABLE : KYTESTORE_OUTCOME_UNKNOWN);
        CHECK(p.offline);
        p.Start();
        for (int pass = 0; pass < 2; ++pass) OK(p.owners[0]->Maintain());
        if (phase == Phase::Prepare) {
          CHECK(stat().nlink == (remove ? 2u : 1u));
          p.EditName(edit);
        }
        p.Start();
        CHECK(stat().nlink == (remove ? 1u : 2u) && stat().inode == id);
        p.EditName(edit, remove ? KYTESTORE_NOT_FOUND : KYTESTORE_ALREADY_EXISTS);
        CHECK(stat().nlink == (remove ? 1u : 2u));
        if (!remove) {
          p.EditName({Op::Replace, kRoot, src, kRoot, dst});
          CHECK(stat().nlink == 2);
          CHECK(Call(*p.owners[!reverse], {Op::Lookup, kRoot, dst}).entries.at(0).inode == id);
        } else {
          Call(*p.owners[!reverse], {Op::Lookup, kRoot, dst}, KYTESTORE_NOT_FOUND);
        }
      }
    }
  }
}

// A task can publish a directory while another task is opening, writing
// or committing an unrelated file on the same participant.
static void RetryDuringRename() {
  Pair p;
  auto& owner = *p.owners[1];
  std::string other = "other";
  while (Route(kRoot, other, 2) != 1) other += "x";
  Call(owner, {Op::Create, kRoot, other, 0, "before"});
  Call(*p.owners[0], {Op::Mkdir, kRoot, p.a});
  p.fault = Phase::Apply;
  p.EditName({Op::Rename, kRoot, p.a, kRoot, p.b}, KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(p.offline);
  p.Start();
  auto& participant = *p.owners[1];
  Reject(participant, {Op::Lookup, kRoot, other});
  Reject(participant, {Op::List, kRoot, "", 0, {}, 10});
  Call(participant, {Op::Stats});
  auto input = EncodeRequest({Op::Append, kRoot, other, 0, "-once"});
  unsigned attempts = 0;
  std::string reply;
  OK(sdk::internal::Dispatch(
      [](uint64_t& id) {
        id = 1;
        return Status{};
      },
      [&](uint64_t) {
        ++attempts;
        return participant.Handle(input, reply);
      },
      [&](auto) {
        CHECK(attempts == 1 && reply.empty());
        OK(p.owners[0]->Maintain());
      }));
  Reply result;
  OK(DecodeReply(reply, result));
  CHECK(attempts == 2);
  CHECK(Call(participant, {Op::Read, kRoot, other}).data == "before-once");
  CHECK(Call(participant, {Op::Lookup, kRoot, p.b}).entries.at(0).directory);
}
static void CoordinatorAdmission() {
  Pair p;
  Call(*p.owners[0], {Op::Create, kRoot, p.a, 0, "content"});
  p.fault = Phase::Apply;
  p.EditName({Op::Rename, kRoot, p.a, kRoot, p.b}, KYTESTORE_OUTCOME_UNKNOWN);
  p.Start();
  Request reverse{Op::Rename, kRoot, p.b, kRoot, p.a};
  Request edit{Op::Coordinate, kRoot, "", 0, EncodeRequest(reverse)};
  bool rejected = false;
  p.before_participant = [&] {
    if (rejected) return;
    std::thread concurrent([&] {
      Reject(*p.owners[0], edit);
      CHECK(p.owners[0]->Maintain().code == KYTESTORE_BUSY);
    });
    concurrent.join();
    rejected = true;
  };
  OK(p.owners[0]->Maintain());
  CHECK(rejected);
  Call(*p.owners[0], {Op::Lookup, kRoot, p.a}, KYTESTORE_NOT_FOUND);
  Call(*p.owners[0], edit);
  CHECK(Call(*p.owners[0], {Op::Read, kRoot, p.a}).data == "content");
  Call(*p.owners[1], {Op::Lookup, kRoot, p.b}, KYTESTORE_NOT_FOUND);
}

static void LinkRaces() {
  Pair p;
  auto& owner = *p.owners[0];
  const auto old = Call(owner, {Op::Create, kRoot, p.a, 0, "old"}).entries.at(0).inode;
  Call(owner, {Op::Unlink, kRoot, p.a});
  const auto fresh = Call(owner, {Op::Create, kRoot, p.a, 0, "new"}).entries.at(0).inode;
  CHECK(old != fresh);
  // A stale inspection must fail when Prepare sees the recreated name.
  NamespaceEdit stale{1, Decision::Preparing, {Op::Link, kRoot, p.a, kRoot, p.b}, old};
  std::string wire;
  OK(owner.Handle(EncodeRequest(Command(Phase::Prepare, stale.Encode())), wire, true));
  Reply reply;
  CHECK(DecodeReply(wire, reply).code == KYTESTORE_CONFLICT);
  auto stat = [&] { return Call(owner, {Op::Lookup, kRoot, p.a}).entries.at(0); };
  CHECK(stat().nlink == 1 && stat().inode == fresh);
  // Abort after the home has prepared an increment. No increment can leak.
  Call(*p.owners[1], {Op::Create, kRoot, p.b, 0, "other"});
  p.EditName(stale.edit, KYTESTORE_ALREADY_EXISTS);
  CHECK(stat().nlink == 1);
  CHECK(Call(*p.owners[1], {Op::Read, kRoot, p.b}).data == "other");
  stale.source = fresh;
  stale.target = old;
  NamespaceEdit invalid;
  CHECK(!invalid.Decode(stale.Encode(), 2));
  stale.target = 0;
  stale.directory = true;
  CHECK(!invalid.Decode(stale.Encode(), 2));
}

static void InterruptedCrossMove() {
  for (auto phase : {Phase::Prepare, Phase::Apply, Phase::Release}) {
    Pair p;
    auto data = std::string(2048, 'd');
    auto id = Call(*p.owners[0], {Op::Create, kRoot, p.a, 0, data}).entries.at(0).inode;
    Call(*p.owners[1], {Op::Create, kRoot, p.b, 0, "old"});
    std::string reply;
    auto internal = Command(Phase::LoadDecision);
    CHECK(p.owners[0]->Handle(EncodeRequest(internal), reply).code == KYTESTORE_INVALID_ARGUMENT);
    p.fault = phase;
    p.EditName({Op::Replace, kRoot, p.a, kRoot, p.b},
               phase == Phase::Prepare ? KYTESTORE_UNAVAILABLE : KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(p.offline);
    p.Start();
    if (phase != Phase::Release) Reject(*p.owners[1], {Op::Lookup, kRoot, p.b});
    OK(p.owners[0]->Maintain());
    OK(p.owners[0]->Maintain());
    if (phase == Phase::Prepare) {
      CHECK(Call(*p.owners[0], {Op::Read, kRoot, p.a}).data == data);
      CHECK(Call(*p.owners[1], {Op::Read, kRoot, p.b}).data == "old");
      p.EditName({Op::Replace, kRoot, p.a, kRoot, p.b});
    }
    p.Start();
    Call(*p.owners[0], {Op::Read, kRoot, p.a}, KYTESTORE_NOT_FOUND);
    CHECK(Call(*p.owners[1], {Op::Read, kRoot, p.b}).entries.at(0).inode == id);
    Request read{Op::Read, id, p.b};
    read.direct = true;
    CHECK(Call(*p.owners[0], read).data == data);
    p.EditName({Op::Unlink, kRoot, p.b});
    p.Start();
    Call(*p.owners[1], {Op::Lookup, kRoot, p.b}, KYTESTORE_NOT_FOUND);
    Call(*p.owners[0], read, KYTESTORE_NOT_FOUND);
  }
}
// The coordinator is also the source owner. Crash on both sides of every
// local durability boundary, including the global commit decision itself.
static void CoordinatorBoundaries() {
  for (bool synced : {false, true})
    for (unsigned fail = 1; fail <= 6; fail++) {
      Pair p;
      auto& disk = p.disks[0];
      auto id = Call(*p.owners[0], {Op::Create, kRoot, p.a, 0, std::string(1600, 'r')}).entries[0].inode;
      unsigned round = 0;
      auto crash = [&]() {
        if (++round != fail) return Status{};
        disk.live = false;
        return Error(KYTESTORE_UNAVAILABLE);
      };
      if (synced)
        disk.faults.after_sync = crash;
      else
        disk.faults.before_append = [&](SegmentId, uint64_t) { return crash(); };
      std::string reply;
      Request move{Op::Rename, kRoot, p.a, kRoot, p.b};
      OK(p.owners[0]->Handle(EncodeRequest({Op::Coordinate, kRoot, "", 0, EncodeRequest(move)}), reply));
      Reply result;
      CHECK(!DecodeReply(reply, result).ok() && !disk.live && round == fail);
      disk.faults = {};
      disk.live = true;
      p.Start();
      OK(p.owners[0]->Maintain());
      p.Start();
      OK(p.owners[0]->Maintain());
      // Intent, local prepare, decision, apply, release, clear.
      const bool committed = fail > 3 || (fail == 3 && synced);
      auto& current = committed ? p.b : p.a;
      auto& absent = committed ? p.a : p.b;
      auto entry = Call(*p.owners[committed], {Op::Lookup, kRoot, current}).entries.at(0);
      CHECK(entry.inode == id);
      Call(*p.owners[!committed], {Op::Lookup, kRoot, absent}, KYTESTORE_NOT_FOUND);
      Request direct{Op::Read, id, current};
      direct.direct = true;
      CHECK(Call(*p.owners[0], direct).data == std::string(1600, 'r'));
    }
}
static void CrossDirectory() {
  Pair p;
  auto a = Call(*p.owners[0], {Op::Mkdir, kRoot, p.a}).entries[0].inode;
  auto b = Call(*p.owners[1], {Op::Mkdir, kRoot, p.b}).entries[0].inode;
  Call(*p.owners[0], {Op::Create, a, "child", 0, "hello"});
  p.EditName({Op::Rename, kRoot, p.a, b, "nested"});
  p.Start();
  CHECK(Call(*p.owners[1], {Op::Lookup, b, "nested"}).entries[0].inode == a);
  CHECK(Call(*p.owners[0], {Op::Read, a, "child"}).data == "hello");
  p.EditName({Op::Rename, kRoot, p.b, a, "loop"}, KYTESTORE_INVALID_ARGUMENT);
  p.EditName({Op::Rmdir, b, "nested"}, KYTESTORE_BUSY);
  p.EditName({Op::Rename, b, "nested", kRoot, p.a});
  p.Start();
  CHECK(Call(*p.owners[0], {Op::Read, a, "child"}).data == "hello");
  p.EditName({Op::Rename, kRoot, p.a, b, "nested"});
  Call(*p.owners[0], {Op::Unlink, a, "child"});
  p.EditName({Op::Rmdir, b, "nested"});
  p.Start();
  Call(*p.owners[1], {Op::Lookup, b, "nested"}, KYTESTORE_NOT_FOUND);
  Call(*p.owners[0], {Op::Create, a, "orphan"}, KYTESTORE_NOT_FOUND);
}
static void CrossStripedDirectory() {
  Pair p;
  auto anchor = Call(*p.owners[0], {Op::MkdirStriped, kRoot, p.a}).entries[0].inode;
  CHECK(IsStriped(anchor) && Placement(anchor, 2).Size() == 2);
  auto child = Call(*p.owners[0], {Op::Mkdir, anchor, p.a}).entries[0].inode;
  Call(*p.owners[0], {Op::Create, child, "record", 0, std::string(4096, 's')});
  auto stats = [&]() {
    Stats s;
    CHECK(DecodeStats(Call(*p.owners[0], {Op::Stats}).data, s));
    return s;
  };
  auto before = stats();
  p.EditName({Op::Rename, kRoot, p.a, kRoot, p.b});
  CHECK(stats().data_appends == before.data_appends);
  p.Start();
  CHECK(Call(*p.owners[1], {Op::Lookup, kRoot, p.b}).entries[0].inode == anchor);
  CHECK(Call(*p.owners[0], {Op::Lookup, anchor, p.a}).entries[0].inode == child);
  CHECK(Call(*p.owners[0], {Op::Read, child, "record"}).data == std::string(4096, 's'));
  p.EditName({Op::Rename, kRoot, p.b, child, "cycle"}, KYTESTORE_INVALID_ARGUMENT);
  p.EditName({Op::Rmdir, kRoot, p.b}, KYTESTORE_BUSY);
  p.EditName({Op::Rename, kRoot, p.b, kRoot, p.a});
  p.Start();
  CHECK(Call(*p.owners[0], {Op::Lookup, kRoot, p.a}).entries[0].inode == anchor);
}
// The name is remote. The home must reject an old parent even if the victim
// still exists, is empty and has the expected inode.
static void StaleDirectoryVictim() {
  Pair p;
  auto left = Call(*p.owners[0], {Op::Mkdir, kRoot, p.a}).entries.at(0).inode;
  auto right = Call(*p.owners[1], {Op::Mkdir, kRoot, p.b}).entries.at(0).inode;
  auto dest = Call(*p.owners[1], {Op::Mkdir, right, "dest"}).entries.at(0).inode;
  auto source = Call(*p.owners[1], {Op::Mkdir, right, "src"}).entries.at(0).inode;
  auto victim = Call(*p.owners[0], {Op::Mkdir, left, "empty"}).entries.at(0).inode;
  p.EditName({Op::Rename, left, "empty", right, "empty"});
  p.EditName({Op::Rename, right, "empty", dest, "empty"});
  CHECK(p.ParentOf(victim) == dest);
  NamespaceEdit stale{3, Decision::Preparing, {Op::Replace, right, "src", right, "empty"}, source, victim, true};
  std::string wire;
  OK(p.owners[0]->Handle(EncodeRequest(Command(Phase::Prepare, stale.Encode())), wire, true));
  Reply reply;
  CHECK(DecodeReply(wire, reply).code == KYTESTORE_CONFLICT);
  CHECK(p.ParentOf(victim) == dest);
  p.EditName({Op::Replace, right, "src", dest, "empty"});
  CHECK(!p.ParentOf(victim) && p.ParentOf(source) == dest);
  p.Start();
  CHECK(!p.ParentOf(victim) && p.ParentOf(source) == dest);
}

static void InterruptedDirectoryReplace() {
  for (auto phase : {Phase::Prepare, Phase::Apply, Phase::Release}) {
    Pair p;
    auto left = Call(*p.owners[0], {Op::Mkdir, kRoot, p.a}).entries.at(0).inode;
    auto right = Call(*p.owners[1], {Op::Mkdir, kRoot, p.b}).entries.at(0).inode;
    auto tree = Call(*p.owners[1], {Op::Mkdir, right, "tree"}).entries.at(0).inode;
    auto child = Call(*p.owners[1], {Op::MkdirStriped, tree, "child"}).entries.at(0).inode;
    auto victim = Call(*p.owners[1], {Op::Mkdir, right, "empty"}).entries.at(0).inode;
    p.EditName({Op::Rename, right, "empty", left, "dst"});
    // The same home must drop the victim's remote link and persist the tree's new link.
    Request replace{Op::Replace, right, "tree", left, "dst"};
    p.fault = phase;
    p.EditName(replace, phase == Phase::Prepare ? KYTESTORE_UNAVAILABLE : KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(p.offline);
    p.Start();
    OK(p.owners[0]->Maintain());
    OK(p.owners[0]->Maintain());
    if (phase == Phase::Prepare) {
      CHECK(p.ParentOf(tree) == right && p.ParentOf(victim) == left);
      CHECK(Call(*p.owners[0], {Op::Lookup, left, "dst"}).entries.at(0).inode == victim);
      p.EditName(replace);
    }
    auto verify = [&] {
      CHECK(!p.ParentOf(victim) && p.ParentOf(tree) == left && p.ParentOf(child) == tree);
      CHECK(Call(*p.owners[0], {Op::Lookup, left, "dst"}).entries.at(0).inode == tree);
      Call(*p.owners[1], {Op::Lookup, right, "tree"}, KYTESTORE_NOT_FOUND);
      p.EditName({Op::Rename, kRoot, p.a, child, "cycle"}, KYTESTORE_INVALID_ARGUMENT);
    };
    verify();
    p.Start();
    verify();
  }
}

// Compare the live links with an independent model and then with a cold replay.
static void DirectoryParentModel() {
  Pair p;
  std::array<Inode, 4> dirs;
  dirs[0] = Call(*p.owners[0], {Op::Mkdir, kRoot, p.a}).entries.at(0).inode;
  dirs[1] = Call(*p.owners[1], {Op::Mkdir, kRoot, p.b}).entries.at(0).inode;
  for (unsigned i = 0; i < 2; ++i) dirs[i + 2] = Call(*p.owners[i], {Op::Mkdir, dirs[i], "nested"}).entries.at(0).inode;
  struct Item {
    Inode id;          // Stable until rmdir and recreation.
    Inode parent;      // Expected parent, independent of the location of the name.
    std::string name;  // Unique across the test tree.
  };
  auto owner = [&](Inode id) -> Service& { return *p.owners[static_cast<uint16_t>(id)]; };
  auto create = [&](Inode parent, std::string name) {
    auto id = Call(owner(parent), {Op::Mkdir, parent, name}).entries.at(0).inode;
    return Item{id, parent, std::move(name)};
  };
  std::vector<Item> items;
  for (unsigned i = 0; i < 12; ++i) items.push_back(create(dirs[i % dirs.size()], std::to_string(i)));
  std::vector<Inode> removed;
  auto verify = [&] {
    for (auto& item : items) {
      CHECK(p.ParentOf(item.id) == item.parent);
      CHECK(Call(owner(item.parent), {Op::Lookup, item.parent, item.name}).entries.at(0).inode == item.id);
    }
    for (auto id : removed) CHECK(!p.ParentOf(id));
  };
  std::minstd_rand random(93461);
  for (unsigned i = 0; i < 96; ++i) {
    auto& item = items[random() % items.size()];
    auto next = dirs[random() % dirs.size()];
    auto name = "next-" + std::to_string(i);
    if (random() % 4 == 0) {
      p.EditName({Op::Rmdir, item.parent, item.name});
      removed.push_back(item.id);
      item = create(next, name);
    } else {
      p.EditName({Op::Rename, item.parent, item.name, next, name});
      Call(owner(item.parent), {Op::Lookup, item.parent, item.name}, KYTESTORE_NOT_FOUND);
      item = {item.id, next, name};
    }
    CHECK(p.ParentOf(item.id) == next);
    if ((i + 1) % 16 == 0) {
      verify();
      p.Start();
      verify();
    }
  }
}

static void ConcurrentAppends(unsigned length) {
  Memory disk;
  Config c;
  c.capacity = 128u << 10;
  c.verify_on_open = true;
  constexpr unsigned writers = 8, requests = 64;
  std::array<std::pair<uint64_t, std::string>, writers * requests> receipts;
  {
    Service owner(c, disk);
    OK(owner.Start(1, {}));
    Call(owner, File(Op::Create));
    bool more = true, contended = true;
    OK(owner.Maintain(&more, &contended));
    // The create already completed before the tick and the queue is empty.
    // Apply the slower follow-up cadence only to the next maintenance turn.
    CHECK(!more && contended);
    OK(owner.Maintain(&more, &contended));
    CHECK(!more && !contended);
    std::barrier ready(writers);
    std::vector<std::thread> clients;
    for (unsigned i = 0; i < writers; i++)
      clients.emplace_back([&, i] {
        ready.arrive_and_wait();
        for (unsigned j = 0; j < requests; j++) {
          auto& entry = receipts[i * requests + j];
          entry.second = std::to_string(i) + "-" + std::to_string(j);
          entry.second.resize(length, char(j));
          auto reply = Call(owner, File(Op::Append, entry.second));
          Decoder d(reply.data);
          entry.first = d.U64();
          CHECK(d.Done());
          if (j % 4 == 0) {
            Request ranges{Op::ReadRanges};
            ranges.batch = {{"sample", RangeSpec(entry.first, length)},
                            {"absent", RangeSpec(0, 1)},
                            {"sample", RangeSpec(entry.first + 1, length - 1)}};
            auto result = Call(owner, ranges);
            CHECK(result.results.size() == 3);
            CHECK(result.results[0].data == entry.second && result.results[2].data == entry.second.substr(1));
            CHECK(result.results[1].status.code == KYTESTORE_NOT_FOUND);
            CHECK(result.results[0].entry.size == result.results[2].entry.size);
            if (!i) {
              bool progressed = false, queued = false;
              OK(owner.Maintain(&progressed, &queued));
            }
          }
        }
      });
    for (auto& thread : clients) thread.join();
  }
  Service next(c, disk);
  OK(next.Start(2, {}));
  std::sort(receipts.begin(), receipts.end());
  std::string expected;
  for (auto& [offset, bytes] : receipts) {
    CHECK(offset == expected.size());
    expected += bytes;
  }
  for (size_t pos = 0; pos < expected.size(); pos += kMaxRangeBytes)
    CHECK(Call(next, {Op::PRead, kRoot, "sample", pos, "", kMaxRangeBytes}).data ==
          expected.substr(pos, kMaxRangeBytes));
}
static void AppendReceipts() {
  for (uint64_t offset : {0, 42}) {
    for (auto status : {Error(KYTESTORE_UNAVAILABLE), Error(KYTESTORE_CONFLICT), Error(KYTESTORE_OUTCOME_UNKNOWN),
                        Error(KYTESTORE_IO_TIMEOUT), Status{KYTESTORE_UNAVAILABLE, {}, KYTESTORE_OUTCOME_UNKNOWN}}) {
      int calls = 0;
      auto s = AppendAt(offset, 16, [&](auto& result) {
        if (++calls == 1) return status;
        result = {offset, 16};
        return Status{};
      });
      bool retry = !offset && status.code == KYTESTORE_UNAVAILABLE && !status.cause_code;
      CHECK(calls == 1 + retry);
      CHECK(s.code == (retry ? KYTESTORE_OK : status.code));
    }
  }
  for (auto receipt : {kytestore::BlobAppendResult{1, 16}, kytestore::BlobAppendResult{0, 15}}) {
    int calls = 0;
    auto s = AppendAt(0, 16, [&](auto& result) {
      if (++calls == 1) return Error(KYTESTORE_UNAVAILABLE);
      result = receipt;
      return Status{};
    });
    CHECK(calls == 2 && s.code == KYTESTORE_OFFSET_MISMATCH);
  }
  int calls = 0;
  CHECK(AppendAt(0, 16, [&](auto&) {
          ++calls;
          return Error(KYTESTORE_UNAVAILABLE);
        }).code == KYTESTORE_UNAVAILABLE);
  CHECK(calls == 2);
}

static void FailedAppend() {
  for (auto code : {KYTESTORE_CONFLICT, KYTESTORE_CLOSED, KYTESTORE_IO_TIMEOUT, KYTESTORE_BUSY, KYTESTORE_UNAVAILABLE,
                    KYTESTORE_IO_ERROR, KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_DEADLINE_EXCEEDED}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    std::string original(kMaxFileBytes, 'a');
    auto inode = Call(service, File(Op::Create, original)).entries.at(0).inode;
    auto head = disk.active;
    disk.faults.append_error = Error(code);
    Call(service, File(Op::Write, "uncertain"), KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy() && disk.active != head);
    CHECK(Call(service, File(Op::Read)).data == original);
    CHECK(Call(service, File(Op::Lookup)).entries.at(0).inode == inode);
    Call(service, File(Op::Write, "next"));
    CHECK(Call(service, File(Op::Read)).data == "next");
  }
}

// Reproduce the CS outage observed with three replicas and four placements.
// The current writer has an ambiguous append, then the first replacement
// checkpoint exhausts its placement retries. Rebuild on a different segment.
static void LostReplicaDuringCommit() {
  for (auto cause : {KYTESTORE_IO_ERROR, KYTESTORE_UNAVAILABLE, KYTESTORE_DEADLINE_EXCEEDED}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    Call(service, File(Op::Create, "durable"));
    const auto active = disk.active;
    auto eof = disk.head->size();
    unsigned active_calls = 0, checkpoint_calls = 0;
    disk.faults.before_append = [&](SegmentId id, uint64_t offset) -> Status {
      if (id == active) {
        CHECK(offset == eof);
        ++active_calls;
        return {KYTESTORE_OUTCOME_UNKNOWN, {}, static_cast<kytestore_status_t>(cause)};
      }
      CHECK(!offset);
      return ++checkpoint_calls == 1 ? Error(KYTESTORE_UNAVAILABLE) : Status{};
    };
    Call(service, File(Op::Write, "tentative"), KYTESTORE_OUTCOME_UNKNOWN);
    // One failed page write followed by the page and head of the successful retry.
    CHECK(active_calls == 1 && checkpoint_calls == 3);
    CHECK(service.Healthy() && disk.active != active && disk.next == active.low + 3);
    disk.faults = {};
    CHECK(Call(service, File(Op::Read)).data == "durable");
    Call(service, File(Op::Write, "after"));
    service.Stop();
    Service next({}, disk);
    OK(next.Start(2, {}));
    CHECK(Call(next, File(Op::Read)).data == "after");
  }
}

// Under repeated bulk creation, the Blob writer can close independently
// of the named shard lease. No item in the failed group may leak through.
static void ClosedBatchWriter() {
  for (auto code : {KYTESTORE_CLOSED, KYTESTORE_CONFLICT, KYTESTORE_UNAVAILABLE}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    Request create{Op::Create}, update{Op::Write};
    for (unsigned i = 0; i < 16; ++i) {
      auto name = "file-" + std::to_string(i);
      create.batch.push_back({name, std::string(kMaxFileBytes, static_cast<char>(i))});
      update.batch.push_back({name, std::string(kMaxFileBytes, static_cast<char>(i + 16))});
    }
    disk.faults.append_error = Error(code);
    Call(service, create, KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy());
    for (const auto& file : create.batch) Call(service, {Op::Lookup, kRoot, file.name}, KYTESTORE_NOT_FOUND);
    const auto entries = Call(service, create).results;
    CHECK(entries.size() == create.batch.size());
    disk.faults.append_error = Error(code);
    Call(service, update, KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy() && disk.HeadConfirmed());
    for (size_t i = 0; i < entries.size(); ++i) {
      OK(entries[i].status);
      const auto& file = create.batch[i];
      CHECK(Call(service, {Op::Lookup, kRoot, file.name}).entries.at(0).inode == entries[i].entry.inode);
      CHECK(Call(service, {Op::Read, kRoot, file.name}).data == file.data);
    }
  }
}

// A lost Sync receipt followed by three unavailable Stats exhausts the
// reopen attempts before heartbeat expiry. Never create a new empty head.
static void MetaserverOutageBeforeRenewal() {
  Memory disk;
  Service service({}, disk);
  OK(service.Start(1, {}));
  Call(service, File(Op::Create, "before"));
  auto head = disk.active;
  unsigned attempts = 0;
  disk.faults.after_sync = [] { return Status{KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_UNAVAILABLE}; };
  disk.faults.unavailable_stats = 3;
  disk.faults.before_replay = [&] { ++attempts; };
  Call(service, File(Op::Write, "durable"), KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(attempts == 3 && !service.Healthy() && disk.Live());
  CHECK(disk.active == head && disk.next == head.low);
  Reject(service, File(Op::Read));
  Reject(service, File(Op::Write, "late"));
  disk.faults = {};
  Service next({}, disk);
  OK(next.Start(2, {}));
  CHECK(Call(next, File(Op::Read)).data == "durable");
}

// Fail once so the next checkpoint can complete under the same lease.
static void InterruptCommit(Memory& disk, bool durable) {
  if (durable) {
    disk.faults.after_sync = [lost = false]() mutable {
      return std::exchange(lost, true) ? Status{} : Error(KYTESTORE_OUTCOME_UNKNOWN);
    };
  } else {
    disk.faults.append_error = Error(KYTESTORE_IO_ERROR);
  }
}

static Request ReaderRequest(OpenToken h, Op op) {
  Request r{op, h.inode, "_"};
  r.direct = true;
  r.token = h.token;
  if (op == Op::PRead) r.limit = 3;
  return r;
}

// The first read-only open reserves sequence numbers. Interrupt either
// before append or after Sync and lose the reply to the entire reservation.
static void InterruptedReaderReservation() {
  for (bool durable : {false, true}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    const auto id = Call(service, File(Op::Create, "old")).entries.at(0).inode;
    const OpenToken tentative{id, kReadOnlyPin | (Sequence(id) + 1)};
    Request open{Op::OpenFile, kRoot, "sample", 0, {}, kOpenReader};
    InterruptCommit(disk, durable);
    // Call also checks that the failure reply contains no handle.
    Call(service, open, KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy());
    Call(service, ReaderRequest(tentative, Op::PRead), KYTESTORE_CLOSED);
    Call(service, ReaderRequest(tentative, Op::RenewFile), KYTESTORE_CLOSED);
    OpenToken retry;
    CHECK(DecodeHandle(Call(service, open).data, retry) && retry.inode == id);
    if (durable) CHECK(retry.token > tentative.token);
    CHECK(Call(service, ReaderRequest(retry, Op::PRead)).data == "old");
    Call(service, ReaderRequest(retry, Op::CloseFile));
  }
}

// Reject malformed release windows atomically. Forgetting independent
// volatile descriptions must leave every other grant and reader proof valid.
static void ReaderBatchCloseProof() {
  Memory disk;
  Service service({}, disk);
  OK(service.Start(1, {}));
  const auto id = Call(service, File(Op::Create, "old")).entries.at(0).inode;
  Request open{Op::OpenFile, kRoot, "sample", 0, {}, kOpenReader};
  OpenToken first, second, held;
  CHECK(DecodeHandle(Call(service, open).data, first));
  CHECK(DecodeHandle(Call(service, open).data, second));
  CHECK(DecodeHandle(Call(service, open).data, held));
  const auto before = Call(service, {Op::SyncTokens}).data;
  Request batch{Op::CloseFile, id};
  batch.direct = true;
  batch.batch = {{EncodeHandle(first)}, {EncodeHandle(second)}};
  auto invalid = batch;
  invalid.batch.back().name = EncodeHandle({id, kOrphanPin});
  std::string wire;
  CHECK(service.Handle(EncodeRequest(invalid), wire).code == KYTESTORE_INVALID_ARGUMENT);
  auto rows = Call(service, batch).results;
  CHECK(rows.size() == 2 && rows[0].status.ok() && rows[1].status.ok());
  rows = Call(service, batch).results;
  CHECK(rows.size() == 2 && rows[0].status.code == KYTESTORE_CLOSED && rows[1].status.code == KYTESTORE_CLOSED);
  CHECK(Call(service, {Op::SyncTokens}).data == before);
  CHECK(Call(service, ReaderRequest(held, Op::PRead)).data == "old");
  Call(service, ReaderRequest(held, Op::CloseFile));
}

// Dropping the last name and protecting its open inode share one WAL edit.
// In-place recovery discards the reader in both possible durable outcomes.
static void InterruptedReaderUnlink() {
  for (bool durable : {false, true}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    const auto id = Call(service, File(Op::Create, std::string(kMaxFileBytes, 'x'))).entries.at(0).inode;
    Request open{Op::OpenFile, kRoot, "sample", 0, {}, kOpenReader};
    OpenToken stale, fresh;
    CHECK(DecodeHandle(Call(service, open).data, stale) && stale.inode == id);
    const auto head = disk.active;
    const auto drop = File(Op::Unlink, RemovalGuard(id));
    InterruptCommit(disk, durable);
    Call(service, drop, KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy() && disk.active != head);
    Stats usage;
    CHECK(DecodeStats(Call(service, {Op::Stats}).data, usage));
    CHECK(usage.file_count == (durable ? 0u : 1u) && usage.data_live_bytes == kMaxFileBytes + kDataHeader);
    if (durable) {
      Call(service, File(Op::Lookup), KYTESTORE_NOT_FOUND);
      // The orphan marker can never stand in for an open description.
      for (auto op : {Op::PRead, Op::RenewFile, Op::CloseFile})
        Call(service, ReaderRequest({id, kOrphanPin}, op), KYTESTORE_CLOSED);
      Call(service, File(Op::Create, "new"));
      Call(service, drop, KYTESTORE_CONFLICT);
    }
    const auto entry = Call(service, File(Op::Lookup)).entries.at(0);
    CHECK(entry.nlink == 1 && (entry.inode != id) == durable);
    CHECK(DecodeHandle(Call(service, open).data, fresh) && fresh.inode == entry.inode && fresh.token != stale.token);
    // A delayed batch from the previous owner cannot close a fresh grant.
    Request delayed{Op::CloseFile, id};
    delayed.direct = true;
    delayed.batch = {{EncodeHandle(stale)}, {EncodeHandle(stale)}};
    auto rows = Call(service, delayed).results;
    CHECK(rows.size() == 2 && rows[0].status.code == KYTESTORE_CLOSED && rows[1].status.code == KYTESTORE_CLOSED);
    for (auto op : {Op::PRead, Op::RenewFile, Op::CloseFile}) Call(service, ReaderRequest(stale, op), KYTESTORE_CLOSED);
    CHECK(Call(service, ReaderRequest(fresh, Op::PRead)).data == (durable ? "new" : "xxx"));
    Call(service, ReaderRequest(fresh, Op::CloseFile));
  }
}

// Interrupt one local commit spanning two directories. Never disclose the
// tentative per-item replies, including the rejected conflicting name.
static void InterruptedFileMoves() {
  for (bool durable : {false, true}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    auto from = Call(service, {Op::Mkdir, kRoot, "from"}).entries.at(0).inode;
    auto to = Call(service, {Op::Mkdir, kRoot, "to"}).entries.at(0).inode;
    Call(service, {Op::Create, to, "taken", 0, "fixed"});
    Request create{Op::Create, from};
    create.batch = {{"a", "first"}, {"b", "second"}, {"c", "third"}};
    auto files = Call(service, create).results;
    Request move{Op::Rename, from, "", to};
    move.batch = {{"a", "x"}, {"b", "taken"}, {"c", "z"}};
    InterruptCommit(disk, durable);
    Call(service, move, KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy());
    service.Stop();
    disk.faults = {};
    Service next({}, disk);
    OK(next.Start(2, {}));
    for (size_t i : {0, 2}) {
      const auto& item = move.batch[i];
      auto file = Call(next, {Op::Lookup, durable ? to : from, durable ? item.data : item.name});
      CHECK(file.entries.at(0).inode == files.at(i).entry.inode);
      Call(next, {Op::Lookup, durable ? from : to, durable ? item.name : item.data}, KYTESTORE_NOT_FOUND);
    }
    CHECK(Call(next, {Op::Read, from, "b"}).data == "second");
    CHECK(Call(next, {Op::Read, to, "taken"}).data == "fixed");
  }
}

// A replacement edits both parent pages. After an ambiguous commit and restart,
// only the original pair or the fully moved tree is legal.
static void InterruptedDirectoryMove() {
  for (bool durable : {false, true}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    auto mkdir = [&](Inode parent, std::string name) {
      return Call(service, {Op::Mkdir, parent, std::move(name)}).entries.at(0).inode;
    };
    auto from = mkdir(kRoot, "from");
    auto to = mkdir(kRoot, "to");
    auto tree = mkdir(from, "tree");
    auto empty = mkdir(to, "target");
    Call(service, {Op::Create, tree, "file", 0, "payload"});
    InterruptCommit(disk, durable);
    Call(service, {Op::Replace, from, "tree", to, "target"}, KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy());
    service.Stop();
    disk.faults = {};
    Service next({}, disk);
    OK(next.Start(2, {}));
    auto old = Call(next, {Op::Lookup, from, "tree"}, durable ? KYTESTORE_NOT_FOUND : KYTESTORE_OK);
    if (!durable) CHECK(old.entries.at(0).inode == tree);
    auto target = Call(next, {Op::Lookup, to, "target"});
    CHECK(target.entries.at(0).inode == (durable ? tree : empty));
    CHECK(Call(next, {Op::Read, tree, "file"}).data == "payload");
    Call(next, {Op::Rename, kRoot, durable ? "to" : "from", tree, "cycle"}, KYTESTORE_INVALID_ARGUMENT);
  }
}

// Drive the SDK planner, dispatcher, wire codec and FIFO with a deterministic middle-slice failure.
// Both failures must look uncertain to the caller, even though only one persisted the second slice.
static void InterruptedIngest() {
  std::vector<FileInput> files;
  for (size_t i = 0; i < 2 * kCreateItems + 1; ++i)
    files.push_back({"item-" + std::to_string(i), std::string(32, static_cast<char>(i))});
  for (bool durable : {false, true}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    sdk::internal::Dispatcher batches(1);  // Pin the failure between the two successful commits.
    std::set<std::string> uncertain;
    unsigned sent = 0;
    std::vector<BatchResult> results;
    auto send = [&](uint16_t shard, Op op, const std::string& wire, Reply& reply) {
      CHECK(shard == 0 && op == Op::Create);
      if (++sent == 2) {
        Request req{Op::Create};
        CHECK(DecodeRequest(wire, req));
        for (const auto& file : req.batch) uncertain.insert(file.name);
        InterruptCommit(disk, durable);
      }
      std::string response;
      OK(service.Handle(wire, response));
      return DecodeReply(response, reply, kCreateItems);
    };
    CHECK(batches.Ingest(kRoot, 1, Sources(files), results, send).code == KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(sent == 3 && uncertain.size() == kCreateItems && results.size() == files.size());
    CHECK(service.Healthy());
    service.Stop();
    disk.faults = {};
    Service next({}, disk);
    OK(next.Start(2, {}));
    Request retry{Op::Create};
    for (size_t i = 0; i < files.size(); ++i) {
      const auto& file = files[i];
      const auto& result = results[i];
      bool unknown = uncertain.contains(file.name);
      if (unknown) {
        CHECK(result.status.code == KYTESTORE_OUTCOME_UNKNOWN && !result.entry.inode);
      } else {
        OK(result.status);
        CHECK(result.entry.name == file.name && result.entry.inode);
      }
      if (unknown && !durable) {
        Call(next, {Op::Read, kRoot, file.name}, KYTESTORE_NOT_FOUND);
        retry.batch.push_back(file);
      } else {
        CHECK(Call(next, {Op::Read, kRoot, file.name}).data == file.data);
      }
    }
    CHECK(retry.batch.size() == (durable ? 0 : kCreateItems));
    if (!retry.batch.empty()) {
      auto created = Call(next, retry);
      CHECK(created.results.size() == retry.batch.size());
      for (const auto& item : created.results) OK(item.status);
      for (const auto& file : retry.batch) CHECK(Call(next, {Op::Read, kRoot, file.name}).data == file.data);
    }
  }
}

static void DurableUnknownBatch() {
  // The packed data is published first. Only the second Sync can make the names visible.
  for (unsigned failed : {1u, 2u}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    auto before = disk.active;
    unsigned syncs = 0;
    disk.faults.after_sync = [&] {
      return ++syncs == failed ? Status{KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_IO_ERROR} : Status{};
    };
    Request batch{Op::Create};
    batch.batch = {{"a", "text"}, {"b", std::string(kMaxFileBytes, 'b')}, {"c", ""}};
    for (size_t i = batch.batch.size(); i < kCreateItems; ++i)
      batch.batch.push_back({"bulk-" + std::to_string(i), std::string(129, static_cast<char>(i))});
    Call(service, batch, KYTESTORE_OUTCOME_UNKNOWN);
    // A durable WAL also needs a page flush on replay. The replacement
    // head is the only Sync when the data barrier itself failed.
    CHECK(service.Healthy() && syncs == failed + (failed == 1 ? 1 : 2) && disk.active != before);
    if (failed == 1) {
      for (auto& item : batch.batch) Call(service, {Op::Lookup, kRoot, item.name}, KYTESTORE_NOT_FOUND);
      CHECK(disk.objects.size() == 2 && !disk.objects.contains(disk.data_ids.front()));
      auto retry = Call(service, batch);
      for (auto& item : retry.results) OK(item.status);
    }
    auto published = syncs;
    auto conflicts = Call(service, batch);
    CHECK(conflicts.results.size() == kCreateItems && syncs == published);
    for (const auto& r : conflicts.results) CHECK(r.status.code == KYTESTORE_ALREADY_EXISTS);
    for (const auto& item : batch.batch) CHECK(Call(service, {Op::Read, kRoot, item.name}).data == item.data);
    Call(service, {Op::Unlink, kRoot, "b"});
    service.Stop();
    Reject(service, {Op::Read, kRoot, "b"});
    Service reopened({}, disk);
    OK(reopened.Start(2, {}));
    Call(reopened, {Op::Lookup, kRoot, "b"}, KYTESTORE_NOT_FOUND);
    CHECK(Call(reopened, {Op::Read, kRoot, "a"}).data == "text");
  }
}
static void WriteBatchRecovery() {
  for (bool durable : {false, true}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    OpenToken handle;
    Call(service, {Op::Create, kRoot, "batch", 0, "before"});
    CHECK(DecodeHandle(Call(service, {Op::OpenFile, kRoot, "batch"}).data, handle));
    Request r{Op::PWrite, handle.inode, "_"};
    r.direct = true;
    r.token = handle.token;
    r.batch = {{WriteOffset(1), "ooo"}, {WriteOffset(2), "xy"}};
    disk.faults.fail_sync = !durable;
    disk.faults.lose_sync = durable;
    disk.faults.before_replay = [&] {
      disk.faults.fail_sync = false;
      disk.faults.lose_sync = false;
    };
    Call(service, r, KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy());
    CHECK(Call(service, {Op::Read, kRoot, "batch"}).data == (durable ? "boxyre" : "before"));

    const std::string block(kMaxFileBytes, 'Y');
    r.batch = {{WriteOffset(0), block}, {WriteOffset(kMaxFileBytes), block}};
    Call(service, r);
    r.batch = {{WriteOffset(kMaxFileBytes - 1), "ABCD"}, {WriteOffset(kMaxFileBytes), "xy"}};
    Call(service, r);
    service.Stop();
    Service replay({}, disk);
    OK(replay.Start(1, {}));
    CHECK(Call(replay, {Op::PRead, kRoot, "batch", kMaxFileBytes - 2, {}, 6}).data == "YAxyDY");
    Call(replay, {Op::Unlink, kRoot, "batch"});
    Call(replay, r);
    auto close = r;
    close.batch.clear();
    close.op = Op::CloseFile;
    Call(replay, close);
    Call(replay, r, KYTESTORE_CLOSED);
  }
}

// A lost commit reply does not authorize an exclusive opener to truncate
// the file on retry. A rejected commit must leave the previous bytes intact.
static void UncertainOpen() {
  for (bool durable : {false, true}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    Request exclusive{Op::OpenFile, kRoot, "created"};
    exclusive.limit = kOpenCreate | kOpenExclusive | kOpenTruncate;
    disk.faults.fail_sync = !durable;
    disk.faults.lose_sync = durable;
    disk.faults.before_replay = [&] {
      disk.faults.fail_sync = false;
      disk.faults.lose_sync = false;
    };
    Call(service, exclusive, KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy());
    if (durable) {
      Call(service, {Op::Write, kRoot, "created", 0, "after"});
      Call(service, exclusive, KYTESTORE_ALREADY_EXISTS);
      CHECK(Call(service, {Op::Read, kRoot, "created"}).data == "after");
    } else {
      Call(service, {Op::Lookup, kRoot, "created"}, KYTESTORE_NOT_FOUND);
      OpenToken granted;
      CHECK(DecodeHandle(Call(service, exclusive).data, granted));
      Call(service, {Op::Write, kRoot, "created", 0, "before"});
      disk.faults.fail_sync = true;
      exclusive.limit = kOpenTruncate;
      Call(service, exclusive, KYTESTORE_OUTCOME_UNKNOWN);
      CHECK(Call(service, {Op::Read, kRoot, "created"}).data == "before");
    }
  }
}

// Commit may durably grant or release a writer even if the reply is lost.
// Rebuilding the owner must reproduce exactly the committed admission state.
static void UncertainWriter() {
  for (bool closing : {false, true}) {
    for (bool durable : {false, true}) {
      Memory disk;
      Service service({}, disk);
      OK(service.Start(1, {}));
      Call(service, {Op::Create, kRoot, "file", 0, "original"});
      Request request{Op::OpenFile, kRoot, "file", 0, {}, kOpenSingleWriter};
      if (closing) {
        OpenToken writer;
        CHECK(DecodeHandle(Call(service, request).data, writer));
        request = {Op::CloseFile, writer.inode, "_"};
        request.direct = true;
        request.token = writer.token;
      }
      disk.faults.fail_sync = !durable;
      disk.faults.lose_sync = durable;
      disk.faults.before_replay = [&] {
        disk.faults.fail_sync = false;
        disk.faults.lose_sync = false;
      };
      Call(service, request, KYTESTORE_OUTCOME_UNKNOWN);
      CHECK(service.Healthy());
      const bool held = closing != durable;
      Call(service, {Op::Append, kRoot, "file", 0, "!"}, held ? KYTESTORE_BUSY : KYTESTORE_OK);
      CHECK(Call(service, {Op::Read, kRoot, "file"}).data == (held ? "original" : "original!"));
      Call(service, {Op::OpenFile, kRoot, "file", 0, {}, kOpenSingleWriter}, held ? KYTESTORE_BUSY : KYTESTORE_OK);
    }
  }
}

// Allow either FIFO order. A write acknowledged before recovery must survive,
// while a later request using the old lease cannot edit the successor's file.
static void RecoveryRace() {
  Memory disk;
  Service service({}, disk);
  OK(service.Start(1, {}));
  Call(service, File(Op::Create, "old"));
  auto open = [&] {
    OpenToken token;
    Request request = File(Op::OpenFile);
    request.limit = kOpenSingleWriter;
    CHECK(DecodeHandle(Call(service, request).data, token));
    return token;
  };
  auto by_handle = [](OpenToken h, Op op, std::string bytes = {}) {
    Request request{op, h.inode, "_", 0, std::move(bytes)};
    request.direct = true;
    request.token = h.token;
    return request;
  };
  for (int round = 0; round < 32; ++round) {
    auto first = open();
    WriterLease lease;
    CHECK(DecodeWriterLease(Call(service, File(Op::GetWriterLease)).data, 1, lease));
    Request recover = File(Op::RecoverLease, EncodeGrant(lease.grant));
    recover.destination = lease.inode;
    std::barrier gate(3);
    auto contend = [&](Request request) {
      std::string wire;
      Reply reply;
      gate.arrive_and_wait();
      OK(service.Handle(EncodeRequest(request), wire));
      auto s = DecodeReply(wire, reply);
      CHECK(s.ok() || s.code == KYTESTORE_CLOSED);
      return s.ok();
    };
    auto write = std::async(std::launch::async, contend, by_handle(first, Op::PWrite, "new"));
    auto renew = std::async(std::launch::async, contend, by_handle(first, Op::RenewFile));
    gate.arrive_and_wait();
    Call(service, recover);
    auto next = open();
    renew.get();
    CHECK(Call(service, File(Op::Read)).data == (write.get() ? "new" : "old"));
    Call(service, recover, KYTESTORE_CONFLICT);
    Call(service, by_handle(first, Op::RenewFile), KYTESTORE_CLOSED);
    Call(service, by_handle(next, Op::PWrite, "old"));
    Call(service, by_handle(next, Op::CloseFile));
  }
}

// Exercise the path-only retry policy against both possible durable outcomes
// of a failed commit. Reopening the path must never silently select a new grant.
static void UncertainRecovery() {
  for (bool durable : {false, true}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    Call(service, {Op::Create, kRoot, "file", 0, "original"});
    Request open{Op::OpenFile, kRoot, "file", 0, {}, kOpenSingleWriter};
    OpenToken first;
    CHECK(DecodeHandle(Call(service, open).data, first));
    unsigned queries = 0;
    sdk::internal::RecoveryAttempts attempts;
    auto inspect = [&](WriterLease& lease) {
      ++queries;
      CHECK(DecodeWriterLease(Call(service, {Op::GetWriterLease, kRoot, "file"}).data, 1, lease));
      return Status{};
    };
    auto run = [&](kytestore_status_t code) {
      return attempts.Run("/file", inspect, [&](const WriterLease& lease) {
        Call(service, {Op::RecoverLease, kRoot, "file", lease.inode, EncodeGrant(lease.grant)}, code);
        return Error(code);
      });
    };
    disk.faults.fail_sync = !durable;
    disk.faults.lose_sync = durable;
    disk.faults.before_replay = [&] {
      disk.faults.fail_sync = false;
      disk.faults.lose_sync = false;
    };
    CHECK(run(KYTESTORE_OUTCOME_UNKNOWN).code == KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy());
    // A transport error between attempts must not clear the pinned writer.
    CHECK(attempts.Run("/file", inspect, [](auto) { return Error(KYTESTORE_UNAVAILABLE); }).code ==
          KYTESTORE_UNAVAILABLE);
    if (durable) {
      Call(service, open);
      CHECK(run(KYTESTORE_CONFLICT).code == KYTESTORE_CONFLICT);
    } else {
      Call(service, open, KYTESTORE_BUSY);
      OK(run(KYTESTORE_OK));
      Call(service, open);
    }
    CHECK(queries == 1);
    Call(service, {Op::Append, kRoot, "file", 0, "!"}, KYTESTORE_BUSY);
    Request renew{Op::RenewFile, first.inode, "_"};
    renew.direct = true;
    renew.token = first.token;
    Call(service, renew, KYTESTORE_CLOSED);
    CHECK(Call(service, {Op::Read, kRoot, "file"}).data == "original");
    // A new explicit decision can target the successor. Already closed needs no second call.
    OK(run(KYTESTORE_OK));
    OK(run(KYTESTORE_OK));
    CHECK(queries == 3);
  }
}

static void UncertainReplacement() {
  // A name switch and the previous inode's link count must recover together.
  // The client cannot distinguish these two outcomes from the lost reply.
  for (bool durable : {false, true}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    auto old = Call(service, File(Op::Create, "value")).entries.front().inode;
    Call(service, {Op::Link, kRoot, "sample", kRoot, "alias"});
    disk.faults.fail_sync = !durable;
    disk.faults.lose_sync = durable;
    disk.faults.before_replay = [&] {
      disk.faults.fail_sync = false;
      disk.faults.lose_sync = false;
    };
    Call(service, {Op::OpenFile, kRoot, "sample", 0, {}, kOpenCreate | kOpenReplace}, KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy());
    service.Stop();
    Service recovered({}, disk);
    OK(recovered.Start(2, {}));
    auto current = Call(recovered, File(Op::Lookup)).entries.front();
    auto alias = Call(recovered, {Op::Lookup, kRoot, "alias"}).entries.front();
    CHECK((current.inode != old) == durable && alias.inode == old);
    CHECK(alias.nlink == (durable ? 1u : 2u));
    CHECK(Call(recovered, File(Op::Read)).data == (durable ? "" : "value"));
    CHECK(Call(recovered, {Op::Read, kRoot, "alias"}).data == "value");
    // The coordinator must not turn a stale conditional unlink into a
    // successful unconditional one, even when both names are local.
    Request stale{Op::Unlink, kRoot, "sample", 0, RemovalGuard(current.inode + 65536)};
    Call(recovered, {Op::Coordinate, kRoot, "", 0, EncodeRequest(stale)}, KYTESTORE_CONFLICT);
    CHECK(Call(recovered, File(Op::Lookup)).entries.front().inode == current.inode);
    stale.data = RemovalGuard(current.inode);
    Call(recovered, {Op::Coordinate, kRoot, "", 0, EncodeRequest(stale)});
    Call(recovered, File(Op::Lookup), KYTESTORE_NOT_FOUND);
    CHECK(Call(recovered, {Op::Read, kRoot, "alias"}).data == "value");
  }
}

static void SyncFailureAndLeaseLoss() {
  for (bool expire : {false, true}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    Call(service, File(Op::Create, "before"));
    const auto previous = disk.active;
    disk.faults.fail_sync = true;
    disk.faults.before_replay = [&] {
      disk.faults.fail_sync = false;
      disk.live = !expire;
    };
    Call(service, File(Op::Write, "unconfirmed"), KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy() == !expire);
    if (expire) {
      CHECK(disk.active == previous);
      Reject(service, File(Op::Read));
    } else {
      CHECK(disk.active != previous);
      CHECK(Call(service, File(Op::Read)).data == "before");
    }
  }
}

// Fail a real append at the Data Blob, WAL and replacement checkpoint
// boundaries. Only remove the simulated capacity limit after a cold stop.
static void ExhaustStorage() {
  enum class Cut { Data, Wal, Checkpoint };
  for (auto cut : {Cut::Data, Cut::Wal, Cut::Checkpoint}) {
    Memory disk;
    Config config;
    config.verify_on_open = true;
    const std::string saved(kMaxFileBytes, 'a'), update(kMaxFileBytes, 'b');
    SegmentId head;
    uint64_t size = 0;
    bool full = false;
    {
      Service first(config, disk);
      OK(first.Start(1, {}));
      Call(first, File(Op::Create, saved));
      head = disk.active;
      size = disk.head->size();
      disk.faults.before_append = [&](SegmentId id, uint64_t) {
        const bool data = std::find(disk.data_ids.begin(), disk.data_ids.end(), id) != disk.data_ids.end();
        if ((cut == Cut::Data && data) || (cut == Cut::Wal && id == head) ||
            (cut == Cut::Checkpoint && !data && id != head)) {
          full = true;
          return Error(KYTESTORE_NO_SPACE);
        }
        return Status{};
      };
      if (cut != Cut::Checkpoint) {
        std::string bytes;
        OK(first.Handle(EncodeRequest(File(Op::Write, update)), bytes, false));
        Reply failed;
        const auto s = DecodeReply(bytes, failed);
        CHECK(s.code == KYTESTORE_OUTCOME_UNKNOWN || s.code == KYTESTORE_NO_SPACE);
        if (first.Healthy())
          CHECK(Call(first, File(Op::Read)).data == saved);
        else
          Reject(first, File(Op::Read));
      }
    }
    if (cut == Cut::Checkpoint) {
      Service blocked(config, disk);
      CHECK(blocked.Start(2, {}).code == KYTESTORE_NO_SPACE && !blocked.Healthy());
    }
    CHECK(full && disk.active == head && disk.head->size() == size);
    disk.faults.before_append = {};
    {
      Service recovered(config, disk);
      OK(recovered.Start(3, {}));
      CHECK(Call(recovered, File(Op::Read)).data == saved);
      Call(recovered, File(Op::Write, update));
    }
    Service final(config, disk);
    OK(final.Start(4, {}));
    CHECK(Call(final, File(Op::Read)).data == update);
  }
}

static void FatalErrors() {
  for (auto status : {Error(KYTESTORE_CORRUPTION), Error(KYTESTORE_CRC_FAILED), Error(KYTESTORE_OFFSET_MISMATCH),
                      Error(KYTESTORE_INTERNAL), Error(KYTESTORE_NO_SPACE),
                      Status{KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_CRC_FAILED}}) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    auto head = disk.active;
    disk.faults.append_error = status;
    Call(service, File(Op::Create), KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(!service.Healthy() && disk.active == head);
    Reject(service, File(Op::Lookup));
  }
  Memory disk;
  Service service({}, disk);
  OK(service.Start(1, {}));
  Call(service, File(Op::Create, "original"));
  auto head = disk.active;
  disk.faults.after_sync = [&] {
    disk.live = false;
    return Status{};
  };
  Call(service, File(Op::Write, "late"), KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(!service.Healthy() && disk.active == head);
  Reject(service, File(Op::Read));
}

static void UncertainPublish() {
  for (bool lost : {false, true}) {
    Memory disk;
    Config config;
    config.capacity = 32768;
    Service service(config, disk);
    OK(service.Start(1, {}));
    Call(service, File(Op::Create, "initial"));
    disk.faults.fail_publish = !lost;
    disk.faults.lose_reply = lost;
    auto head = disk.active;
    std::string committed = "initial", attempted;
    for (int i = 0; i < 512 && service.Healthy(); ++i) {
      attempted.assign(kMaxFileBytes, static_cast<char>('A' + i));
      std::string wire;
      OK(service.Handle(EncodeRequest(File(Op::Write, attempted)), wire));
      Reply reply;
      auto s = DecodeReply(wire, reply);
      if (s.ok())
        committed = attempted;
      else
        CHECK(s.code == KYTESTORE_OUTCOME_UNKNOWN && !service.Healthy());
    }
    CHECK(!service.Healthy() && !disk.HeadConfirmed());
    CHECK((disk.active != head) == lost);
    Reject(service, File(Op::Read));
    disk.faults = {};
    Service next(config, disk);
    OK(next.Start(2, {}));
    // This is a pre-commit checkpoint. Even a successful head switch
    // cannot contain the next WAL record.
    CHECK(Call(next, File(Op::Read)).data == committed);
  }
}

static void BoundedReopen() {
  Memory disk;
  Service service({}, disk);
  OK(service.Start(1, {}));
  Call(service, File(Op::Create, "ack"));
  for (int i = 1; i <= 4; ++i) {
    disk.faults.append_error = Error(KYTESTORE_CLOSED);
    Call(service, File(Op::Unlink), KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy() == (i < 4));
    if (service.Healthy()) CHECK(Call(service, File(Op::Read)).data == "ack");
  }
  CHECK(disk.next == 6);  // Initial page + head, one replay page and three new heads.
  Reject(service, File(Op::Read));
}

static void ReopenFailure() {
  for (unsigned fault = 0; fault < 3; ++fault) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    Call(service, File(Op::Create, "preserved"));
    auto head = disk.active;
    disk.faults.append_error = Error(KYTESTORE_CLOSED);
    if (!fault) disk.faults.lose_reply = true;
    if (fault == 1) disk.faults.missing = true;
    if (fault == 2) disk.faults.damaged = disk.head.get();
    Call(service, File(Op::Unlink), KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(!service.Healthy());
    CHECK((disk.active != head) == (fault == 0));
    CHECK(disk.next == head.low + (fault == 0 ? 2 : 0));
    Reject(service, File(Op::Read));
  }
}

static void RejectRollback() {
  for (int fault = 0; fault < 3; ++fault) {
    Memory disk;
    Service service({}, disk);
    OK(service.Start(1, {}));
    Call(service, File(Op::Create, "v1"));
    auto valid_checkpoint = *disk.head;
    Call(service, File(Op::Write, "v2"));
    disk.faults.append_error = Error(KYTESTORE_CLOSED);
    disk.faults.before_replay = [&] {
      if (fault == 0) *disk.head = valid_checkpoint;
      if (fault == 1) disk.head.reset();
      if (fault == 2) ++disk.active.low;
    };
    Call(service, File(Op::Unlink), KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(!service.Healthy() && disk.next == 2);
    Reject(service, File(Op::Read));
  }
}

// Race identical names through the real FIFO and wire codec. Exactly one creator
// and remover win each round. A duplicated read within one RPC must see a single
// whole value, even when the competing writers replace external file contents.
static void ContendedFile() {
  constexpr size_t workers = 8;
  Memory disk;
  Config c;
  c.capacity = 128 * 1024;
  c.cache_pages = 2;
  c.segments = 3;
  Service service(c, disk);
  OK(service.Start(1, {}));
  std::array<std::thread, workers> threads;
  // Keep publication of the test observations explicit even with an
  // uninstrumented libc++ barrier. The barrier still defines each round.
  std::array<std::atomic<kytestore_status_t>, workers> codes{};
  std::barrier gate(workers);
  std::atomic<Inode> inode = 0;
  for (size_t t = 0; t < workers; ++t) {
    threads[t] = std::thread([&, t] {
      for (unsigned epoch = 0; epoch < 24; ++epoch) {
        auto value = [&](size_t source) {
          auto contents = std::string(kMaxFileBytes, static_cast<char>(source));
          contents.front() = static_cast<char>(epoch);
          return contents;
        };
        auto compete = [&](const Request& request, kytestore_status_t loser) {
          gate.arrive_and_wait();
          std::string wire;
          OK(service.Handle(EncodeRequest(request), wire));
          Reply reply;
          codes[t] = DecodeReply(wire, reply).code;
          CHECK(!codes[t] || codes[t] == loser);
          gate.arrive_and_wait();
          if (t == 0) CHECK(std::count(codes.begin(), codes.end(), KYTESTORE_OK) == 1);
        };
        compete(File(Op::Create, value(t)), KYTESTORE_ALREADY_EXISTS);
        if (t == 0) {
          auto next = Call(service, File(Op::Lookup)).entries.at(0).inode;
          CHECK(next > inode);
          inode = next;
          auto winner = std::find(codes.begin(), codes.end(), KYTESTORE_OK) - codes.begin();
          CHECK(Call(service, File(Op::Read)).data == value(winner));
        }
        gate.arrive_and_wait();
        if (t < workers / 2) {
          Call(service, File(Op::Write, value(t)));
        } else {
          Request read{Op::Read};
          read.batch = {{"sample"}, {"sample"}};
          auto result = Call(service, read).results;
          CHECK(result.size() == 2);
          for (auto& item : result) {
            OK(item.status);
            CHECK(item.entry.inode == inode && item.data.size() == kMaxFileBytes);
            auto source = static_cast<unsigned char>(item.data.back());
            CHECK(source < workers && item.data == value(source));
          }
          CHECK(result.front().data == result.back().data);
        }
        compete(File(Op::Unlink), KYTESTORE_NOT_FOUND);
        if (!t) Call(service, File(Op::Lookup), KYTESTORE_NOT_FOUND);
      }
    });
  }
  for (auto& thread : threads) thread.join();
  service.Stop();
  Service reopened(c, disk);
  OK(reopened.Start(2, {}));
  Call(reopened, File(Op::Lookup), KYTESTORE_NOT_FOUND);
}

// A peer can bypass the SDK. Check placement before asking a remote home to
// confirm either parent, even if a valid item precedes a cross-shard move.
static void RejectBeforeConfirmation() {
  Memory disk;
  Config c;
  c.options.shard_count = 2;
  Service service(c, disk);
  unsigned calls = 0;
  OK(service.Start(1, [&](Inode) {
    ++calls;
    return Error(KYTESTORE_UNAVAILABLE);
  }));
  const auto anchor = kStriped | (Inode{1} << 16) | 1;
  std::string here = "here", there = "there";
  while (Route(anchor, here, 2) != 0) here += "x";
  while (Route(anchor, there, 2) != 1) there += "x";
  const auto before = disk.head->size();
  std::string response;
  Request single{Op::Replace, kRoot, here, anchor, there};
  CHECK(service.Handle(EncodeRequest(single), response).code == KYTESTORE_UNSUPPORTED);
  Request batch{Op::Rename, anchor, "", kRoot};
  batch.batch = {{here, here}, {here, there}};
  CHECK(service.Handle(EncodeRequest(batch), response).code == KYTESTORE_UNSUPPORTED);
  CHECK(calls == 0 && response.empty() && disk.head->size() == before);
  single.data = here;
  CHECK(service.Handle(EncodeRequest(single), response).code == KYTESTORE_UNAVAILABLE);
  CHECK(calls == 1 && response.empty() && disk.head->size() == before);
}

static void RetryBeforeDispatch() {
  Memory disk;
  Config c;
  c.options.shard_count = 2;
  Service service(c, disk);
  const Inode anchor = kStriped | (Inode{1} << 16) | 1;
  std::string name = "other";
  while (Route(anchor, name, 2)) name += "x";
  unsigned confirmations = 0;
  OK(service.Start(1, [&](Inode id) {
    CHECK(id == anchor);
    // The first-use remote confirmation remains unavailable beyond 315 ms.
    return ++confirmations <= 7 ? Error(KYTESTORE_UNAVAILABLE) : Status{};
  }));
  unsigned lookups = 0, delays = 0;
  auto resolve = [&](uint64_t& owner) {
    owner = ++lookups;
    return lookups == 1 ? Error(KYTESTORE_UNAVAILABLE) : Status{};
  };
  auto input = EncodeRequest({Op::Create, anchor, name, 0, "value"});
  std::string reply;
  auto send = [&](uint64_t owner) {
    CHECK(owner == lookups && reply.empty());
    return service.Handle(input, reply);
  };
  auto pause = [&](auto) { ++delays; };
  OK(sdk::internal::Dispatch(resolve, send, pause));
  Reply decoded;
  OK(DecodeReply(reply, decoded));
  CHECK(lookups == 9 && confirmations == 8 && delays == 8);
  CHECK(Call(service, {Op::Read, anchor, name}).data == "value");

  // A successfully delivered application error is never a transport retry.
  reply.clear();
  OK(sdk::internal::Dispatch(resolve, send, pause));
  CHECK(DecodeReply(reply, decoded).code == KYTESTORE_ALREADY_EXISTS && delays == 8);
  auto ready = [](uint64_t& id) {
    id = 1;
    return Status{};
  };
  for (auto code : {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_DEADLINE_EXCEEDED, KYTESTORE_BUSY, KYTESTORE_CLOSED}) {
    int calls = 0;
    auto status = sdk::internal::Dispatch(
        ready,
        [&](uint64_t) {
          ++calls;
          return Error(code);
        },
        pause);
    CHECK(status.code == code && calls == 1 && delays == 8);
  }
  // A prior async dispatch already spent attempt one. Retrying a known
  // vacancy stops at once, and all other retries share the original bound.
  for (bool asynchronous : {false, true}) {
    unsigned attempts = asynchronous ? 1 : 0, waited = 0;
    auto s = sdk::internal::Dispatch(
        ready,
        [&](uint64_t) {
          ++attempts;
          return Error(KYTESTORE_UNAVAILABLE);
        },
        [&](auto delay) { waited += delay.count(); }, asynchronous);
    CHECK(s.code == KYTESTORE_UNAVAILABLE && attempts == 12 && waited == 1515);
  }
  for (auto code : {KYTESTORE_NOT_FOUND, KYTESTORE_UNAVAILABLE}) {
    auto missing = [code](uint64_t&) { return Error(code); };
    unsigned waited = 0;
    auto status = sdk::internal::Dispatch(
        missing,
        [](uint64_t) {
          CHECK(false);
          return Status{};
        },
        [&](auto ms) { waited += ms.count(); });
    CHECK(status.code == KYTESTORE_UNAVAILABLE);
    CHECK(waited == (code == KYTESTORE_NOT_FOUND ? 0u : 1515u));
  }
}
static void ConcurrentAdmission() {
  Memory disk;
  Config c;
  c.options.shard_count = 2;
  Service service(c, disk);
  const Inode anchor = kStriped | (Inode{1} << 16) | 1;
  std::promise<void> confirming, respond, detached, resume;
  unsigned confirmations = 0;
  OK(service.Start(1, [&](Inode id) {
    CHECK(id == anchor);
    if (++confirmations == 1) {
      confirming.set_value();
      respond.get_future().wait();
    }
    return Status{};
  }));
  std::string local = "here", remote = "there";
  while (Route(kRoot, local, 2)) local += "x";
  while (Route(anchor, remote, 2)) remote += "x";
  Request read{Op::Read, kRoot, local};
  Request cross{Op::Lookup, anchor, remote};
  Call(service, {Op::Create, kRoot, local, 0, "before"});
  std::thread pending([&] { Reject(service, cross); });
  confirming.get_future().wait();
  Reject(service, cross);  // Another cold anchor cannot consume the last worker waiting for the gate.
  disk.faults.append_error = Error(KYTESTORE_CLOSED);
  disk.faults.before_replay = [&] {
    detached.set_value();
    resume.get_future().wait();
  };
  std::thread writer([&] { Call(service, {Op::Write, kRoot, local, 0, "after"}, KYTESTORE_OUTCOME_UNKNOWN); });
  detached.get_future().wait();
  respond.set_value();
  pending.join();  // The reply from the old directory cannot touch the detached index.
  Reject(service, read);
  Reject(service, cross);
  resume.set_value();
  writer.join();
  CHECK(service.Healthy());
  CHECK(Call(service, read).data == "before");
  Call(service, cross, KYTESTORE_NOT_FOUND);
  Call(service, cross, KYTESTORE_NOT_FOUND);
  CHECK(confirmations == 2);
}
// A bounded owner window must prove every change since the requested offset,
// including when the oldest retained group is only partially represented.
static void ReaderWindow() {
  ReaderHistory history;
  ReaderProof proof{0, 1, 2, 100};
  history.Reset(proof);
  auto initial = history.Reply();
  CHECK(initial.size() == kReaderProofBytes);
  auto commit = [&](std::span<const Inode> files) {
    ++proof.end;
    history.Commit(proof, files);
  };
  const Inode a = 1ULL << 16, b = 257ULL << 16;
  for (int i = 0; i < 4096; ++i) commit({i % 2 ? &a : &b, 1});
  auto delta = history.Reply(initial);
  uint64_t base = 0;
  ChangedInodes files;
  CHECK(proof.Changes(std::string_view(delta).substr(kReaderProofBytes), base, files));
  CHECK(base == 100 && files.Files().size() == 2);
  CHECK(history.Reply(proof.end).size() == kReaderProofBytes);
  // A legacy negotiation may never interpret a change list as a whole proof.
  Reply reply, decoded;
  reply.data = delta;
  auto encoded = EncodeReply(reply, KYTESTORE_OK);
  CHECK(!DecodeReply(encoded, decoded, 0, false, false, kRenewReader).ok());
  OK(DecodeReply(encoded, decoded, 0, false, false, kRenewChanges));
  CHECK(decoded.data == delta);
  for (size_t cut = 1; cut < delta.size() - kReaderProofBytes; ++cut) {
    reply.data = delta.substr(0, delta.size() - cut);
    Reply invalid;
    CHECK(!DecodeReply(EncodeReply(reply, KYTESTORE_OK), invalid, 0, false, false, kRenewChanges).ok());
  }
  history.Reset(proof);
  auto prior = history.Reply();
  ChangedInodes limit;
  for (size_t i = 1; i <= ChangedInodes::kLimit; ++i) limit.Add(i << 16);
  commit(limit.Files());
  CHECK(history.Reply(prior).size() == ReaderProof::kMaxBytes);
  auto covered = history.Reply();
  commit({&b, 1});
  CHECK(history.Reply(prior) == history.Reply());
  CHECK(history.Reply(covered).size() > kReaderProofBytes);
  limit.Add(b);
  CHECK(limit.Files().empty());
  commit(limit.Files());
  CHECK(history.Reply(covered) == history.Reply());
  auto head = history.Reply();
  ++proof.low;
  commit({&a, 1});
  CHECK(history.Reply(head) == history.Reply());

  // Cross-check exact deltas against a reference set over evictions and repeated updates.
  std::mt19937 rng(1729);
  std::vector<Inode> log;
  const auto start = proof.end;
  for (size_t i = 0; i < 1500; ++i) {
    auto id = Inode(1 + rng() % 220) << 16;
    log.push_back(id);
    auto prior_file = history.FileRevision(id);
    commit({&id, 1});
    CHECK(history.FileRevision(id) != prior_file);
    auto length = 1 + rng() % std::min<size_t>(log.size(), 300);
    std::set<Inode> expected(log.end() - length, log.end());
    auto frame = history.Reply(start + log.size() - length);
    if (expected.size() > ChangedInodes::kLimit) {
      CHECK(frame.size() == kReaderProofBytes);
    } else {
      ChangedInodes actual;
      CHECK(proof.Changes(std::string_view(frame).substr(kReaderProofBytes), base, actual));
      CHECK(base + length == proof.end);
      CHECK(std::set<Inode>(actual.Files().begin(), actual.Files().end()) == expected);
    }
  }
}

static void ReopenRevision() {
  const uint32_t flags = kOpenReader | kOpenRevision;
  for (bool direct : {false, true}) {
    CHECK(ValidOpenFlags(flags, direct));
    for (auto bad : {kOpenRevision, flags | kOpenReplace, flags | kOpenCreate, flags | kOpenSingleWriter,
                     flags | kOpenAtEnd, flags | kOpenTruncate})
      CHECK(!ValidOpenFlags(bad, direct));
  }
  // No missed invalidation over a partially evicted group, a history
  // overflow, or a new owner whose confirmed byte offset happens to match.
  ReaderHistory history;
  const Inode a = 1ull << 16, b = 2ull << 16;
  history.Reset({0, 1, 2, 1});
  auto first = history.FileRevision(a);
  history.Commit({0, 1, 2, 2}, {&b, 1});
  CHECK(first == history.FileRevision(a));
  for (uint64_t j = 1; j < ChangedInodes::kLimit + 4; ++j) {
    Inode id = j << 16;
    history.Commit({0, 1, 2, 2 + j}, {&id, 1});
    CHECK(first != history.FileRevision(a));
  }
  auto before = history.FileRevision(a);
  history.Commit({0, 1, 2, 500}, {});
  CHECK(before != history.FileRevision(a));
  before = history.FileRevision(a);
  history.Reset({0, 1, 3, 500});
  CHECK(before != history.FileRevision(a));

  Memory disk;
  Service owner({}, disk);
  OK(owner.Start(1, {}));
  Call(owner, {Op::Create, kRoot, "a", 0, "old"});
  Call(owner, {Op::Create, kRoot, "b", 0, "old"});
  auto open = [&](Service& service) {
    auto data = Call(service, {Op::OpenFile, kRoot, "a", 0, {}, flags}).data;
    ReaderProof proof;
    OpenToken h;
    CHECK(data.size() == 16 + kReaderProofBytes);
    CHECK(proof.Decode(std::string_view(data).substr(16)));
    CHECK(DecodeHandle(std::string_view(data).substr(0, 16), h));
    CHECK((h.token & kReadOnlyPin) && proof.shard == static_cast<uint16_t>(h.inode));
    OpenToken result;
    ReaderProof stamp;
    auto decode = [&](std::string_view raw) { return DecodeOpenReply(raw, 2, flags, result, nullptr, &stamp); };
    for (size_t i = 0; i < data.size(); ++i) CHECK(!decode(std::string_view(data).substr(0, i)));
    CHECK(!decode(data + "x"));
    CHECK(!decode(EncodeHandle({h.inode, 1}) + data.substr(16)));
    CHECK(!decode(EncodeHandle({h.inode ^ 1, h.token}) + data.substr(16)));
    CHECK(!decode(data.substr(0, 16) + std::string(kReaderProofBytes, 0)));
    CHECK(!DecodeOpenReply(data, 2, kOpenReader, result));
    CHECK(!result.inode && !stamp.end);
    CHECK(decode(data) && stamp == proof && result.inode == h.inode && result.token == h.token);
    Request close{Op::CloseFile, h.inode, "_"};
    close.direct = true;
    close.token = h.token;
    Call(service, close);
    return proof;
  };
  auto write = [&](std::string name) {
    OpenToken writer;
    CHECK(DecodeHandle(Call(owner, {Op::OpenFile, kRoot, name}).data, writer));
    Request edit{Op::PWrite, writer.inode, "_", 0, "new"};
    edit.direct = true;
    edit.token = writer.token;
    Call(owner, edit);
  };
  auto old = open(owner);
  CHECK(open(owner) == old);
  write("b");
  CHECK(open(owner) == old);
  write("a");
  auto updated = open(owner);
  CHECK(updated != old && updated == open(owner));
  disk.faults.append_error = Error(KYTESTORE_CLOSED);
  // A read-only reopen and close leave the fault for the next durable edit.
  CHECK(open(owner) == updated);
  Call(owner, {Op::OpenFile, kRoot, "a"}, KYTESTORE_OUTCOME_UNKNOWN);
  auto recovered = open(owner);
  CHECK(!recovered.SameHead(updated));
  owner.Stop();
  Service successor({}, disk);
  OK(successor.Start(2, {}));
  CHECK(!open(successor).SameHead(recovered));
  CHECK(Call(successor, {Op::Read, kRoot, "a"}).data == "new");
}

static void OpenInfoWire(const std::string& data, uint32_t flags, const Entry& expected, std::string_view header,
                         OpenToken& h, ReaderProof& revision) {
  CHECK(data.size() == 16 + 1 + 37 + (header.empty() ? 0 : 4 + header.size()) + kReaderProofBytes);
  Entry info;
  info.name = "untouched";
  sdk::InodeAttributes fields;
  auto* attributes_out = header.empty() ? nullptr : &fields;
  auto decode = [&](std::string_view raw) { return DecodeOpenInfo(raw, 2, flags, h, revision, info, attributes_out); };
  constexpr uint32_t legacy = kOpenReader | kOpenRevision;
  CHECK(!DecodeOpenReply(data, 2, legacy, h, nullptr, &revision));
  CHECK(!DecodeOpenInfo(data, 2, flags, h, revision, info, attributes_out ? nullptr : &fields));
  for (size_t i = 0; i < data.size(); ++i) CHECK(!decode(std::string_view(data).substr(0, i)));
  CHECK(!decode(data + "x"));
  OpenToken key;
  CHECK(DecodeHandle(std::string_view(data).substr(0, 16), key));
  CHECK(!decode(EncodeHandle({key.inode, 1}) + data.substr(16)));
  CHECK(!decode(EncodeHandle({key.inode + (1ull << 16), key.token}) + data.substr(16)));
  const auto token = data.substr(0, 16);
  const auto proof = data.substr(data.size() - kReaderProofBytes);
  CHECK(!decode(data.substr(0, data.size() - kReaderProofBytes) + std::string(kReaderProofBytes, 0)));
  CHECK(!decode(token + proof));
  auto damaged = data;
  damaged[16] = 2;
  CHECK(!decode(damaged));
  damaged = data;
  damaged[damaged.size() - kReaderProofBytes] ^= 1;
  CHECK(!decode(damaged));
  auto bad = expected;
  bad.symlink = true;
  CHECK(!decode(token + EncodeOpenInfo(bad, header) + proof));
  bad = expected;
  bad.nlink = 0;
  CHECK(!decode(token + EncodeOpenInfo(bad, header) + proof));
  if (attributes_out) {
    CHECK(!decode(token + EncodeOpenInfo(expected, {}) + proof));
    CHECK(!decode(token + EncodeOpenInfo(expected, attributes::EncodeReply({}, 1)) + proof));
    sdk::InodeAttributes full;
    full.extended.emplace("user.private", "secret");
    CHECK(!decode(token + EncodeOpenInfo(expected, attributes::EncodeReply(full, 0)) + proof));
  }
  // Even a malformed trailing proof must leave all caller outputs untouched.
  CHECK(!h.inode && !h.token && !revision.end && info.name == "untouched" && fields == sdk::InodeAttributes{});
  CHECK(decode(data));
  CHECK(h.inode == expected.inode && h.token == key.token && revision.shard == static_cast<uint16_t>(h.inode));
  CHECK(info.name.empty() && info.inode == h.inode && !info.directory && !info.symlink &&
        info.special.kind == sdk::NodeKind::kNone && info.size == expected.size && info.nlink == expected.nlink);
  CHECK(info.creation_time_ms == expected.creation_time_ms &&
        info.modification_time_ms == expected.modification_time_ms);
  if (attributes_out) CHECK(fields.extended.empty() && attributes::EncodeReply(fields, 0) == header);
}

static void OpenInfo() {
  constexpr uint32_t legacy = kOpenReader | kOpenRevision, flags = legacy | kOpenInfo;
  for (bool direct : {false, true}) {
    CHECK(ValidOpenFlags(flags, direct) && ValidOpenFlags(flags | kOpenAttributes, direct));
    for (auto bad : {legacy | kOpenAttributes, kOpenInfo | kOpenReader, kOpenInfo | kOpenRevision, flags | kOpenCreate,
                     flags | kOpenTruncate, flags | kOpenSingleWriter, flags | kOpenWritePin, flags | kOpenAtEnd})
      CHECK(!ValidOpenFlags(bad, direct));
  }
  // The FIFO can share successive grants, but cannot stamp a pre-edit
  // projection with a later edit's revision or cross an earlier edit.
  Job named, by_inode, other;
  named.request = {Op::OpenFile, kRoot, "sample", 0, {}, flags};
  by_inode.request = {Op::OpenFile, 1ull << 16, "_", 0, {}, flags | kOpenAttributes};
  by_inode.request.direct = true;
  GroupPolicy policy;
  for (const auto& barrier :
       {File(Op::PWrite, "new"), File(Op::Unlink), Request{Op::OpenFile, kRoot, "sample", 0, {}, legacy},
        Request{Op::OpenFile, kRoot, "sample", 0, {}, kOpenTruncate}}) {
    other.request = barrier;
    CHECK(policy.Count({&other, &named, &by_inode}) == 1);
    CHECK(policy.Count({&named, &by_inode, &other}) == 2);
  }
  for (bool enabled : {false, true}) {
    Config config;
    config.inode_attributes = enabled;
    Memory disk;
    Service owner(config, disk);
    OK(owner.Start(1, {}));
    Call(owner, named.request, KYTESTORE_NOT_FOUND);
    const auto id = Call(owner, File(Op::Create, "old")).entries.at(0).inode;
    Call(owner, {Op::Link, kRoot, "sample", kRoot, "alias"});
    auto direct = by_inode.request;
    direct.parent = id;
    if (enabled) {
      sdk::AttributeChange patch;
      patch.owner = {0640, 1000, 1001};
      patch.access_time_ms = 123;
      patch.modification_time_ms = 456;
      Request edit{Op::SetAttributes, id, "_", 0, attributes::Encode(patch)};
      edit.direct = true;
      Call(owner, edit);
      sdk::AttributeChange tag;
      tag.op = sdk::AttributeOp::kCreate;
      tag.name = "user.private";
      tag.value = "secret";
      edit.data = attributes::Encode(tag);
      Call(owner, edit);
    } else {
      Call(owner, direct, KYTESTORE_UNSUPPORTED);
      direct.limit = flags;
    }
    auto open = [&](const Request& request) {
      auto stat = Call(owner, File((request.limit & kOpenAttributes) ? Op::StatNode : Op::Lookup));
      auto grant = Call(owner, request);
      CHECK(grant.entries.empty() && stat.entries.at(0).nlink == 2);
      OpenToken h, old;
      ReaderProof stamp, reference;
      OpenInfoWire(grant.data, request.limit, stat.entries.at(0), stat.data, h, stamp);
      auto plain = Call(owner, {Op::OpenFile, kRoot, "alias", 0, {}, legacy});
      CHECK(DecodeOpenReply(plain.data, 1, legacy, old, nullptr, &reference));
      CHECK(old.inode == id && h.inode == id && old.token != h.token && stamp == reference);
      Call(owner, ReaderRequest(h, Op::CloseFile));
      Call(owner, ReaderRequest(old, Op::CloseFile));
      return stamp;
    };
    const auto before = open(named.request);
    CHECK(open(direct) == before);
    Call(owner, {Op::PWrite, kRoot, "alias", 0, "new"});
    CHECK(open(direct) != before);
  }

  // A foreign hard link only redirects. Its owner cannot supply a token or revision for the target.
  Pair p;
  const auto id = Call(*p.owners[1], {Op::Create, kRoot, p.b, 0, "abc"}).entries.at(0).inode;
  p.EditName({Op::Link, kRoot, p.b, kRoot, p.a});
  auto redirect = Call(*p.owners[0], {Op::OpenFile, kRoot, p.a, 0, {}, flags | kOpenAttributes});
  CHECK(redirect.data.empty() && redirect.entries.size() == 1 && redirect.entries.front().inode == id);
  by_inode.request.parent = id;
  auto stat = Call(*p.owners[1], {Op::StatNode, kRoot, p.b});
  // A local header must never be paired with the foreign hard link's
  // inode. The SDK follows only that slot to its inode owner.
  std::string local = p.a + "-local";
  while (Route(kRoot, local, 2)) local += "x";
  auto local_id = Call(*p.owners[0], {Op::Create, kRoot, local, 0, "mine"}).entries.at(0).inode;
  Request group{Op::StatNode, kRoot};
  group.batch = {{p.a}, {local}, {p.a}};
  auto rows = Call(*p.owners[0], group).results;
  CHECK(rows.size() == 3 && rows[0].entry.inode == id && rows[0].data.empty());
  CHECK(rows[1].entry.inode == local_id && rows[1].data == Call(*p.owners[0], {Op::StatNode, kRoot, local}).data);
  CHECK(rows[2].entry.inode == id && rows[2].data.empty());
  OpenToken h;
  ReaderProof stamp;
  OpenInfoWire(Call(*p.owners[1], by_inode.request).data, by_inode.request.limit, stat.entries.at(0), stat.data, h,
               stamp);
  CHECK(stamp.shard == 1 && Call(*p.owners[1], ReaderRequest(h, Op::PRead)).data == "abc");
  Call(*p.owners[1], ReaderRequest(h, Op::CloseFile));
}

static void ProjectedLayout() {
  Memory disk;
  Service owner({}, disk);
  OK(owner.Start(1, {}));
  constexpr uint32_t flags = kOpenReader | kOpenInfo | kOpenRevision | kOpenLayout;
  CHECK(!ValidOpenFlags(flags ^ kOpenInfo, false));
  for (auto size : {0u, 1u, 1024u, 1025u, 4095u, 4096u}) {
    auto name = "hint-" + std::to_string(size);
    const std::string value(size, 'k');
    auto id = Call(owner, {Op::Create, kRoot, name, 0, value}).entries.at(0).inode;
    auto bytes = Call(owner, {Op::OpenFile, kRoot, name, 0, {}, flags}).data;
    OpenToken token;
    Entry info;
    ReaderProof revision;
    OpenLayout hint;
    auto decode = [&](std::string_view v) {
      return DecodeOpenInfo(v, 1, flags, token, revision, info, nullptr, &hint);
    };
    for (size_t i = 0; i < bytes.size(); ++i) CHECK(!decode(std::string_view(bytes).substr(0, i)));
    CHECK(!decode(bytes + "x"));
    auto damaged = bytes;
    damaged[damaged.size() - kReaderProofBytes + 2] ^= 1;
    CHECK(!decode(damaged));
    damaged = bytes;
    damaged[damaged.size() - 1] = 0;
    damaged.replace(damaged.size() - 8, 8, std::string(8, 0));
    CHECK(!decode(damaged));
    CHECK(!token.token && !info.inode && hint.small.empty());
    CHECK(decode(bytes));
    CHECK(info.inode == id && info.size == size && token.inode == id);
    CHECK(revision.SameHead(hint.proof) && revision.end <= hint.proof.end);
    if (size <= kMaxInlinedFileSize) {
      CHECK(hint.small == value && !hint.first.length);
    } else {
      CHECK(hint.small.empty() && hint.first.length == size && !hint.first.block);
      FilesystemInfo fs;
      auto& run = hint.first;
      fs.cluster_id = run.segment.high;
      fs.namespace_id = kytestore_blob_namespace_id({run.segment.high, run.segment.low});
      fs.segment_bytes = run.offset + size;
      CHECK(hint.Fits(fs));
      --fs.segment_bytes;
      CHECK(!hint.Fits(fs));
      ++fs.segment_bytes;
      ++fs.namespace_id;
      CHECK(!hint.Fits(fs));
      --fs.namespace_id;
      fs.filesystem_id = run.segment.low;
      CHECK(!hint.Fits(fs));
    }
    Call(owner, ReaderRequest(token, Op::CloseFile));
  }
}

static Config CleanerConfig() {
  Config config;
  config.capacity = 256 * (kMaxFileBytes + kDataHeader);
  config.verify_on_open = true;
  return config;
}

// Fill one Data Blob. Replacing its final quarter makes it eligible for GC.
static void SeedCleaner(Service& service) {
  for (auto name : {"first", "second", "tail", "other"}) {
    Call(service, {Op::Create, kRoot, name});
    Call(service, {Op::PWrite, kRoot, name, 0, std::string(kMaxRangeBytes, name[0])});
  }
  Call(service, {Op::PWrite, kRoot, "other", 0, std::string(kMaxRangeBytes, 'b')});
}
static void CheckCleanerFiles(Service& service) {
  for (auto name : {"first", "second", "tail", "other"}) {
    auto reply = Call(service, {Op::PRead, kRoot, name, 0, {}, kMaxRangeBytes});
    CHECK(reply.data == std::string(kMaxRangeBytes, name[0] == 'o' ? 'b' : name[0]));
  }
}

// The first cleaner window covers two files. The tail is still live, and
// "other" was overwritten into a different Blob. Neither belongs in this delta.
static void CleanerReaderProof() {
  Memory disk;
  Service service(CleanerConfig(), disk);
  OK(service.Start(7, {}));
  SeedCleaner(service);
  const auto first = Call(service, {Op::Lookup, kRoot, "first"}).entries.at(0).inode;
  const auto second = Call(service, {Op::Lookup, kRoot, "second"}).entries.at(0).inode;
  auto before = Call(service, {Op::SyncTokens}).data;
  ReaderProof previous;
  CHECK(previous.Decode(before));
  OK(service.Maintain());
  auto delta = Call(service, {Op::SyncTokens, kRoot, "", 0, before, kRenewChanges}).data;
  ReaderProof next;
  CHECK(next.Decode(std::string_view(delta).substr(0, kReaderProofBytes)));
  CHECK(previous.SameHead(next) && next.end > previous.end);
  ChangedInodes moved;
  uint64_t base;
  CHECK(next.Changes(std::string_view(delta).substr(kReaderProofBytes), base, moved));
  CHECK(base == previous.end && moved.Files().size() == 2);
  CHECK(std::ranges::find(moved.Files(), first) != moved.Files().end());
  CHECK(std::ranges::find(moved.Files(), second) != moved.Files().end());
  OK(service.Maintain());
  OK(service.Maintain());
  // A checkpoint replaces the head. The old proof cannot grant any handles.
  auto reset = Call(service, {Op::SyncTokens, kRoot, "", 0, before, kRenewChanges}).data;
  CHECK(next.Decode(reset) && !previous.SameHead(next));
  CheckCleanerFiles(service);
}

// A CS can cross its write watermark between copying live data and publishing
// the new addresses. Recovery must still follow the old durable mappings.
static void CleanerWalNoSpace() {
  Memory disk;
  const auto config = CleanerConfig();
  {
    Service owner(config, disk);
    OK(owner.Start(7, {}));
    SeedCleaner(owner);
    const auto head = disk.active;
    const auto end = disk.head->size();
    const auto old_count = disk.data_ids.size();
    bool rejected = false;
    disk.faults.before_append = [&](SegmentId id, uint64_t offset) -> Status {
      if (id != head) return {};
      CHECK(offset == end && disk.data_ids.size() > old_count);
      CHECK(!disk.objects.at(disk.data_ids.back())->empty());
      rejected = true;
      return Error(KYTESTORE_NO_SPACE);
    };
    CHECK(owner.Maintain().code == KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(rejected && !owner.Healthy() && disk.active == head && disk.head->size() == end);
    Reject(owner, {Op::PRead, kRoot, "first", 0, {}, kMaxRangeBytes});
    disk.faults.before_append = {};
  }
  Service next(config, disk);
  OK(next.Start(8, {}));
  CheckCleanerFiles(next);
  for (int i = 0; i < 3; ++i) OK(next.Maintain());
  CheckCleanerFiles(next);
}

// The durable writer token and the volatile mapping authorization have
// different lifetimes. Dropping a renewal reply must not change that rule.
static void TokenHeartbeat() {
  for (bool durable : {false, true}) {
    Config config;
    config.cache_pages = 0;
    Memory disk;
    Service service(config, disk);
    OK(service.Start(7, {}));
    auto poll = [&] {
      auto head = disk.active;
      auto bytes = disk.head->size();
      auto proof = Call(service, {Op::SyncTokens}).data;
      CHECK(disk.active == head && disk.head->size() == bytes);
      CHECK(proof.size() == kReaderProofBytes);
      return proof;
    };
    auto initial = poll();
    Call(service, File(Op::Create, "initial"));
    auto after_create = poll();
    CHECK(after_create != initial && poll() == after_create);
    OpenToken h;
    Request exclusive{Op::OpenFile, kRoot, "sample", 0, {}, kOpenSingleWriter};
    CHECK(DecodeHandle(Call(service, exclusive).data, h));
    Request renew{Op::RenewFile, h.inode};
    renew.direct = true;
    renew.batch.emplace_back(EncodeHandle(h));
    CHECK(Call(service, renew).data.empty());
    renew.limit = kRenewReader;
    auto reply = Call(service, renew);
    Reply legacy;
    CHECK(DecodeReply(EncodeReply(reply, KYTESTORE_OK), legacy).code == KYTESTORE_PROTOCOL_ERROR);
    CHECK(reply.data == after_create && reply.results.size() == 1 && reply.results.front().status.ok());
    WriterLease expected;
    CHECK(DecodeWriterLease(Call(service, File(Op::GetWriterLease)).data, 1, expected));
    Request edit{Op::PWrite, h.inode, "_", 0, std::string(4096, 'z')};
    edit.direct = true;
    edit.token = h.token;
    Call(service, edit);
    auto after_write = poll();
    CHECK(after_write != after_create);
    ReaderProof current;
    CHECK(current.Decode(after_write));
    ReaderProof prior;
    CHECK(prior.Decode(after_create));
    Request poll_changes{Op::SyncTokens, kRoot, "", 0, after_create, kRenewChanges};
    auto delta = Call(service, poll_changes).data;
    ChangedInodes changed;
    uint64_t offset;
    CHECK(current.Changes(std::string_view(delta).substr(kReaderProofBytes), offset, changed));
    CHECK(current.SameHead(prior) && prior.end == offset && changed.Files().size() == 1 &&
          changed.Files()[0] == h.inode);
    auto combined = renew;
    combined.limit = kRenewChanges;
    combined.data = after_create;
    auto updated = Call(service, combined);
    CHECK(updated.data == delta && updated.results.size() == 1 && updated.results[0].status.ok());
    auto invalid = combined;
    invalid.limit = kRenewReader;
    CHECK(!Validate(invalid, 0, 1).ok());
    invalid = poll_changes;
    invalid.data.pop_back();
    CHECK(!Validate(invalid, 0, 1).ok());
    invalid = poll_changes;
    invalid.data[0] = 1;
    CHECK(!Validate(invalid, 0, 1).ok());

    Request read{Op::PRead, kRoot, "sample", 0, {}, 4096};
    std::string frame;
    Reply mapped;
    OK(service.Handle(EncodeRequest(read, true, true), frame));
    OK(DecodeReply(frame, mapped, 0, false, true));
    CHECK(mapped.extents.size() == 1 && mapped.mapping_proof == after_write);
    Reply uncached;
    OK(service.Handle(EncodeRequest(read, true, false), frame));
    OK(DecodeReply(frame, uncached, 0, false, true));
    CHECK(uncached.extents.size() == 1 && uncached.mapping_proof.empty());
    for (bool ranges : {false, true}) {
      Request miss = read;
      if (ranges) {
        miss = {Op::ReadRanges};
        miss.direct = miss.handle_ranges = true;
        miss.batch.emplace_back(EncodeHandle(h), RangeSpec(0, 4096));
      }
      auto request = EncodeForShard(0, miss, true, true, prior.end);
      CHECK(request.size() == EncodeForShard(0, miss, true, true).size() + sizeof(uint64_t));
      Request parsed;
      CHECK(DecodePeerRequest(request, parsed) && parsed.reader_base == prior.end && parsed.handle_ranges == ranges);
      OK(service.Handle(request, frame));
      Reply refreshed;
      OK(DecodeReply(frame, refreshed, ranges ? 1 : 0, ranges, true));
      CHECK(refreshed.extents.size() == 1 && refreshed.mapping_proof == delta);
      Reply broken;
      CHECK(!DecodeReply(std::string_view(frame).substr(0, frame.size() - 1), broken, 1, ranges, true).ok());
    }

    disk.faults.fail_sync = !durable;
    disk.faults.lose_sync = durable;
    disk.faults.before_replay = [&] {
      disk.faults.fail_sync = false;
      disk.faults.lose_sync = false;
    };
    Call(service, renew, KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(service.Healthy());
    CHECK(poll() != after_write);
    CHECK(Call(service, poll_changes).data == poll());
    // New owner has forgotten every reader. B races A's next renewal.
    Call(service, exclusive, KYTESTORE_BUSY);
    WriterLease active;
    CHECK(DecodeWriterLease(Call(service, File(Op::GetWriterLease)).data, 1, active));
    CHECK(active.grant == expected.grant && active.inode == h.inode);
    Request recover{Op::RecoverLease, kRoot, "sample", h.inode, EncodeGrant(expected.grant)};
    Call(service, recover);
    Call(service, recover);
    OpenToken next;
    CHECK(DecodeHandle(Call(service, exclusive).data, next) && next.token != h.token);
    renew.batch.emplace_back(EncodeHandle(next));
    auto mixed = Call(service, renew);
    CHECK(mixed.results.size() == 2 && mixed.results[0].status.code == KYTESTORE_CLOSED &&
          mixed.results[1].status.ok());
    Call(service, edit, KYTESTORE_CLOSED);
    Call(service, recover, KYTESTORE_CONFLICT);
    CHECK(Call(service, File(Op::Read)).data == edit.data);
    Request malformed{Op::SyncTokens};
    malformed.direct = true;
    malformed.token = h.token;
    std::string ignored;
    CHECK(service.Handle(EncodeRequest(malformed), ignored).code == KYTESTORE_INVALID_ARGUMENT);
  }
}
}  // namespace neofs::test

int main() {
  using namespace neofs::test;
  ReaderWindow();
  ReopenRevision();
  OpenInfo();
  ProjectedLayout();
  CleanerReaderProof();
  CleanerWalNoSpace();
  TokenHeartbeat();
  WideLookup();
  Inspection();
  SharedFifo();
  SharedPublications();
  PublicationReadBarrier();
  WalAdmission();
  WithdrawBudgetWaiter();
  for (auto cut : {Cut::None, Cut::RejectAppend, Cut::RejectSync, Cut::LoseSync, Cut::LoseOwner})
    for (bool replay : {false, true}) PipelinedPublications(cut, replay);
  SharedConfirmation();
  SharedConfirmation(true);
  ShardFailureBoundary();
  SharedParticipants();
  InterruptedLinks();
  RetryDuringRename();
  CoordinatorAdmission();
  LinkRaces();
  InterruptedCrossMove();
  CoordinatorBoundaries();
  CrossDirectory();
  CrossStripedDirectory();
  StaleDirectoryVictim();
  InterruptedDirectoryReplace();
  DirectoryParentModel();
  ConcurrentAppends(257);
  ConcurrentAppends(neofs::sdk::kMaxFileBytes);
  AppendReceipts();
  FailedAppend();
  ClosedBatchWriter();
  LostReplicaDuringCommit();
  MetaserverOutageBeforeRenewal();
  InterruptedReaderReservation();
  ReaderBatchCloseProof();
  InterruptedReaderUnlink();
  InterruptedDirectoryMove();
  InterruptedFileMoves();
  InterruptedIngest();
  DurableUnknownBatch();
  WriteBatchRecovery();
  UncertainOpen();
  UncertainWriter();
  RecoveryRace();
  UncertainRecovery();
  UncertainReplacement();
  SyncFailureAndLeaseLoss();
  ExhaustStorage();
  FatalErrors();
  UncertainPublish();
  BoundedReopen();
  ReopenFailure();
  RejectRollback();
  ContendedFile();
  RejectBeforeConfirmation();
  RetryBeforeDispatch();
  ConcurrentAdmission();
}
