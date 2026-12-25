#include <fcntl.h>
#include <linux/fuse.h>
#include <poll.h>

#include <array>
#include <atomic>
#include <functional>
#include <stdexcept>
#include <thread>
#include <vector>

#include "../sdk/runtime.h"
#include "callbacks.h"

extern "C" void* __wrap_fuse_req_userdata(fuse_req_t req) { return req; }
static std::vector<int> errors;
extern "C" int __wrap_fuse_reply_err(fuse_req_t, int error) {
  errors.push_back(error);
  return 0;
}

namespace neofs::mount {
using namespace std::chrono_literals;

class RequestProbe final : public MetadataRequest {
 public:
  RequestProbe(Inode id, std::function<int()> work, std::function<void(int)> reply)
      : MetadataRequest(nullptr, id), work_(std::move(work)), reply_(std::move(reply)) {}
  bool independent = false;  // Opt in explicitly, like an OPEN for a known inode.
  bool IndependentReply() const override { return independent; }
  int Execute() override { return work_(); }
  void Reply(fuse_req_t, int error) override { reply_(error); }

 private:
  std::function<int()> work_;       // Can suspend or throw on the runtime.
  std::function<void(int)> reply_;  // Records effects on the dispatch thread.
};

static void CompletionOrder(const kytestore::BlobSdkRuntime& runtime) {
  sdk::ClientStats limits;
  limits.max_calls = 4;
  limits.settings.async_read_depth = 10;
  MetadataWindow window(runtime, limits);
  CHECK(window.Limit() == 2 && !window.Profile());
  auto dispatcher = std::this_thread::get_id();
  std::vector<int> replies;
  auto reply = [&](int error) {
    CHECK(dispatcher == std::this_thread::get_id());
    replies.push_back(error);
  };
  kytestore::BlobSdkEvent gate;
  window.Submit(std::make_unique<RequestProbe>(
      17,
      [&] {
        CHECK(runtime.CurrentWorker() == 0);
        OK(gate.WaitFor(5s));
        return ESTALE;
      },
      reply));
  window.Submit(std::make_unique<RequestProbe>(
      21,
      [&] {
        CHECK(runtime.CurrentWorker() == 0);
        return ENOENT;
      },
      reply));
  // No more FUSE requests arrive. The later RPC must still run on the
  // same worker as the suspended one and wake the poll loop by itself.
  pollfd fd{window.Fd(), POLLIN, 0};
  CHECK(poll(&fd, 1, 3000) == 1 && fd.revents == POLLIN);
  window.Collect();
  CHECK(replies.empty() && window.Peak() == 2);
  window.Wait(18);
  CHECK(replies.empty());
  gate.Signal();
  window.Wait(21);
  CHECK((replies == std::vector<int>{ESTALE, ENOENT}));
  CHECK(!window.Pending() && window.Submitted() == 2 && !window.Rejected());
}

static void IndependentReplies(const kytestore::BlobSdkRuntime& runtime) {
  sdk::ClientStats limits;
  limits.max_calls = 8;
  limits.settings.async_read_depth = 4;
  for (Inode first : {0, 17, 21}) {
    MetadataWindow window(runtime, limits);
    std::vector<int> replies;
    auto record = [&](int result) { replies.push_back(result); };
    kytestore::BlobSdkEvent gate;
    window.Submit(std::make_unique<RequestProbe>(
        first,
        [&] {
          OK(gate.WaitFor(5s));
          return ESTALE;
        },
        record));
    auto other = std::make_unique<RequestProbe>(
        21, [] { return ENOENT; }, record);
    other->independent = true;
    window.Submit(std::move(other));
    pollfd fd{window.Fd(), POLLIN, 0};
    CHECK(poll(&fd, 1, 3000) == 1);
    window.Collect();
    // An unresolved LOOKUP might be an alias, as might a different name
    // with the same inode. A known distinct inode can complete immediately.
    const bool bypass = first == 17;
    CHECK(replies.size() == size_t(bypass) && window.Bypassed() == size_t(bypass));
    if (bypass) window.Wait(21);
    CHECK(window.Pending());
    gate.Signal();
    window.Drain();
    if (bypass)
      CHECK((replies == std::vector<int>{ENOENT, ESTALE}));
    else
      CHECK((replies == std::vector<int>{ESTALE, ENOENT}));
  }
}

static void DeferredOrdering(const kytestore::BlobSdkRuntime& runtime) {
  sdk::ClientStats limits;
  limits.max_calls = 4;
  limits.settings.async_read_depth = 8;
  limits.work_bytes = 2 * 64 * MetadataWindow::kDeferredBytes;
  // A suspended LOOKUP may be a hard link. A known OPEN for the same
  // inode also prevents bypass. Only distinct known inodes can pass.
  for (Inode first : {0, 11, 22}) {
    MetadataWindow window(runtime, limits, true);
    CHECK(window.Limit() == 2 && window.DeferredLimit() == 1);
    kytestore::BlobSdkEvent gate;
    std::atomic<unsigned> started{0};
    std::vector<int> replies;
    auto submit = [&](Inode id, int tag) {
      auto job = std::make_unique<RequestProbe>(
          id,
          [&, tag] {
            CHECK(runtime.CurrentWorker() == 0);
            ++started;
            if (tag == 1) OK(gate.WaitFor(5s));
            return tag;
          },
          [&](int result) { replies.push_back(result); });
      job->independent = true;
      window.Submit(std::move(job));
    };
    submit(first, 1);
    submit(22, 2);
    CHECK(!window.Full());
    submit(22, 3);
    CHECK(window.Full() && window.RetainedPeak() == 3);
    // A READ or RELEASE with no conflict still reaches its fd, even with
    // both budgets full. Only the first two jobs can have started.
    window.Wait(44);
    CHECK(window.Deferred() == 1 && window.DeferredPeak() == 1 && window.Peak() == 2);
    CHECK(started <= 2 && replies.empty() && !window.Profile()->phases[DispatchProfile::kCapacity].count);
    pollfd fd{window.Fd(), POLLIN, 0};
    CHECK(poll(&fd, 1, 3000) == 1);
    window.Collect();
    if (first == 11) {
      window.Wait(22);
      CHECK((replies == std::vector<int>{2, 3}));
      CHECK(window.Pending() && window.Bypassed() == 2);
    } else {
      // The second completion returns an SDK slot despite its blocked
      // reply. The deferred job can start while the first is suspended.
      while (started < 3) {
        CHECK(poll(&fd, 1, 3000) == 1);
        window.Collect();
      }
      CHECK(replies.empty());
    }
    gate.Signal();
    // Waiting on the last deferred fd must advance the entire prefix,
    // even if no other FUSE request ever arrives.
    window.Wait(first == 11 ? first : 22);
    CHECK(!window.Pending() && started == 3 && window.Submitted() == 3);
    if (first == 11)
      CHECK((replies == std::vector<int>{2, 3, 1}));
    else
      CHECK((replies == std::vector<int>{1, 2, 3}));
  }
}

static void SharedWorkers() {
  kytestore::Sdk client;
  kytestore::SdkOptions options{"127.0.0.1:1"};
  options.cpu_budget = 2;
  options.max_memory_bytes = 256ull << 20;
  kytestore::BlobSdkRuntime runtime;
  CHECK(client.Initialize(options).ok() && client.GetRuntime(runtime).ok());
  sdk::ClientStats limits;
  limits.max_calls = 16;
  limits.settings.async_read_depth = 32;
  limits.work_bytes = 8 << 20;
  MetadataWindow window(runtime, limits);
  const auto dispatcher = std::this_thread::get_id();
  std::array<std::thread::id, 2> workers{};
  std::array<int, 3> next{0, 1, 2};
  kytestore::BlobSdkEvent gate;
  for (int i = 0; i < 384; ++i) {
    // Alternate aliases across both workers. Each worker owns just its
    // own thread ID. Only the dispatcher advances the three reply streams.
    auto request = std::make_unique<RequestProbe>(
        1 + i % 3,
        [&, i] {
          const auto index = runtime.CurrentWorker();
          CHECK(index < workers.size());
          auto& id = workers[index];
          if (id == std::thread::id{}) id = std::this_thread::get_id();
          CHECK(id == std::this_thread::get_id() && id != dispatcher);
          if (i < 8) OK(gate.WaitFor(5s));
          return i;
        },
        [&, i](int result) {
          CHECK(dispatcher == std::this_thread::get_id() && result == i && next[i % 3] == i);
          next[i % 3] += 3;
        });
    request->independent = true;
    window.Submit(std::move(request));
    if (i == 11) {
      kytestore::BlobSdkRuntime::Stats stats;
      OK(runtime.GetStats(stats));
      CHECK(window.Full() && stats.io_threads == 2 && stats.plugin_tasks == 8);
      gate.Signal();
    }
  }
  window.Drain();
  CHECK(workers[0] != std::thread::id{} && workers[1] != std::thread::id{} && workers[0] != workers[1]);
  CHECK((next == std::array<int, 3>{384, 385, 386}));
  CHECK(window.Peak() == 8 && window.DeferredPeak() == 4 && window.RetainedPeak() == 12);
  CHECK(!window.Rejected() && !window.Pending());
}

static void DeferredFailure() {
  sdk::ClientStats limits;
  limits.max_calls = 4;
  limits.settings.async_read_depth = 2;
  limits.work_bytes = 64 * MetadataWindow::kDeferredBytes;
  {
    auto tight = limits;
    tight.max_calls = 16;
    tight.settings.async_read_depth = 8;
    MetadataWindow constrained({}, tight);
    CHECK(constrained.Limit() == 8 && constrained.DeferredLimit() == 1);
  }
  std::vector<int> replies;
  {
    // With only one slot worth of deferred memory, the fourth submission
    // has to collect. Refill must handle inline rejection without recursion.
    MetadataWindow window({}, limits, true);
    CHECK(window.Limit() == 2 && window.DeferredLimit() == 1);
    auto submit = [&](int tag) {
      window.Submit(std::make_unique<RequestProbe>(
          88, [] { return 0; },
          [&, tag](int error) {
            CHECK(error == ESTALE);
            replies.push_back(tag);
          }));
    };
    submit(1);
    submit(2);
    submit(3);
    CHECK(window.Rejected() == 2 && window.Deferred() == 1 && replies.empty());
    submit(4);
    CHECK((replies == std::vector<int>{1, 2, 3}));
    CHECK(window.Profile()->phases[DispatchProfile::kCapacity].count == 1);
    submit(5);
    submit(6);
    CHECK(window.Rejected() == 5 && window.DeferredPeak() == 1 && window.Deferred() == 2);
    // Teardown must reply exactly once to all three remaining requests.
  }
  CHECK((replies == std::vector<int>{1, 2, 3, 4, 5, 6}));
}

static void CoalescedWakeups() {
  // A closed runtime rejects posts inline. This makes the burst and
  // rearming deterministic without any assumptions about coroutine timing.
  sdk::ClientStats limits;
  limits.max_calls = 16;
  limits.settings.async_read_depth = 8;
  MetadataWindow window({}, limits);
  unsigned replied = 0;
  for (unsigned round = 1; round <= 4; ++round) {
    for (int i = 0; i < 8; ++i) {
      window.Submit(std::make_unique<RequestProbe>(
          9 + i, [] { return 0; },
          [&](int error) {
            CHECK(error == ESTALE);
            ++replied;
          }));
    }
    pollfd fd{window.Fd(), POLLIN, 0};
    CHECK(poll(&fd, 1, 0) == 1);
    window.Drain();
    CHECK(poll(&fd, 1, 0) == 0 && replied == round * 8 && window.Wakeups() == round);
  }
}
static void FailureAndDrain(const kytestore::BlobSdkRuntime& runtime) {
  sdk::ClientStats limits;
  limits.max_calls = 8;
  limits.settings.async_read_depth = 1;
  std::vector<int> replies;
  auto reply = [&](int error) { replies.push_back(error); };
  {
    MetadataWindow window(runtime, limits);
    window.Submit(std::make_unique<RequestProbe>(
        1, []() -> int { throw std::bad_alloc(); }, reply));
    window.Submit(std::make_unique<RequestProbe>(
        2, []() -> int { throw std::runtime_error("injected"); }, reply));
    CHECK(replies.size() == 1 && replies[0] == ENOMEM);
    window.Submit(std::make_unique<RequestProbe>(
        3, [] { return 0; }, [](int) { throw std::bad_alloc(); }));
    window.Submit(std::make_unique<RequestProbe>(
        4, [] { return 0; }, [](int) { throw 1; }));
    // Teardown drains the final request, including after a reply exception.
    window.Submit(std::make_unique<RequestProbe>(
        5, [] { return 0; }, reply));
    CHECK(window.Peak() == 1 && window.Pending());
  }
  CHECK((errors == std::vector<int>{ENOMEM, EIO}));
  errors.clear();
  CHECK((replies == std::vector<int>{ENOMEM, EIO, 0}));
  MetadataWindow closed({}, limits);
  closed.Submit(std::make_unique<RequestProbe>(
      1,
      [] {
        CHECK(false);
        return 0;
      },
      reply));
  closed.Drain();
  CHECK(closed.Rejected() == 1 && replies.size() == 4 && replies.back() == ESTALE);
}

class DirectoryProbe final : public MetadataRequest {
 public:
  DirectoryProbe(fuse_req_t req, Inode id, std::string name, std::atomic<unsigned>& calls,
                 std::vector<fuse_req_t>& replies)
      : MetadataRequest(req, id), name_(std::move(name)), calls_(calls), replies_(replies) {}
  std::optional<DirectoryBinding> Directory() const override { return DirectoryBinding{{}, 1, name_}; }
  int Execute() override {
    ++calls_;
    return ESTALE;
  }
  void Reply(fuse_req_t target, int error) override {
    CHECK(error == ESTALE);
    replies_.push_back(target);
    if (fail) throw std::bad_alloc();
  }
  bool fail = false;  // A broken reply must not strand later requests.

 private:
  std::string name_;                  // Snapshot, including a possible rename.
  std::atomic<unsigned>& calls_;      // Actual runtime operations.
  std::vector<fuse_req_t>& replies_;  // Per-request completion order.
};

static void DirectoryGetattr(const kytestore::BlobSdkRuntime& runtime) {
  sdk::ClientStats limits;
  limits.max_calls = 6;
  limits.settings.async_read_depth = 8;
  std::atomic<unsigned> calls = 0;
  std::vector<fuse_req_t> replies;
  int slots[4]{};
  auto make = [&](int slot, Inode id = 11, std::string name = "dir") {
    return std::make_unique<DirectoryProbe>(reinterpret_cast<fuse_req_t>(&slots[slot]), id, std::move(name), calls,
                                            replies);
  };
  MetadataWindow window(runtime, limits, true);
  auto first = make(0);
  first->fail = true;
  window.Submit(std::move(first));
  window.Submit(make(1));
  CHECK(window.Staged() && !calls && window.Merged() == 1);
  // Full admission seals the group. A late request cannot share its result.
  window.Submit(make(2));
  CHECK(!window.Staged() && window.Peak() == 3);
  window.Submit(make(3));
  window.Wait(11);
  CHECK(calls == 2 && window.Merged() == 2 && replies.size() == 4);
  auto* profile = window.Profile();
  CHECK(profile && profile->phases[DispatchProfile::kCapacity].count == 1);
  CHECK(profile->metadata[DispatchProfile::kGetattr].jobs == 2);
  CHECK(profile->metadata[DispatchProfile::kGetattr].replies == 4);
  for (int i = 0; i < 4; ++i) CHECK(replies[i] == reinterpret_cast<fuse_req_t>(&slots[i]));
  CHECK((errors == std::vector<int>{ENOMEM, ENOMEM, ENOMEM}));
  errors.clear();
  // Different binding, different inode, and an explicit dispatch barrier.
  window.Submit(make(0));
  window.Submit(make(1, 11, "renamed"));
  window.Submit(make(2, 12, "renamed"));
  window.Drain();
  const auto before = window.Submitted();
  window.Submit(make(0));
  window.EndDispatch(before);
  CHECK(window.Staged());
  // An intervening read-only FLUSH submitted no metadata. Even if
  // /dev/fuse stays readable, it must seal the outstanding directory stat.
  window.EndDispatch(window.Submitted());
  CHECK(!window.Staged());
  window.Submit(make(1));
  window.Drain();
  CHECK(calls == 7 && window.Merged() == 2 && replies.size() == 9);
  MetadataWindow closed({}, limits);
  closed.Submit(make(0));
  closed.Submit(make(1));
  closed.Drain();
  CHECK(closed.Rejected() == 2 && closed.Merged() == 1 && calls == 7 && replies.size() == 11);

  // All three tickets return together. Wait must find the *unposted*
  // fourth request on another inode, then promote and retire it without
  // help from the polling loop. Repeat to detect leaked follower credits.
  limits.work_bytes = 1 << 20;
  MetadataWindow queued(runtime, limits, true);
  for (unsigned round = 1; round <= 8; ++round) {
    replies.clear();
    for (int i = 0; i < 3; ++i) queued.Submit(make(i));
    queued.Submit(make(3, 12));
    CHECK(queued.Deferred() == round && queued.RetainedPeak() == 4);
    queued.Wait(12);
    CHECK(!queued.Pending() && queued.Peak() == 3 && queued.DeferredPeak() == 1);
    CHECK(queued.Merged() == 2 * round && replies.size() == 4);
    for (int i = 0; i < 4; ++i) CHECK(replies[i] == reinterpret_cast<fuse_req_t>(&slots[i]));
  }
  CHECK(calls == 23 && queued.Profile()->metadata[DispatchProfile::kGetattr].replies == 32);
  CHECK(!queued.Profile()->phases[DispatchProfile::kCapacity].count);
}

static void DispatchTimings() {
  using P = DispatchProfile;
  P p;
  // Known independent replies can bypass an older OPEN. Both are blocked
  // by the first unbound name. Charge just the provable overlap.
  p.Record(P::kLookup, {1, 2, 3, 40, 45}, false, 1, 50);
  p.Record(P::kOpen, {2, 4, 8, 60, 61}, true, 1, 62);
  p.Record(P::kOpen, {3, 5, 6, 20, 64}, true, 1, 67);
  p.Record(P::kGetattr, {4, 6, 7, 30, 68}, false, 2, 70);
  const auto& opened = p.metadata[P::kOpen];
  CHECK(opened.jobs == 2 && opened.replies == 2);
  CHECK(opened.submit == 4 && opened.queue == 5 && opened.execute == 66);
  CHECK(opened.ready == 45 && opened.ordered == 20 && opened.reply == 4);
  CHECK(p.metadata[P::kGetattr].ordered == 30 && p.metadata[P::kGetattr].replies == 2);
  // Concurrent data completions cannot alter dispatcher or metadata totals.
  std::vector<std::thread> readers;
  for (int i = 0; i < 4; ++i)
    readers.emplace_back([&] {
      for (int j = 0; j < 128; ++j) p.Read(10, 14, 21);
    });
  for (auto& reader : readers) reader.join();
  auto* file = std::tmpfile();
  CHECK(file != nullptr);
  p.Report(file);
  std::rewind(file);
  char buf[4096];
  const auto n = std::fread(buf, 1, sizeof(buf), file);
  std::fclose(file);
  std::string_view report(buf, n);
  CHECK(report.find("op=read jobs=512 callback_ns=2048 reply_ns=3584") != report.npos);
  CHECK(report.find("op=open jobs=2 replies=2 submit_ns=4 queue_ns=5 execute_ns=66 ready_ns=45 ordered_min_ns=20 "
                    "reply_ns=4") != report.npos);
}

static void RequestTimings(const kytestore::BlobSdkRuntime& runtime) {
  sdk::ClientStats limits;
  limits.max_calls = 8;
  limits.settings.async_read_depth = 4;
  MetadataWindow window(runtime, limits, false, 2);
  auto& trace = *window.Profile()->trace;
  fuse_in_header header{};
  header.opcode = FUSE_OPEN;
  header.pid = 271;
  header.unique = 711;
  header.nodeid = 64;
  fuse_buf buffer{};
  buffer.mem = &header;
  buffer.size = sizeof(header);
  trace.Receive(buffer, DispatchProfile::Now());
  auto* first = trace.Current();
  kytestore::BlobSdkEvent gate;
  window.Submit(std::make_unique<RequestProbe>(
      64,
      [&] {
        OK(gate.WaitFor(5s));
        return 0;
      },
      [](int status) { CHECK(status == 0); }));
  trace.Processed(DispatchProfile::Now());
  CHECK(!trace.Current());
  // Force reuse of the input buffer while the first request is outstanding.
  header.opcode = FUSE_READ;
  header.unique++;
  trace.Receive(buffer, DispatchProfile::Now());
  CHECK(trace.Current() && trace.Current() != first);
  trace.Processed(DispatchProfile::Now());
  trace.Receive(buffer, DispatchProfile::Now());
  CHECK(!trace.Current());
  header.opcode = FUSE_WRITE;
  trace.Receive(buffer, DispatchProfile::Now());
  CHECK(!trace.Current());
  buffer.flags = FUSE_BUF_IS_FD;
  trace.Receive(buffer, DispatchProfile::Now());
  CHECK(!trace.Current());
  buffer.flags = {};
  buffer.size--;
  trace.Receive(buffer, DispatchProfile::Now());
  CHECK(!trace.Current());
  trace.Pause(5, 10);
  trace.Pause(13, 17);
  trace.Pause(18, 19);
  gate.Signal();
  window.Drain();
  CHECK(first && first->tid == 271 && first->unique == 711 && first->inode == 64 && first->worker == 0);
  CHECK(first->received <= first->submit && first->submit <= first->post && first->post <= first->start);
  CHECK(first->processed <= first->ready && first->ready <= first->retire && first->retire <= first->end);
  auto* out = std::tmpfile();
  CHECK(out);
  trace.Report(out);
  std::rewind(out);
  char buf[1024];
  const size_t n = std::fread(buf, 1, sizeof(buf), out);
  std::fclose(out);
  const std::string_view report(buf, n);
  CHECK(report.find("NeoFS request 711 64 271 14 ") != report.npos);
  CHECK(report.find("NeoFS pause 5 10") != report.npos);
  CHECK(report.find("NeoFS trace v1 requests=2 pauses=2 lost=4") != report.npos);
}

static void RebindBarrier() {
  sdk::Client client;
  Mount mount(client);
  auto req = reinterpret_cast<fuse_req_t>(&mount);
  FileInfo info{"old", 65536, false, 1, 1};
  mount.Remember(info, 1, {}, {});
  mount.nodes.at(info.inode).binding = Node::Binding::Cached;
  info.name = "new";
  mount.Remember(info, 1, {}, {});
  // A LOOKUP was already in flight when OPEN arrived. Completing it
  // must not discharge the retry, even if it rehashes the mount table.
  mount.metadata.Submit(std::make_unique<RequestProbe>(
      0, [] { return 0; },
      [&](int) {
        mount.nodes.rehash(123);
        mount.Remember(info, 1, {}, {});
      }));
  fuse_file_info fi{};
  fi.flags = O_RDONLY;
  Mount::Operations().open(req, info.inode, &fi);
  CHECK(!mount.metadata.Pending() && mount.files.empty() && !fi.fh);
  CHECK(errors == std::vector<int>{ESTALE});
  CHECK(mount.nodes.at(info.inode).binding == Node::Binding::Retry);
  mount.Remember(info, 1, {}, {});
  CHECK(mount.nodes.at(info.inode).binding == Node::Binding::Fresh);
  errors.clear();
}

static void RejectedOpen() {
  sdk::Client client;
  Mount mount(client, false, false, 0, true);
  auto ops = Mount::Operations();
  auto req = reinterpret_cast<fuse_req_t>(&mount);
  FileInfo info{"name", 65536, false, 1, 2};
  mount.Remember(info, FUSE_ROOT_ID, {}, {});
  fuse_file_info fi{};
  fi.flags = O_RDONLY;
  ops.open(req, info.inode, &fi);
  CHECK(mount.files.empty() && !fi.fh && mount.metadata.Pending() && errors.empty());
  // A mutation is an ordering barrier even when the preceding OPEN was
  // rejected before executing. No pin, handle or kernel reply can leak.
  ops.write(req, info.inode, "x", 1, 0, &fi);
  CHECK((errors == std::vector<int>{ESTALE, EBADF}));
  CHECK(!mount.metadata.Pending() && mount.files.empty() && mount.nodes.at(info.inode).lookups == 1);
  const auto* profile = mount.metadata.Profile();
  CHECK(profile->metadata[DispatchProfile::kOpen].jobs == 1);
  CHECK(profile->phases[DispatchProfile::kDrain].count == 1);
  errors.clear();
  ops.lookup(req, info.inode, "short-lived");
  mount.metadata.Drain();
  CHECK((errors == std::vector<int>{ESTALE}));
  CHECK(profile->metadata[DispatchProfile::kLookup].jobs == 1);
  CHECK(profile->phases[DispatchProfile::kDrain].count == 2);
}
}  // namespace neofs::mount

int main() {
  auto runtime = neofs::test::OneWorker();
  neofs::mount::CompletionOrder(runtime);
  neofs::mount::IndependentReplies(runtime);
  neofs::mount::DeferredOrdering(runtime);
  neofs::mount::SharedWorkers();
  neofs::mount::DeferredFailure();
  neofs::mount::CoalescedWakeups();
  neofs::mount::FailureAndDrain(runtime);
  neofs::mount::DirectoryGetattr(runtime);
  neofs::mount::DispatchTimings();
  neofs::mount::RequestTimings(runtime);
  neofs::mount::RebindBarrier();
  neofs::mount::RejectedOpen();
}
