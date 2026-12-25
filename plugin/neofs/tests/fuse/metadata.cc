#include <fcntl.h>
#include <poll.h>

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
  neofs::mount::CoalescedWakeups();
  neofs::mount::FailureAndDrain(runtime);
  neofs::mount::DirectoryGetattr(runtime);
  neofs::mount::DispatchTimings();
  neofs::mount::RebindBarrier();
  neofs::mount::RejectedOpen();
}
