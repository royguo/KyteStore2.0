#include <fcntl.h>
#include <poll.h>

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
  int Execute() override { return work_(); }
  void Reply(int error) override { reply_(error); }

 private:
  std::function<int()> work_;       // Can suspend or throw on the runtime.
  std::function<void(int)> reply_;  // Records effects on the dispatch thread.
};

static void CompletionOrder(const kytestore::BlobSdkRuntime& runtime) {
  sdk::ClientStats limits;
  limits.max_calls = 4;
  limits.settings.async_read_depth = 10;
  MetadataWindow window(runtime, limits);
  CHECK(window.Limit() == 2);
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

static void RejectedOpen() {
  sdk::Client client;
  Mount mount(client);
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
  errors.clear();
  ops.lookup(req, info.inode, "short-lived");
  mount.metadata.Drain();
  CHECK((errors == std::vector<int>{ESTALE}));
}
}  // namespace neofs::mount

int main() {
  auto runtime = neofs::test::OneWorker();
  neofs::mount::CompletionOrder(runtime);
  neofs::mount::FailureAndDrain(runtime);
  neofs::mount::RejectedOpen();
}
