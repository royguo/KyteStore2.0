#include "kytestore/tree/blob.h"

#include <unistd.h>

#include <array>
#include <cassert>
#include <chrono>
#include <cstdio>

#include "kytestore/tree/tree.h"

namespace kytestore::tree::test {
using namespace std::chrono_literals;
static void Check(Status s, int line) {
  if (!s.ok())
    std::fprintf(stderr, "tree Blob test line=%d status=%d cause=%d %s\n", line, s.code, s.cause_code,
                 s.message.c_str());
  assert(s.ok());
}
#define CHECK_TREE(expr) Check((expr), __LINE__)

static WriteBatch Put(std::string value) {
  WriteBatch batch;
  batch.Put("key", std::move(value));
  return batch;
}
static void Expect(const ReadView& view, std::string expected) {
  std::string value;
  CHECK_TREE(view.Get("key", value));
  assert(value == expected);
}
static void Pause(std::chrono::milliseconds interval) {
  assert(BlobSdkEvent{}.WaitFor(interval).code == KYTESTORE_DEADLINE_EXCEEDED);
}
static void TestRecovery(const std::shared_ptr<Sdk>& sdk, const BlobSdkRuntime& runtime, bool crash) {
  std::shared_ptr<Storage> store, other;
  std::unique_ptr<Tree> tree;
  const BlobOptions options{1500, 3};
  auto open = [&] { return OpenBlobStorage(sdk, 1, "replay", options, store); };
  if (crash) {
    CHECK_TREE(open());
    CHECK_TREE(Tree::Open(runtime, store, {}, tree));
    CHECK_TREE(tree->Commit(Put("checkpoint")));
    CHECK_TREE(tree->Checkpoint());
    CHECK_TREE(tree->Commit(Put("acknowledged")));
    // Simulate a large interrupted append after the last confirmed frame.
    CHECK_TREE(store->Commit("partial"));
    _exit(42);
  }
  auto s = open();
  for (int i = 0; i < 60 && s.code == KYTESTORE_BUSY; ++i) {
    Pause(50ms);
    s = open();
  }
  CHECK_TREE(s);
  CHECK_TREE(Tree::Open(runtime, store, {}, tree));
  assert(tree->Stats().replayed == 1);
  Expect(tree->Read(), "acknowledged");
  // A single runtime worker must be able to renew the lease while idle.
  Pause(1800ms);
  assert(OpenBlobStorage(sdk, 1, "replay", options, other).code == KYTESTORE_BUSY && !other);
  CHECK_TREE(tree->Commit(Put("after-repair")));
  CHECK_TREE(tree->Close());
  tree.reset();
  store.reset();
  CHECK_TREE(open());
  CHECK_TREE(Tree::Open(runtime, store, {}, tree));
  assert(tree->Stats().replayed == 2);
  auto pinned = tree->Read();
  CHECK_TREE(tree->Commit(Put("after-compaction")));
  CHECK_TREE(tree->Checkpoint(true));
  tree->Evict();
  Expect(pinned, "after-repair");
  Expect(tree->Read(), "after-compaction");
  tree.reset();
  store.reset();
  assert(OpenBlobStorage(sdk, 1, "replay", options, other).code == KYTESTORE_BUSY);
  pinned = {};
  CHECK_TREE(open());
  CHECK_TREE(Tree::Open(runtime, store, {}, tree));
  Expect(tree->Read(), "after-compaction");
  // Force a lease loss independently of the append handle. It must close
  // admission even when MS is available and the old handle still exists.
  kytestore_lease_state_t lease{};
  CHECK_TREE(sdk->InspectLease(1, "kytetree.replay", lease));
  CHECK_TREE(sdk->ReleaseLease(1, "kytetree.replay", lease));
  Pause(1700ms);
  assert(tree->Flush().code == KYTESTORE_UNAVAILABLE);
  std::string stale;
  assert(tree->Read().Get("key", stale).code == KYTESTORE_CLOSED);
  assert(tree->Commit(Put("stale")).code == KYTESTORE_UNAVAILABLE);
  tree.reset();
  store.reset();
  CHECK_TREE(open());
  CHECK_TREE(Tree::Open(runtime, store, {}, tree));
  Expect(tree->Read(), "after-compaction");
}
static void TestStore(const std::shared_ptr<Sdk>& sdk) {
  std::shared_ptr<Storage> store;
  std::string manifest, wal;
  std::vector<uint64_t> ids;
  auto mount = [&] {
    store.reset();
    CHECK_TREE(OpenBlobStorage(sdk, 1, "switch", {}, store));
    CHECK_TREE(store->Load(manifest, wal, ids));
  };
  mount();
  CHECK_TREE(store->Publish("m1", 0));
  CHECK_TREE(store->Commit("covered"));
  CHECK_TREE(store->Append(11, "page", false));
  CHECK_TREE(store->Commit("after-freeze"));
  CHECK_TREE(store->Append(11, "tail", true));
  CHECK_TREE(store->Publish("m2", 7));
  assert(!store->Publish("bad", 13).ok());
  mount();
  assert(manifest == "m2" && wal == "after-freeze" && ids == std::vector<uint64_t>{11});
  std::array<Storage::Range, 2> ranges{{{11, 4, 4, {}}, {11, 0, 4, {}}}};
  CHECK_TREE(store->Read(ranges));
  assert(ranges[0].data == "tail" && ranges[1].data == "page");
  std::vector<Storage::Range> gathered(KYTESTORE_BLOB_MAX_READ_RANGES + 1, {11, 1, 4, {}});
  CHECK_TREE(store->Read(gathered));
  for (auto& r : gathered) assert(r.data == "aget");
  CHECK_TREE(store->TrimTail(5));
  CHECK_TREE(store->Remove(11));
  // Leave an orphan head as if a writer stopped after CreateBlob and
  // before publishing. Its high sequence must never override the MS head.
  kytestore_lease_state_t grant{};
  CHECK_TREE(sdk->InspectLease(1, "kytetree.switch", grant));
  const auto name = "kytetree.switch.h." + std::to_string(grant.fence) + ".10000";
  BlobCreateOptions options;
  options.capacity_bytes = 1 << 20;
  options.blob_name = name;
  BlobId candidate{};
  CHECK_TREE(sdk->CreateBlob(options, candidate));
  mount();
  assert(manifest == "m2" && wal == "after" && ids.empty());
  assert(!store->Read(ranges).ok());
  // A missing live head is corruption. A fresh empty tree must never
  // replace previously acknowledged state in this case.
  store.reset();
  BlobListPage page;
  CHECK_TREE(sdk->ListBlobs("kytetree.switch.h.", "", 16, page, 1));
  assert(page.entries.size() == 1);
  auto& head = page.entries.front();
  CHECK_TREE(sdk->UnlinkBlob(head.id, head.name));
  CHECK_TREE(OpenBlobStorage(sdk, 1, "switch", {}, store));
  assert(store->Load(manifest, wal, ids).code == KYTESTORE_CORRUPTION);
}
static void TestCorruption(const std::shared_ptr<Sdk>& sdk, const BlobSdkRuntime& runtime) {
  std::shared_ptr<Storage> store;
  std::unique_ptr<Tree> tree;
  CHECK_TREE(OpenBlobStorage(sdk, 1, "corrupt", {}, store));
  CHECK_TREE(Tree::Open(runtime, store, {}, tree));
  CHECK_TREE(tree->Commit(Put("confirmed")));
  // A complete malformed header is an error, not a torn final append.
  CHECK_TREE(store->Commit(std::string(24, 'x')));
  tree.reset();
  assert(Tree::Open(runtime, store, {}, tree).code == KYTESTORE_CORRUPTION);
  assert(!tree);
}
static int Run(const char* coordinator, bool crash) {
  auto sdk = std::make_shared<Sdk>();
  SdkOptions options{coordinator};
  options.cpu_budget = 1;
  options.max_memory_bytes = 256ull << 20;
  CHECK_TREE(sdk->Initialize(options));
  BlobSdkRuntime runtime;
  CHECK_TREE(sdk->GetRuntime(runtime));
  BlobSdkEvent done;
  CHECK_TREE(runtime.Post([&](kytestore_status_t code) noexcept {
    assert(!code);
    TestRecovery(sdk, runtime, crash);
    TestStore(sdk);
    TestCorruption(sdk, runtime);
    done.Signal();
  }));
  CHECK_TREE(done.WaitFor(40s));
  return 0;
}
}  // namespace kytestore::tree::test
int main(int argc, char** argv) {
  assert(argc == 3);
  return kytestore::tree::test::Run(argv[1], std::string_view(argv[2]) == "crash");
}
