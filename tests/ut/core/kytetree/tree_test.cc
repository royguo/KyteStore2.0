#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>

#include "disk_loop.h"
#include "kytestore/tree/blob.h"

namespace kytestore::tree::test {
using namespace std::chrono_literals;
static void Check(Status s) {
  if (!s.ok()) std::fprintf(stderr, "tree error %d %s\n", s.code, s.message.c_str());
  assert(s.ok());
}
struct TestStore final : Storage {
  std::string wal, manifest;                                            // Durable WAL and latest manifest.
  std::map<uint64_t, std::string> segments;                             // Immutable once published.
  bool lose_commit = false, lose_publish = false, fail_append = false;  // Faults only at durable boundaries.
  bool pause_commit = false, pause_append = false,
       pause_read = false;        // Deterministic storage races on a single SDK worker.
  BlobSdkEvent entered, release;  // Keep the disk call suspended while another operation runs.
  std::mutex segments_mutex;      // Allow concurrent reads and segment creation on different SDK workers.
  std::atomic<int> reads = 0;     // Count gathers independently of cache metrics.
  Status Load(std::string& m, std::string& w, std::vector<uint64_t>& ids) override {
    m = manifest;
    w = wal;
    for (auto& [id, _] : segments) ids.push_back(id);
    return {};
  }
  Status Read(std::span<Range> ranges) override {
    ++reads;
    if (pause_read) {
      pause_read = false;
      entered.Signal();
      Check(release.WaitFor(2s));
    }
    std::lock_guard lock(segments_mutex);
    for (auto& r : ranges) {
      if (!segments.contains(r.segment)) return {KYTESTORE_NOT_FOUND, {}};
      r.data = segments.at(r.segment).substr(r.offset, r.length);
    }
    return {};
  }
  Status Commit(std::string_view bytes) override {
    if (pause_commit) {
      pause_commit = false;
      entered.Signal();
      Check(release.WaitFor(2s));
    }
    wal += bytes;
    return lose_commit ? Status{KYTESTORE_IO_TIMEOUT, {}} : Status{};
  }
  Status Append(uint64_t seg, std::string_view bytes, bool) override {
    if (pause_append) {
      pause_append = false;
      entered.Signal();
      Check(release.WaitFor(2s));
    }
    std::lock_guard lock(segments_mutex);
    segments[seg] += bytes;
    return fail_append ? Status{KYTESTORE_IO_ERROR, {}} : Status{};
  }
  Status Publish(std::string_view head, uint64_t cut) override {
    manifest = head;
    if (lose_publish) return {KYTESTORE_IO_TIMEOUT, {}};
    wal.erase(0, cut);
    return {};
  }
  Status TrimTail(uint64_t n) override {
    wal.resize(n);
    return {};
  }
  Status Remove(uint64_t id) override {
    std::lock_guard lock(segments_mutex);
    segments.erase(id);
    return {};
  }
};
static std::string Key(uint64_t i) { return std::to_string(i + 100000); }
static void Fill(Tree& t, int count) {
  WriteBatch batch;
  for (int i = 0; i < count; ++i) batch.Put(Key(i), "initial");
  Check(t.Commit(batch));
}
static void Same(const ReadView& v, std::string_view key, std::string_view expected) {
  std::string value;
  Check(v.Get(key, value));
  assert(value == expected);
}
static void Compare(const ReadView& view, const std::map<std::string, std::string>& model) {
  std::vector<Record> rows;
  Check(view.Scan("", "", SIZE_MAX, rows));
  assert(rows.size() == model.size());
  size_t i = 0;
  for (auto& [k, v] : model) {
    assert(rows[i].key == k && rows[i].value == v);
    ++i;
  }
  std::vector<std::string> keys;
  for (int j = 0; j < 1000; ++j) keys.push_back(Key(j));
  ReadView::Results exact, prev;
  Check(view.MultiGet(keys, exact));
  Check(view.MultiFloor(keys, prev));
  for (size_t j = 0; j < keys.size(); ++j) {
    const auto& k = keys[j];
    assert(model.contains(k) == bool(exact[j]));
    if (exact[j]) assert(exact[j]->value == model.at(k));
    auto it = model.upper_bound(k);
    assert((it != model.begin()) == bool(prev[j]));
    if (prev[j]) {
      --it;
      assert(prev[j]->key == it->first && prev[j]->value == it->second);
    }
  }
}
static void Model(BlobSdkRuntime rt) {
  auto store = std::make_shared<TestStore>();
  std::unique_ptr<Tree> t, second;
  Options options{512, 2, 1u << 20};
  assert(Tree::Open({}, store, options, t).code == KYTESTORE_CLOSED);
  assert(Tree::Open(rt, store, {1}, t).code == KYTESTORE_INVALID_ARGUMENT);
  Check(Tree::Open(rt, store, options, t));
  assert(Tree::Open(rt, store, options, second).code == KYTESTORE_BUSY);
  WriteBatch big;
  big.Put("big", std::string(500, 'x'));
  assert(t->Commit(big).code == KYTESTORE_REQUEST_TOO_LARGE);
  ReadView rejected;
  assert(t->Read().Overlay(big, rejected).code == KYTESTORE_REQUEST_TOO_LARGE);
  assert(t->Read().Sequence() == 0);
  std::map<std::string, std::string> model;
  std::mt19937_64 random(7289);
  for (int step = 0; step < 500; ++step) {
    WriteBatch edits;
    for (int j = 0; j < 37; ++j) {
      auto k = Key(random() % 1000);
      if (random() % 3) {
        auto v = std::string(random() % 40, static_cast<char>(random()));
        edits.Put(k, v);
        model[k] = v;
      } else {
        edits.Delete(k);
        model.erase(k);
      }
    }
    if (step % 37 == 0) {
      auto view = t->Read();
      ReadView staged;
      Check(view.Overlay(edits, staged));
      Compare(staged, model);
      assert(view.Sequence() == static_cast<uint64_t>(step));
    }
    Check(t->Commit(edits, step));
    assert(t->Commit(edits, step).code == KYTESTORE_CONFLICT);
    if (step % 7 == 0) Check(t->Checkpoint(step % 35 == 0));
    if (step % 19 == 0) {
      t->Evict();
      Compare(t->Read(), model);
      t.reset();
      Check(Tree::Open(rt, store, options, t));
      Compare(t->Read(), model);
    }
  }
  Compare(t->Read(), model);
}
static void Boundaries(BlobSdkRuntime rt) {
  auto disk = std::make_shared<TestStore>();
  std::unique_ptr<Tree> t;
  Check(Tree::Open(rt, disk, {256}, t));
  Fill(*t, 500);
  Check(t->Checkpoint());
  auto old = t->Read();
  WriteBatch batch;
  batch.Put("", "");
  batch.Put(std::string("a\0b", 3), "binary");
  batch.Put(Key(3), "x");
  batch.Delete(Key(3));
  batch.Put(Key(3), "last");
  for (int i = 4; i < 490; ++i) batch.Delete(Key(i));
  Check(t->Commit(batch));
  Check(t->Checkpoint());
  t->Evict();
  Same(old, Key(4), "initial");
  auto current = t->Read();
  Same(current, Key(3), "last");
  Same(current, "", "");
  Same(current, std::string("a\0b", 3), "binary");
  Record r;
  Check(current.Floor(Key(489), r));
  assert(r.key == Key(3));
  assert(current.Floor(Key(489), r, Key(4)).code == KYTESTORE_NOT_FOUND);
  std::vector<Record> rows;
  Check(current.Scan(Key(3), Key(494), 2, rows, true));
  assert(rows.size() == 2 && rows[0].key == Key(490));
  Check(t->Checkpoint(true));
  assert(t->Stats().merges > 0);
  t->Evict();
  Same(old, Key(489), "initial");
  old = {};
  current = {};
  Check(t->Checkpoint());
  assert(disk->segments.size() == 1);
}
static void Failure(BlobSdkRuntime rt) {
  auto disk = std::make_shared<TestStore>();
  std::unique_ptr<Tree> t;
  Check(Tree::Open(rt, disk, {}, t));
  Fill(*t, 16);
  Check(t->Checkpoint());
  auto initial = t->Read();
  disk->lose_commit = true;
  WriteBatch b;
  b.Put("a", "1");
  b.Put("b", "2");
  b.Delete(Key(3));
  assert(t->Commit(b).code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(t->Commit(b).code == KYTESTORE_OUTCOME_UNKNOWN);
  Same(initial, Key(3), "initial");
  initial = {};
  t.reset();
  disk->lose_commit = false;
  auto valid = disk->wal;
  disk->wal += valid.substr(0, valid.size() - 1);
  Check(Tree::Open(rt, disk, {}, t));
  assert(disk->wal == valid && t->Stats().replayed == 1);
  Same(t->Read(), "a", "1");
  Same(t->Read(), "b", "2");
  disk->fail_append = true;
  assert(t->Checkpoint().code == KYTESTORE_IO_ERROR);
  t.reset();
  disk->fail_append = false;
  Check(Tree::Open(rt, disk, {}, t));
  Same(t->Read(), "b", "2");
  disk->lose_publish = true;
  assert(t->Checkpoint().code == KYTESTORE_OUTCOME_UNKNOWN);
  t.reset();
  disk->lose_publish = false;
  Check(Tree::Open(rt, disk, {}, t));
  assert(t->Stats().replayed == 0);
  Same(t->Read(), "a", "1");
  t.reset();
  disk->wal.back() ^= 1;
  assert(Tree::Open(rt, disk, {}, t).code == KYTESTORE_CORRUPTION);
  disk->wal.clear();
  disk->manifest.back() ^= 1;
  assert(Tree::Open(rt, disk, {}, t).code == KYTESTORE_CORRUPTION);
}
// Both writers derive a new extent and its acknowledgement from the same
// root. The second must wait for durability, recheck the sequence and lose.
static void ConditionalWriters(BlobSdkRuntime rt) {
  auto disk = std::make_shared<TestStore>();
  std::unique_ptr<Tree> tree;
  Check(Tree::Open(rt, disk, {}, tree));
  WriteBatch initial;
  initial.Put("extent", "old");
  initial.Put("watermark", "old");
  Check(tree->Commit(initial));
  const auto lsn = tree->Read().Sequence();
  auto commit = [&](const std::string& value) {
    WriteBatch edits;
    edits.Put("extent", value);
    edits.Put("watermark", value);
    return tree->Commit(edits, lsn);
  };
  BlobSdkEvent first, started, second;
  disk->pause_commit = true;
  Check(rt.Post([&](auto code) noexcept {
    assert(!code);
    Check(commit("winner"));
    first.Signal();
  }));
  Check(disk->entered.WaitFor(2s));
  Check(rt.Post([&](auto code) noexcept {
    assert(!code);
    started.Signal();
    assert(commit("stale").code == KYTESTORE_CONFLICT);
    second.Signal();
  }));
  Check(started.WaitFor(2s));
  Same(tree->Read(), "extent", "old");
  Same(tree->Read(), "watermark", "old");
  disk->release.Signal();
  Check(first.WaitFor(2s));
  Check(second.WaitFor(2s));
  tree.reset();
  Check(Tree::Open(rt, disk, {}, tree));
  assert(tree->Read().Sequence() == lsn + 1);
  Same(tree->Read(), "extent", "winner");
  Same(tree->Read(), "watermark", "winner");
}
static void Races(BlobSdkRuntime rt) {
  auto disk = std::make_shared<TestStore>();
  std::unique_ptr<Tree> t;
  Check(Tree::Open(rt, disk, {}, t));
  Fill(*t, 100);
  disk->pause_append = true;
  BlobSdkEvent done;
  Check(rt.Post([&](auto code) noexcept {
    assert(!code);
    Check(t->Checkpoint());
    done.Signal();
  }));
  Check(disk->entered.WaitFor(2s));
  WriteBatch b;
  b.Put(Key(3), "new");
  b.Put(Key(59), "new");
  Check(t->Commit(b));
  disk->release.Signal();
  Check(done.WaitFor(2s));
  assert(t->Stats().checkpoint_lsn == 1 && t->Read().Sequence() == 2);
  t.reset();
  Check(Tree::Open(rt, disk, {}, t));
  assert(t->Stats().replayed == 1);
  Same(t->Read(), Key(3), "new");
  Check(t->Checkpoint());
  assert(t->Stats().delta_fragments);
  disk->pause_read = true;
  disk->entered = {};
  disk->release = {};
  t->Evict();
  BlobSdkEvent first, second;
  Check(rt.Post([&](auto code) noexcept {
    assert(!code);
    Same(t->Read(), Key(3), "new");
    first.Signal();
  }));
  Check(disk->entered.WaitFor(2s));
  Check(rt.Post([&](auto code) noexcept {
    assert(!code);
    Same(t->Read(), Key(59), "new");
    second.Signal();
  }));
  for (int i = 0; i < 100 && !t->Stats().shared_reads; ++i) BlobSdkEvent{}.WaitFor(100us);
  assert(t->Stats().shared_reads == 1);
  disk->release.Signal();
  Check(first.WaitFor(2s));
  Check(second.WaitFor(2s));
  assert(t->Stats().delta_reads == 1);
}

static void Disk(BlobSdkRuntime rt, DiskDispatch dispatch, const std::string& path) {
  std::shared_ptr<Storage> storage, duplicate;
  Check(OpenLocalStorage(path, dispatch, storage));
  assert(OpenLocalStorage(path, dispatch, duplicate).code == KYTESTORE_BUSY);
  std::unique_ptr<Tree> tree;
  Options opts{512, 2, 65536, 4096, 4096, 4};
  Check(Tree::Open(rt, storage, opts, tree));
  for (int j = 0; j < 100; ++j) {
    WriteBatch b;
    for (int i = 0; i < 64; ++i) b.Put(Key(64 * j + i), "v");
    Check(tree->Commit(b));
  }
  Check(tree->Checkpoint());
  auto stats = tree->Stats();
  assert(stats.background_runs && stats.cache_bytes + stats.dirty_bytes <= opts.memory_bytes);
  Check(tree->Close());
  tree.reset();
  storage.reset();
  Check(OpenLocalStorage(path, dispatch, storage));
  Check(Tree::Open(rt, storage, opts, tree));
  tree->Evict();
  std::vector<Record> rows;
  Check(tree->Read().Scan("", "", 7000, rows));
  assert(rows.size() == 6400);
  for (size_t j = 0; j < rows.size(); ++j) assert(rows[j].key == Key(j) && rows[j].value == "v");
  assert(tree->Stats().base_reads > 0);
}
// Simulate loss of the entire writer after its acknowledged WAL append.
// No close, checkpoint or C++ destructor runs in the child.
static void Crash(const std::string& path) {
  const auto pid = fork();
  assert(pid >= 0);
  if (!pid) {
    Sdk sdk;
    SdkOptions o{"127.0.0.1:1"};
    o.cpu_budget = 1;
    o.max_memory_bytes = 128ull << 20;
    BlobSdkRuntime rt;
    Check(sdk.Initialize(o));
    Check(sdk.GetRuntime(rt));
    bench::DiskLoop loop;
    Check(loop.Run(rt, [&]() -> Status {
      std::shared_ptr<Storage> store;
      Check(OpenLocalStorage(path, loop.Dispatcher(), store));
      std::unique_ptr<Tree> t;
      Check(Tree::Open(rt, store, {}, t));
      Fill(*t, 1024);
      Check(t->Checkpoint());
      WriteBatch b;
      b.Put(Key(0), "first");
      b.Put(Key(1023), "last");
      b.Delete(Key(1));
      Check(t->Commit(b));
      _exit(42);
    }));
    _exit(1);
  }
  int code = 0;
  assert(waitpid(pid, &code, 0) == pid && WIFEXITED(code) && WEXITSTATUS(code) == 42);
  std::ofstream torn(path + "/kyte-wal", std::ios::app | std::ios::binary);
  torn << "torn";
  assert(torn.good());
}
static void RecoverCrash(const std::string& path, DiskDispatch disk, BlobSdkRuntime rt) {
  std::shared_ptr<Storage> store;
  std::unique_ptr<Tree> t;
  Check(OpenLocalStorage(path, disk, store));
  assert(Tree::Open(rt, store, {512}, t).code == KYTESTORE_CONFLICT);
  Check(Tree::Open(rt, store, {}, t));
  assert(t->Stats().replayed == 1);
  Same(t->Read(), Key(0), "first");
  Same(t->Read(), Key(1023), "last");
  std::string value;
  assert(t->Read().Get(Key(1), value).code == KYTESTORE_NOT_FOUND);
  WriteBatch next;
  next.Put(Key(2), "after-restart");
  Check(t->Commit(next));
  t.reset();
  Check(Tree::Open(rt, store, {}, t));
  Same(t->Read(), Key(2), "after-restart");
  assert(t->Read().Sequence() == 3);
}

// Ingress from a native caller selects four different SDK workers. A tear
// between two far-apart leaves is observable even with evictions and repacks.
static void Concurrent() {
  Sdk sdk;
  SdkOptions o{"127.0.0.1:1"};
  o.cpu_budget = 4;
  o.io_threads = 4;
  o.max_memory_bytes = 256ull << 20;
  BlobSdkRuntime rt;
  Check(sdk.Initialize(o));
  Check(sdk.GetRuntime(rt));
  auto disk = std::make_shared<TestStore>();
  std::unique_ptr<Tree> t;
  Check(Tree::Open(rt, disk, {512, 2, 1 << 20, 4096}, t));
  Fill(*t, 1024);
  Check(t->Checkpoint());
  BlobSdkEvent start, done[4], begun[4];
  for (unsigned id = 0; id < 4; ++id)
    Check(rt.Post(
        [&, id](auto code) noexcept {
          assert(!code && rt.CurrentWorker() == id);
          begun[id].Signal();
          Check(start.WaitFor(10s));
          for (int n = 0; n < 800; ++n) {
            if (!id) {
              WriteBatch b;
              b.Put(Key(0), Key(n));
              b.Put(Key(1023), Key(n));
              Check(t->Commit(b));
              if (n % 59 == 0) Check(t->Checkpoint(n % 118 == 0));
            } else {
              auto v = t->Read();
              std::string left, right;
              Check(v.Get(Key(0), left));
              if (n % 20 == 0) t->Evict();
              Check(v.Get(Key(1023), right));
              assert(left == right);
            }
          }
          done[id].Signal();
        },
        id));
  for (auto& event : begun) Check(event.WaitFor(10s));
  start.Signal();
  for (auto& event : done) Check(event.WaitFor(15s));
  Same(t->Read(), Key(1023), Key(799));
  Check(t->Close());
}

// A sparse edit over many full chains used to expand every base at once
// and reject the batch even after a clean checkpoint. Each overlay fits.
static void Pressure(BlobSdkRuntime rt) {
  auto disk = std::make_shared<TestStore>();
  std::unique_ptr<Tree> t;
  Options o{1024, 1, 65536, 1u << 20, 4096, 128};
  Check(Tree::Open(rt, disk, o, t));
  for (int first = 0; first < 4096; first += 64) {
    WriteBatch batch;
    for (int i = first; i < first + 64; ++i) batch.Put(Key(i), "initial");
    Check(t->Commit(batch));
  }
  Check(t->Checkpoint(true));
  auto saved = t->Read();
  for (int round = 0; round < 4; ++round) {
    WriteBatch batch;
    for (int i = 0; i < 4096; i += 40) batch.Put(Key(i), Key(round));
    Check(t->Commit(batch));
    auto stats = t->Stats();
    assert(stats.cache_bytes + stats.dirty_bytes <= o.memory_bytes);
    Check(t->Checkpoint());
    assert(t->Stats().delta_fragments <= t->Stats().pages);
    t->Evict();
    for (int i = 0; i < 4096; i += 40) {
      Same(t->Read(), Key(i), Key(round));
      Same(saved, Key(i), "initial");
    }
  }
  saved = {};
  t.reset();
  Check(Tree::Open(rt, disk, o, t));
  Same(t->Read(), Key(4080), Key(3));
  WriteBatch too_big;
  for (int i = 0; i < 5000; ++i) too_big.Put(Key(i), std::string(64, 'v'));
  auto before = t->Read().Sequence();
  assert(t->Commit(too_big).code == KYTESTORE_OUT_OF_MEMORY);
  assert(t->Read().Sequence() == before);
  Same(t->Read(), Key(4080), Key(3));
}

static void RecoveryBudget(BlobSdkRuntime rt) {
  auto disk = std::make_shared<TestStore>();
  std::unique_ptr<Tree> t;
  Check(Tree::Open(rt, disk, {}, t));
  for (int i = 0; i < 128; ++i) {
    WriteBatch b;
    for (int j = 0; j < 100; ++j) b.Put(Key(100 * i + j), Key(i));
    Check(t->Commit(b));
  }
  t.reset();
  Options o;
  o.memory_bytes = 65536;
  Check(Tree::Open(rt, disk, o, t));
  assert(t->Stats().replayed == 128 && t->Stats().checkpoints > 1);
  Check(t->Checkpoint());
  t.reset();
  Check(Tree::Open(rt, disk, o, t));
  for (int i = 0; i < 128; ++i) Same(t->Read(), Key(100 * i), Key(i));
  t->Evict();
  for (auto& [id, bytes] : disk->segments) bytes[0] ^= 1;
  std::vector<Record> rows;
  assert(t->Read().Scan("", "", SIZE_MAX, rows).code == KYTESTORE_CORRUPTION);
}

// Compare both gather paths against bytewise ordering. Fixed-width keys can
// have the same trailing four bytes in different prefixes or contain NULs.
static void PackedLookup(BlobSdkRuntime rt) {
  auto disk = std::make_shared<TestStore>();
  std::unique_ptr<Tree> tree;
  Options opts{512};
  Check(Tree::Open(rt, disk, opts, tree));
  using Model = std::map<std::string, std::string>;
  Model model;
  std::vector<std::string> probes{"", "b", std::string(20, '\xff')};
  auto key = [](uint32_t n) {
    std::string k(17, '\0');
    k[0] = static_cast<char>(n % 3 + 'a');
    const uint32_t tail = (n / 3) * 0x1000003u;
    for (unsigned i = 0; i < 4; ++i) k[16 - i] = static_cast<char>(tail >> (8 * i));
    return k;
  };
  WriteBatch initial;
  for (unsigned i = 0; i < 3300; ++i) {
    auto k = key(i);
    probes.push_back(k);
    if (i % 7 == 0) probes.push_back(k + "extra");
    if (i % 5 == 0) continue;
    model[k] = i % 2 ? std::string(40, char(i)) : std::string{};
    initial.Put(k, model[k]);
  }
  Check(tree->Commit(initial));
  auto compare = [&](const ReadView& view, const Model& expected) {
    ReadView::Results exact, floor;
    Check(view.MultiGet(probes, exact));
    Check(view.MultiFloor(probes, floor));
    assert(exact.size() == probes.size() && floor.size() == probes.size());
    for (size_t i = 0; i < probes.size(); ++i) {
      auto& k = probes[i];
      assert(bool(exact[i]) == expected.contains(k));
      if (exact[i]) assert(exact[i]->key == k && exact[i]->value == expected.at(k));
      auto it = expected.upper_bound(k);
      assert(bool(floor[i]) == (it != expected.begin()));
      if (floor[i]) {
        --it;
        assert(floor[i]->key == it->first && floor[i]->value == it->second);
      }
    }
  };
  std::sort(probes.begin(), probes.end());
  auto before = tree->Read();
  auto baseline = model;
  compare(before, model);
  Check(tree->Checkpoint());
  WriteBatch edits;
  for (int i = 3299; i >= 0; i -= 3) {
    auto k = key(i);
    edits.Put(k, "shadow");
    edits.Delete(k);
    model.erase(k);
    if (i % 4 == 0) {
      model[k] = std::string("x\0y", 3);
      edits.Put(k, model.at(k));
    }
  }
  for (auto& k : std::vector<std::string>{"", "b", key(21) + "extra"}) {
    edits.Put(k, "short or mixed");
    model[k] = "short or mixed";
  }
  Check(tree->Commit(edits));
  std::mt19937 gen(77);
  std::shuffle(probes.begin(), probes.end(), gen);
  compare(before, baseline);
  compare(tree->Read(), model);
  // Repeated predecessors in a single page cross the per-gather fold
  // threshold. A newer tombstone must also hide the previous value.
  const auto shuffled = probes;
  probes.assign(513, key(33));
  compare(tree->Read(), model);
  before = {};
  tree.reset();
  Check(Tree::Open(rt, disk, opts, tree));
  assert(tree->Stats().replayed == 1);
  compare(tree->Read(), model);
  probes = shuffled;
  compare(tree->Read(), model);
  Check(tree->Checkpoint(true));
  tree->Evict();
  std::sort(probes.begin(), probes.end());
  compare(tree->Read(), model);
}

static void FrozenBase(BlobSdkRuntime rt, bool split) {
  auto disk = std::make_shared<TestStore>();
  std::unique_ptr<Tree> t;
  Options options{4096};
  Check(Tree::Open(rt, disk, options, t));
  // Force an unflushed base then leave a live overlay at the freeze point.
  Fill(*t, 120);
  WriteBatch first;
  first.Put(Key(1), "before");
  Check(t->Commit(first));
  auto frozen = t->Read();
  disk->pause_append = true;
  BlobSdkEvent done;
  Check(rt.Post([&](auto code) noexcept {
    assert(!code);
    Check(t->Checkpoint());
    done.Signal();
  }));
  Check(disk->entered.WaitFor(2s));
  WriteBatch change;
  change.Put(Key(2), "after");
  change.Delete(Key(3));
  if (split)
    for (int i = 120; i < 500; ++i) change.Put(Key(i), Key(i));
  Check(t->Commit(change));
  auto bytes = t->Stats().dirty_bytes;
  disk->release.Signal();
  Check(done.WaitFor(2s));
  auto flushed = t->Stats();
  assert(flushed.checkpoint_lsn == 2 && flushed.lsn == 3);
  if (split)
    assert(flushed.dirty_bytes == bytes && flushed.pages > 1);
  else
    assert(flushed.dirty_bytes < bytes);
  Same(frozen, Key(2), "initial");
  Same(frozen, Key(3), "initial");
  auto verify = [&] {
    Same(t->Read(), Key(1), "before");
    Same(t->Read(), Key(2), "after");
    std::string value;
    assert(t->Read().Get(Key(3), value).code == KYTESTORE_NOT_FOUND);
    Same(t->Read(), Key(119), "initial");
    if (split) Same(t->Read(), Key(499), Key(499));
  };
  t->Evict();
  verify();
  Check(t->Checkpoint());
  if (!split) assert(t->Stats().page_bytes - flushed.page_bytes < 512);
  frozen = {};
  t.reset();
  Check(Tree::Open(rt, disk, options, t));
  verify();
}

// The host sequencer (e.g. an NM shard) already supplies the execution
// context. Even the emergency spill path must not enqueue work behind it.
static void Sequenced() {
  {
    auto hot = std::make_shared<TestStore>();
    std::unique_ptr<Tree> tree;
    Check(Tree::OpenSequenced(hot, {}, tree));
    // Force an unpublished base and then one active delta. A matching
    // tombstone must win even if the cursor resumes at that exact key.
    Fill(*tree, 500);
    WriteBatch b;
    b.Delete(Key(1));
    b.Delete(Key(3));
    b.Put(Key(2), "winner");
    b.Put(Key(2) + "a", "between");
    Check(tree->Commit(b));
    for (int i = 0; i < 2; ++i) {
      if (i) Check(tree->Checkpoint());
      auto v = tree->Read();
      std::vector<Record> rows;
      Check(v.Scan(Key(1), Key(5), 8, rows, true));
      assert(rows.size() == 3 && rows[0].value == "winner" && rows[1].value == "between" && rows[2].key == Key(4));
      Check(v.Scan(Key(2), Key(4), 1, rows, true));
      assert(rows.size() == 1 && rows[0].value == "between");
      std::vector<std::string> keys{Key(1), Key(2), Key(3), Key(2) + "a", Key(4)};
      ReadView::Results out;
      Check(v.MultiGet(keys, out));
      assert(out.size() == 5 && !out[0] && out[1]->value == "winner" && !out[2] && out[3]->value == "between" &&
             out[4]->value == "initial");
    }
  }
  auto store = std::make_shared<TestStore>();
  Options options;
  options.memory_bytes = 0;
  options.page_bytes = 8192;
  std::unique_ptr<Tree> tree;
  Check(Tree::OpenSequenced(store, options, tree));
  WriteBatch batch;
  for (int i = 0; i < 1024; ++i) batch.Put(Key(i), std::string(100, 'x'));
  Check(tree->Commit(batch));
  auto snapshot = tree->Stats();
  assert(snapshot.lsn == 1 && snapshot.checkpoint_lsn == 1 && snapshot.checkpoints == 2);
  assert(!snapshot.dirty_bytes && !snapshot.cache_bytes && !snapshot.background_runs);
  assert(snapshot.live_page_bytes > 100 * 1024 && store->wal.empty());
  auto edit = [&] {
    WriteBatch b;
    b.Delete(Key(0));
    b.Put(Key(700), "latest");
    return b;
  };
  Check(tree->Commit(edit()));
  Check(tree->Checkpoint());
  const auto live = tree->Stats();
  assert(live.delta_pages && live.delta_writes && live.delta_bytes && !live.background_runs);
  tree.reset();
  Check(Tree::OpenSequenced(store, options, tree));
  assert(tree->Stats().live_page_bytes == live.live_page_bytes);
  assert(tree->Stats().delta_pages == live.delta_pages);
  std::string value;
  assert(tree->Read().Get(Key(0), value).code == KYTESTORE_NOT_FOUND);
  Same(tree->Read(), Key(700), "latest");
  assert(!tree->Stats().cache_bytes);

  // Once durable, failure to spill a large batch is ambiguous. No
  // second writer is admitted until the WAL has been replayed in full.
  store->fail_append = true;
  auto status = tree->Commit(batch);
  assert(status.code == KYTESTORE_OUTCOME_UNKNOWN && !store->wal.empty());
  assert(!tree->Commit(edit()).ok());
  tree.reset();
  store->fail_append = false;
  Check(Tree::OpenSequenced(store, options, tree));
  Same(tree->Read(), Key(0), std::string(100, 'x'));
  Same(tree->Read(), Key(700), std::string(100, 'x'));
  assert(tree->Stats().lsn == 3 && !tree->Stats().background_runs);
}
static void PreparedWrites(BlobSdkRuntime rt) {
  auto store = std::make_shared<TestStore>();
  std::unique_ptr<Tree> tree;
  Options o;
  o.memory_bytes = 65536;
  Check(Tree::OpenSequenced(store, o, tree));
  {
    WriteBatch batch;
    PreparedCommit pending, stale;
    assert(tree->Prepare(batch, pending).code == KYTESTORE_INVALID_ARGUMENT);
    batch.Put("a", "tentative");
    Check(tree->Prepare(batch, pending));
    Check(tree->Prepare(batch, stale));
    assert(tree->Prepare(batch, pending).code == KYTESTORE_INVALID_ARGUMENT);
    auto view = pending.View();
    assert(view.Sequence() == 1 && !tree->Read().Sequence() && store->wal.empty() && pending.Bytes());
    Same(view, "a", "tentative");
    WriteBatch next;
    next.Put("b", "private");
    ReadView child;
    Check(view.Overlay(next, child));
    Same(child, "b", "private");
    store->pause_commit = true;
    BlobSdkEvent done;
    Check(rt.Post([&](auto code) noexcept {
      assert(!code);
      Check(tree->CommitPrepared(std::move(pending)));
      done.Signal();
    }));
    Check(store->entered.WaitFor(2s));
    assert(tree->Read().Sequence() == 0);
    Same(view, "a", "tentative");
    store->release.Signal();
    Check(done.WaitFor(2s));
    const auto bytes = store->wal.size();
    assert(tree->CommitPrepared(std::move(pending)).code == KYTESTORE_INVALID_ARGUMENT);
    assert(tree->CommitPrepared(std::move(stale)).code == KYTESTORE_CONFLICT);
    assert(store->wal.size() == bytes);
    std::string value;
    assert(tree->Read().Get("b", value).code == KYTESTORE_NOT_FOUND);
    Same(tree->Read(), "a", "tentative");
    Check(tree->Prepare(next, pending));
    Check(tree->Checkpoint());
    assert(tree->CommitPrepared(std::move(pending)).code == KYTESTORE_CONFLICT);
  }
  WriteBatch large;
  for (unsigned i = 0; i < 1000; ++i) large.Put(Key(i), std::string(128, 'a'));
  PreparedCommit big;
  Check(tree->Prepare(large, big));
  assert(big.RequiresCheckpoint());
  Check(tree->CommitPrepared(std::move(big)));
  assert(tree->Stats().lsn == 2 && tree->Stats().checkpoint_lsn == 2);
  WriteBatch edit;
  edit.Put("a", "durable");
  PreparedCommit lost;
  Check(tree->Prepare(edit, lost));
  store->lose_commit = true;
  auto error = tree->CommitPrepared(std::move(lost));
  assert(error.code == KYTESTORE_OUTCOME_UNKNOWN && error.cause_code == KYTESTORE_IO_TIMEOUT);
  assert(tree->Stats().lsn == 2);
  assert(tree->Commit(edit).code == KYTESTORE_OUTCOME_UNKNOWN);
  tree.reset();
  store->lose_commit = false;
  Check(Tree::OpenSequenced(store, o, tree));
  Same(tree->Read(), "a", "durable");
  assert(tree->Stats().lsn == 3);
}
static int Run() {
  Sequenced();
  std::string path = std::filesystem::temp_directory_path().string() + "/kyte-tree-crash-XXXXXX";
  assert(mkdtemp(path.data()));
  Crash(path);
  Concurrent();
  Sdk sdk;
  SdkOptions o{"127.0.0.1:1"};
  o.cpu_budget = 1;
  o.max_memory_bytes = 128ull << 20;
  BlobSdkRuntime rt;
  Check(sdk.Initialize(o));
  Check(sdk.GetRuntime(rt));
  std::string tmp = std::filesystem::temp_directory_path().string() + "/kyte-tree-ut-XXXXXX";
  assert(mkdtemp(tmp.data()));
  auto uninitialized = std::make_shared<Sdk>();
  std::shared_ptr<Storage> invalid;
  for (auto name : {"", "one.two", "../x", "bad name"})
    assert(OpenBlobStorage(uninitialized, 1, name, {}, invalid).code == KYTESTORE_INVALID_ARGUMENT);
  for (auto ns : {0, 256})
    assert(OpenBlobStorage(uninitialized, ns, "ok", {}, invalid).code == KYTESTORE_INVALID_ARGUMENT);
  for (auto opts : {BlobOptions{299, 3}, BlobOptions{10000, 65}, BlobOptions{300, 0}})
    assert(OpenBlobStorage(uninitialized, 1, "ok", opts, invalid).code == KYTESTORE_INVALID_ARGUMENT);
  assert(!invalid);
  bench::DiskLoop loop;
  Check(loop.Run(rt, [&]() -> Status {
    assert(rt.CurrentWorker() == 0);
    RecoverCrash(path, loop.Dispatcher(), rt);
    Model(rt);
    PackedLookup(rt);
    FrozenBase(rt, false);
    FrozenBase(rt, true);
    Pressure(rt);
    RecoveryBudget(rt);
    Boundaries(rt);
    Failure(rt);
    PreparedWrites(rt);
    ConditionalWriters(rt);
    Races(rt);
    Disk(rt, loop.Dispatcher(), tmp);
    return {};
  }));
  std::filesystem::remove_all(tmp);
  std::filesystem::remove_all(path);
  return 0;
}
}  // namespace kytestore::tree::test
int main() { return kytestore::tree::test::Run(); }
