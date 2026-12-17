#include <algorithm>
#include <array>
#include <random>
#include <set>

#include "check.h"
#include "index/delta.h"
#include "index/directory.h"
#include "memory.h"
#include "sdk/io/batch.h"
#include "server/group.h"
#include "server/request_group.h"

namespace neofs::test {
static void RemoteAnchors() {
  const Inode anchor = kStriped | (Inode{7} << 16) | 1;
  const Inode second = anchor + (Inode{1} << 16);
  Parents parents(0, 512);
  parents.Remember(anchor);
  CHECK(parents.Confirmed(anchor));
  parents.Attach(anchor, second);
  for (unsigned i = 0; i < 200; ++i) {
    auto id = second + (Inode{i} << 16);
    parents.Remember(id);
    CHECK(parents.Confirmed(id));  // Promote competing anchors through the protected queue too.
  }
  CHECK(!parents.Confirmed(anchor) && parents.Links().size() == 1);
  CHECK(parents.Contains(anchor) && parents.Contains(second) && parents.Ancestor(anchor) == kRoot);
  parents.Attach(kRoot, 0);
  CHECK(!parents.Contains(anchor) && !parents.Contains(second));
  parents.Attach(anchor - 1, 0);  // A local anchor still needs a real directory record.
  CHECK(!parents.Contains(anchor - 1));

  Config c;
  c.options.shard_count = 2;
  Memory disk;
  std::string name = "child";
  while (Route(anchor, name, 2) != c.shard) name += 'x';
  {
    RawIndex d(c, disk);
    OK(d.Open());
    CHECK(!d.Confirmed(anchor));
    Request create{Op::Mkdir, anchor, name};
    Run(d, create, KYTESTORE_NOT_FOUND);
    d.Remember(anchor);
    d.Attach(create);
    Run(d, create);
    d.Remember(second);  // No durable entry proves this empty anchor after restart.
  }
  RawIndex reopened(c, disk);
  OK(reopened.Open());
  CHECK(reopened.Confirmed(anchor) && !reopened.Confirmed(second));
  Request lookup{Op::Lookup, anchor, name};
  reopened.Attach(lookup);
  CHECK(Run(reopened, lookup).entries.front().directory);
}

static void Semantics() {
  Memory disk;
  Config c;
  RawIndex d(c, disk);
  OK(d.Open());
  auto a = Run(d, {Op::Mkdir, kRoot, "a"}).entries[0].inode;
  auto b = Run(d, {Op::Mkdir, a, "b"}).entries[0].inode;
  Run(d, {Op::Mkdir, kRoot, "a"}, KYTESTORE_ALREADY_EXISTS);
  Run(d, {Op::Rename, kRoot, "a", b, "cycle"}, KYTESTORE_INVALID_ARGUMENT);
  Run(d, {Op::Rmdir, kRoot, "a"}, KYTESTORE_BUSY);
  Run(d, {Op::Unlink, a, "b"}, KYTESTORE_INVALID_ARGUMENT);
  std::string bytes("a\0b", 3);
  auto id = Run(d, {Op::Create, a, "x", 0, bytes}).entries[0].inode;
  Run(d, {Op::Rmdir, a, "x"}, KYTESTORE_INVALID_ARGUMENT);
  Run(d, {Op::Rename, a, "x", a, "b"}, KYTESTORE_ALREADY_EXISTS);
  Run(d, {Op::Rename, a, "x", a, "y"});
  Run(d, {Op::Rename, a, "y", b, "z"});
  Run(d, {Op::Lookup, a, "y"}, KYTESTORE_NOT_FOUND);
  CHECK(Run(d, {Op::Lookup, b, "z"}).entries[0].inode == id);
  CHECK(Run(d, {Op::Read, b, "z"}).data == bytes);
  Run(d, {Op::Rename, a, "b", kRoot, "moved"});
  RawIndex restarted(c, disk);
  OK(restarted.Open());
  CHECK(Run(restarted, {Op::Lookup, kRoot, "moved"}).entries[0].inode == b);
  Run(restarted, {Op::Unlink, b, "z"});
  Run(restarted, {Op::Rmdir, kRoot, "moved"});
  Run(restarted, {Op::Create, b, "invalid"}, KYTESTORE_NOT_FOUND);
  Run(restarted, {Op::Rmdir, kRoot, "a"});
  CHECK(Run(restarted, {Op::List, kRoot, {}, 0, {}, 5}).entries.empty());
  CHECK(Run(restarted, {Op::Create, kRoot, "new"}).entries[0].inode > id);
}

static void Replacement() {
  Memory disk;
  Config config;
  RawIndex d(config, disk);
  OK(d.Open());
  auto a = Run(d, {Op::Mkdir, kRoot, "a"}).entries[0].inode;
  auto b = Run(d, {Op::Mkdir, kRoot, "b"}).entries[0].inode;
  auto first = Run(d, {Op::Create, a, "p", 0, "data"}).entries[0].inode;
  Run(d, {Op::Create, a, "same", 0, "older"});
  Run(d, {Op::Replace, a, "p", a, "same"});
  CHECK(Run(d, {Op::Lookup, a, "same"}).entries[0].inode == first);
  Run(d, {Op::Create, b, "old", 0, "prior"});
  Run(d, {Op::Replace, a, "same", kRoot, "b"}, KYTESTORE_INVALID_ARGUMENT);
  Run(d, {Op::Replace, kRoot, "a", kRoot, "b"}, KYTESTORE_BUSY);
  Run(d, {Op::Replace, kRoot, "a", a, "loop"}, KYTESTORE_INVALID_ARGUMENT);
  Run(d, {Op::Replace, a, "same", b, "old"});
  Run(d, {Op::Replace, kRoot, "b", kRoot, "a"});
  Run(d, {Op::Create, a, "missing-parent"}, KYTESTORE_NOT_FOUND);
  RawIndex restarted(config, disk);
  OK(restarted.Open());
  CHECK(Run(restarted, {Op::Lookup, kRoot, "a"}).entries[0].inode == b);
  CHECK(Run(restarted, {Op::Read, b, "old"}).data == "data");
  Run(restarted, {Op::Lookup, kRoot, "b"}, KYTESTORE_NOT_FOUND);
  Run(restarted, {Op::Create, a, "removed"}, KYTESTORE_NOT_FOUND);
  auto target = Run(restarted, {Op::Create, kRoot, "target", 0, "old"}).entries[0].inode;
  Reply reply;
  OK(restarted.Apply({Op::Replace, b, "old", kRoot, "target"}, reply));
  disk.faults.fail_sync = true;
  CHECK(restarted.Commit(1).code == KYTESTORE_IO_ERROR);
  disk.faults = {};
  RawIndex last(config, disk);
  OK(last.Open());
  CHECK(Run(last, {Op::Lookup, kRoot, "target"}).entries[0].inode == target);
  CHECK(Run(last, {Op::Lookup, b, "old"}).entries[0].inode == first);
}

static void Pagination() {
  Memory disk;
  Config c;
  c.cache_pages = 2;
  c.capacity = 131072;
  RawIndex d(c, disk);
  OK(d.Open());
  std::set<std::string> stable;
  for (int i = 0; i < 35; ++i) {
    auto name = std::to_string(i);
    stable.insert(name);
    Reply reply;
    OK(d.Apply({Op::Create, kRoot, name}, reply));
  }
  OK(d.Commit(35));
  CHECK(d.Counters().appends == 1 && d.Counters().syncs == 1 && d.Counters().pages == 1);
  auto first = Run(d, {Op::List, kRoot, {}, 0, {}, 4});
  std::set<std::string> seen;
  for (auto& item : first.entries) seen.insert(item.name);
  auto cursor = first.entries.back().name;
  Run(d, {Op::Unlink, kRoot, cursor});
  for (int i = 0; i < 132; ++i) Run(d, {Op::Create, kRoot, "extra" + std::to_string(i), 0, std::string(330, 'q')});
  CHECK(d.Counters().pages > 1 && d.Counters().collections > 0);
  RawIndex recovered(c, disk);
  OK(recovered.Open());
  for (;;) {
    auto r = Run(recovered, {Op::List, kRoot, cursor, 0, {}, 3});
    for (auto& e : r.entries) {
      CHECK(Key(e.name) > Key(cursor));
      CHECK(seen.insert(e.name).second);
      cursor = e.name;
    }
    if (!r.more) break;
  }
  for (auto& name : stable) CHECK(seen.contains(name));
  auto reads = recovered.Counters().page_reads;
  Run(recovered, {Op::Lookup, kRoot, "0"});
  CHECK(recovered.Counters().page_reads <= reads + 1);
  reads = recovered.Counters().page_reads;
  Run(recovered, {Op::Lookup, kRoot, "0"});
  CHECK(recovered.Counters().page_reads == reads);
}

static void FailureBoundaries() {
  Config c;
  c.segments = 1;
  Memory disk;
  RawIndex d(c, disk);
  OK(d.Open());
  Run(d, {Op::Create, kRoot, "safe", 0, "first"});
  auto clean = *disk.head;
  Reply r;
  OK(d.Apply({Op::Write, kRoot, "safe", 0, "lost"}, r));
  disk.faults.fail_sync = true;
  CHECK(d.Commit(1).code == KYTESTORE_IO_ERROR);
  CHECK(*disk.head == clean);
  disk.faults = {};
  disk.faults.fail_publish = true;
  RawIndex denied(c, disk);
  CHECK(denied.Open().code == KYTESTORE_CONFLICT && *disk.head == clean);
  disk.faults = {};
  disk.faults.lose_reply = true;
  RawIndex unknown(c, disk);
  CHECK(unknown.Open().code == KYTESTORE_OUTCOME_UNKNOWN);
  disk.faults = {};
  RawIndex resumed(c, disk);
  OK(resumed.Open());
  CHECK(Run(resumed, {Op::Read, kRoot, "safe"}).data == "first");
  auto base = *disk.head;
  Run(resumed, {Op::Create, kRoot, "incomplete"});
  auto full = *disk.head;
  for (size_t n = base.size() + 1; n < full.size(); n++) {
    // Keep the original Blob ID when replaying its immutable payload addresses.
    Memory torn = disk;
    torn.objects[torn.active] = torn.head = std::make_shared<std::string>(full.substr(0, n));
    RawIndex partial(c, torn);
    OK(partial.Open());
    Run(partial, {Op::Lookup, kRoot, "incomplete"}, KYTESTORE_NOT_FOUND);
    CHECK(Run(partial, {Op::Read, kRoot, "safe"}).data == "first");
  }
  // Blob catches damage in arbitrary payloads, the parser still rejects invalid framing.
  for (size_t i = 0; i < full.size(); ++i) {
    disk.faults.damaged = disk.head.get();
    disk.faults.bad_offset = i;
    RawIndex corrupt(c, disk);
    CHECK(corrupt.Open().code == KYTESTORE_CRC_FAILED);
  }
  disk.faults.damaged = nullptr;
  for (size_t i : {size_t{0}, size_t{8}, base.size()}) {
    *disk.head = full;
    (*disk.head)[i] ^= 1;
    RawIndex corrupt(c, disk);
    CHECK(corrupt.Open().code == KYTESTORE_CORRUPTION);
  }
  *disk.head = full;
  c.options.namespace_id = 2;
  RawIndex other(c, disk);
  CHECK(other.Open().code == KYTESTORE_CONFLICT);
}
static void FullSegment() {
  Config c;
  c.capacity = 32768;
  c.segments = 1;
  c.cache_pages = 0;
  Memory disk;
  RawIndex d(c, disk);
  OK(d.Open());
  const std::string data(kMaxFileBytes, 'a');
  for (int i = 0; i < 7; i++) Run(d, {Op::Create, kRoot, std::to_string(i), 0, data});
  Run(d, {Op::Create, kRoot, "full", 0, data}, KYTESTORE_NO_SPACE);
  Run(d, {Op::Lookup, kRoot, "full"}, KYTESTORE_NOT_FOUND);
  Run(d, {Op::Unlink, kRoot, "0"});
  Run(d, {Op::Create, kRoot, "full", 0, data});
  CHECK(d.Counters().tail_bytes <= c.capacity);
  CHECK(Run(d, {Op::Read, kRoot, "full"}).data == data);
}
static void ColdRename() {
  Config config;
  config.cache_pages = 0;
  Memory disk;
  RawIndex store(config, disk);
  OK(store.Open());
  Run(store, {Op::Create, kRoot, "x"});
  auto reads = store.Counters().page_reads;
  Run(store, {Op::Rename, kRoot, "x", kRoot, "y"});
  CHECK(store.Counters().page_reads == reads + 1);
}
// Both parents have a cold page. Moving a tree must never fetch its children's pages.
static void LargeDirectoryRename() {
  Memory disk;
  Config c;
  c.cache_pages = 0;
  RawIndex d(c, disk);
  OK(d.Open());
  const auto src = Run(d, {Op::Mkdir, kRoot, "src"}).entries.at(0).inode;
  const auto dst = Run(d, {Op::Mkdir, kRoot, "dst"}).entries.at(0).inode;
  const auto tree = Run(d, {Op::Mkdir, src, "tree"}).entries.at(0).inode;
  const auto child = Run(d, {Op::Mkdir, tree, "child"}).entries.at(0).inode;
  Run(d, {Op::Create, dst, "keep"});
  Run(d, {Op::Create, child, "leaf", 0, "nested"});
  for (size_t i = 0; i < 8192; i += kCreateItems) {
    Request create{Op::Create, tree};
    for (size_t j = 0; j < kCreateItems; ++j) create.batch.push_back({std::to_string(i + j), "content"});
    auto reply = Run(d, create);
    CHECK(reply.results.size() == kCreateItems);
    for (const auto& r : reply.results) OK(r.status);
  }
  const auto before = d.Counters();
  CHECK(before.pages > 10);
  Run(d, {Op::Rename, src, "tree", dst, "moved"});
  const auto after = d.Counters();
  CHECK(after.page_reads == before.page_reads + 2 && after.collections == before.collections);
  CHECK(after.appends == before.appends + 1 && after.syncs == before.syncs + 1);
  RawIndex next(c, disk);
  OK(next.Open());
  Run(next, {Op::Lookup, src, "tree"}, KYTESTORE_NOT_FOUND);
  CHECK(Run(next, {Op::Lookup, dst, "moved"}).entries.at(0).inode == tree);
  CHECK(Run(next, {Op::Lookup, tree, "child"}).entries.at(0).inode == child);
  CHECK(Run(next, {Op::Read, child, "leaf"}).data == "nested");
  CHECK(Run(next, {Op::Read, tree, "8191"}).data == "content");
  Run(next, {Op::Rename, kRoot, "dst", child, "cycle"}, KYTESTORE_INVALID_ARGUMENT);
  Run(next, {Op::Replace, kRoot, "src", dst, "moved"}, KYTESTORE_BUSY);
  Run(next, {Op::MkdirStriped, kRoot, "fixed"});
  Run(next, {Op::Rename, kRoot, "fixed", kRoot, "elsewhere"}, KYTESTORE_UNSUPPORTED);
}

static void MultiStripe() {
  Memory disk;
  Config config;
  config.cache_pages = 0;
  config.capacity = 2u << 20;
  config.segments = 1;  // Force a multi-frame checkpoint rather than retaining old extents.
  std::map<std::string, std::string> files;
  auto store = std::make_unique<RawIndex>(config, disk);
  OK(store->Open());
  // A compacted head spans multiple stripes. Mix replacement of an existing page with a split and removal.
  for (int i = 0; i < 300; ++i) {
    std::string value(kMaxFileBytes, static_cast<char>(i));
    auto name = std::to_string(i);
    Run(*store, {Op::Create, kRoot, name, 0, value});
    files[name] = value;
  }
  CHECK(store->Counters().live_bytes > (1 << 20));
  // A published checkpoint must end with its Last frame. A valid Part prefix alone is never usable.
  store = std::make_unique<RawIndex>(config, disk);
  OK(store->Open());
  CHECK(disk.head->size() > kStripeBytes);
  Decoder header(*disk.head);
  header.U32();
  size_t first_length = header.U32();
  CHECK(first_length <= kStripeBytes && first_length < disk.head->size());
  auto complete = *disk.head;
  disk.head->resize(first_length);
  RawIndex truncated(config, disk);
  CHECK(truncated.Open().code == KYTESTORE_CORRUPTION);
  *disk.head = std::move(complete);
  store = std::make_unique<RawIndex>(config, disk);
  OK(store->Open());
  std::mt19937 rng(42);
  for (unsigned i = 0; i < 900; ++i) {
    const auto name = std::to_string(rng() % 350);
    if (!files.contains(name)) {
      Run(*store, {Op::Create, kRoot, name});
      files[name] = "";
    } else if (rng() % 4 == 0) {
      Run(*store, {Op::Unlink, kRoot, name});
      files.erase(name);
    } else {
      const std::string value(rng() % (1 + kMaxFileBytes), static_cast<char>(rng()));
      Run(*store, {Op::Write, kRoot, name, 0, value});
      files[name] = value;
    }
    if (i % 203 == 0) {
      const auto live = store->Counters().live_bytes;
      store = std::make_unique<RawIndex>(config, disk);
      OK(store->Open());
      CHECK(store->Counters().live_bytes == live);
    }
  }
  for (const auto& [name, data] : files) CHECK(Run(*store, {Op::Read, kRoot, name}).data == data);
  auto listing = Run(*store, {Op::List, kRoot, {}, 0, {}, kMaxList});
  CHECK(!listing.more && listing.entries.size() == files.size());
}
static void FailedRotation() {
  enum class Failure { Sync, Publish, Reply };
  for (auto step : {Failure::Sync, Failure::Publish, Failure::Reply}) {
    Memory disk;
    Config config;
    config.capacity = 32768;
    RawIndex db(config, disk);
    OK(db.Open());
    std::string original(kMaxFileBytes, 'a'), latest(kMaxFileBytes, 'b');
    Run(db, {Op::Create, kRoot, "file", 0, original});
    for (int i = 0; i < 6; ++i) Run(db, {Op::Write, kRoot, "file", 0, original});
    CHECK(db.Counters().collections == 0);
    const auto old = disk.active;
    disk.faults.fail_sync = step == Failure::Sync;
    disk.faults.fail_publish = step == Failure::Publish;
    disk.faults.lose_reply = step == Failure::Reply;
    Reply reply;
    OK(db.Apply({Op::Write, kRoot, "file", 0, latest}, reply));
    const auto result = db.Commit(1);
    if (step == Failure::Sync) {
      CHECK(result.code == KYTESTORE_IO_ERROR && disk.frozen != old);
    } else {
      CHECK(result.code == (step == Failure::Reply ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_CONFLICT));
      CHECK(disk.frozen == old);
    }
    CHECK(disk.objects.contains(old));
    disk.faults = {};
    RawIndex recovered(config, disk);
    OK(recovered.Open());
    CHECK(Run(recovered, {Op::Read, kRoot, "file"}).data == (step == Failure::Reply ? latest : original));
  }
}

static void PackedSegments() {
  Config c;
  c.capacity = 65536;
  c.segments = 8;
  c.cache_pages = 0;
  Memory disk;
  auto store = std::make_unique<RawIndex>(c, disk);
  OK(store->Open());
  auto dir = Run(*store, {Op::Mkdir, kRoot, "samples"}).entries[0].inode;
  auto data = [](int i) { return std::string(kMaxFileBytes, static_cast<char>(i)); };
  for (int i = 0; i < 34; ++i) Run(*store, {Op::Create, dir, std::to_string(i), 0, data(i)});
  CHECK(store->Counters().live_bytes > 2 * c.capacity);
  CHECK(store->Counters().segments >= 3 && store->Counters().segments < c.segments);
  auto before = store->Counters();
  auto prior = disk.active;
  auto candidate = c;
  candidate.pack_on_open = true;
  RawIndex oversized(candidate, disk);
  CHECK(oversized.Open().code == KYTESTORE_NO_SPACE && disk.active == prior);
  store = std::make_unique<RawIndex>(c, disk);
  OK(store->Open());
  auto after = store->Counters();
  CHECK(after.segments == before.segments + 1 && after.relocated_bytes == 0);
  CHECK(after.recovery_page_bytes < 100 && after.checkpoint_bytes < before.live_bytes / 10);
  CHECK(after.replay_bytes == before.tail_bytes);
  // A late write to the previous tail cannot enter the new owner's visible range.
  for (auto& [id, bytes] : disk.objects)
    if (id != disk.active) *bytes += "ignored";
  for (int i = 0; i < 180; ++i) {
    Run(*store, {Op::Write, dir, "0", 0, data(i)});
    CHECK(store->Counters().segments <= c.segments);
    CHECK(store->Counters().segments == disk.objects.size());
  }
  for (int round = 0; round < 5; ++round) {
    store = std::make_unique<RawIndex>(c, disk);
    OK(store->Open());
    CHECK(store->Counters().segments <= c.segments);
    for (int i = 0; i < 34; ++i) CHECK(Run(*store, {Op::Read, dir, std::to_string(i)}).data == data(i ? i : 179));
  }
  disk.faults.read_timeouts = 2;
  CHECK(Run(*store, {Op::Read, dir, "2"}).data == data(2));
  disk.faults.read_timeouts = 4;
  Run(*store, {Op::Read, dir, "3"}, KYTESTORE_IO_TIMEOUT);
  CHECK(disk.faults.read_timeouts == 1);
  disk.faults.read_timeouts = 0;
  disk.faults.missing = true;
  Run(*store, {Op::Lookup, dir, "2"}, KYTESTORE_CORRUPTION);
  disk.faults = {};
  auto old = disk.head;
  size_t n = old->size();
  for (size_t k = 0; k < n; k += 19) {
    auto good = *old;
    old->resize(k);
    RawIndex broken(c, disk);
    CHECK(broken.Open().code == KYTESTORE_CORRUPTION);
    *old = std::move(good);
  }
  // Never serve stale or empty results when a retained segment is missing.
  CHECK(disk.objects.size() > 1);
  for (auto it = disk.objects.begin(); it != disk.objects.end(); ++it)
    if (it->first != disk.active) {
      disk.objects.erase(it);
      break;
    }
  RawIndex lost(c, disk);
  CHECK(!lost.Open().ok() && disk.head == old);
}
static void DeltaRecovery() {
  Config config;
  config.cache_pages = 16;
  config.capacity = 1 << 20;
  Memory disk;
  {
    RawIndex d(config, disk);
    OK(d.Open());
    for (int i = 0; i < 80; ++i) Run(d, {Op::Create, kRoot, "small-" + std::to_string(i), 0, "sample"});
    auto before = d.Counters();
    CHECK(before.delta_records > 70 && before.delta_pages == before.pages);
    CHECK(before.appended_bytes < 120 * 80);
    auto dir = Run(d, {Op::Mkdir, kRoot, "nested"}).entries[0].inode;
    Run(d, {Op::Create, dir, "child", 0, "v1"});
    Reply r;
    OK(d.Apply({Op::Write, dir, "child", 0, "v2"}, r));
    OK(d.Apply({Op::Rename, kRoot, "small-3", dir, "moved"}, r));
    OK(d.Apply({Op::Unlink, kRoot, "small-4"}, r));
    OK(d.Commit(3));
    CHECK(d.Counters().page_reads == 0);
    CHECK(d.Counters().delta_pages <= config.cache_pages / 4);
    CHECK(d.Counters().delta_bytes < d.Counters().appended_bytes);
  }
  config.deltas = false;
  config.cache_pages = 0;
  RawIndex recovered(config, disk);
  OK(recovered.Open());
  auto dir = Run(recovered, {Op::Lookup, kRoot, "nested"}).entries[0].inode;
  CHECK(Run(recovered, {Op::Read, dir, "child"}).data == "v2");
  CHECK(Run(recovered, {Op::Read, dir, "moved"}).data == "sample");
  Run(recovered, {Op::Read, kRoot, "small-3"}, KYTESTORE_NOT_FOUND);
  Run(recovered, {Op::Read, kRoot, "small-4"}, KYTESTORE_NOT_FOUND);
  CHECK(recovered.Counters().delta_pages == 0);
  CHECK(recovered.Counters().recovery_page_bytes < 200);
  PageKey key{kRoot, {}};
  Page before, after;
  before.emplace(Key("foo"), Record{42, false, Payload{{1, 1}, 100, 3}});
  before.emplace(Key("gone"), Record{43, false, Payload{{1, 1}, 110, 5}});
  after.emplace(Key("foo"), Record{42, false, Payload{{1, 1}, 120, 3}});
  after.emplace(Key("dir"), Record{44, true, ""});
  auto bytes = DeltaPlan(CompactPage(before), after).Encode(key);
  Decoder reader(bytes);
  PageKey actual;
  auto copy = before;
  CHECK(DeltaKey(reader, actual) && actual == key);
  CHECK(ApplyDelta(reader, actual, copy, {1, 1}, 4096));
  CHECK(EncodePage(key, copy) == EncodePage(key, after));
  bytes.pop_back();
  Decoder truncated(bytes);
  CHECK(!DeltaKey(truncated, actual) || !ApplyDelta(truncated, actual, before, {1, 1}, 4096));
}

static void GatherAndValidate() {
  Config config;
  config.cache_pages = 0;
  config.read_window = 2;
  config.capacity = 65536;
  Memory disk;
  RawIndex d(config, disk);
  OK(d.Open());
  std::vector<Inode> ids;
  for (unsigned i = 0; i < 60; i++) {
    auto x = Run(d, {Op::Create, kRoot, std::to_string(i), 0, std::string(512, 'x')});
    ids.push_back(x.entries[0].inode);
  }
  auto a = d.Counters();
  CHECK(a.pages > 2);
  const auto calls = (a.pages + config.read_window - 1) / config.read_window;
  auto one = Run(d, {Op::List, kRoot, "", 0, "", 1});
  CHECK(one.more && d.Counters().read_calls == a.read_calls + 1);
  auto all = Run(d, {Op::List, kRoot, "", 0, "", kMaxList});
  CHECK(!all.more && all.entries.size() == 60);
  CHECK(d.Counters().read_calls == a.read_calls + 1 + calls && d.Counters().page_reads == a.page_reads + 1 + a.pages);
  Request batch{Op::Lookup};
  for (int i = 0; i < 60; ++i) batch.batch.push_back({std::to_string(i)});
  batch.batch.push_back({"12"});
  batch.batch.push_back({"absent"});
  auto stats = d.Counters();
  auto result = Run(d, batch);
  CHECK(result.results.size() == 62 && result.results.back().status.code == KYTESTORE_NOT_FOUND);
  for (size_t i = 0; i < ids.size(); ++i) CHECK(ids[i] == result.results[i].entry.inode);
  CHECK(result.results[60].entry.inode == ids[12]);
  CHECK(d.Counters().page_reads == stats.page_reads + a.pages && d.Counters().read_calls == stats.read_calls + calls);
  disk.faults.read_timeouts = 2;
  Run(d, batch);
  // A corrupt pinned page must fail a later gather even though the checkpoint itself is intact.
  auto first = disk.head;
  RawIndex recovered(config, disk);
  OK(recovered.Open());
  disk.faults.damaged = first.get();
  disk.faults.bad_offset = first->size() - 1;
  Run(recovered, {Op::List, kRoot, "", 0, "", kMaxList}, KYTESTORE_CRC_FAILED);
}

static void PackedBatch() {
  Memory disk;
  Config config;
  config.cache_pages = 0;
  config.read_window = 8;
  RawIndex d(config, disk);
  OK(d.Open());
  Request create{Op::Create};
  for (unsigned i = 0; i < 60; ++i) create.batch.push_back({"file" + std::to_string(i), std::string(4096, char(i))});
  create.batch.push_back({"file0", "duplicate"});
  auto accepted = Run(d, create);
  CHECK(accepted.results.size() == 61 && accepted.results.back().status.code == KYTESTORE_ALREADY_EXISTS);
  auto pages = d.Counters().pages;
  CHECK(pages >= 2 && pages <= 6 && d.Counters().appends == 1 && d.Counters().syncs == 1);
  auto list = Run(d, {Op::List, kRoot, "", 0, "", kMaxList});
  CHECK(list.entries.size() == 60 && !list.more);
  CHECK(d.Counters().page_reads == pages && d.Counters().read_ranges == 1);
  CHECK(d.Counters().gap_bytes == (pages - 1) * kItemHeader);
  CHECK(d.Counters().content_ranges == 0);
  Request all{Op::Read};
  for (int i = 59; i >= 0; --i) all.batch.push_back({"file" + std::to_string(i)});
  auto read = Run(d, all);
  CHECK(d.Counters().content_ranges == 1);
  CHECK(d.Counters().gap_bytes == (pages - 1) * kItemHeader * 2 + 59 * kItemHeader);
  for (size_t i = 0; i < 60; i++) CHECK(read.results[i].data == create.batch[59 - i].data);
  for (size_t i = 0; i < 60; ++i) {
    auto& x = accepted.results[i];
    OK(x.status);
    CHECK(x.entry.inode == (i + 1) << 16 && x.entry.size == 4096);
  }
  Request writes{Op::Write};
  writes.batch = {{"file0", "first"}, {"file0", "interim"}, {"file0", "second"}, {"file59", "end"}};
  auto before = d.Counters();
  auto status = Run(d, writes);
  OK(status.results[1].status);
  OK(status.results[0].status);
  OK(status.results[2].status);
  OK(status.results[3].status);
  CHECK(d.Counters().page_reads - before.page_reads <= 2);
  CHECK(d.Counters().read_calls - before.read_calls == 1);
  auto anchor = Run(d, {Op::MkdirStriped, kRoot, "fixed"}).entries.front().inode;
  CHECK(Sequence(anchor) == 61);
  Run(d, {Op::Mkdir, kRoot, "nested"});
  Request reads{Op::Read};
  reads.batch = {{"fixed"}, {"file0"}, {"nested"}, {"file59"}, {"missing"}};
  auto payload = Run(d, reads);
  CHECK(payload.results[0].status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(payload.results[1].data == "second");
  CHECK(payload.results[2].status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(payload.results[3].data == "end");
  CHECK(payload.results[4].status.code == KYTESTORE_NOT_FOUND);
  auto wire = EncodeReply(payload, KYTESTORE_OK);
  Reply decoded;
  OK(DecodeReply(wire, decoded));
  CHECK(decoded.results[1].data == "second");
  for (size_t i = 0; i < wire.size(); ++i) {
    Reply cut;
    CHECK(!DecodeReply(std::string_view(wire).substr(0, i), cut).ok());
  }
  Request unlinks{Op::Unlink};
  unlinks.batch = {{"file1"}, {"file1"}, {"fixed"}, {"nested"}};
  auto removed = Run(d, unlinks);
  OK(removed.results.front().status);
  CHECK(removed.results[1].status.code == KYTESTORE_NOT_FOUND);
  CHECK(removed.results[2].status.code == KYTESTORE_UNSUPPORTED);
  CHECK(removed.results[3].status.code == KYTESTORE_INVALID_ARGUMENT);
  RawIndex recovered(config, disk);
  OK(recovered.Open());
  CHECK(Run(recovered, {Op::Read, kRoot, "file0"}).data == "second");
  Run(recovered, {Op::Read, kRoot, "file1"}, KYTESTORE_NOT_FOUND);
  CHECK(Run(recovered, {Op::Read, kRoot, "file59"}).data == "end");
  disk.faults.read_timeouts = 3;
  writes.batch[2].data = "new";
  Run(recovered, writes, KYTESTORE_IO_TIMEOUT);
  CHECK(Run(recovered, {Op::Read, kRoot, "file0"}).data == "second");
  CHECK(!recovered.Counters().syncs);
}

static void OrderedRestart() {
  Memory disk;
  Config c;
  c.cache_pages = 0;
  c.capacity = 3u << 20;
  c.read_window = 16;
  RawIndex store(c, disk);
  OK(store.Open());
  for (unsigned i = 0; i < 300; i++) Run(store, {Op::Create, kRoot, std::to_string(i), 0, std::string(4096, char(i))});
  auto before = disk.active;
  c.pack_on_open = true;
  disk.faults.fail_sync = true;
  RawIndex failed(c, disk);
  CHECK(failed.Open().code == KYTESTORE_IO_ERROR && disk.active == before);
  disk.faults = {};
  disk.faults.fail_publish = true;
  RawIndex rejected(c, disk);
  CHECK(rejected.Open().code == KYTESTORE_CONFLICT && disk.active == before);
  disk.faults = {};
  RawIndex packed(c, disk);
  OK(packed.Open());
  CHECK(disk.active != before && disk.objects.size() == 1 && packed.Counters().relocated_bytes > kStripeBytes);
  auto stats = packed.Counters();
  auto scan = Run(packed, {Op::List, kRoot, "", 0, "", kMaxList});
  CHECK(scan.entries.size() == 300 && !scan.more);
  CHECK(packed.Counters().read_ranges - stats.read_ranges <= (stats.pages + 15) / 16 + 1);
  CHECK(packed.Counters().content_ranges == 0);
  for (size_t i = 1; i < scan.entries.size(); ++i) CHECK(Key(scan.entries[i - 1].name) < Key(scan.entries[i].name));
  Run(packed, {Op::Write, kRoot, "3", 0, "after"});
  Run(packed, {Op::Unlink, kRoot, "50"});
  c.pack_on_open = false;
  RawIndex normal(c, disk);
  OK(normal.Open());
  for (unsigned i = 0; i < 300; i++) {
    auto reply = Run(normal, {Op::Read, kRoot, std::to_string(i)}, i == 50 ? KYTESTORE_NOT_FOUND : KYTESTORE_OK);
    if (i != 50) CHECK(reply.data == (i == 3 ? "after" : std::string(4096, char(i))));
  }
}
static void BatchAdmission(size_t items) {
  Memory disk;
  Config config;
  config.segments = 1;
  config.capacity = 32768;
  RawIndex d(config, disk);
  OK(d.Open());
  Request r{Op::Create};
  for (size_t i = 0; i < items; i++)
    r.batch.push_back({std::to_string(i), std::string(kMaxRangeBytes / items, static_cast<char>(i))});
  auto result = Run(d, r);
  CHECK(result.results.front().status.ok() && result.results.back().status.code == KYTESTORE_NO_SPACE);
  RawIndex recovered(config, disk);
  OK(recovered.Open());
  unsigned count = 0;
  for (size_t i = 0; i < items; i++) {
    auto& item = result.results.at(i);
    if (item.status.ok()) {
      CHECK(Run(recovered, {Op::Lookup, kRoot, std::to_string(i)}).entries.front().inode == item.entry.inode);
      CHECK(Run(recovered, {Op::Read, kRoot, std::to_string(i)}).data == r.batch[i].data);
      ++count;
    } else {
      CHECK(item.status.code == KYTESTORE_NO_SPACE);
      Run(recovered, {Op::Lookup, kRoot, std::to_string(i)}, KYTESTORE_NOT_FOUND);
    }
  }
  Run(recovered, {Op::Unlink, kRoot, "0"});
  CHECK(Sequence(Run(recovered, {Op::Create, kRoot, "next"}).entries.front().inode) == count + 1);
}

static void LostSyncReply() {
  Config config;
  Memory disk;
  RawIndex initial(config, disk);
  OK(initial.Open());
  auto a = Run(initial, {Op::Mkdir, kRoot, "input"}).entries[0].inode;
  auto b = Run(initial, {Op::Mkdir, kRoot, "output"}).entries[0].inode;
  auto id = Run(initial, {Op::Create, a, "incoming", 0, "new"}).entries[0].inode;
  Run(initial, {Op::Create, b, "file", 0, "old"});
  Reply response;
  OK(initial.Apply({Op::Replace, a, "incoming", b, "file"}, response));
  OK(initial.Apply({Op::Create, b, "marker"}, response));
  disk.faults.lose_sync = true;
  CHECK(initial.Commit(2).code == KYTESTORE_OUTCOME_UNKNOWN);
  disk.faults = {};
  RawIndex recovered(config, disk);
  OK(recovered.Open());
  Run(recovered, {Op::Lookup, a, "incoming"}, KYTESTORE_NOT_FOUND);
  CHECK(Run(recovered, {Op::Lookup, b, "file"}).entries[0].inode == id);
  CHECK(Run(recovered, {Op::Read, b, "file"}).data == "new");
  Run(recovered, {Op::Lookup, b, "marker"});
}

static void RenameBatch() {
  Config c;
  Memory disk;
  RawIndex db(c, disk);
  OK(db.Open());
  auto child = Run(db, {Op::Mkdir, kRoot, "sub"}).entries.front().inode;
  auto inode = Run(db, {Op::Create, kRoot, "a", 0, std::string(4096, 'x')}).entries.front().inode;
  Run(db, {Op::Create, kRoot, "b", 0, "old"});
  Request change{Op::Rename, kRoot, "", kRoot};
  change.batch = {{"a", "tmp"}, {"b", "invalid/name"}};
  Run(db, change, KYTESTORE_INVALID_ARGUMENT);
  CHECK(Run(db, {Op::Lookup, kRoot, "a"}).entries.front().inode == inode);
  change.batch = {{"a", "tmp"}, {"tmp", "b"}, {"a", "lost"}, {"tmp", "dest"}};
  Request parsed;
  CHECK(DecodeRequest(EncodeRequest(change), parsed));
  auto before = db.Counters();
  auto results = Run(db, parsed).results;
  CHECK(results.size() == 4 && results[0].status.ok() && results[1].status.code == KYTESTORE_ALREADY_EXISTS);
  CHECK(results[2].status.code == KYTESTORE_NOT_FOUND && results[3].status.ok());
  CHECK(db.Counters().syncs == before.syncs + 1 && db.Counters().appends == before.appends + 1);
  change.op = Op::Replace;
  change.batch = {{"dest", "b"}, {"b", "b"}};
  for (auto& r : Run(db, change).results) OK(r.status);
  change.destination = child;
  change.batch = {{"sub", "loop"}, {"b", "final"}};
  results = Run(db, change).results;
  CHECK(results[0].status.code == KYTESTORE_INVALID_ARGUMENT && results[1].status.ok());
  RawIndex next(c, disk);
  OK(next.Open());
  CHECK(Run(next, {Op::Lookup, child, "final"}).entries.front().inode == inode);
  CHECK(Run(next, {Op::Read, child, "final"}).data == std::string(4096, 'x'));
  for (auto name : {"a", "b", "tmp", "dest"}) Run(next, {Op::Lookup, kRoot, name}, KYTESTORE_NOT_FOUND);
}

static void QueuedListings() {
  Config c;
  c.cache_pages = 0;
  Memory disk;
  RawIndex db(c, disk);
  OK(db.Open());
  Request create{Op::Create};
  create.batch = {{"alpha", "a"}, {"beta", "b"}, {"gamma", "c"}};
  Run(db, create);
  Job a, b, other;
  a.request = b.request = other.request = {Op::List, kRoot, "", 0, "", 2};
  std::deque<Job*> queue{&a, &b, &other};
  GroupPolicy policy(250);
  CHECK(policy.Count(queue) == 3);
  other.request.limit = 1;
  CHECK(policy.Count(queue) == 2);
  other.request = a.request;
  other.request.name = "cursor";
  CHECK(policy.Count(queue) == 2);
  other.request = a.request;
  other.request.parent = 65536;
  CHECK(policy.Count(queue) == 2);
  other.request = {Op::Unlink, kRoot, "alpha"};
  std::array<Job*, 3> jobs{&a, &b, &other};
  CHECK(policy.Count(queue) == 2 && CompatiblePrefix(jobs) == 2);
  auto before = db.Counters();
  uint32_t n = 0;
  OK(ApplyGroup(db, std::span<Job*>(jobs).first(2), n));
  CHECK(n == 0 && db.Counters().page_reads - before.page_reads == 1);
  CHECK(a.reply.more && b.reply.more && a.reply.entries.size() == 2 && b.reply.entries.size() == 2);
  auto tail = a.reply.entries.back().name;
  a.reply.entries.clear();
  CHECK(b.reply.entries.back().name == tail);
  Run(db, other.request);
  auto after = Run(db, b.request);
  CHECK(!after.more && after.entries.size() == 2);
}

static void QueuedWrites() {
  Config c;
  c.cache_pages = 0;
  Memory disk;
  RawIndex db(c, disk);
  OK(db.Open());
  Job first, second, batch, barrier;
  first.request = {Op::Create, kRoot, "a", 0, "hello"};
  second.request = {Op::Create, kRoot, "b", 0, "world"};
  batch.request = {Op::Create};
  batch.request.batch = {{"a", "ignored"}, {"c", "third"}};
  barrier.request = {Op::Mkdir, kRoot, "other"};
  std::array<Job*, 4> jobs{&first, &batch, &second, &barrier};
  CHECK(CompatiblePrefix(jobs) == 3);
  uint32_t n = 0;
  auto create = std::span<Job*>(jobs).first(3);
  auto before = db.Counters();
  OK(ApplyGroup(db, create, n));
  CHECK(n == 3 && first.code == KYTESTORE_OK && second.code == KYTESTORE_OK);
  CHECK(first.reply.entries.size() == 1 && batch.reply.results.size() == 2);
  CHECK(batch.reply.results[0].status.code == KYTESTORE_ALREADY_EXISTS && batch.reply.results[1].status.ok());
  CHECK(first.reply.entries.front().inode < batch.reply.results[1].entry.inode);
  CHECK(batch.reply.results[1].entry.inode < second.reply.entries.front().inode);
  CHECK(db.Counters().syncs == before.syncs);
  OK(db.Commit(n));
  CHECK(db.Counters().syncs == before.syncs + 1);
  Job x, y, z;
  x.request = {Op::Write, kRoot, "a", 0, "one"};
  y.request = {Op::Write, kRoot, "a", 0, "two"};
  z.request = {Op::Write, kRoot, "absent", 0, "three"};
  std::array<Job*, 3> writes{&x, &y, &z};
  n = 0;
  before = db.Counters();
  OK(ApplyGroup(db, writes, n));
  CHECK(n == 2 && x.reply.entries.empty() && y.reply.entries.empty() && z.code == KYTESTORE_NOT_FOUND);
  CHECK(db.Counters().page_reads == before.page_reads + 1);
  x.request = {Op::Rename, kRoot, "a", kRoot, "tmp"};
  y.request = {Op::Rename, kRoot, "tmp", kRoot, "moved"};
  z.request = {Op::Rename, kRoot, "b", 65536, "a"};
  CHECK(CompatiblePrefix(writes) == 2);
  OK(ApplyGroup(db, std::span<Job*>(writes).first(2), n));
  CHECK(n == 4);
  OK(db.Commit(n));
  RawIndex again(c, disk);
  OK(again.Open());
  CHECK(Run(again, {Op::Read, kRoot, "moved"}).data == "two");
  CHECK(Run(again, {Op::Read, kRoot, "b"}).data == "world");
  CHECK(Run(again, {Op::Read, kRoot, "c"}).data == "third");
  Run(again, {Op::Lookup, kRoot, "a"}, KYTESTORE_NOT_FOUND);
}

static void QueuedReads() {
  Config c;
  c.cache_pages = 0;
  Memory disk;
  RawIndex db(c, disk);
  OK(db.Open());
  Request create{Op::Create};
  create.batch = {{"a", std::string(4096, 'a')}, {"b", std::string(4096, 'b')}};
  Run(db, create);
  Job a, missing, batch, b, barrier;
  a.request = {Op::Read, kRoot, "a"};
  missing.request = {Op::Read, kRoot, "missing"};
  batch.request = {Op::Read};
  batch.request.batch = {{"missing"}, {"b"}, {"a"}};
  b.request = {Op::Read, kRoot, "b"};
  barrier.request = {Op::Unlink, kRoot, "a"};
  std::deque<Job*> queue{&a, &missing, &batch, &b, &barrier, &a};
  GroupPolicy group(500);
  CHECK(group.Count(queue) == 4 && !group.Wait(queue).count());
  b.request.parent = 65536;
  CHECK(group.Count(queue) == 3);
  b.request.parent = kRoot;
  batch.request.batch.resize(kMaxBatch - 1);
  CHECK(group.Count(queue) == 4);
  batch.request.batch.resize(3);
  std::array<Job*, 4> jobs{&a, &missing, &batch, &b};
  uint32_t mutations = 0;
  disk.faults.missing = true;
  CHECK(!ApplyGroup(db, jobs, mutations).ok());
  CHECK(a.reply.data.empty() && batch.reply.results.empty());
  disk.faults.missing = false;
  disk.faults.reads = 0;
  OK(ApplyGroup(db, jobs, mutations));
  CHECK(disk.faults.reads == 2 && a.code == KYTESTORE_OK && b.code == KYTESTORE_OK);
  CHECK(a.reply.data == create.batch[0].data && b.reply.data == create.batch[1].data);
  CHECK(missing.code == KYTESTORE_NOT_FOUND && missing.reply.data.empty());
  CHECK(batch.code == KYTESTORE_OK && batch.reply.results.size() == 3);
  CHECK(batch.reply.results[0].status.code == KYTESTORE_NOT_FOUND);
  CHECK(batch.reply.results[1].data == b.reply.data && batch.reply.results[2].data == a.reply.data);
  a.request.op = Op::Lookup;
  CHECK(group.Count(queue) == 1);
  b.request.op = Op::Lookup;
  std::array<Job*, 2> lookup{&a, &b};
  OK(ApplyGroup(db, lookup, mutations));
  CHECK(mutations == 0);
  CHECK(a.reply.entries.at(0).name == "a" && b.reply.entries.at(0).name == "b" && disk.faults.reads == 3);
}

static void FullQueuedReads() {
  Config config;
  config.cache_pages = 0;
  Memory disk;
  RawIndex db(config, disk);
  OK(db.Open());
  const std::string payload(kMaxFileBytes, 'x');
  auto id = Run(db, {Op::Create, kRoot, "file", 0, payload}).entries.front().inode;
  Job first, second, third;
  first.request.op = second.request.op = third.request.op = Op::Read;
  constexpr size_t files = kDefaultReadGroupItems / 2;
  first.request.batch.resize(files, FileInput{"file"});
  second.request.batch = first.request.batch;
  second.request.batch[0].name = "absent";
  third.request.name = "file";
  std::deque<Job*> queue{&first, &second, &third};
  std::array<Job*, 3> jobs{&first, &second, &third};
  CHECK(GroupPolicy(0).Count(queue) == 2 && CompatiblePrefix(jobs) == 2);
  uint32_t mutations = 0;
  Reply unused;
  std::array<const Request*, 3> requests{&first.request, &second.request, &third.request};
  CHECK(db.ReadGroup(requests, unused).code == KYTESTORE_INVALID_ARGUMENT);
  second.request.batch[1].name = "bad/name";
  CHECK(ApplyGroup(db, std::span<Job*>(jobs).first(2), mutations).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(first.reply.results.empty() && second.reply.results.empty());
  second.request.batch[1].name = "file";
  disk.faults.reads = 0;
  OK(ApplyGroup(db, std::span<Job*>(jobs).first(2), mutations));
  CHECK(!mutations && disk.faults.reads == 2);
  for (auto* job : {&first, &second}) {
    Reply decoded;
    OK(DecodeReply(EncodeReply(job->reply, job->code), decoded, BatchLimit(Op::Read)));
    CHECK(decoded.results.size() == files);
    for (size_t i = 0; i < files; ++i) {
      const auto& value = decoded.results[i];
      if (job == &second && i == 0)
        CHECK(value.status.code == KYTESTORE_NOT_FOUND && value.data.empty());
      else
        // Batch replies omit names on the wire. The SDK restores them from the original input.
        CHECK(value.status.ok() && value.data == payload && value.entry.inode == id && value.entry.name.empty() &&
              job->request.batch[i].name == "file");
    }
  }
  first.request.batch.resize(kMaxReadRpcItems, {"file"});
  OK(db.Apply(first.request, unused));
  CHECK(unused.results.size() == kMaxReadRpcItems);
  first.request.batch.push_back({"file"});
  CHECK(db.Apply(first.request, unused).code == KYTESTORE_INVALID_ARGUMENT);
  Request decoded;
  CHECK(!DecodeRequest(EncodeRequest(first.request), decoded));
}

static void QueuedLookups() {
  Config config;
  Memory disk;
  RawIndex db(config, disk);
  OK(db.Open());
  Run(db, {Op::Create, kRoot, "file", 0, "value"});
  Job first, second, third;
  first.request = {Op::Lookup};
  second.request = {Op::Lookup, kRoot, "file"};
  third.request = {Op::Lookup, kRoot, "absent"};
  first.request.batch.assign(Directory::kMaxLookupItems - 1, {"file"});
  std::array<Job*, 3> jobs{&first, &second, &third};
  std::deque<Job*> queue(jobs.begin(), jobs.end());
  CHECK(GroupPolicy(0).Count(queue) == 2 && CompatiblePrefix(jobs) == 2);
  uint32_t mutations = 0;
  OK(ApplyGroup(db, std::span(jobs).first(2), mutations));
  CHECK(!mutations && first.reply.results.size() == Directory::kMaxLookupItems - 1);
  CHECK(second.reply.entries.at(0).size == 5);
  first.request.batch.resize(kMaxLookupRpcItems, {"file"});
  CHECK(GroupPolicy(0).Count(queue) == 1 && CompatiblePrefix(jobs) == 1);
  CHECK(Run(db, first.request).results.size() == kMaxLookupRpcItems);
  std::array<const Request*, 2> requests{&first.request, &second.request};
  Reply out;
  CHECK(db.ReadGroup(requests, out).code == KYTESTORE_INVALID_ARGUMENT && out.results.empty());
  std::swap(queue[0], queue[1]);
  std::swap(jobs[0], jobs[1]);
  CHECK(GroupPolicy(0).Count(queue) == 1 && CompatiblePrefix(jobs) == 1);
}

static void GroupBoundaries() {
  GroupPolicy policy(250);
  Job a, b, read;
  a.request.op = Op::Create;
  b.request.op = Op::Write;
  read.request.op = Op::Read;
  std::deque<Job*> queue{&a};
  CHECK(!policy.Wait(queue).count() && policy.Count(queue) == 1);
  queue.push_back(&b);
  policy.Completed(queue);
  queue.pop_front();
  CHECK(policy.Wait(queue).count() == 250);
  queue.push_back(&read);
  queue.push_back(&a);
  CHECK(!policy.Wait(queue).count() && policy.Count(queue) == 1);
  policy.Completed(queue);
  queue.pop_front();
  CHECK(policy.Count(queue) == 1 && !policy.Wait(queue).count());
  queue.pop_front();
  CHECK(!policy.Wait(queue).count());
  queue.push_back(&b);
  CHECK(policy.Count(queue) == 2);
  policy.Completed(queue);
  queue.pop_back();
  CHECK(policy.Wait(queue).count() == 250);
  policy.Completed(queue);
  CHECK(!policy.Wait(queue).count());
  // Reassemble a four-writer burst without extending the wait on each
  // arrival. A waiting reader or a batch always releases the FIFO leader.
  std::deque<Job*> burst{&a, &a, &a, &b};
  policy.Completed(burst);
  CHECK(!policy.Wait(burst).count());
  burst.pop_back();
  CHECK(policy.Wait(burst).count() == 250);
  burst.push_front(&read);
  CHECK(!policy.Wait(burst).count());
  burst.pop_front();
  burst.back() = &read;
  CHECK(!policy.Wait(burst).count());
  burst.back() = &b;
  b.request.batch.resize(1);
  CHECK(!policy.Wait(burst).count());
  b.request.batch.clear();
  b.request.op = Op::Maintain;
  CHECK(!policy.Wait(burst).count());
  b.request.op = Op::Write;
  policy.Completed(queue);
  CHECK(!policy.Wait(queue).count());
  a.request.batch.resize(kMaxBatch - 1);
  queue.push_back(&b);
  CHECK(policy.Count(queue) == 2);
  b.request.batch.resize(2);
  CHECK(policy.Count(queue) == 1);
  GroupPolicy large(250, 2 * kMaxBatch);
  Job x, y;
  x.request.op = y.request.op = Op::Write;
  x.request.batch.resize(kMaxBatch);
  y.request.batch.resize(kMaxBatch);
  std::deque<Job*> writes{&x, &y, &a};
  CHECK(large.Count(writes) == 2 && policy.Count(writes) == 1);
  std::array<Job*, 2> prefix{&x, &y};
  CHECK(CompatiblePrefix(prefix) == 1);
  y.request.parent = 65536;
  CHECK(large.Count(writes) == 1);
  y.request.parent = kRoot;
  y.request.op = Op::Create;
  CHECK(large.Count(writes) == 1);
  x.request.op = y.request.op = Op::Read;
  CHECK(large.Count(writes) == 2 && policy.Count(writes) == 2);
  x.request.op = y.request.op = Op::Mkdir;
  x.request.batch.clear();
  y.request.batch.clear();
  CHECK(CompatiblePrefix(prefix) == 1);
  GroupPolicy disabled(0);
  disabled.Completed(queue);
  queue.pop_back();
  a.request.batch.clear();
  CHECK(!disabled.Wait(queue).count());
  queue.resize(32, &a);
  CHECK(policy.Count(queue) == GroupPolicy::kMaxJobs);
}

static void IngestPlan() {
  std::vector<FileInput> inputs;
  for (size_t i = 0; i < kMaxIngestBatch; ++i)
    inputs.push_back({"part-" + std::to_string(i), std::string(kMaxFileBytes, static_cast<char>(i))});
  for (Inode parent : {kRoot, Inode{65537}}) {
    sdk::internal::Plan plan;
    OK(sdk::internal::PlanIngest(parent, 4, Sources(inputs), plan));
    sdk::internal::Plan read;
    std::vector<uint64_t> ranks(inputs.size());
    for (size_t i = inputs.size(); i-- > 0;) {
      ranks[i] = DirectoryHash(inputs[i].name);
      read.Add(RouteRank(parent, ranks[i], 4), i);
    }
    read.SortSplitGroups(kCreateItems,
                         sdk::internal::ByHash(ranks, [&](size_t i) -> std::string_view { return inputs[i].name; }));
    auto windows = read.Split(kCreateItems);
    auto parts = plan.Split(kCreateItems, kMaxIngestRpcBytes, [&](size_t i) { return inputs[i].data.size(); });
    CHECK(windows.size() == parts.size());
    for (size_t i = 0; i < parts.size(); ++i) {
      CHECK(windows[i].key == parts[i].key);
      CHECK(std::equal(windows[i].indices.begin(), windows[i].indices.end(), parts[i].indices.begin(),
                       parts[i].indices.end()));
    }
    std::array<size_t, 4> sizes{};
    std::array<uint64_t, 4> prev{};
    std::vector<bool> seen(inputs.size());
    for (const auto& part : parts) {
      CHECK(!part.indices.empty() && part.indices.size() <= kCreateItems);
      for (size_t i : part.indices) {
        CHECK(!seen[i] && part.key == Route(parent, inputs[i].name, 4));
        seen[i] = true;
        CHECK(prev[part.key] <= DirectoryHash(inputs[i].name));
        prev[part.key] = DirectoryHash(inputs[i].name);
        ++sizes[part.key];
      }
    }
    CHECK(std::find(seen.begin(), seen.end(), false) == seen.end());
    size_t expected = 0;
    for (auto n : sizes) expected += (n + kCreateItems - 1) / kCreateItems;
    CHECK(parts.size() == expected);
  }
  sdk::internal::Plan bad;
  CHECK(!sdk::internal::PlanIngest(kRoot, 0, Sources(inputs), bad).ok());
  inputs.back().name = inputs.front().name;
  CHECK(!sdk::internal::PlanIngest(kRoot, 4, Sources(inputs), bad).ok());

  // A truncated or inconsistent reply must not leak success for any slot of
  // the affected slice. Another worker's completed slot must remain untouched.
  std::array<size_t, 2> slots{2, 0};
  for (unsigned fault = 0; fault <= 5; ++fault) {
    Reply reply;
    reply.results.resize(2);
    for (unsigned i = 0; i < 2; ++i)
      reply.results[i].entry = {{}, Inode{65537} + (Inode{i} << 16), false, kMaxFileBytes};
    if (fault == 1) reply.results.pop_back();
    if (fault == 2) ++reply.results.back().entry.inode;
    if (fault == 3) --reply.results.back().entry.size;
    if (fault == 4) reply.results.back().entry.directory = true;
    if (fault == 5) reply.results.back().data = "unexpected";
    std::vector<BatchResult> ordered(3);
    ordered[1].data = "preserved";
    auto status = sdk::internal::Scatter(Op::Create, {1, slots}, {}, reply, ordered,
                                         [&](size_t j) -> const FileInput& { return inputs[slots[j]]; });
    CHECK(ordered[1].data == "preserved" && status.code == (fault ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_OK));
    for (auto i : slots) {
      CHECK(ordered[i].status.code == status.code);
      if (fault)
        CHECK(!ordered[i].entry.inode);
      else
        CHECK(ordered[i].entry.name == inputs[i].name);
    }
  }
}

static void IngestFrames() {
  std::vector<FileInput> files;
  std::vector<size_t> indices;
  Request expected{Op::Create};
  for (size_t i = 0; i < kCreateItems; ++i) {
    const auto suffix = std::to_string(i);
    files.push_back({std::string(kNameLimit - suffix.size(), 'x') + suffix,
                     std::string(kCreateBytes / kCreateItems, static_cast<char>(i))});
  }
  for (size_t i = files.size(); i > 0; --i) {
    indices.push_back(i - 1);
    expected.batch.push_back(files[i - 1]);
  }
  Encoder encoder;
  auto at = BeginCreate(encoder, kRoot, kCreateBytes);
  for (auto i : indices) {
    encoder.String(files[i].name);
    encoder.String(files[i].data);
  }
  EndCreate(encoder, at, indices.size());
  auto frame = std::move(encoder.bytes);
  CHECK(frame == EncodeRequest(expected) && frame.size() == kMessageBytes);
  Request borrowed{};
  CHECK(DecodePeerRequest(frame, borrowed) && EncodeRequest(borrowed) == frame);
  OK(Validate(borrowed, 0, 1));
  CHECK(!DecodePeerRequest(frame + "x", borrowed));
  Request overflow{Op::Create};
  overflow.batch.push_back({"too-large", std::string(kMaxRpcMergeFileSizeUpperLimit + 1, 'z')});
  CHECK(Validate(overflow, 0, 1).code == KYTESTORE_REQUEST_TOO_LARGE);
  CHECK(!DecodeRequest(EncodeRequest(overflow), borrowed));
  Request parsed{};
  CHECK(DecodeRequest(frame, parsed));
  OK(Validate(parsed, 0, 1));
  CHECK(!DecodeRequest(std::string_view(frame).substr(0, frame.size() - 1), parsed));
  expected.batch.back().data += "x";
  CHECK(Validate(expected, 0, 1).code == KYTESTORE_REQUEST_TOO_LARGE);
  expected.batch.back().data.pop_back();
  expected.op = Op::Write;
  CHECK(!Validate(expected, 0, 1).ok() && !DecodeRequest(EncodeRequest(expected), parsed));
  expected.op = Op::Create;
  expected.batch.push_back({"overflow"});
  CHECK(!Validate(expected, 0, 1).ok() && !DecodeRequest(EncodeRequest(expected), parsed));
  Reply reply, decoded;
  reply.results.resize(kCreateItems);
  auto wire = EncodeReply(reply, KYTESTORE_OK);
  CHECK(!DecodeReply(wire, decoded).ok());
  OK(DecodeReply(wire, decoded, kCreateItems));
  CHECK(decoded.results.size() == kCreateItems);
  reply.results.emplace_back();
  Reply extra;
  CHECK(!DecodeReply(EncodeReply(reply, KYTESTORE_OK), extra, SIZE_MAX).ok());
}

static void Boundaries() {
  for (auto name : {"", ".", "..", "a/b"}) CHECK(!ValidName(name));
  CHECK(!ValidName(std::string("a\0b", 3)));
  CHECK(ValidName(std::string(kNameLimit, 'x')) && !ValidName(std::string(kNameLimit + 1, 'x')));
  CHECK(!Validate({Op::Create, kRoot, "k", 0, std::string(kMaxFileBytes + 1, 'z')}, 0, 1).ok());
  CHECK(!Validate({Op::List, kRoot, "", 0, {}, kMaxList + 1}, 0, 1).ok());
  CHECK(!Validate({Op::List, kRoot}, 0, 1).ok());
  Request req{Op::Rename, kRoot, "x", kRoot, "target"};
  auto frame = EncodeRequest(req);
  Request parsed{};
  CHECK(DecodeRequest(frame, parsed));
  for (size_t i = 0; i < frame.size(); ++i) CHECK(!DecodeRequest(std::string_view(frame).substr(0, i), parsed));
  CHECK(!DecodeRequest(frame + "x", parsed));
  frame[0] ^= 1;
  CHECK(!DecodeRequest(frame, parsed));
  Reply reply;
  reply.entries.push_back({"part", 42, false, 1});
  auto result = EncodeReply(reply, KYTESTORE_OK);
  for (size_t i = 0; i < result.size(); ++i) {
    Reply parse;
    CHECK(!DecodeReply(std::string_view(result).substr(0, i), parse).ok());
  }
  Request batch{Op::Create, kRoot};
  batch.batch = {{"a", "1"}, {"b", "2"}};
  CHECK(Validate(batch, 0, 1).ok());
  frame = EncodeRequest(batch);
  Request decoded{};
  CHECK(DecodeRequest(frame, decoded) && decoded.batch.size() == 2 && decoded.batch[1].data == "2");
  for (size_t n = 0; n < frame.size(); ++n) CHECK(!DecodeRequest(std::string_view(frame).substr(0, n), decoded));
  batch.batch.back().name = "b/b";
  CHECK(!Validate(batch, 0, 1).ok());
  batch.batch = {{"ok", ""}};
  batch.op = Op::Rename;
  CHECK(!Validate(batch, 0, 1).ok());
  Reply outcomes;
  outcomes.results.push_back({{}, {"ok", 65536, false, 1}});
  outcomes.results.push_back({Error(KYTESTORE_ALREADY_EXISTS), {}});
  auto encoded = EncodeReply(outcomes, KYTESTORE_OK);
  Reply checked;
  OK(DecodeReply(encoded, checked));
  CHECK(checked.results.size() == 2 && checked.results[0].entry.inode == 65536 &&
        checked.results[1].status.code == KYTESTORE_ALREADY_EXISTS);
  for (size_t n = 0; n < encoded.size(); ++n) {
    Reply bad;
    CHECK(!DecodeReply(std::string_view(encoded).substr(0, n), bad).ok());
  }
  Page collision;
  for (int i = 0; i < 16; ++i)
    collision.emplace(Position{7, std::to_string(i)}, Record{Inode(2 + i), false, Payload{{1, 1}, 100, 1024}});
  Changes changes;
  Split({kRoot, {}}, std::move(collision), changes, 8 * (1024 + kItemHeader));
  CHECK(changes.size() == 2);
  for (const auto& [key, page] : changes) CHECK(EncodePage(key, page).size() == PageBytes(key, page));
}
}  // namespace neofs::test

int main() {
  neofs::test::RemoteAnchors();
  neofs::test::Semantics();
  neofs::test::Replacement();
  neofs::test::Pagination();
  neofs::test::FailureBoundaries();
  neofs::test::FullSegment();
  neofs::test::ColdRename();
  neofs::test::LargeDirectoryRename();
  neofs::test::MultiStripe();
  neofs::test::FailedRotation();
  neofs::test::PackedSegments();
  neofs::test::DeltaRecovery();
  neofs::test::GatherAndValidate();
  neofs::test::PackedBatch();
  neofs::test::BatchAdmission(neofs::sdk::kMaxBatch);
  neofs::test::BatchAdmission(neofs::kCreateItems);
  neofs::test::OrderedRestart();
  neofs::test::LostSyncReply();
  neofs::test::RenameBatch();
  neofs::test::QueuedListings();
  neofs::test::QueuedWrites();
  neofs::test::QueuedReads();
  neofs::test::FullQueuedReads();
  neofs::test::QueuedLookups();
  neofs::test::GroupBoundaries();
  neofs::test::IngestPlan();
  neofs::test::IngestFrames();
  neofs::test::Boundaries();
  std::puts("NeoFS directory, splits, batching, recovery, capacity and protocol checks passed");
}
