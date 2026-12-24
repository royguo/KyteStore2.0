// Deliberately make discarded bytes unreadable, even through an old handle.
// Every restart audits forward references before allowing another checkpoint.
#include "memory.h"

namespace neofs::test::discard {
constexpr uint64_t kBlock = kMaxFileBytes + kDataHeader;
constexpr uint64_t kBytes = 4u << 20;
constexpr uint64_t kGap = kBytes / kMaxFileBytes * kBlock;

static void BoundedRanges() {
  UsageRecord u{2ull << 30, 1};
  constexpr auto min = UsageRecord::kMinDiscard;
  for (size_t i = 0; i < u.kMaxGaps; ++i) CHECK(u.gaps.Add(i * 2 * min, (2 * i + 1) * min));
  const auto total = u.Discardable();
  CHECK(total == u.kMaxGaps * min);
  u.discarded = total;
  // Even a much larger run must not evict a single acknowledged interval.
  CHECK(u.gaps.Add(1ull << 30, (1ull << 30) + 2 * min));
  CHECK(u.Discardable() == total && u.gaps.Entries().front().start == 0);
  CHECK(u.gaps.Add(min, 2 * min));
  UsageRecord v;
  auto encoded = u.Encode();
  CHECK(v.Decode(encoded) && v.discarded == total && v.Discardable() == total + min);
  CHECK(v.gaps.Window(0, v.end, min, v.kMinSeek).start == 3 * min);
  CHECK(!v.Decode(encoded + "x"));
  CHECK(!v.Decode(encoded.substr(0, encoded.size() - 1)));
  u.discarded = total + min + 1;
  CHECK(!v.Decode(u.Encode()));
  u.discarded = 0;
  CHECK(v.Decode(u.Encode()) && v.discarded == 0);
  auto unknown = u.Encode();
  unknown[unknown.size() - 3] = 2;
  CHECK(!v.Decode(unknown));
  u.discarded.reset();
  CHECK(v.Decode(u.Encode()) && !v.discarded);
  u.gaps = {};
  u.discarded = min;
  CHECK(!v.Decode(u.Encode()));
}

struct Fixture {
  Config c;                                    // One shard, no content cache, full catalog checks on recovery.
  gc::Activity activity;                       // One NM lifetime across reopen attempts.
  Memory disk;                                 // Durable images and holes, retained across owner changes.
  uint64_t now = 1000;                         // Simulated lease and maintenance clock in milliseconds.
  std::unique_ptr<FileSystem> fs;              // Current owner, replaced on restart.
  SegmentId id{};                              // Original shared Data Blob containing both sentinels.
  unsigned calls = 0;                          // Number of submitted Discard requests.
  bool revoke = false;                         // Expire the owner during the storage call.
  kytestore_status_t response = KYTESTORE_OK;  // Injected outcome of MS admission.
  Faults::Ranges last;                         // Absolute byte ranges in the latest submission.
  Fixture() {
    disk.ObserveGC(activity);
    c.verify_on_open = true;
    c.cache_pages = 0;
    c.capacity = 32u << 20;
    disk.faults.discard = [&](SegmentId target, const Faults::Ranges& ranges) {
      CHECK(id == target && activity.discard_active == 1);
      ++calls;
      last = ranges;
      if (response == KYTESTORE_OK || response == KYTESTORE_OUTCOME_UNKNOWN)
        disk.faults.holes[id].insert(disk.faults.holes[id].end(), ranges.begin(), ranges.end());
      if (revoke) disk.live = false;
      return Error(response);
    };
    Restart();
    Create("left", 'a', kMaxFileBytes);
    Create("dead", 'b', kBytes);
    Create("right", 'c', kMaxFileBytes);
    CHECK(disk.data_ids.size() == 1);
    id = disk.data_ids.front();
  }
  void Restart() {
    fs.reset();
    fs = std::make_unique<FileSystem>(c, disk, [this] { return now; });
    OK(fs->Open());
  }
  Reply Call(Request r) {
    fs->Attach(r);
    return Run(*fs, r);
  }
  void Create(const std::string& name, char byte, size_t size) {
    Call({Op::Create, kRoot, name});
    for (size_t p = 0; p < size; p += kMaxRangeBytes)
      Call({Op::PWrite, kRoot, name, p, std::string(std::min<size_t>(size - p, kMaxRangeBytes), byte)});
  }
  void Remove(const std::string& name) {
    Call({Op::Unlink, kRoot, name});
    for (unsigned i = 0; i < 8 && fs->Counters().pending_unlinks; ++i) Tick();
    CHECK(!fs->Counters().pending_unlinks);
  }
  void Tick() {
    Request r{Op::Maintain};
    r.limit = 1;
    Call(r);
  }
  void Verify() {
    CHECK(Call({Op::Read, kRoot, "left"}).data == std::string(kMaxFileBytes, 'a'));
    CHECK(Call({Op::Read, kRoot, "right"}).data == std::string(kMaxFileBytes, 'c'));
  }
};

static void FrozenPlan() {
  Fixture f;
  f.Create("later", 'd', kBytes);
  f.Create("tail", 'e', kMaxFileBytes);
  f.Call({Op::Link, kRoot, "right", kRoot, "link"});
  f.Remove("dead");
  const auto head = f.disk.active;
  f.Tick();
  CHECK(head != f.disk.active && !f.calls);
  f.now += 17;
  f.Remove("later");
  f.Call({Op::Create, kRoot, "dead", 0, "different inode"});
  f.Tick();
  CHECK(f.calls == 1 && f.last.size() == 1 && f.last.front().offset == kBlock && f.last.front().length == kGap);
  CHECK(f.fs->Counters().data_storage_bytes == kGap + 3 * kBlock);
  CHECK(f.activity.discard_calls == 1 && f.activity.discard_active == 0);
  CHECK(f.activity.discard_wait_ms == 17 && f.activity.discard_committed_bytes == kGap);
  f.Verify();
  f.Restart();
  f.Tick();
  f.Tick();
  CHECK(f.calls == 2 && f.last.size() == 2);
  // The second request includes the first hole. Charge the new gap once.
  CHECK(f.activity.discard_ranges == 3 && f.activity.discard_requested_bytes == 3 * kGap);
  CHECK(f.activity.discard_committed_bytes == 2 * kGap && !f.activity.discard_errors);
  CHECK(f.last[1].offset == 2 * kBlock + kGap && f.last[1].length == kGap);
  CHECK(f.fs->Counters().data_storage_bytes == 3 * kBlock && !f.fs->Counters().data_gc_bytes);
  f.Restart();
  for (int i = 0; i < 5; ++i) f.Tick();
  CHECK(f.calls == 2 && !f.fs->Counters().data_gc_read_bytes);
  f.Verify();
  CHECK(f.Call({Op::Read, kRoot, "dead"}).data == "different inode");
  f.Remove("right");
  CHECK(f.Call({Op::Read, kRoot, "link"}).data == std::string(kMaxFileBytes, 'c'));
  // A subsequent ordinary relocation must skip both holes, even when
  // one extends across an adjacent newly deleted record.
  f.Remove("left");
  for (int i = 0; i < 8 && f.disk.objects.contains(f.id); ++i) f.Tick();
  CHECK(!f.disk.objects.contains(f.id) && f.calls == 2);
  f.Restart();
  CHECK(f.Call({Op::Read, kRoot, "link"}).data == std::string(kMaxFileBytes, 'c'));
  CHECK(f.Call({Op::Read, kRoot, "tail"}).data == std::string(kMaxFileBytes, 'e'));
}

static void Recovery() {
  for (int cut = 0; cut < 8; ++cut) {
    Fixture f;
    f.Remove("dead");
    Request r{Op::Maintain};
    r.limit = 1;
    Reply out;
    if (cut < 3) {
      OK(f.fs->Apply(r, out));
      f.disk.faults.reject_one_sync = cut == 0;
      f.disk.faults.fail_publish = cut == 1;
      f.disk.faults.lose_reply = cut == 2;
      CHECK(!f.fs->Commit(0).ok() && !f.calls);
      f.disk.faults.lose_reply = f.disk.faults.fail_publish = false;
    } else {
      f.Tick();
      CHECK(!f.calls);
      if (cut == 3) {
        f.disk.live = false;
        auto lost = f.fs->Apply(r, out);
        CHECK((lost.code == KYTESTORE_CLOSED || lost.code == KYTESTORE_UNAVAILABLE) && !f.calls);
        f.disk.live = true;
      } else if (cut == 4) {
        OK(f.fs->Apply(r, out));
        f.disk.faults.reject_one_sync = true;
        CHECK(!f.fs->Commit(0).ok() && f.calls == 1);
      } else if (cut == 7) {
        f.revoke = true;
        CHECK(f.fs->Apply(r, out).code == KYTESTORE_OUTCOME_UNKNOWN && f.calls == 1);
        f.disk.live = true;
        f.revoke = false;
      } else {
        f.response = cut == 5 ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_BUSY;
        f.Tick();
        CHECK(f.calls == 1 && f.fs->Counters().data_storage_bytes == kGap + 2 * kBlock);
        f.response = KYTESTORE_OK;
      }
    }
    f.Restart();
    f.Verify();
    CHECK(!f.activity.discard_committed_bytes && !f.activity.discard_active);
    CHECK(f.activity.discard_calls == f.calls && f.activity.discard_errors == (cut >= 5));
    auto previous = f.calls;
    f.Tick();
    f.Tick();
    CHECK(f.calls == previous + 1 && f.last.size() == 1);
    CHECK(f.last[0].offset == kBlock && f.last[0].length == kGap);
    f.Restart();
    f.Verify();
    CHECK(f.fs->Counters().data_storage_bytes == 2 * kBlock);
    CHECK(f.activity.discard_committed_bytes == kGap);
    CHECK(f.activity.discard_requested_bytes == kGap * (previous + 1));
  }
}

static void OpenHandleAndFallback() {
  Fixture f;
  auto handle = f.Call({Op::OpenFile, kRoot, "dead"});
  OpenToken pin;
  CHECK(DecodeHandle(handle.data, pin));
  f.Call({Op::Unlink, kRoot, "dead"});
  for (int i = 0; i < 4; ++i) f.Tick();
  CHECK(!f.calls);
  Request read{Op::PRead, pin.inode, "_", kBytes - kMaxFileBytes, "", kMaxFileBytes};
  read.direct = true;
  read.token = pin.token;
  CHECK(f.Call(read).data == std::string(kMaxFileBytes, 'b'));
  f.now += kFileLeaseMs + 1;
  f.response = KYTESTORE_REQUEST_TOO_LARGE;
  for (int i = 0; i < 16 && f.disk.objects.contains(f.id); ++i) f.Tick();
  CHECK(!f.disk.objects.contains(f.id) && f.calls == 1 && f.disk.faults.holes.empty());
  f.Restart();
  f.Verify();
}

// The byte totals match, but a misplaced large gap intersects the first
// survivor. The recovery audit must stop before publishing another head.
static void OverlapAudit() {
  Fixture f;
  f.Remove("dead");
  f.fs.reset();
  {
    Journal journal(f.c, f.disk);
    Parents parents(0);
    OK(journal.Recover(parents, {}));
    Tables t(journal);
    UsageRecord wrong{kGap + 2 * kBlock, 2 * kBlock};
    CHECK(wrong.gaps.Add(0, kGap));
    wrong.discarded = 0;
    OK(t.Put(kDataCatalog, f.id.low, f.id.high, wrong.Encode()));
    OK(t.Stage(f.c.capacity));
    OK(journal.Commit(1));
  }
  const auto before = f.disk.active;
  FileSystem owner(f.c, f.disk);
  CHECK(owner.Open().code == KYTESTORE_CORRUPTION);
  CHECK(before == f.disk.active && !f.calls && f.disk.objects.contains(f.id));
}

static void RetryCadence() {
  Fixture f;
  f.Remove("dead");
  f.Tick();
  f.response = KYTESTORE_BUSY;
  f.Call({Op::Maintain});
  CHECK(f.calls == 1 && f.fs->Counters().data_gc_errors == 1);
  auto before = f.fs->Counters().collections;
  f.response = KYTESTORE_OK;
  f.now += f.c.gc_ms - 1;
  for (int i = 0; i < 4; ++i) f.Call({Op::Maintain});
  CHECK(f.calls == 1 && f.fs->Counters().collections == before);
  ++f.now;
  f.Call({Op::Maintain});
  f.Call({Op::Maintain});
  CHECK(f.calls == 2 && f.fs->Counters().data_storage_bytes == 2 * kBlock);
  f.Verify();
}

static void WholeBlob(bool planned) {
  Fixture f;
  f.Remove("dead");
  if (planned) f.Tick();
  f.Remove("left");
  f.Remove("right");
  for (int i = 0; i < 5; ++i) f.Tick();
  CHECK(!f.calls && !f.disk.objects.contains(f.id));
  CHECK(!f.activity.discard_calls && !f.activity.discard_committed_bytes);
}
}  // namespace neofs::test::discard

int main() {
  using namespace neofs::test::discard;
  BoundedRanges();
  FrozenPlan();
  Recovery();
  OpenHandleAndFallback();
  OverlapAudit();
  RetryCadence();
  WholeBlob(false);
  WholeBlob(true);
}
