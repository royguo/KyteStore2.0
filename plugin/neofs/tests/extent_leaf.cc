// Differential tests against expanded rows and the existing durable codecs.
#include <map>
#include <random>

#include "index/delta.h"
#include "index/extent.h"
#include "index/tables.h"
#include "memory.h"

namespace neofs::test {
constexpr Inode kFile = 12ULL << 16;
constexpr Inode kOther = 13ULL << 16;

static std::string Value(uint64_t block, uint64_t version) {
  return FileExtent{block, {1, 2 + version}, kDataHeader, 1 + (version % 8) * kMaxFileBytes}.Encode();
}

// Compare the emitted frame, including item tags, actual little-endian
// lengths and the offsets of records following a growing delta. The
// reference encodes expanded rows and uses the ordinary string envelope.
static void CheckStripeEncoding() {
  Page reference;
  ExtentLeaf leaf(kFile);
  const PageKey key{kExtents, NumberKey(kFile - 1, 99)};
  auto add = [&](uint64_t block) {
    auto value = std::string(27, static_cast<char>(block));
    CHECK(leaf.Set(block, value));
    reference[NumberKey(kFile, block)] = {kExtents, false, std::move(value), true};
  };
  add(1);
  // Exercise all possible nonempty suffix lengths, including the high bit.
  for (unsigned i = 0; i < 8; ++i) add(uint64_t{0x80} << (8 * i));
  add(UINT64_MAX);
  CompactPage base(reference);
  Page edited(leaf);
  CHECK(edited.Edits()->Set(1, std::nullopt));
  reference.erase(NumberKey(kFile, 1));
  for (uint64_t j = 2; j < 115; ++j) {
    const auto value = std::string(25, static_cast<char>(j));
    CHECK(edited.Edits()->Set(j, value));
    reference[NumberKey(kFile, j)] = {kExtents, false, value, true};
  }
  const auto bytes = EncodePage(key, reference);
  CHECK(EncodePage(key, edited) == bytes);
  const auto delta = DeltaPlan(base, reference).Encode(key);
  Encoder expected;
  expected.U8(static_cast<uint8_t>(Item::Page));
  expected.String(bytes);
  expected.U8(static_cast<uint8_t>(Item::Delta));
  expected.String(delta);
  auto last = kFixed + expected.bytes.size() + kItemHeader;
  expected.U8(static_cast<uint8_t>(Item::Page));
  expected.String(bytes);
  for (bool reserve : {false, true}) {
    auto image = std::make_shared<std::string>();
    Faults faults;
    SegmentId frozen{};
    MemorySegment segment({1, 2}, image, faults, frozen);
    Stripe stripe(Config{}, 1, segment);
    if (reserve) stripe.Reserve(kFixed + expected.bytes.size());
    const auto first = stripe.Add(key, edited);
    stripe.Delta(key, DeltaPlan(base, edited));
    const auto next = stripe.Add(key, edited);
    CHECK(first.offset == kFixed + kItemHeader && next.offset == last);
    CHECK(first.bytes == bytes.size() && next.bytes == bytes.size());
    OK(stripe.Flush(segment, Frame::Commit));
    OK(segment.Sync());
    CHECK(image->substr(kFixed) == expected.bytes);
  }
}

static void CompareCodecs(bool initial) {
  // Cross byte boundaries in both the owner and block fields. Keep the
  // anchor for non-initial leaves so this remains a same-interval edit.
  const PageKey key{kExtents, initial ? Position{} : NumberKey(kFile, 1)};
  Page original;
  for (uint64_t i = 1; i < 100; ++i) original[NumberKey(kFile, i)] = {kExtents, false, Value(i, 0), true};
  CompactPage base(original);
  CHECK(base.Extents() && base.size() == original.size());
  Page edited;
  PageView(&base).CopyForEdit(edited);
  Page reference = original;
  std::mt19937_64 rng(7309);
  for (unsigned i = 1; i <= 2000; ++i) {
    const auto block = i % 7 ? 2 + rng() % 120 : (uint64_t{1} << (8 * (i % 5))) + 1 + rng() % 5;
    const auto pos = NumberKey(kFile, block);
    CHECK(edited.Edits());
    if (i % 3 == 0) {
      CHECK(edited.Edits()->Set(block, std::nullopt) == bool(reference.erase(pos)));
    } else {
      auto value = Value(block, i);
      CHECK(edited.Edits()->Set(block, value));
      reference[pos] = {kExtents, false, std::move(value), true};
    }
    CHECK(PageBytes(key, edited) == PageBytes(key, reference));
    if (i % 10) continue;
    CHECK(EncodePage(key, edited) == EncodePage(key, reference));
    CHECK(NameFilter(edited) == NameFilter(reference) && !PayloadBytes(edited));
    DeltaPlan patch(base, edited), expected(base, reference);
    const auto encoded = patch.Encode(key);
    CHECK(encoded == expected.Encode(key) && encoded.size() == patch.Bytes(key));
    Page replay = original;
    PageKey decoded;
    Decoder d(encoded);
    CHECK(DeltaKey(d, decoded) && decoded == key);
    CHECK(ApplyDelta(d, key, replay, {1, 1}, 0) && replay == reference);
    CompactPage image(edited);
    const auto cost = image.StorageBytes();
    CHECK(cost >= image.size() * sizeof(ExtentLeaf::Row));
    Page expanded;
    image.Expand(expanded);
    CHECK(expanded == reference);
    for (auto at : {0ULL, 1ULL, 13ULL, 126ULL, 65536ULL, 4294967310ULL}) {
      RecordView got, want;
      uint64_t a = 0, b = 0;
      auto probe = NumberKey(kFile, at);
      CHECK(image.Find(probe, got) == PageView(reference).Find(probe, want));
      if (reference.find(probe) != reference.end()) CHECK(got == want);
      CHECK(image.NumericFloor(probe, a, got) == PageView(reference).NumericFloor(probe, b, want));
      CHECK(a == b && (!a || got == want));
      CHECK(!image.NumericFloor(NumberKey(kOther, at), a, got));
    }
  }
  CHECK(edited.Edits());
  CHECK(edited.Edits()->Touched().size() <= 145);
  CHECK(!edited.Edits()->Set(8, std::string(ExtentLeaf::kValueLimit + 1, 'x')));
  CHECK(EncodePage(key, edited) == EncodePage(key, reference));
  Page mixed = edited;
  mixed[NumberKey(kOther, 1)] = {kExtents, false, Value(1, 3), true};
  CHECK(!mixed.Edits() && !CompactPage(mixed).Extents());
  Page large;
  large[NumberKey(kFile, 1)] = {kExtents, false, std::string(32, 'x'), true};
  CHECK(!CompactPage(large).Extents());
}

// Random edits can split a hot page, retire a fence and reuse that
// interval within one commit. Compare every surviving start after reopen,
// including when the cache is too small to keep all changed pages.
static void FragmentedFile(unsigned seed, uint32_t cache_pages) {
  Config c;
  c.cache_pages = cache_pages;
  Memory disk;
  std::mt19937_64 rng(seed);
  std::map<uint64_t, std::string> model;
  for (unsigned epoch = 0; epoch < 5; ++epoch) {
    Journal journal(c, disk);
    Parents parents(0);
    OK(journal.Recover(parents, {}));
    journal.AdvanceTo(50);
    auto compare = [&] {
      Tables check(journal, Tables::Access::Scan);
      std::vector<std::pair<uint64_t, std::string>> rows;
      OK(check.Scan(kExtents, kFile, 1, rows));
      CHECK(rows.size() == model.size());
      size_t i = 0;
      for (const auto& [block, value] : model) {
        CHECK(rows[i].first == block && rows[i].second == value);
        ++i;
      }
    };
    compare();
    if (epoch == 4) break;
    for (unsigned group = 0; group < 12; ++group) {
      for (unsigned stage = 0; stage < 3; ++stage) {
        Tables edit(journal);
        for (unsigned n = 0; n < 128; ++n) {
          uint64_t block = 1 + rng() % 4096;
          if (!n && !model.empty()) {
            auto it = model.lower_bound(block);
            block = (it == model.end() ? model.begin() : it)->first;
          }
          if ((n == 0 || rng() % 4 == 0) && model.erase(block)) {
            OK(edit.Drop(kExtents, kFile, block));
          } else {
            auto value = Value(block, rng() % 1024);
            OK(edit.Put(kExtents, kFile, block, value));
            model[block] = std::move(value);
          }
        }
        OK(edit.Stage(c.capacity));
      }
      OK(journal.Commit(3));
      CHECK(journal.Usage().Total() <= uint64_t{cache_pages} * kPageBytes);
      compare();
    }
    OK(journal.Checkpoint());
    CHECK(journal.Counters().pages > 8);
    CHECK(journal.Usage().Total() <= uint64_t{cache_pages} * kPageBytes);
  }
}

enum class Outcome { Normal, AppendRejected, SyncRejected, ReplyLost };

static void GroupReplay(Outcome outcome, bool deltas) {
  Config c;
  c.deltas = deltas;
  Memory disk;
  {
    Journal journal(c, disk);
    Parents parents(0);
    OK(journal.Recover(parents, {}));
    journal.AdvanceTo(50);
    Tables seed(journal);
    for (uint64_t i = 1; i <= 100; ++i) OK(seed.Put(kExtents, kFile, i, Value(i, 0)));
    OK(seed.Stage(c.capacity));
    OK(journal.Commit(1));
    OK(journal.Checkpoint());
    const auto saved = journal.Counters().delta_records;
    // Several callers in a group can touch the same leaf. A preview
    // and a failed deletion must not escape their private copy.
    Tables first(journal);
    OK(first.Put(kExtents, kFile, 5, Value(5, 1)));
    OK(first.Drop(kExtents, kFile, 11));
    OK(first.Put(kExtents, kFile, 101, Value(101, 1)));
    OK(first.Stage(c.capacity));
    Tables preview(journal);
    OK(preview.Drop(kExtents, kFile, 7));
    OK(preview.Stage(c.capacity, true));
    Tables second(journal);
    CHECK(second.Drop(kExtents, kFile, 11).code == KYTESTORE_NOT_FOUND);
    OK(second.Put(kExtents, kFile, 11, Value(11, 0)));
    OK(second.Drop(kExtents, kFile, 101));
    OK(second.Drop(kExtents, kFile, 81));
    OK(second.Put(kExtents, kFile, 79, Value(79, 2)));
    OK(second.Stage(c.capacity));
    if (outcome == Outcome::AppendRejected) disk.faults.append_error = Error(KYTESTORE_IO_ERROR);
    disk.faults.fail_sync = outcome == Outcome::SyncRejected;
    disk.faults.lose_sync = outcome == Outcome::ReplyLost;
    auto result = journal.Commit(2);
    CHECK(result.ok() == (outcome == Outcome::Normal));
    if (result.ok()) {
      OK(journal.Checkpoint());
      CHECK((journal.Counters().delta_records > saved) == deltas);
    }
  }
  disk.faults.fail_sync = disk.faults.lose_sync = false;
  c.cache_pages = 0;
  Journal restored(c, disk);
  Parents parents(0);
  OK(restored.Recover(parents, {}));
  Tables check(restored, Tables::Access::Scan);
  const bool committed = outcome == Outcome::Normal || outcome == Outcome::ReplyLost;
  for (uint64_t i = 1; i <= 101; ++i) {
    std::string value;
    auto result = check.Get(kExtents, kFile, i, value);
    if (i == 101 || (i == 81 && committed))
      CHECK(result.code == KYTESTORE_NOT_FOUND);
    else {
      OK(result);
      CHECK(value == Value(i, !committed ? 0 : i == 5 ? 1 : i == 79 ? 2 : 0));
    }
  }
}
}  // namespace neofs::test

int main() {
  using namespace neofs::test;
  CheckStripeEncoding();
  FragmentedFile(6151, 12);
  FragmentedFile(7289, 256);
  for (bool flag : {false, true}) {
    CompareCodecs(flag);
    for (auto fault : {Outcome::Normal, Outcome::AppendRejected, Outcome::SyncRejected, Outcome::ReplyLost})
      GroupReplay(fault, flag);
  }
}
