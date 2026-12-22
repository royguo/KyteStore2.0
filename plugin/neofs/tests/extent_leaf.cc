// Compare KyteTree extent rows against an independent map across checkpoints and failed groups.
#include <map>
#include <random>

#include "index/extent.h"
#include "index/tables.h"
#include "memory.h"

namespace neofs::test {
constexpr Inode kFile = 12ULL << 16;

static std::string Value(uint64_t block, uint64_t version) {
  return FileExtent{block, {1, 2 + version}, kDataHeader, 1 + (version % 8) * kMaxFileBytes}.Encode();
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
  FragmentedFile(6151, 12);
  FragmentedFile(7289, 256);
  for (bool flag : {false, true}) {
    for (auto fault : {Outcome::Normal, Outcome::AppendRejected, Outcome::SyncRejected, Outcome::ReplyLost})
      GroupReplay(fault, flag);
  }
}
