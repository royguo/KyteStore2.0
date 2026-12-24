// Run against the real KyteTree journal with only its backing device replaced.
#include "transaction/participant.h"

#include "../memory.h"
#include "index/times.h"

namespace neofs::test {
using transaction::Lock;
using transaction::Participant;
static constexpr uint64_t kSerial = (1ull << 56) + 1;

// Increment a real row to make a repeated Apply observable. No directory
// service or network is needed for a participant to exercise atomic staging.
class Replica {
 public:
  Replica(Memory& disk, const Config& config) : config_(config), journal_(config, disk) {
    Parents parents(0);
    OK(journal_.Recover(parents, {}));
    Tables t(journal_);
    transaction::Pending pending;
    OK(participant_.Restore(t, config_, pending));
  }
  void Seed() {
    Tables t(journal_);
    OK(t.Put(kDirectoryTimes, kRoot, 0, Times::New(7).EncodeDirectory()));
    OK(t.Stage(config_.capacity));
    OK(journal_.Commit(0));
  }
  static Times Value(Tables& t) {
    Times times;
    std::string bytes;
    OK(t.Get(kDirectoryTimes, kRoot, 0, bytes));
    CHECK(times.DecodeDirectory(bytes));
    return times;
  }
  Status Send(Phase phase, Decision state, uint64_t serial = kSerial, std::string name = "key") {
    NamespaceEdit m{serial, state, {Op::Unlink, kRoot, std::move(name)}, 7ull << 16};
    Reply ignored;
    auto s = participant_.Handle(
        Command(phase, m.Encode()), ignored, journal_, config_, 7,
        [](Tables& t, const NamespaceEdit&, bool, uint64_t) {
          auto times = Value(t);
          ++times.modified;
          return t.Put(kDirectoryTimes, kRoot, 0, times.EncodeDirectory());
        },
        [](const NamespaceEdit&) { return Status{}; });
    return s.ok() ? journal_.Commit(0) : s;
  }
  void Expect(Lock lock, uint64_t modified, uint64_t serial = kSerial) {
    Tables t(journal_);
    CHECK(Value(t).modified == modified);
    const auto& receipt = participant_.Receipts()[EditSlot(serial)];
    CHECK(receipt.serial == serial && receipt.lock == lock);
    CHECK(participant_.Active() == (lock != Lock::Released));
  }

 private:
  const Config config_;      // One participant on shard zero.
  Journal journal_;          // The same WAL stores the row and receipt.
  Participant participant_;  // Restored from the simulated disk on every mount.
};

static void Failure(bool persisted) {
  Config c;
  c.options.shard_count = 1;
  Memory disk;
  {
    Replica a(disk, c);
    a.Seed();
    OK(a.Send(Phase::Prepare, Decision::Preparing));
    a.Expect(Lock::Prepared, 7);
    CHECK(a.Send(Phase::Apply, Decision::Committed, kSerial, "changed").code == KYTESTORE_CONFLICT);
    disk.faults.fail_sync = !persisted;
    disk.faults.lose_sync = persisted;
    CHECK(!a.Send(Phase::Apply, Decision::Committed).ok());
  }
  disk.faults.fail_sync = disk.faults.lose_sync = false;
  {
    Replica b(disk, c);
    b.Expect(persisted ? Lock::Applied : Lock::Prepared, persisted ? 8 : 7);
    OK(b.Send(Phase::Apply, Decision::Committed));
    OK(b.Send(Phase::Apply, Decision::Committed));
    b.Expect(Lock::Applied, 8);
    CHECK(b.Send(Phase::Release, Decision::Preparing).code == KYTESTORE_CONFLICT);
    OK(b.Send(Phase::Release, Decision::Committed));
  }
  {
    Replica c2(disk, c);
    c2.Expect(Lock::Released, 8);
    OK(c2.Send(Phase::Apply, Decision::Committed));
    OK(c2.Send(Phase::Release, Decision::Committed));
    // An abort can arrive ahead of Prepare. Persist its high-water mark.
    OK(c2.Send(Phase::Release, Decision::Preparing, kSerial + 1));
  }
  Replica last(disk, c);
  CHECK(last.Send(Phase::Prepare, Decision::Preparing, kSerial + 1).code == KYTESTORE_CONFLICT);
  CHECK(last.Send(Phase::Apply, Decision::Committed).code == KYTESTORE_CONFLICT);
  last.Expect(Lock::Released, 8, kSerial + 1);
}
}  // namespace neofs::test

int main() {
  neofs::test::Failure(false);
  neofs::test::Failure(true);
}
