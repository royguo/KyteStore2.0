// Protocol tests use the real manager without a service, peer, disk or filesystem.
#include "transaction/manager.h"

#include <array>
#include <memory>

#include "../check.h"
#include "transaction/authority.h"

namespace neofs::test {
using transaction::TransactionManager;
static constexpr uint16_t kCount = 3;
static std::string On(uint16_t id) {
  std::string name = "binding";
  while (Route(kRoot, name, kCount) != id) name += "x";
  return name;
}

// Compare the order of every command with the state visible on stable
// storage. A command may fail before delivery or lose its response after it.
class Oracle {
 public:
  explicit Oracle() {
    const Request edit{Op::Rename, kRoot, On(1), kRoot, On(2)};
    OK(plan_.Parse({Op::Coordinate, kRoot, "", 0, EncodeRequest(edit)}, kCount));
    Mount();
  }
  void Mount() {
    transaction::Pending pending;
    if (head_.state != Decision::Idle) pending[0] = head_.Key();
    manager_ = std::make_unique<TransactionManager>(
        kCount, 2, components::Fanout{},
        [this](uint16_t shard, const Request& r, Reply& reply) {
          bool fail = ++calls_ == stop_;
          if (fail && !delivered_) return Error(KYTESTORE_UNAVAILABLE);
          Deliver(shard, r, reply);
          return fail ? Error(KYTESTORE_OUTCOME_UNKNOWN) : Status{};
        },
        pending);
  }
  unsigned Run(unsigned stop, bool delivered) {
    stop_ = stop;
    delivered_ = delivered;
    Status result;
    OK(manager_->Execute(plan_, result));
    auto calls = calls_;
    if (stop)
      CHECK(!result.ok() && calls >= stop);
    else
      CHECK(result.ok() && decided_ && head_.state == Decision::Idle);
    if (result.ok()) CheckFinal();
    for (int i = 0; i < 2; ++i) {
      Mount();
      OK(manager_->Recover());
      CheckFinal();
    }
    return calls;
  }

 private:
  void CheckFinal() const {
    CHECK(head_.state == Decision::Idle);
    for (auto id : {1, 2}) CHECK(!prepared_[id] && applied_[id] == decided_);
  }
  void Deliver(uint16_t shard, const Request& r, Reply& reply) {
    auto phase = static_cast<Phase>(r.limit);
    if (phase == Phase::LoadDecision) {
      CHECK(!shard && !r.destination);
      reply.data = head_.Encode();
      return;
    }
    if (phase == Phase::Inspect) {
      CHECK(head_.state == Decision::Idle);
      if (shard == 1) reply.entries.push_back({r.name, (7ull << 16) | 1, false});
      return;
    }
    NamespaceEdit record;
    CHECK(record.Decode(r.data, kCount) && record.serial == 1);
    if (phase == Phase::SaveDecision) {
      CHECK(!shard);
      if (record.state == Decision::Preparing) CHECK(head_.state == Decision::Idle && !decided_);
      if (record.state == Decision::Committed) {
        CHECK(head_.state == Decision::Preparing && prepared_[1] && prepared_[2]);
        decided_ = true;
      }
      if (record.state == Decision::Idle) {
        CHECK(!prepared_[1] && !prepared_[2]);
        CHECK(applied_[1] == decided_ && applied_[2] == decided_);
      }
      head_ = record;
      return;
    }
    CHECK((shard == 1 || shard == 2) && r.data == head_.Encode());
    if (phase == Phase::Prepare) {
      CHECK(!decided_ && !prepared_[shard]);
      // Another call, including maintenance on this same worker, cannot
      // enter the slot across a suspended participant RPC.
      Status outcome;
      CHECK(manager_->Execute(plan_, outcome).code == KYTESTORE_UNAVAILABLE);
      CHECK(manager_->Recover().code == KYTESTORE_BUSY);
      prepared_[shard] = true;
    } else if (phase == Phase::Apply) {
      CHECK(decided_ && (prepared_[shard] || applied_[shard]));
      applied_[shard] = true;
    } else {
      CHECK(phase == Phase::Release);
      CHECK(!decided_ || (applied_[1] && applied_[2]));
      prepared_[shard] = false;
    }
  }
  NamespacePlan plan_;                           // The single submitted proposal.
  std::unique_ptr<TransactionManager> manager_;  // Only volatile state lost on restart.
  NamespaceEdit head_;                           // Decision row retained by the oracle.
  std::array<bool, kCount> prepared_{};          // Reservations by shard.
  std::array<bool, kCount> applied_{};           // Durable effects by shard.
  bool decided_ = false;                         // A committed decision is irrevocable.
  unsigned calls_ = 0;                           // One-based transport command ordinal.
  unsigned stop_ = 0;                            // Zero disables injection.
  bool delivered_ = false;                       // Lose the response after durable delivery.
};
static void CheckFences() {
  transaction::CoordinatorFence fence;
  OK(fence.Check(12, 7, {}, 12, 7));
  CHECK(fence.Check(13, 8, {}, 12, 7).code == KYTESTORE_UNAVAILABLE);
  CHECK(fence.Check(13, 8, Error(KYTESTORE_NOT_FOUND), 0, 0).code == KYTESTORE_UNAVAILABLE);
  CHECK(fence.Check(12, 6, {}, 12, 7).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(fence.Check(13, 7, {}, 12, 7).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(fence.Check(12, 0, {}, 12, 7).code == KYTESTORE_INVALID_ARGUMENT);
  // A replay through the new peer can arrive before the participant has
  // its READY route. The old epoch was already bound to a different peer.
  const auto gap = Error(KYTESTORE_UNAVAILABLE);
  CHECK(fence.Check(13, 7, gap, 0, 0).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(fence.Check(12, 7, gap, 0, 0).code == KYTESTORE_UNAVAILABLE);
  CHECK(fence.Check(13, 99, {}, 12, 7).code == KYTESTORE_UNAVAILABLE);
  OK(fence.Check(12, 7, {}, 12, 7));
  OK(fence.Check(13, 8, {}, 13, 8));
  // A delayed older snapshot must not reopen the previous epoch.
  CHECK(fence.Check(12, 7, {}, 12, 7).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(fence.Check(13, 8, {}, 12, 7).code == KYTESTORE_UNAVAILABLE);
  OK(fence.Check(13, 8, {}, 13, 8));
}
}  // namespace neofs::test

int main() {
  neofs::test::CheckFences();
  auto steps = neofs::test::Oracle().Run(0, false);
  CHECK(steps == 12);
  for (unsigned i = 1; i <= steps; ++i)
    for (bool delivered : {false, true}) neofs::test::Oracle().Run(i, delivered);
}
