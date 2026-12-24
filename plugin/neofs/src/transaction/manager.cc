#include "transaction/manager.h"

namespace neofs::transaction {
TransactionManager::TransactionManager(uint16_t count, uint32_t parallelism, components::Fanout helpers,
                                       Exchange exchange, const Pending& recovered)
    : count_(count), parallelism_(parallelism), helpers_(std::move(helpers)), send_(std::move(exchange)) {
  for (size_t i = 0; i < kEditSlots; ++i) edits_[i].pending = recovered[i];
}

Status TransactionManager::Execute(const NamespacePlan& plan, Status& outcome) {
  const auto key = plan.Key();
  const bool pooled = plan.Pooled();
  std::unique_lock<SlotGate> selected;
  size_t slot = 0;
  for (size_t i = pooled ? 1 : 0; i < (pooled ? kEditSlots : 1); ++i) {
    auto& candidate = edits_[i];
    std::unique_lock guard(candidate.gate, std::try_to_lock);
    if (!guard) continue;
    // Repeated retries against one offline stripe must not consume every
    // slot. Only a retry on the same binding can inherit its recovery work.
    if (pooled && candidate.pending) {
      if (*candidate.pending != key) continue;
      slot = i;
      selected = std::move(guard);
      break;
    }
    if (!selected) {
      slot = i;
      selected = std::move(guard);
    }
  }
  if (!selected) return Error(KYTESTORE_UNAVAILABLE);
  outcome = Drive(slot, &plan);
  return {};
}

Status TransactionManager::Recover() {
  Status recovery;
  for (size_t slot = 0; slot < kEditSlots; ++slot) {
    std::unique_lock guard(edits_[slot].gate, std::try_to_lock);
    if (!guard) {
      if (!slot) recovery = Error(KYTESTORE_BUSY);
      continue;
    }
    if (!edits_[slot].pending) continue;
    auto s = Drive(slot, nullptr);
    if (!s.ok()) recovery = s;
  }
  return recovery;
}

Status TransactionManager::Save(const NamespaceEdit& m) {
  Reply out;
  auto& slot = edits_[EditSlot(m.serial)];
  if (m.state != Decision::Idle) slot.pending = m.Key();
  auto s = send_(0, Command(Phase::SaveDecision, m.Encode()), out);
  if (s.ok() && m.state == Decision::Idle) slot.pending.reset();
  return s;
}
Status TransactionManager::Broadcast(const NamespaceEdit& m, Phase phase, uint32_t admission) {
  auto owners = m.Participants(count_);
  const auto command = Command(phase, m.Encode(), admission);
  auto call = [&](uint16_t owner) {
    Reply reply;
    return send_(owner, command, reply);
  };
  if (auto first = m.First(phase, count_)) {
    auto s = call(*first);
    if (!s.ok()) return s;
    owners.erase(*first);
  }
  std::vector<uint16_t> ids(owners.begin(), owners.end());
  std::vector<Status> replies(ids.size());
  size_t width = m.Parallelism(parallelism_);
  // Every participant, including a colocated one, can now suspend on
  // its FIFO without blocking the IO worker that advances the leader.
  helpers_.Run(ids.size(), width, [&](size_t i) { replies[i] = call(ids[i]); });
  for (const auto& s : replies)
    if (!s.ok()) return s;
  return {};
}

Status TransactionManager::Finish(NamespaceEdit& m) {
  if (m.state == Decision::Idle) return {};
  // Keep the affected names reserved until every journal contains the edit. Recovery
  // aborts undecided edits and replays committed ones, including count updates.
  if (m.state == Decision::Committed) {
    auto s = Broadcast(m, Phase::Apply);
    if (!s.ok()) return s;
  }
  auto s = Broadcast(m, Phase::Release);
  if (!s.ok()) return s;
  m.state = Decision::Idle;
  return Save(m);
}
Status TransactionManager::Drive(size_t slot, const NamespacePlan* plan) {
  Reply out;
  auto s = send_(0, Command(Phase::LoadDecision, {}, slot), out);
  if (!s.ok()) return s;
  NamespaceEdit m;
  if (!m.Decode(out.data, count_) || EditSlot(m.serial) != slot) return Error(KYTESTORE_CORRUPTION);
  if (m.state == Decision::Idle)
    edits_[slot].pending.reset();
  else
    edits_[slot].pending = m.Key();
  s = Finish(m);
  // The new proposal has not even been inspected. Never attribute the
  // previous caller's lost Apply/Release receipt to this independent edit.
  if (!s.ok() || !plan) {
    if (plan && s.code == KYTESTORE_OUTCOME_UNKNOWN && !plan->Matches(m)) return Error(KYTESTORE_BUSY);
    return s;
  }
  s = plan->Inspect(count_, send_, m);
  if (!s.ok() || m.state == Decision::Idle) return s;
  s = Save(m);
  if (!s.ok()) return s;
  s = Broadcast(m, Phase::Prepare, plan->Admission());
  if (s.ok()) s = plan->Validate(count_, send_, m);
  if (!s.ok()) {
    auto abort = Finish(m);
    return abort.ok() ? s : Error(KYTESTORE_UNAVAILABLE);
  }
  m.state = Decision::Committed;
  s = Save(m);
  // Never infer abort from a lost decision reply. The next pass reloads
  // the durable coordinator record before sending any participant command.
  if (!s.ok() || !Finish(m).ok()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  return {};
}
}  // namespace neofs::transaction
