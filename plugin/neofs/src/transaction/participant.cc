#include "transaction/participant.h"

#include "codec.h"
#include "index/tables.h"

namespace neofs::transaction {
static Status Conflict() { return Error(KYTESTORE_CONFLICT); }

std::string Receipt::Encode() const {
  Encoder e;
  e.U64(serial);
  e.U8(static_cast<uint8_t>(lock));
  if (intent.serial) {
    e.U8(1);  // Scoped intent envelope version.
    e.String(intent.Encode());
  }
  return std::move(e.bytes);
}
bool Receipt::Decode(std::string_view bytes, uint16_t count) {
  Decoder d(bytes);
  serial = d.U64();
  lock = static_cast<Lock>(d.U8());
  intent = {};
  if (!(serial & kEditSerialMask) || EditSlot(serial) >= kEditSlots || lock > Lock::Applied) return false;
  if (d.Left()) {
    if (lock == Lock::Released || d.U8() != 1 || !intent.Decode(d.String(2048), count) || intent.serial != serial ||
        !intent.Scoped() || intent.state != (lock == Lock::Prepared ? Decision::Preparing : Decision::Committed))
      return false;
  } else if (lock != Lock::Released && EditSlot(serial))
    return false;
  return d.Done();
}
void Participant::Install(size_t slot, Receipt receipt) {
  if (slots_[slot].intent.serial) --active_;
  if (receipt.intent.serial) ++active_;
  slots_[slot] = std::move(receipt);
}
bool Receipt::Restore(uint64_t slot, std::string_view bytes, const Config& config) {
  return slot < kEditSlots && Decode(bytes, config.options.shard_count) && EditSlot(serial) == slot &&
         (!intent.serial || intent.Participates(config.shard, config.options.shard_count));
}

Status Participant::Restore(Tables& t, const Config& config, Pending& recovered) {
  // Restore all participant fences before peer admission, even when the
  // coordinator is unreachable. Released receipts bound delayed messages.
  std::vector<std::pair<uint64_t, std::string>> rows;
  auto s = t.Scan(kTransactions, kParticipant, 0, rows, kEditSlots + 1);
  if (!s.ok()) return s;
  for (const auto& [slot, bytes] : rows) {
    Receipt receipt;
    if (!receipt.Restore(slot, bytes, config)) return Error(KYTESTORE_CORRUPTION);
    Install(slot, std::move(receipt));
  }
  if (!config.shard) {
    // Do a single bounded scan. A disconnected participant only occupies its
    // own slot, including immediately after coordinator restart.
    rows.clear();
    s = t.Scan(kTransactions, kDecision, 0, rows, kEditSlots + 1);
    if (!s.ok()) return s;
    for (const auto& [slot, bytes] : rows) {
      NamespaceEdit m;
      if (slot >= kEditSlots || !m.Decode(bytes, config.options.shard_count) || EditSlot(m.serial) != slot)
        return Error(KYTESTORE_CORRUPTION);
      if (m.state != Decision::Idle) recovered[slot] = m.Key();
    }
  }
  return {};
}

Status Participant::Handle(const Request& r, Reply& out, Journal& journal, const Config& config, uint64_t now,
                           const Build& build, const Publish& publish) {
  auto phase = static_cast<Phase>(r.limit);
  auto count = config.options.shard_count;
  if (phase == Phase::LoadDecision || phase == Phase::SaveDecision) {
    Tables t(journal);
    if (config.shard) return Conflict();
    if (phase == Phase::LoadDecision) {
      if (r.destination >= kEditSlots) return Conflict();
      auto s = t.Get(kTransactions, kDecision, r.destination, out.data);
      if (s.code == KYTESTORE_NOT_FOUND) {
        out.data = NamespaceEdit{r.destination << 56}.Encode();
        return {};
      }
      return s;
    }
    NamespaceEdit m;
    if (!m.Decode(r.data, count)) return Error(KYTESTORE_INVALID_ARGUMENT);
    auto s = t.Put(kTransactions, kDecision, EditSlot(m.serial), r.data);
    return s.ok() ? t.Stage(config.capacity) : s;
  }
  NamespaceEdit m;
  if (!m.Decode(r.data, count) || m.state == Decision::Idle || !m.Participates(config.shard, count))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto slot = EditSlot(m.serial);
  const auto& previous = slots_[slot];
  const auto serial = previous.serial;
  const auto lock_state = previous.lock;
  if (m.serial < serial) return Conflict();
  if (m.serial == serial && previous.intent.serial) {
    auto copy = m;
    copy.state = previous.intent.state;
    if (copy.Encode() != previous.intent.Encode()) return Conflict();
  }
  auto persist = [&](Lock lock) {
    Receipt next{m.serial, lock, lock != Lock::Released && m.Scoped() ? m : NamespaceEdit{}};
    Tables t(journal);
    auto s = t.Put(kTransactions, kParticipant, slot, next.Encode());
    if (s.ok()) s = t.Stage(config.capacity);
    if (s.ok()) Install(slot, std::move(next));
    return s;
  };
  // Prepare previews the complete atomic edit, then persists only its lock.
  // Apply must never split the business mutation from the replay fence.
  auto stage = [&](bool preview) -> Status {
    Tables t(journal, Tables::Access::Edit, now);
    auto s = build(t, m, preview, preview ? r.destination : 0);
    if (!s.ok()) return s;
    Receipt applied{m.serial, Lock::Applied, m.Scoped() ? m : NamespaceEdit{}};
    s = t.Put(kTransactions, kParticipant, slot, applied.Encode());
    if (s.ok()) s = t.Stage(config.capacity, preview);
    if (!s.ok() || preview) return s;
    s = publish(m);
    if (s.ok()) Install(slot, std::move(applied));
    return s;
  };
  if (phase == Phase::Prepare) {
    if (m.state != Decision::Preparing) return Conflict();
    if (m.serial == serial) return lock_state == Lock::Prepared ? Status{} : Conflict();
    if (lock_state != Lock::Released) return Conflict();
    if (Global()) return Error(KYTESTORE_BUSY);
    auto s = stage(true);
    return s.ok() ? persist(Lock::Prepared) : s;
  }
  if (phase == Phase::Apply) {
    if (m.serial != serial || m.state != Decision::Committed) return Conflict();
    // Release only follows a full set of acknowledged applies. Repeating
    // recovery after partial unlock cannot execute an old edit twice.
    return lock_state == Lock::Prepared ? stage(false) : Status{};
  }
  if (phase != Phase::Release) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (m.serial == serial && lock_state == Lock::Released) return {};
  if ((lock_state != Lock::Released && m.serial != serial) ||
      ((m.state == Decision::Committed) != (lock_state == Lock::Applied)))
    return Conflict();
  // Record even an abort that overtook a delayed prepare.
  return persist(Lock::Released);
}
}  // namespace neofs::transaction
