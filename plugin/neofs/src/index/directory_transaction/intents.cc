#include "index/directory_transaction/intents.h"

#include "codec.h"
#include "format/open.h"

namespace neofs::directory_transaction {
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
void Intents::Install(size_t slot, Receipt receipt) {
  if (slots_[slot].intent.serial) --active_;
  if (receipt.intent.serial) ++active_;
  slots_[slot] = std::move(receipt);
}
bool Intents::Freeze(Inode id, const Binding& b) {
  if (auto it = frozen_.find(id); it != frozen_.end())
    return it->second.parent == b.parent && it->second.name == b.name;
  if (!names_.emplace(std::pair{b.parent, b.name}, id).second) return false;
  frozen_.emplace(id, b);
  return true;
}
void Intents::Remove(Inode id) {
  auto it = frozen_.find(id);
  if (it == frozen_.end()) return;
  names_.erase({it->second.parent, it->second.name});
  frozen_.erase(it);
}
static bool Uses(const NamespaceEdit& m, Inode parent, const std::string& name) {
  return (m.edit.parent == parent && m.edit.name == name) ||
         (HasTargetName(m.edit.op) && m.edit.destination == parent && m.edit.data == name);
}
bool Intents::Reserved(Inode parent, const std::string& name) const {
  if (!active_) return false;
  for (const auto& slot : slots_)
    if (slot.intent.serial && Uses(slot.intent, parent, name)) return true;
  return false;
}
bool Intents::Held(Inode id, uint64_t except) const {
  if (!active_ || !id) return false;
  for (const auto& slot : slots_) {
    const auto& m = slot.intent;
    if (m.serial && m.serial != except && (m.source == id || m.target == id)) return true;
  }
  return false;
}
bool Intents::Closing(Inode id) const {
  if (!active_) return false;
  for (const auto& slot : slots_) {
    const auto& m = slot.intent;
    if (m.serial && m.VictimDirectory() == id && m.edit.op != Op::FreezeDirectory) return true;
  }
  return false;
}
bool Intents::ParentInUse(Inode id) const {
  if (!active_) return false;
  for (const auto& slot : slots_) {
    const auto& m = slot.intent;
    if (m.serial && (m.edit.parent == id || m.edit.destination == id)) return true;
  }
  return false;
}
bool Intents::Replacing(Inode parent, const std::string* name) const {
  const auto& m = slots_[0].intent;
  if (!m.serial || m.edit.op != Op::Replace) return false;
  return name ? Uses(m, parent, *name) : parent == m.edit.parent || parent == m.edit.destination;
}
bool Intents::BlocksItem(Op op, Inode parent, const std::string& name, std::string_view guard) const {
  if (!active_ && frozen_.empty()) return false;
  if (Held(parent) || Reserved(parent, name)) return true;
  if (!names_.empty() && names_.contains({parent, name}) && op != Op::Rmdir) return true;
  // A recursive cleanup carries the identity observed in a directory listing.
  return Draining(parent) && ((op != Op::Unlink && op != Op::Rmdir) || guard.empty());
}
bool Intents::Blocks(const Request& r) const {
  if (!active_ && frozen_.empty()) return false;
  if (r.op == Op::CheckDirectory) return Closing(r.parent);
  // Batched name edits validate each item separately. A conflict on one
  // name must never fail a different SDK's operation in the same FIFO group.
  if (r.direct || !r.batch.empty() ||
      (r.op != Op::Create && r.op != Op::Ingest && r.op != Op::Mkdir && r.op != Op::MkdirStriped &&
       r.op != Op::Unlink && r.op != Op::Rmdir && !HasTargetName(r.op) &&
       !(r.op == Op::OpenFile && (r.limit & kOpenCreate))))
    return false;
  return BlocksItem(r.op, r.parent, r.name, r.Bytes()) ||
         (HasTargetName(r.op) && BlocksItem(r.op, r.destination, r.data, {}));
}
bool Intents::Conflicts(const NamespaceEdit& m) const {
  if (!active_ && frozen_.empty()) return false;
  const auto& r = m.edit;
  if (Removal(r.op) && Draining(r.parent) && r.data.empty()) return true;
  if (Held(m.source) || Held(m.target) || Held(r.parent) || Held(r.destination) || Reserved(r.parent, r.name) ||
      (HasTargetName(r.op) && Reserved(r.destination, r.data)))
    return true;
  if (HasTargetName(r.op) &&
      (Draining(r.parent) || Draining(r.destination) || Draining(m.source) || Draining(m.target) ||
       names_.contains({r.parent, r.name}) || names_.contains({r.destination, r.data})))
    return true;
  if (const auto it = frozen_.find(m.source);
      it != frozen_.end() && (it->second.parent != r.parent || it->second.name != r.name))
    return true;
  return m.VictimDirectory() && ParentInUse(m.VictimDirectory());
}
}  // namespace neofs::directory_transaction
