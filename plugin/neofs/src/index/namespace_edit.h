#pragma once
#include <set>

#include "transaction/types.h"

namespace neofs {
inline bool Removal(Op op) { return op == Op::Rmdir || op == Op::Unlink || op == Op::FreezeDirectory; }
struct NamespaceEdit {
  uint64_t serial = 0;              // Monotonic, durable across coordinator restarts.
  Decision state = Decision::Idle;  // Recovery aborts Preparing and redoes Committed.
  Request edit{};                   // One link, move, replacement, removal or freeze.
  Inode source = 0;                 // Stable inode captured before prepare and verified under lock.
  Inode target = 0;                 // Expected victim. Zero means the destination must be absent.
  bool directory = false;           // Both existing entries must have this type.
  Inode VictimDirectory() const { return !directory ? 0 : IsRename(edit.op) ? target : source; }
  transaction::Binding Key() const { return {edit.parent, edit.name}; }
  // Some phases require one participant to finish before all others.
  std::optional<uint16_t> First(Phase phase, uint16_t count) const;
  size_t Parallelism(uint32_t budget) const { return VictimDirectory() ? std::min<uint32_t>(4, budget) : 1; }
  bool Scoped() const { return Removal(edit.op) || VictimDirectory(); }
  std::string Encode() const;
  bool Decode(std::string_view bytes, uint16_t count);
  bool Participates(uint16_t shard, uint16_t count) const;
  std::set<uint16_t> Participants(uint16_t count) const;
};
bool ValidNamespaceEdit(const Request& edit, uint16_t count);
}  // namespace neofs
