#pragma once

#include <folly/container/F14Map.h>

#include <array>
#include <map>

#include "index/namespace_edit.h"

namespace neofs::directory_transaction {
enum class Lock : uint8_t { Released, Prepared, Applied };

// A receipt is also the replay fence. A released slot retains only the serial,
// so the number of completed removals does not determine memory usage.
struct Receipt {
  uint64_t serial = 0;         // Last coordinator serial accepted in this slot.
  Lock lock = Lock::Released;  // State covered by the same journal edit as the namespace update.
  NamespaceEdit intent;        // Present only during a scoped prepare or apply.
  std::string Encode() const;
  bool Decode(std::string_view bytes, uint16_t count);
};

struct Binding {
  Inode parent;      // Parent inode when the operation captured the name.
  std::string name;  // Exact name within that parent.
};

// Owned exclusively by the local FIFO. Short transactions protect names,
// while committed recursive freezes outlive both the transaction and its SDK.
class Intents {
 public:
  const Receipt& At(size_t slot) const { return slots_[slot]; }
  void Install(size_t slot, Receipt receipt);
  bool Global() const { return slots_[0].lock != Lock::Released && !slots_[0].intent.serial; }
  bool Draining(Inode id) const { return !frozen_.empty() && frozen_.contains(id); }
  bool Freeze(Inode id, const Binding& binding);
  void Remove(Inode id);
  bool Blocks(const Request& r) const;
  bool BlocksItem(Op op, Inode parent, const std::string& name, std::string_view guard) const;
  bool Conflicts(const NamespaceEdit& m) const;
  // Directory replacement is the only scoped move. Its two names remain
  // unavailable until all owners have applied the new binding.
  bool Replacing(Inode parent, const std::string* name = nullptr) const;
  bool ParentInUse(Inode id) const;
  bool Held(Inode inode, uint64_t except = 0) const;
  bool Closing(Inode id) const;

 private:
  bool Reserved(Inode parent, const std::string& name) const;
  std::array<Receipt, kEditSlots> slots_{};               // Stable slot indexes shared with the coordinator.
  size_t active_ = 0;                                     // Number of outstanding scoped edits on this participant.
  folly::F14FastMap<Inode, Binding> frozen_;              // One row per unfinished recursive directory.
  std::map<std::pair<Inode, std::string>, Inode> names_;  // Exact protected names, never a whole parent.
};
}  // namespace neofs::directory_transaction
