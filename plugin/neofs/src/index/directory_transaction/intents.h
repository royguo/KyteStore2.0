#pragma once

#include <folly/container/F14Map.h>

#include <array>
#include <map>

#include "transaction/participant.h"

namespace neofs::directory_transaction {
using transaction::Binding;

// Owned exclusively by the local FIFO. Short transactions protect names,
// while committed recursive freezes outlive both the transaction and its SDK.
class Intents {
 public:
  explicit Intents(const transaction::Participant& tx) : tx_(tx) {}
  bool Global() const { return tx_.Global(); }
  bool Draining(Inode id) const { return !frozen_.empty() && frozen_.contains(id); }
  bool Freeze(Inode id, const Binding& binding);
  void Remove(Inode id);
  bool Blocks(const Request& r) const;
  bool BlocksItem(Op op, Inode parent, const std::string& name, std::string_view guard) const;
  bool Conflicts(const NamespaceEdit& m) const;
  // A lookup must not report a deleted name while another shard still
  // exposes the old link count. A null name checks a directory listing.
  bool NamePending(Inode parent, const std::string* name = nullptr) const;
  bool ParentInUse(Inode id) const;
  bool Held(Inode inode, uint64_t except = 0) const;
  bool Closing(Inode id) const;

 private:
  bool Reserved(Inode parent, const std::string& name) const;
  const transaction::Participant& tx_;                    // Scoped intents share the FIFO-owned receipts.
  folly::F14FastMap<Inode, Binding> frozen_;              // One row per unfinished recursive directory.
  std::map<std::pair<Inode, std::string>, Inode> names_;  // Exact protected names, never a whole parent.
};
}  // namespace neofs::directory_transaction
