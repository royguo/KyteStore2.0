#pragma once

#include <vector>

#include "mount.h"

namespace neofs::mount {
// Only entries which fit in a successful PLUS reply transfer a lookup to
// the kernel. A later page fault, allocation failure or interrupted reply
// rolls back the entire unsent buffer. Dot entries never take references.
class LookupBatch {
 public:
  explicit LookupBatch(Mount& mount) : mount_(mount) {}
  ~LookupBatch() {
    for (auto id : ids_) mount_.Forget(id, 1);
  }
  void Remember(const FileInfo& info, Inode parent, const Directory& dir) {
    ids_.push_back(info.inode);
    try {
      mount_.Remember(info, parent, dir.child, dir.identity);
    } catch (...) {
      ids_.pop_back();
      throw;
    }
  }
  void Sent() {
    mount_.plus_entries += ids_.size();
    ids_.clear();
  }

 private:
  Mount& mount_;            // Foreground session, outlives one dispatcher call.
  std::vector<Inode> ids_;  // Repeated hard links own one reference per emitted name.
};
}  // namespace neofs::mount
