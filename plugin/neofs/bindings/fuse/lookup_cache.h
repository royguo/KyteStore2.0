#pragma once

#include <sys/stat.h>

#include <chrono>
#include <functional>
#include <optional>
#include <string>
#include <vector>

#include "neofs/sdk/types.h"

namespace neofs::mount {
// Keep the positive name cache in the dispatcher. Linux OPEN carries only
// an inode, so caching multiple names in the kernel could silently select
// the wrong hard link. Each LOOKUP here still identifies the actual name.
// The table never owns an inode, page or lease and never renews on a hit.
class LookupCache {
 public:
  using Clock = std::chrono::steady_clock;
  static constexpr uint32_t kDefaultMs = 1000;
  explicit LookupCache(uint32_t ms) : lifetime_(ms), entries_(ms ? 4096 : 0) {}
  bool Enabled() const { return !entries_.empty(); }
  double Seconds() const { return lifetime_.count() / 1000.0; }
  void Clear() { ++generation_; }
  void Erase(sdk::Inode parent, std::string_view name) {
    if (Enabled()) Find(parent, name).parent = 0;
  }

  void Remember(sdk::Inode parent, std::string_view name, const struct stat& attr, Clock::time_point started) {
    if (!Enabled()) return;
    auto& slot = Find(parent, name);
    slot.parent = 0;
    if (!S_ISREG(attr.st_mode) || attr.st_nlink != 1) return;
    slot.name = name;
    slot.attr = attr;
    slot.deadline = started + lifetime_;
    slot.generation = generation_;
    slot.parent = parent;
  }
  const struct stat* Lookup(sdk::Inode parent, std::string_view name, Clock::time_point now) {
    const auto* slot = Binding(parent, name);
    return slot && now < slot->deadline ? &slot->attr : nullptr;
  }
  // A positive LOOKUP may expire while Linux prepares OPEN. Keep the
  // attributes Linux saw solely for comparison with a fresh NM grant.
  // Copy before dispatch because another LOOKUP can reuse this slot.
  std::optional<struct stat> SnapshotForOpen(sdk::Inode parent, std::string_view name, sdk::Inode inode) {
    const auto* slot = Binding(parent, name);
    if (!slot || slot->attr.st_ino != inode) return {};
    return slot->attr;
  }
  // OPEN cannot update Linux i_size or ownership. When these changed,
  // ESTALE makes Linux repeat name resolution and permission checks before
  // it can use the descriptor. Page reuse has a separate revision check.
  static bool Matches(const struct stat& a, const struct stat& b) {
    return a.st_ino == b.st_ino && a.st_size == b.st_size && a.st_mode == b.st_mode && a.st_uid == b.st_uid &&
           a.st_gid == b.st_gid && a.st_nlink == b.st_nlink && a.st_mtim.tv_sec == b.st_mtim.tv_sec &&
           a.st_mtim.tv_nsec == b.st_mtim.tv_nsec && a.st_ctim.tv_sec == b.st_ctim.tv_sec &&
           a.st_ctim.tv_nsec == b.st_ctim.tv_nsec && a.st_atim.tv_sec == b.st_atim.tv_sec &&
           a.st_atim.tv_nsec == b.st_atim.tv_nsec;
  }

 private:
  struct Slot {
    sdk::Inode parent = 0;       // Zero invalidates this slot.
    std::string name;            // A hash collision is a miss, never a match.
    struct stat attr {};         // No variable-size xattrs or payloads.
    Clock::time_point deadline;  // From the beginning of the original request.
    uint64_t generation = 0;     // Mutation barrier on this mount.
  };
  Slot& Find(sdk::Inode parent, std::string_view name) {
    return entries_[(std::hash<std::string_view>{}(name) ^ parent ^ (parent >> 16)) % entries_.size()];
  }
  const Slot* Binding(sdk::Inode parent, std::string_view name) {
    if (!Enabled() || !parent) return nullptr;
    const auto& slot = Find(parent, name);
    if (slot.parent != parent || slot.name != name || slot.generation != generation_) return nullptr;
    return &slot;
  }
  const std::chrono::milliseconds lifetime_;  // Zero disables all mutable metadata caching.
  std::vector<Slot> entries_;                 // Direct mapped. Bounded independently of the file count.
  uint64_t generation_ = 1;                   // Constant-time invalidation before local mutations.
};
}  // namespace neofs::mount
