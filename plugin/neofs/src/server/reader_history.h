#pragma once

#include <memory>

#include "format/reader_proof.h"

namespace neofs {
// The shard FIFO owns this volatile window. It needs neither a list of readers nor a
// persistent cursor. Outside the retained interval the existing proof revokes the shard.
class ReaderHistory {
 public:
  void Reset(const ReaderProof& next) {
    current_ = next;
    floor_ = next.end;
    count_ = 0;
  }
  void Commit(const ReaderProof& next, std::span<const Inode> changed) {
    if (changed.empty() || !current_.SameHead(next) || next.end <= current_.end) return Reset(next);
    if (!records_) records_ = std::make_unique_for_overwrite<Window>();
    // A burst alternating A and B still needs two slots. Keep the last
    // position per distinct inode and evict the least recently changed one.
    for (auto inode : changed) {
      auto used = std::span(*records_).first(count_);
      auto slot = std::ranges::find(used, inode, &Record::inode);
      if (slot != used.end()) {
        slot->end = next.end;
      } else if (count_ < kLimit) {
        (*records_)[count_++] = {inode, next.end};
      } else {
        slot = std::ranges::min_element(used, {}, &Record::end);
        floor_ = slot->end;
        *slot = {inode, next.end};
      }
    }
    current_ = next;
  }
  // Equality is useful only for the same inode. Every edit either raises
  // its last position or raises the floor for all untracked files. Eviction
  // cannot move either backwards. A new owner activates a distinct head.
  // This is a page-cache key, never a renewal cursor for the entire shard.
  ReaderProof FileRevision(Inode id) const {
    auto stamp = current_;
    stamp.end = floor_;
    for (size_t i = 0; i < count_; ++i) {
      if (records_->at(i).inode == id) {
        stamp.end = std::max(stamp.end, records_->at(i).end);
        break;
      }
    }
    return stamp;
  }
  std::string Reply(std::string_view previous) const {
    ReaderProof base;
    return Reply(base.Decode(previous) && base.SameHead(current_) ? base.end : 0);
  }
  // A mapped read supplies only the offset. The SDK verifies the full head
  // in the returned proof before accepting any change list.
  std::string Reply(uint64_t base = 0) const {
    Encoder e;
    current_.Encode(e);
    if (!records_ || !base || base < floor_ || base >= current_.end) return std::move(e.bytes);
    ChangedInodes changed;
    for (const auto& record : std::span(*records_).first(count_))
      if (record.end > base) changed.Add(record.inode);
    if (!changed.Files().empty()) ReaderProof::AppendChanges(e, base, changed.Files());
    return std::move(e.bytes);
  }

 private:
  struct Record {
    Inode inode;   // File shared by every open token and hard link.
    uint64_t end;  // End of the committed group that changed its mapping.
  };
  static constexpr size_t kLimit = ChangedInodes::kLimit;
  using Window = std::array<Record, kLimit>;
  static_assert(sizeof(Window) <= 2048);
  ReaderProof current_;              // Most recent mapping-relevant commit, including full resets.
  uint64_t floor_ = 0;               // Earliest covered base, inclusive even on a partially evicted group.
  size_t count_ = 0;                 // Length of the populated prefix, one record per inode.
  std::unique_ptr<Window> records_;  // Lazily allocated on the first selective publication.
};
}  // namespace neofs
