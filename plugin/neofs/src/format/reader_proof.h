#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <span>

#include "codec.h"
#include "index/placement.h"

namespace neofs {
// Both the SDK proof deadline and the new owner's retirement barrier use this bound.
inline constexpr auto kReaderMappingLifetime = std::chrono::milliseconds(3000);
inline constexpr size_t kReaderProofBytes = 2 + 8 + 8 + 8;  // Shard, immutable head, confirmed length.
inline constexpr uint32_t kRenewReader = 1;                 // Return the fixed-size reader proof with a writer renewal.
inline constexpr uint32_t kRenewChanges = 2;  // Include the previous proof and request exact invalidations.

// One bounded set per publication or renewal, never a second index of the open files.
// An empty span means the complete set is unknown. Never invalidate just a truncated prefix.
class ChangedInodes {
 public:
  static constexpr size_t kLimit = 128;
  void Add(Inode inode) {
    if (used_ > kLimit || (used_ && ids_[used_ - 1] == inode)) return;
    const auto files = Files();
    if (std::ranges::find(files, inode) != files.end()) return;
    if (used_ < kLimit) ids_[used_] = inode;
    ++used_;
  }
  template <class Rows>
  void Collect(const Rows& rows) {
    for (const auto& row : rows) Add(row.inode);
  }
  std::span<const Inode> Files() const { return {ids_.data(), used_ > kLimit ? 0 : used_}; }

 private:
  std::array<Inode, kLimit> ids_;  // Only the populated prefix is initialized.
  size_t used_ = 0;                // kLimit + 1 means overflow.
};

struct ReaderProof {
  uint16_t shard = 0;  // Owner partition of every address in this grant.
  uint64_t high = 0;   // Cluster half of the metadata head.
  uint64_t low = 0;    // Blob half of the metadata head.
  uint64_t end = 0;    // Confirmed byte offset on this head.
  bool operator==(const ReaderProof&) const = default;
  bool SameHead(const ReaderProof& other) const {
    return shard == other.shard && high == other.high && low == other.low;
  }
  void Encode(Encoder& e) const {
    e.U16(shard);
    e.U64(high);
    e.U64(low);
    e.U64(end);
  }
  bool Decode(std::string_view bytes) {
    if (bytes.size() != kReaderProofBytes) return false;
    Decoder d(bytes);
    shard = d.U16();
    high = d.U64();
    low = d.U64();
    end = d.U64();
    return high && low && end && d.Done();
  }

  // A normal proof with a different revision still means full invalidation.
  // Only an explicitly negotiated extension can preserve unaffected handles.
  static constexpr uint8_t kVersion = 1;
  static constexpr size_t kMaxBytes = kReaderProofBytes + 11 + sizeof(Inode) * ChangedInodes::kLimit;
  static bool Valid(std::string_view bytes, bool allow_changes) {
    ReaderProof proof;
    if (!proof.Decode(bytes.substr(0, kReaderProofBytes))) return false;
    if (bytes.size() == kReaderProofBytes) return true;
    uint64_t base;
    ChangedInodes changed;
    return allow_changes && proof.Changes(bytes.substr(kReaderProofBytes), base, changed);
  }
  static void AppendChanges(Encoder& e, uint64_t base, std::span<const Inode> files) {
    e.U8(kVersion);
    e.U64(base);
    e.U16(files.size());
    for (auto id : files) e.U64(id);
  }
  bool Changes(std::string_view bytes, uint64_t& base, ChangedInodes& changed) const {
    Decoder d(bytes);
    if (d.U8() != kVersion) return false;
    base = d.U64();
    const auto count = d.U16();
    if (!base || base >= end || !count || count > ChangedInodes::kLimit) return false;
    for (size_t i = 0; i < count; ++i) {
      const auto id = d.U64();
      if (!Sequence(id) || IsStriped(id) || static_cast<uint16_t>(id) != shard) return false;
      changed.Add(id);
    }
    return d.Done() && changed.Files().size() == count;
  }
};
}  // namespace neofs
