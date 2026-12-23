#pragma once
#include <algorithm>

#include "common/system_util.h"
#include "coordinator/topology/directory.h"
#include "protocol/topology/positions.h"

namespace kyte::coordinator::topology {
// A member can serve positions outside its fixed registration. Keep its
// declarations in bounded pages (<40 KiB even for a dense group). Releasing
// a position keeps the last epoch until the membership ticket ends.
class PositionStore {
 public:
  uint64_t revision = 0;  // Increment only on a state change. Leave already changes membership.

  bool Parse(std::string_view bytes, uint64_t last) {
    auto split = bytes.find('/', 5);
    return !revision && bytes.starts_with("KTP1/") && split != bytes.npos &&
           kytestore::SystemUtil::ParseCanonicalUnsigned(bytes.substr(5, split - 5), revision) && revision &&
           revision <= UINT64_MAX - 2 * last &&
           kytestore::SystemUtil::ParseCanonicalUnsigned(bytes.substr(split + 1), count_) && count_ <= revision &&
           count_ <= kMaxPositions;
  }

  Result Update(Rows& rows, const Request& r, uint64_t last) {
    const auto key = Key(r.member.sdk_id, r.member.shard_id);
    std::vector<Position> page;
    if (auto value = rows.Get(key); value && !Load(key, *value, r.member.sdk_id, r.shards, page))
      return {Code::kCorruption, "invalid position page"};
    const Position next{r.member.sdk_id, r.sequence, r.member.shard_id, r.position_state};
    auto it = std::lower_bound(page.begin(), page.end(), next.shard_id,
                               [](const auto& pos, uint16_t shard) { return pos.shard_id < shard; });
    if (it != page.end() && it->shard_id == next.shard_id) {
      if (it->epoch > next.epoch || (it->epoch == next.epoch && it->state > next.state))
        return {Code::kConflict, "stale position update"};
      if (it->epoch == next.epoch && it->state == next.state) return {};
      *it = next;
    } else {
      if (count_ == kMaxPositions) return {Code::kMetadataLimitExceeded, "topology position limit"};
      page.insert(it, next);
      ++count_;
    }
    if (revision == UINT64_MAX - 2 * last) return {Code::kMetadataLimitExceeded};
    rows.Put(key, Positions::Encode(page));
    ++revision;
    Save(rows);
    return {};
  }
  // One range read for the whole snapshot. The member and position rows
  // share the same transaction and are both ordered by numeric SDK ID.
  Result List(Rows& rows, uint16_t shards, Reply& out) const {
    if (!count_) return {};
    auto member = out.members.begin();
    uint64_t seen = 0;
    for (const auto& [key, bytes] : rows.Scan("p", "q", count_ + 1)) {
      std::vector<Position> page;
      if (!Load(key, bytes, 0, shards, page)) return {Code::kCorruption, "invalid position page"};
      seen += page.size();
      if (seen > count_) return {Code::kCorruption, "excess positions"};
      auto id = page.front().sdk_id;
      while (member != out.members.end() && member->sdk_id < id) ++member;
      // Expired tickets are invisible even before the next Join prunes them.
      if (member == out.members.end() || member->sdk_id != id) continue;
      if (member->read_only) return {Code::kCorruption, "read-only member published positions"};
      out.positions.insert(out.positions.end(), page.begin(), page.end());
    }
    if (seen != count_) return {Code::kCorruption, "missing positions"};
    return {};
  }
  Result Remove(Rows& rows, uint64_t id, uint16_t shards) {
    if (!count_) return {};
    const auto prefix = Prefix(id);
    auto pages = rows.Scan(prefix, prefix + "~", 33);
    for (const auto& [key, bytes] : pages) {
      std::vector<Position> page;
      if (!Load(key, bytes, id, shards, page) || page.size() > count_) return {Code::kCorruption};
      count_ -= page.size();
      rows.Erase(key);
    }
    if (!pages.empty()) Save(rows);
    return {};
  }

 private:
  void Save(Rows& rows) const {
    rows.Put("h/positions", "KTP1/" + std::to_string(revision) + "/" + std::to_string(count_));
  }
  static std::string Prefix(uint64_t id) {
    auto digits = std::to_string(id);
    return "p" + std::string(20 - digits.size(), '0') + digits + "/";
  }
  static constexpr size_t kPage = 2048;
  static std::string Key(uint64_t id, uint16_t slot) { return Prefix(id) + std::to_string(100 + slot / kPage); }
  static bool Load(std::string_view key, std::string_view bytes, uint64_t expected, uint16_t shards,
                   std::vector<Position>& page) {
    if (bytes.empty() || bytes.size() > kPage * Positions::kBytes) return false;
    page.resize(bytes.size() / Positions::kBytes);
    if (!Positions::Decode(bytes, shards, page)) return false;
    auto id = page.front().sdk_id;
    return (!expected || expected == id) && page.back().sdk_id == id && Key(id, page.front().shard_id) == key &&
           Key(id, page.back().shard_id) == key;
  }
  uint64_t count_ = 0;  // Bound the group before inserting a row, so List can always encode it.
};
}  // namespace kyte::coordinator::topology
