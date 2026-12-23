#include <bitset>

#include "common/system_util.h"
#include "coordinator/topology/position_store.h"
#include "coordinator/topology/record.h"

namespace kyte::coordinator::topology {
using kytestore::SystemUtil;
static std::string MemberKey(uint64_t id) {
  auto digits = std::to_string(id);
  return "m" + std::string(20 - digits.size(), '0') + digits;
}
// Group header and optional revision counters are adjacent. One bounded read
// validates the cache across Coordinators without touching another member's row.
static Result ReadHeader(Rows& rows, const Request& r, uint64_t& last, uint64_t& departures, PositionStore& positions) {
  const auto keys = rows.Scan("h", "i", 4);
  if (keys.empty()) return r.op == Op::Join ? Result{} : Result{Code::kNotFound, "unknown topology group"};
  const std::string_view header = keys.front().second;
  const auto split = header.find('/', 5);
  uint64_t shards = 0;
  if (keys.front().first != "h" || !header.starts_with("KTG1/") || split == header.npos ||
      !SystemUtil::ParseUnsigned(header.substr(5, split - 5), shards) ||
      !SystemUtil::ParseUnsigned(header.substr(split + 1), last) || !last || last > UINT64_MAX / 2 || !shards ||
      shards > UINT16_MAX)
    return {Code::kCorruption, "invalid topology header"};
  if (shards != r.shards) return {Code::kConflict, "shard count differs from existing group"};
  for (size_t i = 1; i < keys.size(); ++i) {
    const auto& [key, value] = keys[i];
    const std::string_view counter = value;
    if (key == "h/left" && !departures && counter.starts_with("KTL1/") &&
        SystemUtil::ParseCanonicalUnsigned(counter.substr(5), departures) && departures && departures <= last)
      continue;
    if (key == "h/positions" && positions.Parse(counter, last)) continue;
    return {Code::kCorruption, "invalid topology counter"};
  }
  return {};
}
std::string Directory::Prefix(const Request& r) { return std::to_string(r.ns) + "/" + r.group + char{0}; }
Result Directory::Apply(Rows& rows, uint64_t now, const Request& r, Reply& out) {
  out = {};
  if (auto valid = r.Validate(); !valid.ok()) return valid;
  out.observed_us = now;
  uint64_t last = 0, departures = 0;
  PositionStore positions;
  if (auto s = ReadHeader(rows, r, last, departures, positions); !s.ok()) return s;
  out.generation = last + departures + positions.revision;
  const auto attempt = "i" + r.incarnation;
  Record record{};
  if (r.op != Op::List) {
    auto known = rows.Get(attempt);
    if (known) {
      uint64_t id;
      if (!SystemUtil::ParseUnsigned(*known, id) || !id || id > last)
        return {Code::kCorruption, "invalid registration receipt"};
      if (r.op != Op::Join && r.member.sdk_id != id) return {Code::kConflict, "membership ticket mismatch"};
      const auto key = MemberKey(id);
      const auto bytes = rows.Get(key);
      if (!bytes) return r.op == Op::Leave ? Result{} : Result{Code::kClosed, "membership has ended"};
      if (!RecordCodec::Load(*bytes, record) || record.member.sdk_id != id || record.incarnation != r.incarnation ||
          !ValidMask(record.member, r.shards, record.mask))
        return {Code::kCorruption, "invalid member record"};
      if (r.op == Op::Leave) {
        if (departures == last) return {Code::kCorruption, "inconsistent departure count"};
        if (!record.member.read_only) {
          if (auto s = positions.Remove(rows, record.member.sdk_id, r.shards); !s.ok()) return s;
        }
        rows.Erase(key);
        rows.Put("h/left", "KTL1/" + std::to_string(departures + 1));
        return {};
      }
      if (record.expires_us <= now) return {Code::kClosed, "membership expired"};
      if (r.op == Op::PositionUpdate) {
        if (record.member.read_only) return {Code::kConflict, "read-only member"};
        return positions.Update(rows, r, last);
      }
      if (r.op == Op::Join &&
          (record.ttl_ms != r.ttl_ms || record.member.port != r.member.port || record.member.ipv4 != r.member.ipv4 ||
           record.member.read_only != r.member.read_only || record.member.capabilities != r.member.capabilities ||
           record.mask != r.mask || record.member.shard_id != r.member.shard_id))
        return {Code::kConflict, "registration replay has different arguments"};
      if (r.op == Op::Renew && r.sequence != record.sequence) {
        if (record.sequence == UINT64_MAX || r.sequence != record.sequence + 1)
          return {Code::kConflict, "stale renewal sequence"};
        record.sequence = r.sequence;
        record.expires_us = SystemUtil::DeadlineAfter(now, uint64_t(record.ttl_ms) * 1000);
        rows.Put(key, RecordCodec::Store(record));
      }
      out.member = record.member;
      out.remaining_ms = static_cast<uint32_t>((record.expires_us - now) / 1000);
      return {};
    }
    if (r.op != Op::Join) return {Code::kConflict, "unknown membership ticket"};
  }

  // Only joins and snapshots enumerate members. A renewal reads its own receipt and member row.
  // Concurrent first joins serialize on the group high-water mark in both providers.
  // Check the entire requested set before assigning an ID or publishing any shard.
  std::bitset<UINT16_MAX> requested;
  if (r.op == Op::Join && !r.member.read_only) EachShard(r.member, r.mask, [&](uint16_t id) { requested.set(id); });
  size_t live = 0;
  const auto members = rows.Scan("m", "n", kMaxMembers + 1);
  if (members.size() > kMaxMembers || members.size() > last - departures)
    return {Code::kCorruption, "topology member count mismatch"};
  for (const auto& [key, bytes] : members) {
    if (!RecordCodec::Load(bytes, record) || key != MemberKey(record.member.sdk_id) ||
        !ValidMask(record.member, r.shards, record.mask) || record.member.sdk_id > last)
      return {Code::kCorruption, "invalid topology member"};
    if (record.expires_us <= now) {
      if (r.op == Op::Join) {
        if (!record.member.read_only) {
          if (auto s = positions.Remove(rows, record.member.sdk_id, r.shards); !s.ok()) return s;
        }
        rows.Erase(key);
      }
      continue;
    }
    ++live;
    if (r.op == Op::List) {
      out.expires_us = std::min(out.expires_us, record.expires_us);
      out.members.push_back(record.member);
      out.masks.push_back(std::move(record.mask));
    } else if (record.member.ipv4 == r.member.ipv4 && record.member.port == r.member.port)
      return {Code::kAlreadyExists, "endpoint already registered"};
    else if (!r.member.read_only && !record.member.read_only) {
      bool overlaps = false;
      EachShard(record.member, record.mask, [&](uint16_t id) { overlaps |= requested[id]; });
      if (overlaps) return {Code::kConflict, "shard already has a writer"};
    }
  }
  if (r.op == Op::List) {
    // Member IDs are consecutive and placements immutable. Count each join
    // and each exit once, including expirations observed before physical cleanup.
    out.revision = last + (last - live) + positions.revision;
    return positions.List(rows, r.shards, out);
  }
  if (live >= kMaxMembers || last >= (UINT64_MAX - positions.revision) / 2)
    return {Code::kMetadataLimitExceeded, "group member limit"};
  record = {r.member, r.incarnation, r.ttl_ms, SystemUtil::DeadlineAfter(now, uint64_t(r.ttl_ms) * 1000), 0, r.mask};
  record.member.sdk_id = ++last;
  rows.Put("h", "KTG1/" + std::to_string(r.shards) + "/" + std::to_string(last));
  rows.Put(attempt, std::to_string(last));
  rows.Put(MemberKey(last), RecordCodec::Store(record));
  out.member = record.member;
  out.remaining_ms = r.ttl_ms;
  return {};
}
}  // namespace kyte::coordinator::topology
