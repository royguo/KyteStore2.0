#include <algorithm>

#include "common/system_util.h"
#include "rootserver/topology/record.h"

namespace kyte::root::topology {
using kytestore::SystemUtil;
static std::string MemberKey(uint64_t id) {
  auto digits = std::to_string(id);
  return "m" + std::string(20 - digits.size(), '0') + digits;
}
std::string Directory::Prefix(const Request& r) { return std::to_string(r.ns) + "/" + r.group + char{0}; }
Result Directory::Apply(Rows& rows, uint64_t now, const Request& r, Reply& out) {
  out = {};
  if (auto valid = r.Validate(); !valid.ok()) return valid;
  uint64_t last = 0, shards = 0;
  if (auto header = rows.Get("h")) {
    auto split = header->find('/', 5);
    auto view = std::string_view(*header);
    if (!view.starts_with("KTG1/") || split == view.npos ||
        !SystemUtil::ParseUnsigned(view.substr(5, split - 5), shards) ||
        !SystemUtil::ParseUnsigned(view.substr(split + 1), last) || !last || !shards || shards > UINT16_MAX)
      return {Code::kCorruption, "invalid topology header"};
    if (shards != r.shards) return {Code::kConflict, "shard count differs from existing group"};
  } else if (r.op != Op::Join)
    return {Code::kNotFound, "unknown topology group"};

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
        rows.Erase(key);
        return {};
      }
      if (record.expires_us <= now) return {Code::kClosed, "membership expired"};
      if (r.op == Op::Join &&
          (record.ttl_ms != r.ttl_ms || record.member.port != r.member.port || record.member.ipv4 != r.member.ipv4 ||
           record.member.read_only != r.member.read_only || record.member.pinned != r.member.pinned ||
           record.member.shard_only != r.member.shard_only || record.member.capabilities != r.member.capabilities ||
           record.mask != r.mask || (r.member.pinned && record.member.shard_id != r.member.shard_id)))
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
  std::vector<std::pair<unsigned, unsigned>> counts(r.op == Op::Join && !r.member.pinned ? r.shards : 0);
  size_t live = 0;
  const auto members = rows.Scan("m", "n", kMaxMembers + 1);
  if (members.size() > kMaxMembers) return {Code::kCorruption, "too many member rows"};
  for (const auto& [key, bytes] : members) {
    if (!RecordCodec::Load(bytes, record) || key != MemberKey(record.member.sdk_id) ||
        !ValidMask(record.member, r.shards, record.mask) || record.member.sdk_id > last)
      return {Code::kCorruption, "invalid topology member"};
    if (record.expires_us <= now) {
      if (r.op == Op::Join) rows.Erase(key);
      continue;
    }
    ++live;
    if (!counts.empty()) {
      EachShard(record.member, record.mask, [&](uint16_t id) {
        auto& count = counts[id];
        count.first += !r.member.read_only && !record.member.read_only;
        ++count.second;
      });
    }
    if (r.op == Op::List) {
      out.members.push_back(record.member);
      out.masks.push_back(std::move(record.mask));
    } else if (record.member.ipv4 == r.member.ipv4 && record.member.port == r.member.port)
      return {Code::kAlreadyExists, "endpoint already registered"};
  }
  if (r.op == Op::List) return {};
  if (live >= kMaxMembers || last == UINT64_MAX) return {Code::kMetadataLimitExceeded, "group member limit"};
  record = {r.member, r.incarnation, r.ttl_ms, SystemUtil::DeadlineAfter(now, uint64_t(r.ttl_ms) * 1000), 0, r.mask};
  record.member.sdk_id = ++last;
  // A requested role may already have a writer. Keep registration order, so its incumbent
  // remains elected and the newcomer can wait on the same shard as a standby.
  if (!r.member.pinned)
    record.member.shard_id = static_cast<uint16_t>(std::min_element(counts.begin(), counts.end()) - counts.begin());
  rows.Put("h", "KTG1/" + std::to_string(r.shards) + "/" + std::to_string(last));
  rows.Put(attempt, std::to_string(last));
  rows.Put(MemberKey(last), RecordCodec::Store(record));
  out.member = record.member;
  out.remaining_ms = r.ttl_ms;
  return {};
}
}  // namespace kyte::root::topology
