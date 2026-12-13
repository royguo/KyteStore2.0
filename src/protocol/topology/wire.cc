#include "protocol/topology/wire.h"

#include "protocol/frame_number.h"

namespace kyte::root::topology {
void Wire::Encode(const Request& r, Frame& f) {
  // Zero selects automatic placement. One-based encoding preserves an explicit pin to shard zero.
  const uint64_t requested = r.member.pinned ? uint64_t(r.member.shard_id) + 1 : 0;
  // Flag bit 0 declines takeover. Bit 1 appends a shard bitmap of ceil(shards / 8) bytes.
  // Bits 2..9 carry the plugin service flags without changing the fixed field count.
  const uint64_t flags = r.member.shard_only | (r.mask.empty() ? 0u : 2u) | (uint64_t(r.member.capabilities) << 2);
  EncodeFields(f, "KPT3",
               {uint64_t(r.op), r.cluster, uint64_t(r.ns), r.group, uint64_t(r.shards), r.incarnation, r.member.sdk_id,
                uint64_t(r.member.ipv4), uint64_t(r.member.port), uint64_t(r.member.read_only), uint64_t(r.ttl_ms),
                r.sequence, requested, flags});
}
bool Wire::Decode(const Frame& f, Request& r) {
  Fields a;
  uint8_t op;
  uint16_t flags;
  uint16_t requested;
  if (Split(f, a) != 15 || a[0] != "KPT3" || !kyte::protocol::ParseFrameNumber(a[1], op) || op > uint8_t(Op::List) ||
      !kyte::protocol::ParseFrameNumber(a[2], r.cluster) || !kyte::protocol::ParseFrameNumber(a[3], r.ns) ||
      !kyte::protocol::ParseFrameNumber(a[5], r.shards) || !kyte::protocol::ParseFrameNumber(a[7], r.member.sdk_id) ||
      !kyte::protocol::ParseFrameNumber(a[8], r.member.ipv4) ||
      !kyte::protocol::ParseFrameNumber(a[9], r.member.port) ||
      !kyte::protocol::ParseFrameNumber(a[10], r.member.read_only) ||
      !kyte::protocol::ParseFrameNumber(a[11], r.ttl_ms) || !kyte::protocol::ParseFrameNumber(a[12], r.sequence) ||
      !kyte::protocol::ParseFrameNumber(a[13], requested) || !kyte::protocol::ParseFrameNumber(a[14], flags) ||
      flags > 1023 || ((flags & 2) && (op != uint8_t(Op::Join) || !requested || r.shards < 2)))
    return false;
  r.member.shard_only = flags & 1;
  r.member.capabilities = static_cast<uint8_t>(flags >> 2);
  r.mask.assign(flags & 2 ? MaskBytes(r.shards) : 0, 0);
  r.member.pinned = requested != 0;
  r.member.shard_id = requested ? requested - 1 : 0;
  r.op = Op(op);
  r.group = a[4];
  r.incarnation = a[6];
  return true;
}
void Wire::Encode(const Result& s, uint64_t cluster, const Reply& r, Frame& f) {
  EncodeFields(f, "KPR3",
               {uint64_t(s.code), uint64_t(s.cause), uint64_t(EncodeHint(s)), cluster, r.member.sdk_id,
                uint64_t(r.member.shard_id), uint64_t(r.remaining_ms), uint64_t(r.members.size())});
}
bool Wire::Decode(const Frame& f, uint64_t cluster, Result& s, Reply& r, size_t& count) {
  Fields a;
  uint32_t code, cause;
  uint64_t got;
  if (Split(f, a) != 9 || a[0] != "KPR3" || !kyte::protocol::ParseFrameNumber(a[1], code) ||
      !kyte::protocol::ParseFrameNumber(a[2], cause) || !kytestore::client::IsValidCode(code) ||
      !kytestore::client::IsValidCode(cause) || !kyte::protocol::ParseFrameNumber(a[4], got) ||
      !kyte::protocol::ParseFrameNumber(a[5], r.member.sdk_id) ||
      !kyte::protocol::ParseFrameNumber(a[6], r.member.shard_id) ||
      !kyte::protocol::ParseFrameNumber(a[7], r.remaining_ms) || !kyte::protocol::ParseFrameNumber(a[8], count) ||
      count > kMaxMembers)
    return false;
  s.code = Code(code);
  s.cause = Code(cause);
  return (cluster == got || s.code == Code::kClusterMismatch) && DecodeHint(a[3], s);
}
void Wire::EncodeMember(const Member& m, Frame& f, size_t mask_bytes) {
  EncodeFields(f, "KPM3",
               {m.sdk_id, uint64_t(m.ipv4), uint64_t(m.port), uint64_t(m.shard_id), uint64_t(m.read_only),
                uint64_t(m.pinned), uint64_t(m.shard_only), uint64_t(mask_bytes), uint64_t(m.capabilities)});
}
bool Wire::DecodeMember(const Frame& f, Member& m, size_t& mask_bytes) {
  Fields a;
  return Split(f, a) == 10 && a[0] == "KPM3" && kyte::protocol::ParseFrameNumber(a[1], m.sdk_id) && m.sdk_id &&
         kyte::protocol::ParseFrameNumber(a[2], m.ipv4) && m.ipv4 && kyte::protocol::ParseFrameNumber(a[3], m.port) &&
         m.port && kyte::protocol::ParseFrameNumber(a[4], m.shard_id) &&
         kyte::protocol::ParseFrameNumber(a[5], m.read_only) && kyte::protocol::ParseFrameNumber(a[6], m.pinned) &&
         kyte::protocol::ParseFrameNumber(a[7], m.shard_only) && ValidRole(m.read_only, m.pinned, m.shard_only) &&
         kyte::protocol::ParseFrameNumber(a[8], mask_bytes) && mask_bytes <= MaskBytes(UINT16_MAX) &&
         kyte::protocol::ParseFrameNumber(a[9], m.capabilities);
}
}  // namespace kyte::root::topology
