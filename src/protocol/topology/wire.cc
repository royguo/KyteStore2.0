#include "protocol/topology/wire.h"

#include "protocol/frame_number.h"

namespace kyte::coordinator::topology {
void Wire::Encode(const Request& r, Frame& f) {
  // Reserve zero for non-join requests, so omission cannot silently claim shard zero.
  const uint64_t requested = r.op == Op::Join ? uint64_t(r.member.shard_id) + 1 : 0;
  const uint64_t flags = !r.mask.empty() | (uint64_t(r.member.capabilities) << 1);
  EncodeFields(f, "KPT4",
               {uint64_t(r.op), r.cluster, uint64_t(r.ns), r.group, uint64_t(r.shards), r.incarnation, r.member.sdk_id,
                uint64_t(r.member.ipv4), uint64_t(r.member.port), uint64_t(r.member.read_only), uint64_t(r.ttl_ms),
                r.sequence, requested, flags});
}
bool Wire::Decode(const Frame& f, Request& r) {
  Fields a;
  uint8_t op;
  uint16_t flags;
  uint16_t requested;
  if (Split(f, a) != 15 || a[0] != "KPT4" || !kyte::protocol::ParseFrameNumber(a[1], op) || op > uint8_t(Op::List) ||
      !kyte::protocol::ParseFrameNumber(a[2], r.cluster) || !kyte::protocol::ParseFrameNumber(a[3], r.ns) ||
      !kyte::protocol::ParseFrameNumber(a[5], r.shards) || !kyte::protocol::ParseFrameNumber(a[7], r.member.sdk_id) ||
      !kyte::protocol::ParseFrameNumber(a[8], r.member.ipv4) ||
      !kyte::protocol::ParseFrameNumber(a[9], r.member.port) ||
      !kyte::protocol::ParseFrameNumber(a[10], r.member.read_only) ||
      !kyte::protocol::ParseFrameNumber(a[11], r.ttl_ms) || !kyte::protocol::ParseFrameNumber(a[12], r.sequence) ||
      !kyte::protocol::ParseFrameNumber(a[13], requested) || !kyte::protocol::ParseFrameNumber(a[14], flags) ||
      flags > 511 || (op == uint8_t(Op::Join) ? (!requested || ((flags & 1) && r.shards < 2)) : requested || flags))
    return false;
  r.member.capabilities = static_cast<uint8_t>(flags >> 1);
  r.mask.assign(flags & 1 ? MaskBytes(r.shards) : 0, 0);
  r.member.shard_id = requested ? requested - 1 : 0;
  r.op = Op(op);
  r.group = a[4];
  r.incarnation = a[6];
  return true;
}
void Wire::Encode(const Result& s, uint64_t cluster, const Reply& r, Frame& f) {
  EncodeFields(f, "KPR4",
               {uint64_t(s.code), uint64_t(s.cause), uint64_t(EncodeHint(s)), cluster, r.member.sdk_id,
                uint64_t(r.member.shard_id), uint64_t(r.remaining_ms), uint64_t(r.members.size())});
}
bool Wire::Decode(const Frame& f, uint64_t cluster, Result& s, Reply& r, size_t& count) {
  Fields a;
  uint32_t code, cause;
  uint64_t got;
  if (Split(f, a) != 9 || a[0] != "KPR4" || !kyte::protocol::ParseFrameNumber(a[1], code) ||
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
  EncodeFields(f, "KPM4",
               {m.sdk_id, uint64_t(m.ipv4), uint64_t(m.port), uint64_t(m.shard_id), uint64_t(m.read_only),
                uint64_t(mask_bytes), uint64_t(m.capabilities)});
}
bool Wire::DecodeMember(const Frame& f, Member& m, size_t& mask_bytes) {
  Fields a;
  return Split(f, a) == 8 && a[0] == "KPM4" && kyte::protocol::ParseFrameNumber(a[1], m.sdk_id) && m.sdk_id &&
         kyte::protocol::ParseFrameNumber(a[2], m.ipv4) && m.ipv4 && kyte::protocol::ParseFrameNumber(a[3], m.port) &&
         m.port && kyte::protocol::ParseFrameNumber(a[4], m.shard_id) &&
         kyte::protocol::ParseFrameNumber(a[5], m.read_only) && m.read_only <= 1 &&
         kyte::protocol::ParseFrameNumber(a[6], mask_bytes) && mask_bytes <= MaskBytes(UINT16_MAX) &&
         kyte::protocol::ParseFrameNumber(a[7], m.capabilities);
}
}  // namespace kyte::coordinator::topology
