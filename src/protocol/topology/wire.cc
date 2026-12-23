#include "protocol/topology/wire.h"

#include "protocol/frame_number.h"

namespace kyte::coordinator::topology {
void Wire::Encode(const Request& r, Frame& f) {
  // Join and position updates use a one-based slot. Renew carries the last full revision.
  const uint64_t requested =
      (r.op == Op::Join || r.op == Op::PositionUpdate) ? uint64_t(r.member.shard_id) + 1 : r.known_revision;
  const uint64_t flags =
      r.op == Op::PositionUpdate ? r.position_state : !r.mask.empty() | (uint64_t(r.member.capabilities) << 1);
  EncodeFields(f, "KPT5",
               {uint64_t(r.op), r.cluster, uint64_t(r.ns), r.group, uint64_t(r.shards), r.incarnation, r.member.sdk_id,
                uint64_t(r.member.ipv4), uint64_t(r.member.port), uint64_t(r.member.read_only), uint64_t(r.ttl_ms),
                r.sequence, requested, flags});
}
bool Wire::Decode(const Frame& f, Request& r) {
  Fields a;
  uint8_t op;
  uint16_t flags;
  uint64_t requested;
  if (Split(f, a) != 15 || a[0] != "KPT5" || !kyte::protocol::ParseFrameNumber(a[1], op) ||
      op > uint8_t(Op::PositionUpdate) || !kyte::protocol::ParseFrameNumber(a[2], r.cluster) ||
      !kyte::protocol::ParseFrameNumber(a[3], r.ns) || !kyte::protocol::ParseFrameNumber(a[5], r.shards) ||
      !kyte::protocol::ParseFrameNumber(a[7], r.member.sdk_id) ||
      !kyte::protocol::ParseFrameNumber(a[8], r.member.ipv4) ||
      !kyte::protocol::ParseFrameNumber(a[9], r.member.port) ||
      !kyte::protocol::ParseFrameNumber(a[10], r.member.read_only) ||
      !kyte::protocol::ParseFrameNumber(a[11], r.ttl_ms) || !kyte::protocol::ParseFrameNumber(a[12], r.sequence) ||
      !kyte::protocol::ParseFrameNumber(a[13], requested) || !kyte::protocol::ParseFrameNumber(a[14], flags) ||
      flags > 511 ||
      (op == uint8_t(Op::PositionUpdate)
           ? (!requested || requested > UINT16_MAX || flags < KYTESTORE_POSITION_READY ||
              flags > KYTESTORE_POSITION_WITHDRAWN)
           : (op == uint8_t(Op::Join) ? (!requested || requested > UINT16_MAX || ((flags & 1) && r.shards < 2))
                                      : (op != uint8_t(Op::Renew) && requested) || flags)))
    return false;
  r.position_state = 0;
  if (op == uint8_t(Op::PositionUpdate)) {
    r.position_state = flags;
    flags = 0;
  }
  r.member.capabilities = static_cast<uint8_t>(flags >> 1);
  r.mask.assign(flags & 1 ? MaskBytes(r.shards) : 0, 0);
  r.member.shard_id = (op == uint8_t(Op::Join) || r.position_state) ? requested - 1 : 0;
  r.known_revision = op == uint8_t(Op::Renew) ? requested : 0;
  r.op = Op(op);
  r.group = a[4];
  r.incarnation = a[6];
  return true;
}
void Wire::Encode(const Result& s, uint64_t cluster, const Reply& r, Frame& f) {
  if (!r.positions.empty()) {
    EncodeFields(f, "KPR6",
                 {uint64_t(s.code), uint64_t(s.cause), uint64_t(EncodeHint(s)), cluster, r.member.sdk_id,
                  uint64_t(r.member.shard_id), uint64_t(r.remaining_ms), uint64_t(r.members.size()), r.revision,
                  uint64_t(r.positions.size())});
    return;
  }
  EncodeFields(f, "KPR5",
               {uint64_t(s.code), uint64_t(s.cause), uint64_t(EncodeHint(s)), cluster, r.member.sdk_id,
                uint64_t(r.member.shard_id), uint64_t(r.remaining_ms), uint64_t(r.members.size()), r.revision});
}
bool Wire::Decode(const Frame& f, uint64_t cluster, Result& s, Reply& r, size_t& count) {
  Fields a;
  uint32_t code, cause;
  uint64_t got;
  auto fields = Split(f, a);
  size_t positions = 0;
  if (fields == 11 && a[0] == "KPR6") {
    if (!kyte::protocol::ParseFrameNumber(a[10], positions) || !positions || positions > kMaxPositions) return false;
  } else if (fields != 10 || a[0] != "KPR5")
    return false;
  if (!kyte::protocol::ParseFrameNumber(a[1], code) || !kyte::protocol::ParseFrameNumber(a[2], cause) ||
      !kytestore::client::IsValidCode(code) || !kytestore::client::IsValidCode(cause) ||
      !kyte::protocol::ParseFrameNumber(a[4], got) || !kyte::protocol::ParseFrameNumber(a[5], r.member.sdk_id) ||
      !kyte::protocol::ParseFrameNumber(a[6], r.member.shard_id) ||
      !kyte::protocol::ParseFrameNumber(a[7], r.remaining_ms) || !kyte::protocol::ParseFrameNumber(a[8], count) ||
      !kyte::protocol::ParseFrameNumber(a[9], r.revision) || count > kMaxMembers)
    return false;
  if (positions && (code || !count || !r.revision)) return false;
  r.positions.resize(positions);
  s.code = Code(code);
  s.cause = Code(cause);
  return (cluster == got || s.code == Code::kClusterMismatch) && DecodeHint(a[3], s);
}
void Wire::EncodeMember(const Member& m, Frame& f, size_t mask_bytes) {
  EncodeFields(f, "KPM5",
               {m.sdk_id, uint64_t(m.ipv4), uint64_t(m.port), uint64_t(m.shard_id), uint64_t(m.read_only),
                uint64_t(mask_bytes), uint64_t(m.capabilities)});
}
bool Wire::DecodeMember(const Frame& f, Member& m, size_t& mask_bytes) {
  Fields a;
  return Split(f, a) == 8 && a[0] == "KPM5" && kyte::protocol::ParseFrameNumber(a[1], m.sdk_id) && m.sdk_id &&
         kyte::protocol::ParseFrameNumber(a[2], m.ipv4) && m.ipv4 && kyte::protocol::ParseFrameNumber(a[3], m.port) &&
         m.port && kyte::protocol::ParseFrameNumber(a[4], m.shard_id) &&
         kyte::protocol::ParseFrameNumber(a[5], m.read_only) && m.read_only <= 1 &&
         kyte::protocol::ParseFrameNumber(a[6], mask_bytes) && mask_bytes <= MaskBytes(UINT16_MAX) &&
         kyte::protocol::ParseFrameNumber(a[7], m.capabilities);
}
}  // namespace kyte::coordinator::topology
