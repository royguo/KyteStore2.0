#include "rootserver/topology/record.h"

#include <cstring>

#include "common/system_util.h"
#include "protocol/frame_number.h"

namespace kyte::root::topology {
std::string RecordCodec::Store(const Record& r) {
  Frame f;
  // Plain registrations keep the compact representation on every renewal.
  if (!r.member.pinned && !r.member.shard_only && !r.member.capabilities) {
    const auto size =
        EncodeFields(f, "KTM1",
                     {r.member.sdk_id, uint64_t(r.member.ipv4), uint64_t(r.member.port), uint64_t(r.member.shard_id),
                      uint64_t(r.member.read_only), r.incarnation, uint64_t(r.ttl_ms), r.expires_us, r.sequence});
    return {f.data(), size};
  }
  const auto size =
      EncodeFields(f, r.mask.empty() ? "KTM2" : "KTM3",
                   {r.member.sdk_id, uint64_t(r.member.ipv4), uint64_t(r.member.port), uint64_t(r.member.shard_id),
                    uint64_t(r.member.read_only), r.incarnation, uint64_t(r.ttl_ms), r.expires_us, r.sequence,
                    uint64_t(r.member.pinned), uint64_t(r.member.shard_only), uint64_t(r.member.capabilities)});
  if (r.mask.empty()) return {f.data(), size};
  // Multi-shard records append a bounded binary bitmap after the NUL-delimited header.
  std::string bytes(f.data(), size + 1);
  bytes.append(r.mask);
  return bytes;
}
bool RecordCodec::Load(std::string_view bytes, Record& r) {
  Frame f{};
  Fields a;
  r.mask.clear();
  if (bytes.starts_with("KTM3")) {
    const auto end = bytes.find(char{0});
    if (end == bytes.npos || end + 1 == bytes.size() || bytes.size() - end - 1 > MaskBytes(UINT16_MAX)) return false;
    r.mask.assign(bytes.substr(end + 1));
    bytes = bytes.substr(0, end);
  }
  if (bytes.size() >= f.size()) return false;
  std::memcpy(f.data(), bytes.data(), bytes.size());
  const auto count = Split(f, a);
  // Scans reuse the output record. A compact row must clear all placement fields from a preceding row.
  r.member.pinned = r.member.shard_only = r.member.capabilities = 0;
  if (count == 13 && (a[0] == "KTM2" || a[0] == "KTM3")) {
    if (!kyte::protocol::ParseFrameNumber(a[10], r.member.pinned) ||
        !kyte::protocol::ParseFrameNumber(a[11], r.member.shard_only) ||
        !kyte::protocol::ParseFrameNumber(a[12], r.member.capabilities))
      return false;
  } else if (count != 10 || a[0] != "KTM1")
    return false;
  if (!kyte::protocol::ParseFrameNumber(a[1], r.member.sdk_id) || !r.member.sdk_id ||
      !kyte::protocol::ParseFrameNumber(a[2], r.member.ipv4) || !r.member.ipv4 ||
      !kyte::protocol::ParseFrameNumber(a[3], r.member.port) || !r.member.port ||
      !kyte::protocol::ParseFrameNumber(a[4], r.member.shard_id) ||
      !kyte::protocol::ParseFrameNumber(a[5], r.member.read_only) ||
      !ValidRole(r.member.read_only, r.member.pinned, r.member.shard_only) ||
      !kyte::protocol::ParseFrameNumber(a[7], r.ttl_ms) || !r.ttl_ms ||
      !kyte::protocol::ParseFrameNumber(a[8], r.expires_us) || !kyte::protocol::ParseFrameNumber(a[9], r.sequence))
    return false;
  uint64_t high = 0, low = 0;
  if (r.ttl_ms > kMaxLeaseMs || !r.expires_us || !kytestore::SystemUtil::ParseStorageId(a[6], high, low) ||
      !(high || low))
    return false;
  r.incarnation = a[6];
  return true;
}
}  // namespace kyte::root::topology
