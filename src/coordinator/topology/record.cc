#include "coordinator/topology/record.h"

#include <cstring>

#include "common/system_util.h"
#include "protocol/frame_number.h"

namespace kyte::coordinator::topology {
std::string RecordCodec::Store(const Record& r) {
  Frame f;
  const auto size = EncodeFields(f, "KTM4",
                                 {r.member.sdk_id, uint64_t(r.member.ipv4), uint64_t(r.member.port),
                                  uint64_t(r.member.shard_id), uint64_t(r.member.read_only), r.incarnation,
                                  uint64_t(r.ttl_ms), r.expires_us, r.sequence, uint64_t(r.member.capabilities)});
  std::string bytes(f.data(), size);
  if (!r.mask.empty()) {
    bytes.push_back(char{0});
    bytes.append(r.mask);
  }
  return bytes;
}
bool RecordCodec::Load(std::string_view bytes, Record& r) {
  Frame f{};
  Fields a;
  r.mask.clear();
  if (const auto end = bytes.find(char{0}); end != bytes.npos) {
    if (end + 1 == bytes.size() || bytes.size() - end - 1 > MaskBytes(UINT16_MAX)) return false;
    r.mask.assign(bytes.substr(end + 1));
    bytes = bytes.substr(0, end);
  }
  if (bytes.size() >= f.size()) return false;
  std::memcpy(f.data(), bytes.data(), bytes.size());
  const auto count = Split(f, a);
  if (count != 11 || a[0] != "KTM4" || !kyte::protocol::ParseFrameNumber(a[10], r.member.capabilities)) return false;
  if (!kyte::protocol::ParseFrameNumber(a[1], r.member.sdk_id) || !r.member.sdk_id ||
      !kyte::protocol::ParseFrameNumber(a[2], r.member.ipv4) || !r.member.ipv4 ||
      !kyte::protocol::ParseFrameNumber(a[3], r.member.port) || !r.member.port ||
      !kyte::protocol::ParseFrameNumber(a[4], r.member.shard_id) ||
      !kyte::protocol::ParseFrameNumber(a[5], r.member.read_only) || r.member.read_only > 1 ||
      r.member.shard_id == UINT16_MAX || !kyte::protocol::ParseFrameNumber(a[7], r.ttl_ms) || !r.ttl_ms ||
      !kyte::protocol::ParseFrameNumber(a[8], r.expires_us) || !kyte::protocol::ParseFrameNumber(a[9], r.sequence))
    return false;
  uint64_t high = 0, low = 0;
  if (r.ttl_ms > kMaxLeaseMs || !r.expires_us || !kytestore::SystemUtil::ParseStorageId(a[6], high, low) ||
      !(high || low))
    return false;
  r.incarnation = a[6];
  return true;
}
}  // namespace kyte::coordinator::topology
