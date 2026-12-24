#include "protocol/meta_heartbeat.h"

#include "common/system_util.h"

namespace kyte::protocol {
using coordinator::Code;
using kytestore::SystemUtil;
coordinator::Result MetaHeartbeatWire::Encode(const MetaHeartbeat& r, Frame& frame) {
  if (r.free_percent > 100 || !r.cluster_id || !r.session || !SystemUtil::ValidStorageId(r.node_id) ||
      !SystemUtil::ValidStorageId(r.disk_id))
    return {Code::kInvalidArgument, "invalid MetaServer heartbeat"};
  EncodeFields(frame, kPrefix, {"HEARTBEAT", r.node_id, r.disk_id, r.session, r.cluster_id, r.free_percent});
  return {};
}
coordinator::Result MetaHeartbeatWire::Decode(const Frame& frame, MetaHeartbeat& out) {
  Fields f{};
  uint64_t session, cluster_id, free = 100;
  const auto count = Split(frame, f);
  if ((count != 6 && count != 7) || (count == 7 && (!SystemUtil::ParseUnsigned(f[6], free) || free > 100)) ||
      f[0] != kPrefix || f[1] != "HEARTBEAT" || !SystemUtil::ValidStorageId(f[2]) ||
      !SystemUtil::ValidStorageId(f[3]) || !SystemUtil::ParseUnsigned(f[4], session) || !session ||
      !SystemUtil::ParseUnsigned(f[5], cluster_id) || !cluster_id)
    return {Code::kProtocolError, "invalid MetaServer heartbeat frame"};
  out = {std::string(f[2]), std::string(f[3]), session, cluster_id, free};
  return {};
}
void MetaHeartbeatWire::Reply(uint64_t cluster_id, uint64_t session, const coordinator::Result& status, Frame& frame) {
  EncodeFields(frame, kPrefix,
               {"ACK", session, static_cast<unsigned>(status.code), cluster_id, EncodeHint(status),
                static_cast<unsigned>(status.cause)});
}
coordinator::Result MetaHeartbeatWire::CheckReply(uint64_t cluster_id, uint64_t session, const Frame& frame,
                                                  bool* verified) {
  if (verified) *verified = false;
  Fields f{};
  uint64_t confirmed, code, reply_cluster_id, cause;
  if (Split(frame, f) != 7 || f[0] != kPrefix || f[1] != "ACK" || !SystemUtil::ParseUnsigned(f[2], confirmed) ||
      confirmed != session || !SystemUtil::ParseUnsigned(f[3], code) || !kytestore::client::IsValidCode(code) ||
      !SystemUtil::ParseUnsigned(f[4], reply_cluster_id) || !SystemUtil::ParseUnsigned(f[6], cause) ||
      !kytestore::client::IsValidCode(cause))
    return {Code::kProtocolError, "invalid MetaServer heartbeat acknowledgement"};
  coordinator::Result result{static_cast<Code>(code), code ? "MetaServer rejected heartbeat" : ""};
  result.cause = static_cast<Code>(cause);
  if (!DecodeHint(f[5], result)) return {Code::kProtocolError, "invalid heartbeat reply evidence"};
  if (reply_cluster_id != cluster_id && result.code != Code::kClusterMismatch &&
      (reply_cluster_id || result.code != Code::kUnavailable))
    return {Code::kClusterMismatch, "foreign MetaServer heartbeat reply"};
  if (verified) *verified = true;
  return result;
}
}  // namespace kyte::protocol
