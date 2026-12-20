#pragma once

#include <cerrno>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>

#include "client/control_hint.h"
#include "client/types.h"
#include "kytestore/c/io_limits.h"
#include "kytestore/c/status.h"

namespace kytestore::client {
// Stable status values shared with the public C ABI.
enum class Code : std::int32_t {
#define KYTESTORE_CPP_STATUS(cpp, c, number, label) cpp = number,
  KYTESTORE_STATUS_CODES(KYTESTORE_CPP_STATUS)
#undef KYTESTORE_CPP_STATUS
};
inline constexpr const char* CodeName(Code code) noexcept {
  return kytestore_status_label(static_cast<kytestore_status_t>(code));
}
inline constexpr size_t kStatusCodeCount = static_cast<size_t>(Code::kNamespaceNotFound) + 1;
inline constexpr bool IsValidCode(uint64_t value) noexcept { return value < kStatusCodeCount; }
inline Code IoCode(int error) {
  if (error < 0) error = -error;
  if (error == ETIMEDOUT) return Code::kIoTimeout;
  if (error == ENOSPC || error == EDQUOT) return Code::kNoSpace;
  if (error == ENOMEM) return Code::kOutOfMemory;
  if (error == ENOTSUP || error == ENOSYS) return Code::kUnsupported;
  return Code::kIoError;
}
inline bool IsServiceError(Code code) {
  return code == Code::kCorruption || code == Code::kIoError || code == Code::kCrcFailed ||
         code == Code::kInvalidPage || code == Code::kIoTimeout || code == Code::kChunkBroken ||
         code == Code::kNoSpace || code == Code::kJournalUnavailable || code == Code::kOutOfMemory;
}
struct Result {
  Code code = Code::kOk;  // Primary operation result.
  std::string message;    // Diagnostic context for this failure.
  bool ok() const noexcept { return code == Code::kOk; }
  // Transport evidence for ClientCore's error mapping; never serialized.
  bool transport_failure = false;          // The RPC exchange failed at the transport.
  bool request_may_have_executed = false;  // Some request bytes may have reached the peer.
  int transport_errno = 0;                 // Operating-system error observed by the transport.
  // Backend evidence: a possible discarded page is not an overload signal.
  // Owner-side admission only; never serialized or inferred by remote clients.
  bool admission_neutral = false;  // This outcome is neutral for admission feedback.
  // Backend resource/setup failure before the requested data IO. Allows retry
  // without fencing healthy data; false makes no claim about IO execution.
  // Owner-side evidence only, never serialized.
  bool data_io_not_started = false;  // Failure occurred before the requested data I/O was submitted.
  // When opening a handle evicts another Chunk, a close error belongs to that victim.
  std::optional<uint64_t> failed_eviction{};  // Optional Chunk whose handle eviction failed.
  uint64_t eviction_generation = 0;           // Physical generation of the eviction victim.
  Code cause = Code::kOk;                     // Underlying failure for a wrapped status.
  bool transport_before_send = false;         // The socket accepted no bytes of this business request.
  kyte::control::ReplyHint control_hint{};    // Control-plane evidence used when deciding whether to replay.
};
inline Result UnknownMutation(Result cause) {
  if (cause.code == Code::kOutcomeUnknown) return cause;
  cause.cause = cause.code;
  cause.code = Code::kOutcomeUnknown;
  cause.data_io_not_started = false;
  return cause;
}
inline Result NormalizeTransport(Result result) {
  if (!result.transport_failure || result.code == Code::kOutcomeUnknown || result.code == Code::kDeadlineExceeded)
    return result;
  if (result.request_may_have_executed) {
    const auto cause = (result.code == Code::kProtocolError || result.code == Code::kCrcFailed)
                           ? result.code
                           : IoCode(result.transport_errno);
    result.cause = cause;
    result.code = Code::kOutcomeUnknown;
    result.message = std::string(CodeName(cause)) + ": " + result.message + "; RPC outcome unconfirmed";
  } else if (result.code == Code::kCrcFailed)
    return result;
  else if (result.transport_errno == ETIMEDOUT)
    result.code = Code::kIoTimeout;
  else if (result.code != Code::kProtocolError)
    result.code = Code::kUnavailable;
  return result;
}
inline Result ValidateRange(uint64_t offset, uint64_t length) {
  if (offset > static_cast<uint64_t>(INT64_MAX))
    return {Code::kOffsetOverflow, "offset exceeds signed storage address range"};
  if (length > static_cast<uint64_t>(INT64_MAX) || length > static_cast<uint64_t>(INT64_MAX) - offset)
    return {Code::kLengthOverflow, "length or offset + length is not representable"};
  return {};
}
inline Result ValidatePayload(uint64_t length) {
  if (length > KYTESTORE_IO_HARD_LIMIT)
    return {Code::kRequestTooLarge, "IO length exceeds hard limit 64 MiB (67108864 bytes)"};
  return {};
}
// Call only after ValidatePayload. The 64 MiB hard bound makes this arithmetic safe.
inline uint64_t PayloadReservation(uint64_t length) { return 8192 + 2 * length; }
}  // namespace kytestore::client
