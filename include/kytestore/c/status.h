#ifndef KYTESTORE_C_STATUS_H
#define KYTESTORE_C_STATUS_H

#include <stdint.h>
typedef int32_t kytestore_status_t;

// Single source for C, Client, RPC and storage result values. Existing 0..13 stay stable.
#define KYTESTORE_STATUS_CODES(X)                                                   \
  X(kOk, OK, 0, "ok")                                                               \
  X(kInvalidArgument, INVALID_ARGUMENT, 1, "invalid_argument")                      \
  X(kNotFound, NOT_FOUND, 2, "not_found")                                           \
  X(kAlreadyExists, ALREADY_EXISTS, 3, "already_exists")                            \
  X(kConflict, CONFLICT, 4, "conflict")                                             \
  X(kOutOfRange, OUT_OF_RANGE, 5, "out_of_range")                                   \
  X(kCorruption, CORRUPTION, 6, "corruption")                                       \
  X(kIoError, IO_ERROR, 7, "io_error")                                              \
  X(kBusy, BUSY, 8, "busy")                                                         \
  X(kClosed, CLOSED, 9, "closed")                                                   \
  X(kDeadlineExceeded, DEADLINE_EXCEEDED, 10, "deadline_exceeded")                  \
  X(kUnavailable, UNAVAILABLE, 11, "unavailable")                                   \
  X(kOutcomeUnknown, OUTCOME_UNKNOWN, 12, "outcome_unknown")                        \
  X(kInternal, INTERNAL, 13, "internal")                                            \
  X(kOffsetOverflow, OFFSET_OVERFLOW, 14, "offset_overflow")                        \
  X(kLengthOverflow, LENGTH_OVERFLOW, 15, "length_overflow")                        \
  X(kOffsetMismatch, OFFSET_MISMATCH, 16, "offset_mismatch")                        \
  X(kReadPastEnd, READ_PAST_END, 17, "read_past_end")                               \
  X(kChunkCapacityExceeded, CHUNK_CAPACITY_EXCEEDED, 18, "chunk_capacity_exceeded") \
  X(kChunkSealed, CHUNK_SEALED, 19, "chunk_sealed")                                 \
  X(kChunkBroken, CHUNK_BROKEN, 20, "chunk_broken")                                 \
  X(kChunkDeleted, CHUNK_DELETED, 21, "chunk_deleted")                              \
  X(kCrcFailed, CRC_FAILED, 22, "crc_failed")                                       \
  X(kInvalidPage, INVALID_PAGE, 23, "invalid_page")                                 \
  X(kIoTimeout, IO_TIMEOUT, 24, "io_timeout")                                       \
  X(kNoSpace, NO_SPACE, 25, "no_space")                                             \
  X(kProtocolError, PROTOCOL_ERROR, 26, "protocol_error")                           \
  X(kJournalUnavailable, JOURNAL_UNAVAILABLE, 27, "journal_unavailable")            \
  X(kOutOfMemory, OUT_OF_MEMORY, 28, "out_of_memory")                               \
  X(kUnsupported, UNSUPPORTED, 29, "unsupported")                                   \
  X(kRequestTooLarge, REQUEST_TOO_LARGE, 30, "request_too_large")                   \
  X(kMetadataLimitExceeded, METADATA_LIMIT_EXCEEDED, 31, "metadata_limit_exceeded") \
  X(kSealNeedsRepair, SEAL_NEEDS_REPAIR, 32, "seal_needs_repair")                   \
  X(kClusterMismatch, CLUSTER_MISMATCH, 33, "cluster_mismatch")                     \
  X(kChunkFrozen, CHUNK_FROZEN, 34, "chunk_frozen")                                 \
  X(kCancelled, CANCELLED, 35, "cancelled")                                         \
  X(kNamespaceNotFound, NAMESPACE_NOT_FOUND, 36, "namespace_not_found")             \
  X(kRangeDiscarded, RANGE_DISCARDED, 37, "range_discarded")

enum {
#define KYTESTORE_C_STATUS(cpp, c, number, label) KYTESTORE_##c = number,
  KYTESTORE_STATUS_CODES(KYTESTORE_C_STATUS)
#undef KYTESTORE_C_STATUS
};

#ifdef __cplusplus
static constexpr
#else
static inline
#endif
    const char*
    kytestore_status_label(kytestore_status_t code) {
  switch (code) {
#define KYTESTORE_STATUS_LABEL(cpp, c, number, label) \
  case KYTESTORE_##c:                                 \
    return label;
    KYTESTORE_STATUS_CODES(KYTESTORE_STATUS_LABEL)
#undef KYTESTORE_STATUS_LABEL
    default:
      return "unknown_status";
  }
}

#endif
