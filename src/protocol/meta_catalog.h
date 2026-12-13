#pragma once

#include <span>

#include "coordinator/membership.h"
#include "kytestore/cpp/blob_types.h"
#include "protocol/control_frame.h"

namespace kyte::protocol {
// Catalog names are byte strings, so only the reply uses delimited text fields.
class MetaCatalogWire : public ControlFrame {
 public:
  enum class Op : uint64_t { Create = 1, Lookup = 2, ResolveCreate = 3 };
  struct Request {
    Op op{};                            // Catalog method selector.
    uint64_t cluster_id = 0;            // Physical cluster ID learned from Coordinator.
    uint64_t timeout_us = 0;            // Remaining request budget in microseconds.
    uint64_t operation_high = 0;        // SDK issuer for Create or ResolveCreate.
    uint64_t operation_low = 0;         // Local sequence shared by the original Create and all retries.
    kytestore::BlobCreateOptions blob;  // Blob on which the method operates.
  };
  struct Reply {
    uint64_t cluster_id = 0;     // Physical cluster ID echoed by MS.
    coordinator::Result status;  // Final catalog result.
    kytestore::BlobId id{};      // Blob ID returned by the catalog operation.
  };
  static bool Matches(const Frame&);
  // Short names fit in the control frame. A longer name travels as one bounded body.
  using NameBuffer = std::array<char, KYTESTORE_BLOB_NAME_MAX_BYTES>;
  static std::span<char> NameBody(const Frame&, NameBuffer&);
  static coordinator::Result Encode(const Request&, Frame&, NameBuffer&);
  static coordinator::Result Decode(const Frame&, std::span<const char> body, Request&);
  static void Encode(const Reply&, Frame&);
  static coordinator::Result Decode(const Frame&, Reply&);

 private:
  struct Header {
    char magic[8];                // Magic and version signature for the catalog frame.
    uint64_t op;                  // Catalog operation code.
    uint64_t cluster_id;          // Physical cluster ID of the requested Blob.
    uint64_t timeout;             // Remaining RPC budget in microseconds.
    uint64_t operation_high;      // High operation-ID word.
    uint64_t operation_low;       // Low operation-ID word.
    uint64_t capacity;            // Requested retained capacity in bytes.
    uint64_t expected_blob_size;  // Expected retained user bytes, zero for automatic sizing.
    uint64_t name_bytes;          // Encoded name size in bytes.
    uint16_t replica_type;        // Protection scheme tag.
    uint16_t replica_count;       // Number of copies for replication.
    uint16_t namespace_id;        // Registered business namespace, in network byte order.
    uint16_t reserved;            // Reserved wire bits.
    uint16_t data_units;          // Number of EC data rows.
    uint16_t parity_units;        // Number of EC parity rows.
    uint32_t stripe_size_bytes;   // Logical stripe size in bytes.
  };
  static constexpr size_t kInlineNameBytes = kBytes - sizeof(Header);
  static constexpr std::string_view kMagic = "KMC9";
};
}  // namespace kyte::protocol
