#include "protocol/meta_catalog.h"

#include <endian.h>

#include <algorithm>
#include <cstring>

#include "common/system_util.h"
#include "metaserver/blob_validation.h"

namespace kyte::protocol {
using coordinator::Code;
using coordinator::Result;

bool MetaCatalogWire::Matches(const Frame& frame) { return std::string_view(frame.data(), kMagic.size()) == kMagic; }
std::span<char> MetaCatalogWire::NameBody(const Frame& frame, NameBuffer& buffer) {
  Header h;
  std::memcpy(&h, frame.data(), sizeof(h));
  const auto size = be64toh(h.name_bytes);
  if (size <= kInlineNameBytes || size > buffer.size()) return {};
  return std::span(buffer).first(size);
}
Result MetaCatalogWire::Encode(const Request& req, Frame& frame, NameBuffer& buffer) {
  static_assert(sizeof(Header) == 88 && sizeof(Header) < kBytes);
  const auto name = req.blob.blob_name;
  if (!req.cluster_id || !req.timeout_us || !meta::BlobValidation::ValidName({name.data(), name.size()}) ||
      (req.op != Op::Lookup && req.op != Op::Create && req.op != Op::ResolveCreate) ||
      (req.op != Op::Lookup && !req.operation_high && !req.operation_low))
    return {Code::kInvalidArgument, "invalid metadata request"};
  Header header{};
  kMagic.copy(header.magic, kMagic.size());
  header.op = htobe64(static_cast<uint64_t>(req.op));
  header.cluster_id = htobe64(req.cluster_id);
  header.timeout = htobe64(req.timeout_us);
  header.operation_high = htobe64(req.operation_high);
  header.operation_low = htobe64(req.operation_low);
  header.capacity = htobe64(req.blob.capacity_bytes);
  header.expected_blob_size = htobe64(req.blob.expected_blob_size_bytes);
  header.replica_type = htobe16(static_cast<uint16_t>(req.blob.replica_type));
  header.replica_count = htobe16(req.blob.replica_count);
  header.namespace_id = htobe16(kytestore::ResolveNamespaceId(req.blob.namespace_id));
  header.name_bytes = htobe64(name.size());
  header.data_units = htobe16(req.blob.ec.data_units);
  header.parity_units = htobe16(req.blob.ec.parity_units);
  header.stripe_size_bytes = htobe32(req.blob.ec.stripe_size_bytes);
  frame.fill(0);
  std::memcpy(frame.data(), &header, sizeof(header));
  name.copy(name.size() <= kInlineNameBytes ? frame.data() + sizeof(header) : buffer.data(), name.size());
  return {};
}
Result MetaCatalogWire::Decode(const Frame& frame, std::span<const char> body, Request& out) {
  Header h{};
  std::memcpy(&h, frame.data(), sizeof(h));
  const uint64_t size = be64toh(h.name_bytes);
  const bool external = size > kInlineNameBytes;
  if (!Matches(frame) ||
      !std::all_of(h.magic + kMagic.size(), h.magic + sizeof(h.magic), [](char c) { return c == 0; }) || !size ||
      size > KYTESTORE_BLOB_NAME_MAX_BYTES || body.size() != (external ? size : 0) || !h.namespace_id || h.reserved ||
      !std::all_of(frame.begin() + sizeof(h) + (external ? 0 : size), frame.end(), [](char c) { return c == 0; }))
    return {Code::kProtocolError, "invalid metadata frame"};
  Request req{static_cast<Op>(be64toh(h.op)),
              be64toh(h.cluster_id),
              be64toh(h.timeout),
              be64toh(h.operation_high),
              be64toh(h.operation_low),
              {be64toh(h.capacity),
               static_cast<kytestore::ReplicaType>(be16toh(h.replica_type)),
               std::string_view(external ? body.data() : frame.data() + sizeof(h), size),
               {be16toh(h.data_units), be16toh(h.parity_units), be32toh(h.stripe_size_bytes)},
               be16toh(h.replica_count),
               be64toh(h.expected_blob_size),
               be16toh(h.namespace_id)}};
  if (!req.cluster_id || !req.timeout_us || !meta::BlobValidation::ValidName({req.blob.blob_name.data(), size}) ||
      (req.op != Op::Lookup && req.op != Op::Create && req.op != Op::ResolveCreate) ||
      (req.op != Op::Lookup && !req.operation_high && !req.operation_low))
    return {Code::kProtocolError, "invalid metadata request fields"};
  out = req;
  return {};
}
void MetaCatalogWire::Encode(const Reply& r, Frame& frame) {
  EncodeFields(frame, kMagic,
               {"REPLY", r.cluster_id, static_cast<unsigned>(r.status.code), static_cast<unsigned>(r.status.cause),
                r.id.high, r.id.low, EncodeHint(r.status)});
}
Result MetaCatalogWire::Decode(const Frame& frame, Reply& out) {
  Fields f{};
  Reply r;
  uint64_t code, cause;
  if (Split(frame, f) != 8 || f[0] != kMagic || f[1] != "REPLY" ||
      !kytestore::SystemUtil::ParseUnsigned(f[2], r.cluster_id) || !kytestore::SystemUtil::ParseUnsigned(f[3], code) ||
      !kytestore::client::IsValidCode(code) || !kytestore::SystemUtil::ParseUnsigned(f[4], cause) ||
      !kytestore::client::IsValidCode(cause) || !kytestore::SystemUtil::ParseUnsigned(f[5], r.id.high) ||
      !kytestore::SystemUtil::ParseUnsigned(f[6], r.id.low) ||
      (code ? (r.id.high || r.id.low) : (!r.cluster_id || r.id.high != r.cluster_id || !r.id.low)))
    return {Code::kProtocolError, "invalid metadata reply"};
  r.status.code = static_cast<Code>(code);
  r.status.cause = static_cast<Code>(cause);
  if (!DecodeHint(f[7], r.status)) return {Code::kProtocolError, "invalid catalog reply evidence"};
  out = std::move(r);
  return {};
}
}  // namespace kyte::protocol
