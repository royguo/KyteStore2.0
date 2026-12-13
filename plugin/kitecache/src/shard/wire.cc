#include "shard/wire.h"

#include "bucket/encoding.h"

namespace kytestore::kitecache {
// Big endian: magic, opcode, age, namespace, source shard, bucket, revision, TTL, key and value lengths.
static constexpr std::string_view kVersion = "KCV2";
static constexpr size_t kHeaderBytes = kVersion.size() + 1 + 1 + 2 + 2 + 4 + 8 + 8 + 4 + 4;

Status Forwarded::Encode(const KiteCacheOptions& o, std::string& bytes) const {
  if (age) return {KYTESTORE_PROTOCOL_ERROR, "request already forwarded"};
  const size_t limit = o.peer.max_message_bytes ? o.peer.max_message_bytes : 1U << 20;
  const auto& [op, key, value, ttl] = request;
  if (limit < kHeaderBytes || key.size() > limit - kHeaderBytes || value.size() > limit - kHeaderBytes - key.size())
    return {KYTESTORE_REQUEST_TOO_LARGE, "cache request exceeds peer message limit"};
  bytes.reserve(kHeaderBytes + key.size() + value.size());
  bytes.assign(kVersion);
  bytes.push_back(static_cast<char>(op));
  bytes.push_back(static_cast<char>(age + 1));
  encoding::Append(bytes, ResolveNamespaceId(o.namespace_id), 2);
  encoding::Append(bytes, source_shard, 2);
  encoding::Append(bytes, bucket, 4);
  encoding::Append(bytes, revision, 8);
  encoding::Append(bytes, ttl, 8);
  encoding::Append(bytes, key.size(), 4);
  encoding::Append(bytes, value.size(), 4);
  bytes.append(key).append(value);
  return {};
}

Status Forwarded::Decode(const KiteCacheOptions& o, std::string_view bytes, Forwarded& result) {
  if (bytes.size() < kHeaderBytes || !bytes.starts_with(kVersion)) return {KYTESTORE_PROTOCOL_ERROR};
  bytes.remove_prefix(kVersion.size());
  const auto take = [&](size_t width) {
    auto n = encoding::Read(bytes.substr(0, width));
    bytes.remove_prefix(width);
    return n;
  };
  auto op = static_cast<Operation>(take(1));
  const auto hops = static_cast<uint8_t>(take(1));
  if (hops != 1) return {KYTESTORE_PROTOCOL_ERROR};
  const auto ns = take(2);
  const auto shard = static_cast<uint16_t>(take(2));
  const auto bucket = static_cast<uint32_t>(take(4));
  const auto revision = take(8);
  const auto ttl = take(8);
  const size_t key_size = take(4), value_size = take(4);
  if (ns != ResolveNamespaceId(o.namespace_id) || shard >= o.shard_count || bucket >= o.bucket_count ||
      key_size > bytes.size() || value_size != bytes.size() - key_size || op < Operation::Put ||
      op > Operation::Touch || (op != Operation::Put && value_size) ||
      (op != Operation::Put && op != Operation::Touch && ttl))
    return {KYTESTORE_PROTOCOL_ERROR};
  auto key = bytes.substr(0, key_size);
  if (KiteCache::BucketForKey(key, o.bucket_count) != bucket) return {KYTESTORE_PROTOCOL_ERROR};
  result = {shard, bucket, revision, {op, key, bytes.substr(key_size), ttl}, hops};
  return {};
}

Status Forwarded::Complete(const Request& request, Status s, std::string& reply, std::string& output) {
  // An interrupted mutation may already have committed at its owner. Never replay it or restart its TTL.
  if (request.ReadOnly() && s.code == KYTESTORE_OUTCOME_UNKNOWN)
    return {KYTESTORE_UNAVAILABLE, "peer read interrupted", s.cause_code};
  if (!s.ok()) return s;
  if (!request.ReadOnly()) {
    if (!reply.empty()) return {KYTESTORE_OUTCOME_UNKNOWN, "unexpected mutation reply", KYTESTORE_PROTOCOL_ERROR};
    return {};
  }
  if (request.op == Operation::Exist && reply != "0" && reply != "1") return {KYTESTORE_PROTOCOL_ERROR};
  output.swap(reply);
  return {};
}
}  // namespace kytestore::kitecache
