#include "shard/wire.h"

#include <cassert>

#include "suites.h"

namespace kytestore::kitecache {
static void RoundTrip() {
  KiteCacheOptions o;
  o.namespace_id = 65535;
  o.bucket_count = UINT32_MAX;
  o.shard_count = UINT16_MAX;
  std::string key("a\0b", 3);
  std::string value("v\xff\0", 3);
  for (auto op : {Operation::Get, Operation::Exist, Operation::Put, Operation::Delete, Operation::Touch}) {
    const auto ttl = op == Operation::Touch || op == Operation::Put ? UINT64_MAX : 0;
    Request original{op, key, op == Operation::Put ? std::string_view(value) : std::string_view{}, ttl};
    Forwarded call{65534, KiteCache::BucketForKey(key, o.bucket_count), UINT64_MAX, original};
    std::string bytes;
    assert(call.Encode(o, bytes).ok());
    assert(bytes.size() == 38 + key.size() + original.value.size());
    Forwarded decoded{};
    assert(Forwarded::Decode(o, bytes, decoded).ok());
    assert(decoded.bucket == call.bucket && decoded.source_shard == 65534 && decoded.revision == UINT64_MAX);
    assert(!call.age && decoded.age == 1);
    std::string again("untouched");
    assert(decoded.Encode(o, again).code == KYTESTORE_PROTOCOL_ERROR && again == "untouched");
    const auto& body = decoded.request;
    assert(body.op == op && body.key == key && body.value == original.value && body.ttl_ms == ttl);
    // No truncated prefix can be accepted, including a cut within a binary value.
    for (size_t i = 0; i < bytes.size(); ++i) {
      auto prefix = std::string_view(bytes).substr(0, i);
      assert(Forwarded::Decode(o, prefix, decoded).code == KYTESTORE_PROTOCOL_ERROR);
      assert(decoded.request.key == key && decoded.request.value == original.value);
    }
    assert(Forwarded::Decode(o, bytes + "x", decoded).code == KYTESTORE_PROTOCOL_ERROR);
  }
  // Namespace zero resolves to the same wire ID as the default namespace. Empty keys are legal.
  o.namespace_id = 0;
  o.bucket_count = 2;
  o.shard_count = 2;
  Forwarded empty{1, KiteCache::BucketForKey("", 2), 0, {Operation::Put, ""}};
  std::string bytes("unchanged");
  for (auto limit : {1u, 36u, 37u}) {
    o.peer.max_message_bytes = limit;
    assert(empty.Encode(o, bytes).code == KYTESTORE_REQUEST_TOO_LARGE && bytes == "unchanged");
  }
  o.peer.max_message_bytes = 38;
  assert(empty.Encode(o, bytes).ok() && bytes.size() == 38);
  o.namespace_id = 1;
  Forwarded decoded{};
  assert(Forwarded::Decode(o, bytes, decoded).ok());
  assert(decoded.request.key.empty() && decoded.request.value.empty() && !decoded.request.ttl_ms);
  empty.request.value = "x";
  assert(empty.Encode(o, bytes).code == KYTESTORE_REQUEST_TOO_LARGE);
  empty.request.key = "y";
  assert(empty.Encode(o, bytes).code == KYTESTORE_REQUEST_TOO_LARGE);
}

static void RejectInvalid() {
  KiteCacheOptions o;
  o.namespace_id = 3;
  o.bucket_count = 8;
  o.shard_count = 2;
  Forwarded call{1, KiteCache::BucketForKey("hello", 8), 29, {Operation::Put, "hello", "v", 1}};
  std::string bytes;
  assert(call.Encode(o, bytes).ok());
  const auto reject = [&](size_t index, unsigned char replacement) {
    auto changed = bytes;
    changed[index] = static_cast<char>(replacement);
    Forwarded result{};
    assert(Forwarded::Decode(o, changed, result).code == KYTESTORE_PROTOCOL_ERROR);
  };
  reject(3, '9');  // Unknown version.
  reject(4, 0);
  reject(4, 6);
  reject(4, static_cast<uint8_t>(Operation::Touch));  // Unexpected value.
  reject(5, 0);                                       // A network request must have used exactly one hop.
  reject(5, 2);
  reject(5, 255);
  reject(7, 4);                 // Namespace mismatch.
  reject(9, 2);                 // Source shard outside the instance.
  reject(13, 8);                // Bucket out of range.
  reject(13, call.bucket ^ 1);  // In range, but does not hash to this key.
  reject(30, 255);              // Key length exceeds body.
  reject(34, 255);              // Value length exceeds remaining bytes.
  for (auto op : {Operation::Get, Operation::Delete, Operation::Exist}) {
    call.request = {op, "hello", {}, 1};
    assert(call.Encode(o, bytes).ok());
    Forwarded result{};
    assert(Forwarded::Decode(o, bytes, result).code == KYTESTORE_PROTOCOL_ERROR);
  }
}

static void Replies() {
  const Status interrupted{KYTESTORE_OUTCOME_UNKNOWN, "", KYTESTORE_DEADLINE_EXCEEDED};
  assert(Forwarded::IsMoved(Forwarded::Moved()));
  assert(!Forwarded::IsMoved({KYTESTORE_BUSY}) && !Forwarded::IsMoved(interrupted));
  std::string reply("bad"), output("unchanged");
  for (auto op : {Operation::Put, Operation::Touch, Operation::Delete}) {
    Request request{op, "key"};
    auto s = Forwarded::Complete(request, interrupted, reply, output);
    assert(s.code == KYTESTORE_OUTCOME_UNKNOWN && s.cause_code == KYTESTORE_DEADLINE_EXCEEDED);
    s = Forwarded::Complete(request, {}, reply, output);
    assert(s.code == KYTESTORE_OUTCOME_UNKNOWN && s.cause_code == KYTESTORE_PROTOCOL_ERROR);
    assert(output == "unchanged");
  }
  for (auto op : {Operation::Get, Operation::Exist}) {
    Request request{op, "key"};
    auto s = Forwarded::Complete(request, interrupted, reply, output);
    assert(s.code == KYTESTORE_UNAVAILABLE && s.cause_code == KYTESTORE_DEADLINE_EXCEEDED);
    assert(Forwarded::Complete(request, {KYTESTORE_NOT_FOUND}, reply, output).code == KYTESTORE_NOT_FOUND);
    assert(output == "unchanged");
  }
  assert(Forwarded::Complete({Operation::Exist, "key"}, {}, reply, output).code == KYTESTORE_PROTOCOL_ERROR);
  assert(output == "unchanged");
  reply.clear();
  assert(Forwarded::Complete({Operation::Get, "key"}, {}, reply, output).ok() && output.empty());
}
}  // namespace kytestore::kitecache

void kytestore::kitecache::tests::WireTests() {
  kytestore::kitecache::RoundTrip();
  kytestore::kitecache::RejectInvalid();
  kytestore::kitecache::Replies();
}
