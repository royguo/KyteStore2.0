#pragma once

#include <algorithm>

#include "codec.h"
#include "neofs/sdk/attributes.h"

namespace neofs::attributes {
// One optional bounded record per inode. The version byte covers creation,
// the stored image and each conditional edit. No native struct crosses the wire.
inline constexpr uint8_t kVersion = 1;
inline constexpr uint32_t kMaxBytes = sdk::kMaxFileBytes;
inline constexpr uint32_t kMaxName = 255;
inline bool ValidName(std::string_view name) {
  return name.starts_with("user.") && name.size() > 5 && name.size() <= kMaxName && name.find('\0') == name.npos;
}
inline bool ValidTime(int64_t time) { return time >= 0 || time == sdk::kTimeUnavailable; }
// Request only. Resolve UTIME_NOW using the inode owner's clock. A
// persisted attribute or a reply may never contain this marker.
inline constexpr int64_t kNow = -2;
inline bool ValidEditTime(int64_t time) { return time == kNow || ValidTime(time); }
inline void WriteOwner(Encoder& e, const sdk::CreationAttributes& a) {
  e.U32(a.mode);
  e.U32(a.uid);
  e.U32(a.gid);
}
inline bool ReadOwner(Decoder& d, sdk::CreationAttributes& a) {
  a = {d.U32(), d.U32(), d.U32()};
  return a.mode == UINT32_MAX || a.mode <= 07777;
}
inline std::string Creation(const sdk::CreationAttributes& a) {
  if (a.Empty()) return {};
  Encoder e;
  e.U8(kVersion);
  WriteOwner(e, a);
  return std::move(e.bytes);
}
inline bool DecodeCreation(std::string_view data, sdk::CreationAttributes& out) {
  Decoder d(data);
  return d.U8() == kVersion && ReadOwner(d, out) && out.Complete() && d.Done();
}
inline bool Valid(const sdk::AttributeChange& c) {
  if (c.op == sdk::AttributeOp::kSetFields)
    return c.name.empty() && c.value.empty() && (c.owner.mode == UINT32_MAX || c.owner.mode <= 07777) &&
           ValidEditTime(c.access_time_ms) && ValidEditTime(c.modification_time_ms);
  return c.op <= sdk::AttributeOp::kRemove && c.owner.Empty() && c.access_time_ms == sdk::kTimeUnavailable &&
         c.modification_time_ms == sdk::kTimeUnavailable && ValidName(c.name) && c.value.size() <= kMaxBytes &&
         (c.op != sdk::AttributeOp::kRemove || c.value.empty());
}
inline std::string Encode(const sdk::AttributeChange& c) {
  Encoder e;
  e.U8(kVersion);
  e.U8(static_cast<uint8_t>(c.op));
  if (c.op == sdk::AttributeOp::kSetFields) {
    WriteOwner(e, c.owner);
    e.U64(c.access_time_ms);
    e.U64(c.modification_time_ms);
  } else {
    e.String(c.name);
    e.String(c.value);
  }
  return std::move(e.bytes);
}
inline bool Decode(std::string_view data, sdk::AttributeChange& out) {
  Decoder d(data);
  if (d.U8() != kVersion) return false;
  sdk::AttributeChange c;
  c.op = static_cast<sdk::AttributeOp>(d.U8());
  if (c.op == sdk::AttributeOp::kSetFields) {
    if (!ReadOwner(d, c.owner)) return false;
    c.access_time_ms = d.U64();
    c.modification_time_ms = d.U64();
  } else {
    c.name = d.String(kMaxName);
    c.value = d.String(kMaxBytes);
  }
  if (!d.Done() || !Valid(c)) return false;
  out = std::move(c);
  return true;
}
inline std::string Encode(const sdk::InodeAttributes& record) {
  Encoder e;
  e.U8(kVersion);
  WriteOwner(e, record.owner);
  e.U64(record.access_time_ms);
  e.U64(record.change_time_ms);
  e.U64(record.directory_time_ms);
  e.U64(record.time_set_ms);
  e.U16(record.extended.size());
  for (const auto& [name, value] : record.extended) {
    e.String(name);
    e.String(value);
  }
  return std::move(e.bytes);
}
inline bool Decode(std::string_view data, sdk::InodeAttributes& out) {
  Decoder d(data);
  sdk::InodeAttributes record;
  if (data.size() > kMaxBytes || d.U8() != kVersion || !ReadOwner(d, record.owner)) return false;
  record.access_time_ms = d.U64();
  record.change_time_ms = d.U64();
  record.directory_time_ms = d.U64();
  record.time_set_ms = d.U64();
  if (!ValidTime(record.access_time_ms) || !ValidTime(record.change_time_ms) || !ValidTime(record.directory_time_ms) ||
      !ValidTime(record.time_set_ms))
    return false;
  for (auto count = d.U16(); count; --count) {
    auto name = d.String(kMaxName), value = d.String(kMaxBytes);
    if (!ValidName(name) || !record.extended.emplace(name, value).second) return false;
  }
  if (!d.Done()) return false;
  out = std::move(record);
  return true;
}
// A derived directory count belongs only on the wire. It cannot be
// overwritten by chmod or a concurrent change to a user attribute.
inline std::string EncodeReply(const sdk::InodeAttributes& record, uint64_t children) {
  Encoder e;
  e.U64(children);
  e.bytes += Encode(record);
  return std::move(e.bytes);
}
inline bool DecodeReply(std::string_view data, sdk::InodeAttributes& out) {
  if (data.size() < 8) return false;
  Decoder d(data);
  const auto count = d.U64();
  if (!Decode(data.substr(8), out)) return false;
  out.subdirectories = count;
  return true;
}
inline void Observe(sdk::InodeAttributes& a, int64_t stamp) {
  if (stamp <= a.time_set_ms) return;
  a.directory_time_ms = stamp;
  a.change_time_ms = std::max(a.change_time_ms, stamp);
  a.time_set_ms = stamp;
}
}  // namespace neofs::attributes
