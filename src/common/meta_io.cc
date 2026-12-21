#include "protocol/meta_io.h"

#include <cstring>

namespace kyte::protocol {
using v2::local::Crc32c;
bool MetaIoWire::Matches(const ControlFrame::Frame& f) { return std::string_view(f.data(), kMagic.size()) == kMagic; }
void MetaIoWire::Encode(Header h, std::string_view body, ControlFrame::Frame& f) {
  if (body.size() > kMaxBody) meta::RecordFormat::TooLarge();
  meta::RowWriter w;
  w.data = kMagic;
  w(h.op, h.cluster_id, h.timeout_us, h.id.high, h.id.low, uint32_t(body.size()), Crc32c(body));
  w(Crc32c(w.data));
  f.fill(0);
  std::copy(w.data.begin(), w.data.end(), f.begin());
}
bool MetaIoWire::Decode(const ControlFrame::Frame& f, Header& h) {
  if (!Matches(f)) return false;
  meta::RowReader r({f.data() + kMagic.size(), f.size() - kMagic.size()});
  uint32_t checksum;
  r(h.op, h.cluster_id, h.timeout_us, h.id.high, h.id.low, h.size, h.crc);
  const auto prefix = f.size() - r.bytes.size();
  r(checksum);
  return checksum == Crc32c({f.data(), prefix}) && h.op <= Op::Last && h.cluster_id && h.timeout_us &&
         h.size <= kMaxBody && (!Mutation(h.op) || h.id.high || h.id.low);
}
bool MetaIoWire::Receive(ControlChannel fd, const Header& h, std::string& data, const v2::local::IoDeadline& deadline) {
  data.resize(h.size);
  return ControlSocket::Transfer(fd, data, false, deadline) && Crc32c(data) == h.crc;
}
bool MetaIoWire::SendReadMap(int fd, const Header& h, const meta::BlobReadMap& map,
                             const v2::local::IoDeadline& deadline) {
  const auto count = static_cast<uint32_t>(map.blocks.size());
  for (uint32_t i = 0;; ++i) {
    meta::RowWriter body;
    if (!i) {
      body(meta::Status{}, uint32_t{0});
      if (h.op == Op::RefreshReadMap) body(false);
      body(map.info, count);
    } else
      body(i);
    if (count) body(map.blocks[i]);
    ControlFrame::Frame frame;
    Encode(h, body.data, frame);
    if (!ControlSocket::Transfer(fd, frame, true, deadline) || !ControlSocket::Transfer(fd, body.data, true, deadline))
      return false;
    if (i + 1 >= count) return true;
  }
}
kytestore::client::Result MetaIoWire::ReceiveReadMap(ControlChannel fd, const Header& h, meta::RowReader& first,
                                                     meta::BlobId expected, meta::BlobReadMap& out,
                                                     const v2::local::IoDeadline& deadline,
                                                     kytestore::memory::InstanceBudget::Lease* retained) {
  using kytestore::client::Code;
  meta::BlobReadMap map;
  uint32_t count;
  first(map.info, count);
  // FTruncate preserves absolute offsets. Bound the retained span before subtracting offsets or reserving blocks.
  if (!map.info.ValidRange() || (count == 0) != (map.info.eof == map.info.first) ||
      count > (map.info.eof - map.info.first + meta::ReadMapBlock::kMaxGroups - 1) / meta::ReadMapBlock::kMaxGroups)
    return {Code::kProtocolError, "invalid Blob read map length"};
  auto charge = retained ? retained->Sibling() : kytestore::memory::InstanceBudget::Lease{};
  if (retained && count) {
    charge.Grow(uint64_t(count) * sizeof(meta::ReadMapBlock));
    map.blocks.reserve(count);
  }
  meta::RowReader initial(first.bytes, retained ? &charge : nullptr);
  if (count) initial(map.blocks.emplace_back());
  if (!initial.bytes.empty()) return {Code::kProtocolError, "unexpected Blob read map bytes"};
  first.bytes = initial.bytes;
  for (uint32_t i = 1; i < count; ++i) {
    ControlFrame::Frame frame;
    Header reply;
    if (!ControlSocket::Transfer(fd, frame, false, deadline) || !Decode(frame, reply) || reply.op != h.op ||
        reply.cluster_id != h.cluster_id || reply.id != h.id)
      return {Code::kUnavailable, "incomplete Blob read map"};
    auto frame_charge = charge.Sibling();
    frame_charge.Grow(uint64_t(reply.size) + 32);
    std::string data;
    if (!Receive(fd, reply, data, deadline)) return {Code::kUnavailable, "incomplete Blob read map"};
    meta::RowReader reader(data, retained ? &charge : nullptr);
    uint32_t index;
    reader(index);
    if (index != i) return {Code::kProtocolError, "unexpected Blob mapping block"};
    reader(map.blocks.emplace_back());
    if (!reader.bytes.empty()) return {Code::kProtocolError, "unexpected Blob read map bytes"};
  }
  if (!map.Valid(expected)) return {Code::kProtocolError, "invalid Blob read map"};
  out = std::move(map);
  if (retained) *retained = std::move(charge);
  return {};
}
}  // namespace kyte::protocol
