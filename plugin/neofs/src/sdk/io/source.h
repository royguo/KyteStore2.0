#pragma once

#include "codec.h"
#include "protocol.h"
#include "sdk/io/local_file.h"

namespace neofs::sdk::internal {
inline uint64_t Size(const BatchItem& file) { return file.Bytes().size(); }
inline uint64_t Size(const FileInput& file) { return file.data.size(); }
inline uint64_t Size(const FileSource& file) { return file.size; }
inline bool Readable(const FileSource& f) { return !f.size || bool(f.read); }

// An owner may change while the producer fills a frame. Recheck the
// destination on every route attempt before handing bytes to Peer.
inline Status UploadOwner(const kytestore::TopologyMember& member, std::string_view wire, uint64_t& owner) {
  if (!member.sdk_id) return Error(KYTESTORE_NOT_FOUND);
  if (!(member.capabilities & kLargeUpload) && wire.size() > kLegacyUploadBytes) {
    Request r{};
    if (!DecodePeerRequest(wire, r) || r.op != Op::Ingest) return Error(KYTESTORE_PROTOCOL_ERROR);
    if (r.Bytes().size() > kLegacyUploadBytes) return Error(KYTESTORE_UNSUPPORTED);
  }
  owner = member.sdk_id;
  return {};
}

// Reuse one callback buffer per lane. The producer cannot see other files or wire framing.
inline Status AppendRange(const FileSource& f, uint64_t offset, uint32_t count, std::string& frame,
                          std::string& scratch) {
  while (count) {
    auto n = std::min(count, kMaxRangeBytes);
    scratch.clear();
    try {
      auto s = f.read(offset, n, scratch);
      if (!s.ok()) return s;
    } catch (...) {
      return Error(KYTESTORE_IO_ERROR);
    }
    if (scratch.size() != n) return Error(KYTESTORE_IO_ERROR);
    frame.append(scratch);
    offset += n;
    count -= n;
  }
  return {};
}

// Keep at most one frame per active lane. A failed or interrupted producer
// leaves a leased, hidden inode. Only an acknowledged final insert returns a
// visible identity. Ambiguous responses never cause a replay of an append.
template <class Input>
inline Status Transfer(Inode parent, uint16_t owner, const Input& input, BatchResult& item, auto& send, uint32_t stride,
                       auto& producer) {
  if (!stride || stride > kUploadBytes || stride % kMaxRangeBytes) return Error(KYTESTORE_INTERNAL);
  Encoder frame;
  std::string scratch;
  const auto size = Size(input);
  Inode id = 0;
  for (uint64_t offset = 0; offset < size;) {
    auto n = static_cast<uint32_t>(std::min<uint64_t>(stride, size - offset));
    Request r{Op::Ingest, parent, std::string(input.name), offset};
    r.token = id;
    r.input_size = size;
    BeginUpload(frame, r, n);
    Status pulled;
    producer.OnCaller([&] { pulled = AppendRange(input, offset, n, frame.bytes, scratch); });
    if (!pulled.ok()) {
      item.status = std::move(pulled);
      return {};
    }
    EndUpload(frame);
    Reply ack;
    auto s = send(owner, Op::Ingest, frame.bytes, ack);
    if (!s.ok()) {
      item.status = s;
      return s.code == KYTESTORE_ALREADY_EXISTS ? Status{} : s;
    }
    offset += n;
    if (ack.entries.size() != 1 || ack.more || !ack.data.empty() || !ack.results.empty() || ack.entries[0].directory ||
        !Sequence(ack.entries[0].inode) || IsStriped(ack.entries[0].inode) ||
        static_cast<uint16_t>(ack.entries[0].inode) != owner || ack.entries[0].name != input.name ||
        ack.entries[0].size != offset || (id && ack.entries[0].inode != id)) {
      item.status = Error(KYTESTORE_OUTCOME_UNKNOWN);
      return item.status;
    }
    id = ack.entries[0].inode;
    if (offset == size) item.entry = std::move(ack.entries[0]);
  }
  return {};
}
}  // namespace neofs::sdk::internal
