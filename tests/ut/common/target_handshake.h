#pragma once
#include <sys/socket.h>

#include <cassert>

#include "protocol/chunk_rpc.h"

namespace kytestore::tests {
class TargetHandshake {
 public:
  static bool Serve(int fd, const ChunkServerTarget& target = {"test-node", "test-disk"}, uint64_t route = 0) {
    using namespace wire;
    const auto identity = FrameCodec::EncodeTarget(target);
    for (unsigned round = 0; round < 2; ++round) {
      Header request{}, reply{};
      assert(recv(fd, request.data(), request.size(), MSG_WAITALL) == ssize_t(request.size()));
      assert(FrameCodec::Decode(request, HeaderSlot::Magic) == kMagic &&
             FrameCodec::GetOperation(FrameCodec::Decode(request, HeaderSlot::OperationOrStatus)) ==
                 Operation::BindTarget);
      const auto n = FrameCodec::Decode(request, HeaderSlot::Length);
      assert(n <= FrameCodec::kMaxTargetBytes && (!round || n));
      std::string wanted(n, '\0');
      if (n) assert(recv(fd, wanted.data(), n, MSG_WAITALL) == ssize_t(n));
      assert(FrameCodec::Decode(request, HeaderSlot::Crc) ==
             kyte::v2::local::ExtendCrc32c(FrameCodec::HeaderCrc(request), wanted));
      const bool matches = !n || wanted == identity;
      FrameCodec::Encode(reply, HeaderSlot::Magic, kMagic);
      FrameCodec::Encode(reply, HeaderSlot::OperationOrStatus, matches ? 0 : KYTESTORE_CONFLICT);
      FrameCodec::Encode(reply, HeaderSlot::Tag, FrameCodec::Decode(request, HeaderSlot::Tag));
      FrameCodec::Encode(reply, HeaderSlot::Length, identity.size());
      if (route) FrameCodec::Encode(reply, HeaderSlot::Offset, route);
      FrameCodec::Encode(reply, HeaderSlot::Crc, kyte::v2::local::ExtendCrc32c(FrameCodec::HeaderCrc(reply), identity));
      std::string response(reinterpret_cast<const char*>(reply.data()), reply.size());
      response += identity;
      assert(send(fd, response.data(), response.size(), MSG_NOSIGNAL) == ssize_t(response.size()));
      if (n) return matches;
    }
    return false;
  }
};
}  // namespace kytestore::tests
