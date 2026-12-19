#pragma once
#include "sdk/rpc/dispatch.h"
#include "shard_routes.h"
#include "space/protocol.h"

namespace neofs::sdk::internal {
// A newly registered client can reach an NM before the NM's CO snapshot
// includes it. Retry admission using the same bounds as a lookup. Resolve
// the owner on each attempt, and only cache the owner that actually answered.
inline Status QuerySpace(const FilesystemInfo& fs, uint64_t sequence, auto resolve, auto call, auto wait,
                         uint64_t& target, SpaceUsage& value) {
  const auto request = space::Query(sequence);
  std::string reply;
  auto s = Dispatch(
      [&](uint64_t& owner) {
        kytestore::TopologyMember member{};
        auto status = resolve(member);
        if (!status.ok()) return status;
        if (!member.sdk_id) return Error(KYTESTORE_NOT_FOUND);
        if (!(member.capabilities & kSpaceReports)) return Error(KYTESTORE_UNSUPPORTED);
        owner = member.sdk_id;
        return Status{};
      },
      [&](uint64_t owner) {
        target = owner;
        reply.clear();
        return call(owner, request, reply);
      },
      wait);
  if (!s.ok()) return s;
  return space::ReadAnswer(reply, fs, value) ? Status{} : Error(KYTESTORE_PROTOCOL_ERROR);
}
}  // namespace neofs::sdk::internal
