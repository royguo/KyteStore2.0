#include "sdk/lease/client_tokens.h"

namespace neofs::sdk::internal {
Status ClientTokens::Sync(uint16_t shard, std::span<const OpenToken> handles, std::span<kytestore_status_t> codes) {
  ++heartbeats_;
  if (!handles.empty()) ++renewal_batches_;
  kytestore::TopologyMember member{};
  auto status = peer_.CachedWriterMembers(shard, &member, 1);
  if (!status.ok() || !member.sdk_id) {
    Forget(shard);
    ++failures_;
    return status.ok() ? Error(KYTESTORE_UNAVAILABLE) : status;
  }
  const auto owner = member.sdk_id;
  const bool reader = enabled_ && (member.capabilities & kReaderTokensV1);
  if (!reader && handles.empty()) {
    Forget(shard);
    return {};
  }
  Request req{Op::SyncTokens};
  if (!handles.empty()) {
    req.op = Op::RenewFile;
    req.parent = handles.front().inode;
    req.direct = true;
    if (reader) req.limit = kRenewReader;
    for (auto h : handles) req.batch.emplace_back(EncodeHandle(h));
  }
  // A heartbeat is already a bounded retry. Never wait for a route
  // refresh or acquire a foreground admission slot here.
  const auto generation = reader ? cache_.Begin(shard, owner) : 0;
  const auto sent = TokenRenewal::Clock::now();
  kytestore::PeerResponse response;
  status = peer_.Call(owner, EncodeRequest(req), response);
  Reply result;
  if (status.ok()) status = DecodeReply(response.View(), result, handles.size(), false, false, reader);
  if (status.ok() && (result.results.size() != handles.size() || !result.entries.empty() || result.more))
    status = Error(KYTESTORE_PROTOCOL_ERROR);
  uint64_t current = 0;
  if (status.ok() && (!peer_.CachedWriter(shard, current).ok() || current != owner))
    status = Error(KYTESTORE_UNAVAILABLE);
  if (!status.ok()) {
    ++failures_;
    Forget(shard);
    return status;
  }
  for (size_t i = 0; i < codes.size(); ++i) codes[i] = result.results[i].status.code;
  // A stale response can still acknowledge a durable renewal. It cannot
  // authorize a read under a different route or local mutation generation.
  if (reader) cache_.Confirm(shard, owner, generation, result.data, sent);
  return {};
}
ExtentTicket ClientTokens::Probe(uint16_t shard, uint64_t owner, const Request& r, Reply& reply) {
  if (!enabled_ || (r.op != Op::PRead && r.op != Op::ReadRanges)) return {};
  auto ticket = cache_.Probe(shard, owner, r, renewal_, reply);
  renewal_.Observe(shard, !ticket.generation);
  return ticket;
}
void ClientTokens::Edited(uint16_t shard, Op op, uint32_t flags) {
  if (!enabled_ || !ChangesReadView(op, flags)) return;
  // Participant identities are intentionally hidden from the coordinator's
  // caller. Conservatively discard all local mappings on a distributed edit.
  if (op == Op::Coordinate)
    cache_.ForgetAll();
  else
    cache_.Forget(shard);
}
void ClientTokens::Statistics(ClientStats& out) const {
  cache_.Statistics(out);
  out.token_heartbeats = heartbeats_.load();
  out.token_failures = failures_.load();
  out.token_renewal_batches = renewal_batches_.load();
}
}  // namespace neofs::sdk::internal
