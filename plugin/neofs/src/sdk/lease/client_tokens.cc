#include "sdk/lease/client_tokens.h"

#include "components/peer_call.h"

namespace neofs::sdk::internal {
Status ClientTokens::Sync(uint16_t shard, std::span<const OpenToken> handles, std::span<kytestore_status_t> codes) {
  ++heartbeats_;
  if (!handles.empty()) ++renewal_batches_;
  kytestore::TopologyMember member{};
  uint64_t epoch = 0;
  auto status = routes_.Member(shard, member, &epoch);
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
  const bool changes = reader && (member.capabilities & kReaderChangesV1);
  const auto poll = reader ? cache_->Begin(shard, epoch, changes ? &req.data : nullptr) : ExtentCache::Poll{};
  if (!req.data.empty()) req.limit = kRenewChanges;
  const auto sent = TokenRenewal::Clock::now();
  kytestore::PeerResponse response;
  auto wire = EncodeForShard(shard, req);
  BindGrant(wire, epoch);
  status = components::PeerCall(peer_, owner, wire, response);
  Reply result;
  const auto proof = !reader ? 0 : req.limit == kRenewChanges ? kRenewChanges : kRenewReader;
  if (status.ok()) status = DecodeReply(response.View(), result, handles.size(), false, false, proof);
  if (status.ok() && (result.results.size() != handles.size() || !result.entries.empty() || result.more))
    status = Error(KYTESTORE_PROTOCOL_ERROR);
  if (status.ok() && !routes_.Matches(shard, epoch)) status = Error(KYTESTORE_UNAVAILABLE);
  if (!status.ok()) {
    ++failures_;
    Forget(shard);
    return status;
  }
  for (size_t i = 0; i < codes.size(); ++i) codes[i] = result.results[i].status.code;
  // A descriptor renewal is independent of whether this SDK can still
  // use the reader proof returned by the same RPC.
  if (reader) cache_->Confirm(shard, epoch, poll, result.data, sent);
  return {};
}
ExtentTicket ClientTokens::Probe(uint16_t shard, uint64_t owner, const Request& r, Reply& reply,
                                 MissingRanges* missing) {
  if (!enabled_ || (r.op != Op::PRead && r.op != Op::ReadRanges)) return {};
  auto ticket = cache_->Probe(shard, owner, r, renewal_, reply, ExtentCache::Clock::now(), missing);
  renewal_.Observe(shard, !ticket.generation);
  return ticket;
}
void ClientTokens::Edited(uint16_t shard, Op op, Edit edit, bool confirmed) {
  if (!enabled_ || edit.directory_only || !ChangesReadView(op, edit.flags)) return;
  if (confirmed && !edit.files.empty()) return cache_->Edited(shard, edit.files);
  // Participant identities are intentionally hidden from the coordinator's
  // caller. Conservatively discard all local mappings on a distributed edit.
  if (op == Op::Coordinate)
    cache_->ForgetAll();
  else
    cache_->Forget(shard);
}
void ClientTokens::Statistics(ClientStats& out) const {
  cache_->Statistics(out);
  out.token_heartbeats = heartbeats_.load();
  out.token_failures = failures_.load();
  out.token_renewal_batches = renewal_batches_.load();
}
}  // namespace neofs::sdk::internal
