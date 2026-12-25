#include "sdk/lease/client_tokens.h"

#include "components/peer_call.h"

namespace neofs::sdk::internal {
Status ClientTokens::CloseReaders(uint16_t shard, std::span<const OpenToken> handles) {
  uint64_t owner = 0, epoch = 0;
  auto s = routes_.Owner(shard, owner, &epoch);
  if (!s.ok()) return s;
  auto send = [&](const Request& r, Reply& reply) {
    auto wire = EncodeForShard(shard, r);
    BindGrant(wire, epoch);
    kytestore::PeerResponse response;
    auto status = components::PeerCall(peer_, owner, wire, response);
    if (!status.ok()) return status;
    if (!routes_.Matches(shard, epoch)) return Error(KYTESTORE_UNAVAILABLE);
    status = DecodeReply(response.View(), reply, r.batch.size());
    if (status.ok() &&
        (reply.results.size() != r.batch.size() || !reply.entries.empty() || !reply.data.empty() || reply.more))
      return Error(KYTESTORE_PROTOCOL_ERROR);
    return status;
  };
  if (handles.size() > 1) {
    Request request{Op::CloseFile, handles.front().inode};
    request.direct = true;
    request.batch.reserve(handles.size());
    for (auto h : handles) request.batch.emplace_back(EncodeHandle(h));
    Reply reply;
    s = send(request, reply);
    if (s.ok()) {
      for (const auto& item : reply.results) {
        if (item.entry.inode || !item.data.empty()) return Error(KYTESTORE_PROTOCOL_ERROR);
        if (!item.status.ok() && item.status.code != KYTESTORE_CLOSED) return item.status;
      }
      return {};
    }
    // Older NMs reject a batch in Validate, before changing any lease.
    // Never split an ambiguous result into individual retries.
    if (s.code != KYTESTORE_INVALID_ARGUMENT && s.code != KYTESTORE_UNSUPPORTED) return s;
  }
  for (auto h : handles) {
    Request request{Op::CloseFile, h.inode, "_"};
    request.direct = true;
    request.token = h.token;
    Reply reply;
    s = send(request, reply);
    if (!s.ok() && s.code != KYTESTORE_CLOSED) return s;
  }
  return {};
}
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
