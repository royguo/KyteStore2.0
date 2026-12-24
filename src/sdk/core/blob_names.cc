#include "blob_backoff.h"
#include "blob_directory.h"
#include "metaserver/arguments.h"

namespace kytestore::blob {
Status BlobDirectory::Rename(BlobId blob, std::string_view from, std::string_view to, RenameMode mode) {
  using namespace kyte::meta;
  BlobDeadline scope(BlobDeadline::Current().Capped(timeout_us_));
  OperationQuery query{{}, MutationMethod::RenameBlob, blob, Arguments::Rename(blob, from, to, mode).Hash()};
  Decision<std::monostate> decision;
  auto status = RequestWhenReady(query.operation_id, Wire::Op::Rename, blob, decision, blob, from, to, mode);
  std::monostate result;
  return Complete(std::move(status), query, decision, result);
}

Status BlobDirectory::Remove(BlobId blob, std::optional<std::string_view> name) {
  using namespace kyte::meta;
  BlobDeadline scope(BlobDeadline::Current().Capped(timeout_us_));
  OperationQuery query{
      {}, name ? MutationMethod::UnlinkBlob : MutationMethod::DeleteBlob, blob, Arguments::Removal(blob, name).Hash()};
  Decision<std::monostate> decision;
  auto s = name ? RequestWithId(query.operation_id, Wire::Op::Unlink, blob, decision, blob, *name)
                : RequestWithId(query.operation_id, Wire::Op::DeleteBlob, blob, decision, blob);
  std::monostate result;
  return Complete(std::move(s), query, decision, result);
}

Status BlobDirectory::Truncate(BlobId blob, uint64_t end, const kyte::meta::WriterProgress* writer,
                               TruncateAttempt& attempt, kyte::meta::ResizeReply<kyte::meta::AdoptedEnd>& reply,
                               Lease& retained) {
  using namespace kyte::meta;
  BlobDeadline scope(BlobDeadline::Current().Capped(timeout_us_));
  if (!writer && !attempt.guard.map_version) {
    auto s = Request(Wire::Op::GetTailCutGuard, blob, attempt.guard, blob);
    if (!s.ok()) return s;
    if (!attempt.guard.map_version) return {KYTESTORE_PROTOCOL_ERROR, "missing tail cut revision"};
  }
  OperationQuery query{attempt.id, MutationMethod::TruncateBlob, blob,
                       Arguments::Truncate(blob, end, writer, attempt.guard).Hash()};
  // Encode the TailCutAuthority variant in place to avoid copying a private writer's receipts.
  auto s = writer ? DecodeWhenReady(query.operation_id, Wire::Op::Truncate, blob, &retained, reply, blob, end,
                                    uint8_t{1}, *writer)
                  : DecodeWhenReady(query.operation_id, Wire::Op::Truncate, blob, &retained, reply, blob, end,
                                    uint8_t{0}, attempt.guard);
  attempt.id = query.operation_id;
  AdoptedEnd result;
  s = Complete(std::move(s), query, reply.decision, result);
  if (s.ok() && result.adopted_end != end)
    return {KYTESTORE_OUTCOME_UNKNOWN, "truncate decision has a different EOF", KYTESTORE_PROTOCOL_ERROR};
  return s;
}
Status BlobDirectory::Discard(BlobId blob, const std::vector<BlobRange>& ranges) {
  using namespace kyte::meta;
  BlobDeadline scope(BlobDeadline::Current().Capped(timeout_us_));
  TailCutGuard guard;
  auto s = Request(Wire::Op::GetTailCutGuard, blob, guard, blob);
  if (!s.ok()) return s;
  // Pin the revision before the first attempt. A retry must never follow a cut into newly appended bytes.
  OperationQuery query{
      {}, MutationMethod::DiscardBlob, blob, Arguments().Add(blob).Add(guard.map_version).Add(ranges).Hash()};
  Decision<AdoptedEnd> reply;
  s = RequestWhenReady(query.operation_id, Wire::Op::Discard, blob, reply, blob, guard.map_version, ranges);
  AdoptedEnd result;
  return Complete(std::move(s), query, reply, result);
}
Status BlobDirectory::FTruncate(BlobId blob, uint64_t before, uint64_t& first) {
  using namespace kyte::meta;
  BlobDeadline scope(BlobDeadline::Current().Capped(timeout_us_));
  OperationQuery query{{}, MutationMethod::FTruncateBlob, blob, Arguments().Add(blob).Add(before).Hash()};
  ResizeReply<RetainedStart> reply;
  auto s = RequestWhenReady(query.operation_id, Wire::Op::FTruncate, blob, reply, blob, before);
  RetainedStart result;
  s = Complete(std::move(s), query, reply.decision, result);
  if (s.ok()) first = result.first_valid_offset;
  return s;
}
Status BlobDirectory::Sync(const kyte::meta::WriterProgress& writer, uint64_t end, kyte::meta::OperationId& id,
                           kyte::meta::PublishedEnd& result) {
  using namespace kyte::meta;
  auto blob = writer.position.owner.blob;
  OperationQuery query{id, MutationMethod::SyncWriter, blob, Arguments().Add(writer).Add(end).Hash()};
  Decision<PublishedEnd> decision;
  auto s = RequestWhenReady(query.operation_id, Wire::Op::Sync, blob, decision, writer, end);
  id = query.operation_id;
  if (s.code == KYTESTORE_BUSY && BlobDeadline::Current().Expired())
    return {KYTESTORE_DEADLINE_EXCEEDED, "Sync decision deadline expired"};
  return Complete(std::move(s), query, decision, result);
}

bool BlobDirectory::WaitForDecision(uint64_t& backoff, uint64_t hint) {
  const auto delay = std::max(backoff, hint);
  backoff = std::min<uint64_t>(backoff * 2, 250'000);
  return WaitForBlobRetry(delay);
}

Status BlobDirectory::Await(const kyte::meta::OperationQuery& query, kyte::meta::Pending pending,
                            kyte::meta::OperationValue& result) {
  using namespace kyte::meta;
  const auto blob = *query.blob;
  uint64_t backoff = 10'000;
  uint64_t hint = pending.retry_after_us;
  while (WaitForDecision(backoff, hint)) {
    OperationState state;
    auto s = Request(Wire::Op::QueryOperation, blob, state, query);
    if (s.ok()) {
      if (auto* done = std::get_if<CompletedOperation>(&state)) {
        if (!client::IsValidCode(done->status.code) || !client::IsValidCode(done->status.cause_code))
          return {KYTESTORE_OUTCOME_UNKNOWN, "invalid metadata decision", KYTESTORE_PROTOCOL_ERROR};
        result = std::move(done->value);
        return std::move(done->status);
      }
      const auto* pending = std::get_if<Pending>(&state);
      if (!pending)
        return {KYTESTORE_OUTCOME_UNKNOWN, "accepted operation has no decision record", KYTESTORE_NOT_FOUND};
      hint = pending->retry_after_us;
    } else if (s.code != KYTESTORE_UNAVAILABLE && s.code != KYTESTORE_BUSY && s.code != KYTESTORE_IO_TIMEOUT &&
               s.code != KYTESTORE_DEADLINE_EXCEEDED) {
      return {KYTESTORE_OUTCOME_UNKNOWN, std::move(s.message), s.cause_code ? s.cause_code : s.code};
    }
  }
  return {KYTESTORE_OUTCOME_UNKNOWN, "metadata decision still pending", KYTESTORE_DEADLINE_EXCEEDED};
}
}  // namespace kytestore::blob
