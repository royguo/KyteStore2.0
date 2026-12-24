#include <openssl/sha.h>

#include "common/text.h"
#include "metaserver/arguments.h"
#include "metaserver/blob_validation.h"

namespace kyte::meta {
Arguments Arguments::Rename(BlobId id, std::string_view from, std::string_view to, RenameMode mode) {
  Arguments args;
  args.Add(id).Add(from).Add(to).Add(static_cast<uint32_t>(mode));
  return args;
}
Arguments Arguments::Truncate(BlobId id, uint64_t end, const WriterProgress* writer, TailCutGuard guard) {
  Arguments args;
  args.Add(id).Add(end).Add(writer != nullptr);
  if (writer)
    args.Add(*writer);
  else
    args.Add(guard.map_version).Add(guard.writer_epoch).Add(guard.published_end);
  return args;
}
Arguments Arguments::Removal(BlobId id, std::optional<std::string_view> name) {
  Arguments args;
  args.Add(id);
  if (name) args.Add(*name);
  return args;
}
Arguments& Arguments::Add(uint64_t value) {
  for (unsigned shift = 0; shift != 64; shift += 8) bytes_.push_back(static_cast<char>(value >> shift));
  return *this;
}
Arguments& Arguments::Add(std::string_view value) {
  Add(value.size());
  bytes_.append(value);
  return *this;
}
Arguments& Arguments::Add(const Digest& value) {
  return Add(std::string_view(reinterpret_cast<const char*>(value.data()), value.size()));
}
Arguments& Arguments::Add(const kytestore::BlobCreateOptions& o) {
  const auto ec = BlobValidation::Layout(o.replica_type, o.ec);
  return Add(kytestore::ResolveNamespaceId(o.namespace_id))
      .Add(o.blob_name)
      .Add(o.capacity_bytes)
      .Add(o.expected_blob_size_bytes)
      .Add(static_cast<uint64_t>(o.replica_type))
      .Add(BlobValidation::ResolveReplicaCount(o.replica_type, o.replica_count))
      .Add(ec.data_units)
      .Add(ec.parity_units)
      .Add(ec.stripe_size_bytes);
}
Arguments& Arguments::Add(const CommitChunkGroupRequest& r) {
  Add(r.writer).Add(r.candidate).Add(r.predecessor).Add(r.staged.index());
  if (const auto* proof = std::get_if<UawProgress>(&r.staged))
    Add(*proof);
  else {
    const auto& bindings = std::get<std::vector<uint64_t>>(r.staged);
    Add(bindings.size());
    for (auto uid : bindings) Add(uid);
  }
  return Add(r.keep_sealed_tail);
}
Arguments& Arguments::Add(BlobId id) { return Add(id.high).Add(id.low); }
Arguments& Arguments::Add(const ChunkKey& k) { return Add(k.chunk_id).Add(k.index).Add(k.placement_revision); }
Arguments& Arguments::Add(const std::optional<ChunkKey>& k) {
  Add(k.has_value());
  return k ? Add(*k) : *this;
}
Arguments& Arguments::Add(const WriterPosition& p) {
  return Add(p.owner.blob).Add(p.owner.session_id).Add(p.owner.epoch).Add(p.map_version).Add(p.sealed_prefix_end);
}
Arguments& Arguments::Add(const UawProgress& p) {
  Add(p.version)
      .Add(p.protected_length)
      .Add(p.parity_prefix)
      .Add(p.tail_digest)
      .Add(p.redo_window_start)
      .Add(p.units.size());
  for (const auto& r : p.units) {
    Add(r.group)
        .Add(r.unit.slot)
        .Add(static_cast<uint64_t>(r.unit.role))
        .Add(r.unit.ordinal)
        .Add(r.unit.unit_chunk_id)
        .Add(r.unit.target.node_id)
        .Add(r.unit.target.disk_id)
        .Add(r.unit.unique_id)
        .Add(r.writer_epoch)
        .Add(r.version)
        .Add(r.valid_end)
        .Add(r.tail_digest)
        .Add(r.durable);
  }
  return *this;
}
Arguments& Arguments::Add(const WriterProgress& p) {
  Add(p.position).Add(p.outcome_unknown).Add(p.tail.has_value());
  if (p.tail) Add(*p.tail);
  Add(p.unpublished.has_value());
  if (p.unpublished) {
    Add(p.unpublished->started).Add(p.unpublished->completed.size());
    for (const auto& group : p.unpublished->completed) Add(group);
  }
  return *this;
}
Arguments& Arguments::Add(const TailProgress& t) {
  Add(t.key).Add(t.confirmed_length).Add(t.receipts.size());
  for (const auto& r : t.receipts) {
    const auto& a = r.append;
    Add(r.slot)
        .Add(r.writer_epoch)
        .Add(r.placement_revision)
        .Add(r.request_sn)
        .Add(a.chunk_id)
        .Add(a.unique_id)
        .Add(a.expect_offset)
        .Add(a.assigned_offset)
        .Add(a.request_length)
        .Add(a.observed_eof)
        .Add(a.request_tag)
        .Add(a.rpc_expect_offset)
        .Add(a.rpc_length)
        .Add(a.server_replied)
        .Add(a.cause_code)
        .Add(kytestore::text::CStringView(a.node_id))
        .Add(kytestore::text::CStringView(a.disk_id));
  }
  Add(t.uaw.has_value());
  return t.uaw ? Add(*t.uaw) : *this;
}
Arguments& Arguments::Add(const ReplicaObservation& o) {
  const auto& i = o.info;
  Add(o.slot)
      .Add(o.creation_epoch)
      .Add(o.placement_revision)
      .Add(i.id)
      .Add(i.unique_id)
      .Add(i.length)
      .Add(i.capacity)
      .Add(i.seal_time)
      .Add(i.chunk_journal_sn)
      .Add(i.disposition.Encode())
      .Add(i.recovery_flags)
      .Add(i.preallocate)
      .Add(i.readable_end)
      .Add(i.seal_revision)
      .Add(i.final_size)
      .Add(i.target_seal_time)
      .Add(i.freeze.writer_epoch)
      .Add(i.freeze.freeze_operation_id)
      .Add(i.damage_reasons)
      .Add(i.damage_range_count);
  for (size_t n = 0; n < i.damage_range_count && n < i.damaged_pages.size(); ++n)
    Add(i.damaged_pages[n].first).Add(i.damaged_pages[n].count);
  return *this;
}
Digest Arguments::Hash() const {
  Digest hash{};
  SHA256(reinterpret_cast<const unsigned char*>(bytes_.data()), bytes_.size(), hash.data());
  return hash;
}
}  // namespace kyte::meta
