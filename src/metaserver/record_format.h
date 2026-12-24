#pragma once
#include <algorithm>
#include <type_traits>

#include "common/crc32c.h"
#include "common/memory/instance_budget.h"
#include "metaserver/blob_validation.h"
#include "metaserver/store.h"

namespace kyte::meta {
// Control messages and persisted metadata share the same explicit field definitions. Variant alternatives and
// table numbers are persistent tags. No native objects, padding, pointers or host-endian integers enter an InnoDB
// record.
class RecordFormat {
 public:
  static constexpr uint8_t kVersion = 23;              // Data routes contain both TCP and RDMA ports.
  static constexpr size_t kMaxBytes = (1U << 24) - 1;  // MEDIUMBLOB
  [[noreturn]] static void Invalid() { throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid MS metadata record"}}; }
  [[noreturn]] static void TooLarge() {
    throw StoreFailure{{KYTESTORE_METADATA_LIMIT_EXCEEDED, "MS metadata record exceeds MEDIUMBLOB capacity"}};
  }
  template <class Archive, class T>
  static void Fields(Archive& io, T& v) {
    using U = std::remove_cv_t<T>;
    if constexpr (std::is_same_v<U, std::monostate> || std::is_same_v<U, OperationNotRecorded>)
      return;
    else if constexpr (std::is_same_v<U, CleanupWork>)
      io(v.final_seal, v.seal_revision, v.creation_tag);
    else if constexpr (std::is_same_v<U, DeleteWork>)
      io(v.creation_tag);
    else if constexpr (std::is_same_v<U, StoreKey>)
      io(v.table, v.owner, v.index, v.name);
    else if constexpr (std::is_same_v<U, LeaseRenewalRecord>) {
      io(v.fence, v.heartbeat.high, v.heartbeat.low, v.ttl_ms, v.head);
      if (!v.fence || !v.heartbeat.high || !v.heartbeat.low || !v.ttl_ms || v.ttl_ms > KYTESTORE_LEASE_MAX_TTL_MS)
        Invalid();
    } else if constexpr (std::is_same_v<U, LeaseHeadRecord>) {
      io(v.parent, v.fence, v.head);
      if (!v.fence || !BlobValidation::ValidName({v.parent.data(), v.parent.size()})) Invalid();
    } else if constexpr (std::is_same_v<U, kytestore_lease_state_t>)
      io(v.owner, v.fence, v.expires_us, v.head);
    else if constexpr (std::is_same_v<U, kytestore_lease_renewal_result_t>)
      io(v.code, v.state);
    else if constexpr (std::is_same_v<U, kytestore::BlobNamespace>) {
      io(v.id, v.name, v.description, v.soft_deleted);
      if (!v.id || !BlobValidation::ValidNamespaceName(v.name) ||
          !BlobValidation::ValidNamespaceDescription(v.description))
        Invalid();
    } else if constexpr (std::is_same_v<U, kytestore::NamespacePage>)
      io(v.entries, v.has_more);
    else if constexpr (std::is_same_v<U, NamespaceUsagePage>)
      io(v.usage.logical_bytes, v.usage.physical_bytes, v.next);
    else if constexpr (std::is_same_v<U, OfflineScanRecord>)
      io(v.generation, v.after, v.blob, v.disk_batch, v.writers, v.ceiling, v.ceiling_blob, v.due_us);
    else if constexpr (std::is_same_v<U, CreationKeyRecord>)
      io(v.bytes);
    else if constexpr (std::is_same_v<U, DiskInventoryRecord>) {
      io(v.session, v.generation, v.lease_until, v.next_due, v.started, v.completed, v.cursor.incarnation,
         v.cursor.position, v.cursor.ceiling);
      if (!v.session || !v.generation || !v.cursor.Valid()) Invalid();
    } else if constexpr (std::is_same_v<U, GcStateRecord>)
      io(v.worker, v.generation, v.expires_us);
    else if constexpr (std::is_same_v<U, SessionRecord>)
      io(v.expires, v.renew_sn, v.closed);
    else if constexpr (std::is_same_v<U, OperationRecord>)
      io(v.method, v.arguments, v.state);
    else if constexpr (std::is_same_v<U, BlobRecord>) {
      io(v.state, v.owner, v.epoch, v.next_index, v.active, v.prepared, v.deleted, v.recovering, v.pending,
         v.requested_end, v.last_frozen_group, v.private_writer, v.grants, v.staged, v.expected_blob_size_bytes,
         v.staged_end, v.reserved_chunk_ids.last, v.reserved_chunk_ids.remaining);
      if (v.reserved_chunk_ids.remaining > v.reserved_chunk_ids.last ||
          (!v.private_writer && v.reserved_chunk_ids.remaining) ||
          v.expected_blob_size_bytes > v.state.capacity_bytes || v.staged > v.grants.size() ||
          (v.staged ? v.staged_end <= v.state.sealed_prefix_end || v.staged_end > v.state.CapacityEnd()
                    : v.staged_end != 0))
        Invalid();
    } else if constexpr (std::is_same_v<U, GroupRecord>) {
      io(v.blob, v.state, v.chunk, v.confirmed, v.last_request_sn, v.last_decision_revision, v.source_revision,
         v.durable, v.freeze_operation_id, v.previous_redo_end, v.fence_tasks, v.fences, v.observations,
         v.installation_watches, v.repair_revisions, v.delete_revisions, v.creation_tag, v.isolated_slots,
         v.binding_revision, v.incidents, v.verify_task, v.seal_digest, v.verified_tail, v.staged_progress);
      if (v.staged_progress && (v.state != GroupState::Active || v.staged_progress->key != v.chunk.plan.key ||
                                v.staged_progress->confirmed_length <= v.confirmed))
        Invalid();
      if (!v.ValidDecisionRevisions()) Invalid();
    } else if constexpr (std::is_same_v<U, SlotIncident>)
      io(v.slot, v.task_id, v.first_failed_us, v.spare, v.authority, v.failed_spare_node, v.avoid_until_us);
    else if constexpr (std::is_same_v<U, CheckChunkWork>)
      io(v.writer_epoch, v.consider_spare);
    else if constexpr (std::is_same_v<U, InstallWork>)
      io(v.authority, v.writer_epoch);
    else if constexpr (std::is_same_v<U, TaskRecord>) {
      io(v.work, v.expires, v.state, v.failures, v.last_error, v.target_failed_since_us, v.claim_owner);
      if (!v.ValidState()) Invalid();
    } else if constexpr (std::is_same_v<U, DiskRecord>)
      io(v.session, v.report_sn, v.report_digest);
    else if constexpr (std::is_same_v<U, Status>)
      io(v.code, v.message, v.cause_code);
    else if constexpr (std::is_same_v<U, kytestore::EcLayout>)
      io(v.data_units, v.parity_units, v.stripe_size_bytes);
    else if constexpr (std::is_same_v<U, ChunkRange>)
      io(v.offset, v.length, v.min_map_version, v.cursor);
    else if constexpr (std::is_same_v<U, WriterPosition>)
      io(v.owner, v.map_version, v.sealed_prefix_end);
    else if constexpr (std::is_same_v<U, kytestore_append_info_t>)
      io(v.chunk_id, v.expect_offset, v.request_length, v.assigned_offset, v.observed_eof, v.unique_id, v.request_tag,
         v.rpc_expect_offset, v.rpc_length, v.server_replied, v.cause_code, v.node_id, v.disk_id);
    else if constexpr (std::is_same_v<U, SlotReceipt>)
      io(v.append, v.writer_epoch, v.placement_revision, v.request_sn, v.slot);
    else if constexpr (std::is_same_v<U, TailProgress>)
      io(v.key, v.confirmed_length, v.receipts, v.uaw);
    else if constexpr (std::is_same_v<U, WriterProgress>)
      io(v.position, v.tail, v.outcome_unknown, v.unpublished);
    else if constexpr (std::is_same_v<U, PrivateProgress>)
      io(v.started, v.completed);
    else if constexpr (std::is_same_v<U, PrepareChunkGroupRequest>)
      io(v.position, v.predecessor, v.replace_candidate, v.failed_create_slots, v.private_grant);
    else if constexpr (std::is_same_v<U, CommitChunkGroupRequest>)
      io(v.writer, v.candidate, v.predecessor, v.staged, v.keep_sealed_tail);
    else if constexpr (std::is_same_v<U, BlobId>)
      io(v.high, v.low);
    else if constexpr (std::is_same_v<U, SessionLease>)
      io(v.cluster_id, v.session_id, v.accepted_renew_sn, v.remaining_lease_us);
    else if constexpr (std::is_same_v<U, Writer>)
      io(v.blob, v.session_id, v.epoch);
    else if constexpr (std::is_same_v<U, ChunkKey>)
      io(v.chunk_id, v.index, v.placement_revision);
    else if constexpr (std::is_same_v<U, kytestore::ChunkServerTarget>)
      io(v.node_id, v.disk_id);
    else if constexpr (std::is_same_v<U, ReplicaSlot>)
      io(v.slot, v.target, v.unique_id, v.role, v.ordinal, v.unit_chunk_id, v.endpoint.ip, v.endpoint.port,
         v.endpoint.rdma_port);
    else if constexpr (std::is_same_v<U, ChunkPlan>)
      io(v.key, v.writer_epoch, v.blob_start, v.capacity_bytes, v.replica_type, v.replicas, v.packet_bytes,
         v.layout_version, v.unit_capacity_bytes, v.redo_capacity_bytes, v.ec, v.replica_count);
    else if constexpr (std::is_same_v<U, UnitReceipt>)
      io(v.group, v.unit, v.writer_epoch, v.version, v.valid_end, v.tail_digest, v.durable);
    else if constexpr (std::is_same_v<U, UawProgress>)
      io(v.version, v.protected_length, v.parity_prefix, v.tail_digest, v.units, v.redo_window_start);
    else if constexpr (std::is_same_v<U, BlobRange>)
      io(v.offset, v.length);
    else if constexpr (std::is_same_v<U, DiscardedPages>)
      io(v.first, v.count);
    else if constexpr (std::is_same_v<U, TrimProgress>)
      io(v.task, v.issued);
    else if constexpr (std::is_same_v<U, TrimDecision>)
      io(v.revision, v.ranges);
    else if constexpr (std::is_same_v<U, SealedChunk>) {
      // Chunk lengths are bounded well below 2^63. Mark only extended records so ordinary Groups
      // keep the original durable encoding. Older decoders cannot accept this as a valid mapping.
      constexpr uint64_t extended = UINT64_C(1) << 63;
      if (v.mapped_length & extended) Invalid();
      uint64_t mapped = v.mapped_length | (v.discarded.empty() ? 0 : extended);
      io(v.plan, mapped, v.seal_length, v.seal_revision, v.seal_time, v.trim, v.uaw, v.eligible_slots);
      if constexpr (!std::is_const_v<T>) v.mapped_length = mapped & ~extended;
      if (mapped & extended) {
        io(v.discarded);
        if (v.discarded.empty() || v.discarded.size() > SealedChunk::kMaxRanges ||
            v.plan.replica_type != ReplicaType::Replica || !v.mapped_length || v.mapped_length > v.seal_length)
          Invalid();
        uint64_t end = 0;
        for (auto r : v.discarded) {
          if (!r.length || (end && r.offset <= end) || r.offset >= v.seal_length || r.length > v.seal_length - r.offset)
            Invalid();
          end = r.offset + r.length;
        }
      }
    } else if constexpr (std::is_same_v<U, OpenTail>)
      io(v.plan, v.checkin_length, v.uaw, v.eligible_slots);
    else if constexpr (std::is_same_v<U, BlobState>)
      io(v.blob, v.capacity_bytes, v.first_valid_offset, v.sealed_prefix_end, v.map_version, v.replica_type,
         v.link_count, v.open_tail, v.published_end, v.ec, v.replica_count);
    else if constexpr (std::is_same_v<U, MapCursor>)
      io(v.blob, v.map_version, v.next_offset);
    else if constexpr (std::is_same_v<U, ReadMapStamp>)
      io(v.blob, v.first, v.eof, v.map_version);
    else if constexpr (std::is_same_v<U, ReadMapInfo>)
      io(v.blob, v.capacity, v.first, v.eof, v.map_version, v.replica_type, v.ec, v.replica_count);
    else if constexpr (std::is_same_v<U, ReadGroup>)
      io(v.start, v.group_id, v.eligible_slots);
    else if constexpr (std::is_same_v<U, ReadTail>)
      io(v.group_index, v.placement, v.epoch, v.version, v.parity_prefix, v.protected_end, v.redo_start, v.redo_end,
         v.digest);
    else if constexpr (std::is_same_v<U, ReadTarget>)
      io(v.target, v.endpoint.ip, v.endpoint.port, v.endpoint.rdma_port);
    else if constexpr (std::is_same_v<U, ReadMapBlock>)
      io(v.groups, v.targets, v.chunk_ids, v.target_indices, v.unique_ids, v.tails, v.discarded);
    else if constexpr (std::is_same_v<U, ReadView>)
      io(v.state, v.chunks, v.next);
    else if constexpr (std::is_same_v<U, RepairView>)
      io(v.chunk, v.sources, v.revisions, v.unchanged, v.install_missing);
    else if constexpr (std::is_same_v<U, ReplicaRevisions>)
      io(v.cluster_id, v.group_id, v.seal, v.placement, v.trim, v.sources);
    else if constexpr (std::is_same_v<U, RepairSource>)
      io(v.chunk_id, v.replica);
    else if constexpr (std::is_same_v<U, PreparedChunkGroup>)
      io(v.plan, v.predecessor, v.creation_tag);
    else if constexpr (std::is_same_v<U, WriteView>)
      io(v.owner, v.append_offset, v.view, v.candidate, v.grant);
    else if constexpr (std::is_same_v<U, GroupGrant>)
      io(v.groups);
    else if constexpr (std::is_same_v<U, TailCutGuard>)
      io(v.map_version, v.writer_epoch, v.published_end);
    else if constexpr (std::is_same_v<U, AdoptedEnd>)
      io(v.adopted_end, v.map_version);
    else if constexpr (std::is_same_v<U, GroupSealNotice>)
      io(v.group_id, v.first_task, v.revision, v.time);
    else if constexpr (std::is_same_v<U, ResizeReply<AdoptedEnd>> || std::is_same_v<U, ResizeReply<RetainedStart>>)
      io(v.decision, v.seals);
    else if constexpr (std::is_same_v<U, WriterCloseReply>)
      io(v.decision, v.seals);
    else if constexpr (std::is_same_v<U, PublishedEnd>)
      io(v.published_end, v.map_version);
    else if constexpr (std::is_same_v<U, RetainedStart>)
      io(v.first_valid_offset, v.map_version);
    else if constexpr (std::is_same_v<U, CommittedChunkGroup>)
      io(v.active, v.old_adopted_end, v.append_offset, v.map_version);
    else if constexpr (std::is_same_v<U, Pending>)
      io(v.retry_after_us);
    else if constexpr (std::is_same_v<U, CompletedOperation>)
      io(v.status, v.value);
    else if constexpr (std::is_same_v<U, OperationQuery>)
      io(v.operation_id.high, v.operation_id.low, v.method, v.blob, v.arguments_digest);
    else if constexpr (std::is_same_v<U, kytestore::BlobBinding>)
      io(v.name, v.id);
    else if constexpr (std::is_same_v<U, kytestore::BlobListPage>)
      io(v.entries, v.has_more);
    else if constexpr (std::is_same_v<U, kytestore::BlobNamePage>)
      io(v.names, v.has_more);
    else if constexpr (std::is_same_v<U, ReplicaObservation>)
      io(v.creation_epoch, v.placement_revision, v.slot, v.info);
    else if constexpr (std::is_same_v<U, kytestore::client::ChunkInfo>)
      io(v.id, v.length, v.capacity, v.seal_time, v.chunk_journal_sn, v.disposition, v.recovery_flags, v.preallocate,
         v.readable_end, v.seal_revision, v.final_size, v.target_seal_time, v.unique_id, v.damage_reasons,
         v.damage_range_count, v.damaged_pages, v.freeze);
    else if constexpr (std::is_same_v<U, kytestore_page_range_t>)
      io(v.first, v.count);
    else if constexpr (std::is_same_v<U, kytestore::ChunkDisposition>)
      io(v.phase, v.health);
    else if constexpr (std::is_same_v<U, kytestore::client::ReplicaDescriptor>)
      io(v.unique_id, v.length, v.seal_time, v.disposition, v.options, v.readable_end, v.seal_revision);
    else if constexpr (std::is_same_v<U, kytestore::client::ChunkCreateProfile>)
      io(v.capacity, v.preallocate, v.replica_type, v.ec_shard_index);
    else if constexpr (std::is_same_v<U, ChunkCheckHint>)
      io(v.blob, v.group_id, v.slot, v.target, v.unit_id, v.unique_id, v.read_end);
    else if constexpr (std::is_same_v<U, ReplicaWorkTarget>)
      io(v.chunk, v.replica);
    else if constexpr (std::is_same_v<U, kytestore::ChunkFreezeToken>)
      io(v.writer_epoch, v.freeze_operation_id);
    else if constexpr (std::is_same_v<U, FenceWork>)
      io(v.writer_epoch, v.freeze_operation_id, v.layout, v.redo_end, v.digest_from, v.creation_tag);
    else if constexpr (std::is_same_v<U, FrozenRedo>)
      io(v.stripe_begin, v.version, v.window_start, v.previous_end, v.visible, v.digest);
    else if constexpr (std::is_same_v<U, FenceRequest>)
      io(v.target, v.writer);
    else if constexpr (std::is_same_v<U, FenceReceipt>)
      io(v.fence, v.fence_revision, v.stable, v.content_digest, v.redo, v.absent);
    else if constexpr (std::is_same_v<U, FrozenRange>)
      io(v.begin, v.digest);
    else if constexpr (std::is_same_v<U, VerifyTailWork>)
      io(v.plan, v.cut, v.sources);
    else if constexpr (std::is_same_v<U, VerifiedTail>)
      io(v.matching, v.hashes);
    else if constexpr (std::is_same_v<U, SealWork>)
      io(v.seal_length, v.seal_time, v.freeze, v.admit, v.proof, v.redo, v.layout, v.creation_tag);
    else if constexpr (std::is_same_v<U, RepairWork>)
      io(v.request, v.writer_epoch, v.observe_installation);
    else if constexpr (std::is_same_v<U, kytestore::client::ChunkRepairRequest>)
      io(v.chunk_id, v.kind, v.first_page, v.page_count, v.timeout_us);
    else if constexpr (std::is_same_v<U, WorkTicket>)
      io(v.task_id, v.claim_generation, v.decision_revision);
    else if constexpr (std::is_same_v<U, ReplicaWork>)
      io(v.ticket, v.blob, v.target, v.action);
    else
      static_assert(sizeof(T) == 0, "MS record type requires an explicit persisted field list");
  }
  static void Ordered(std::string& out, uint64_t value) {
    for (int shift = 56; shift >= 0; shift -= 8) out.push_back(static_cast<char>(value >> shift));
  }
  static uint32_t Checksum(uint64_t cluster_id, std::string_view key, std::string_view payload) {
    char prefix[8];
    for (unsigned i = 0; i < 8; ++i) prefix[i] = static_cast<char>(cluster_id >> (8 * i));
    using namespace kyte::v2::local;
    return ExtendCrc32c(ExtendCrc32c(Crc32c({prefix, sizeof(prefix)}), key), payload);
  }
  static size_t RowType(Table table) {
    switch (table) {
      case Table::Session:
        return 1;
      case Table::Blob:
        return 2;
      case Table::Group:
        return 3;
      case Table::Operation:
        return 4;
      case Table::Work:
        return 5;
      case Table::Disk:
        return 6;
      case Table::Inventory:
        return 8;
      case Table::LeaseHead:
        return 13;
      case Table::TrimProgress:
        return 15;
      case Table::LeaseRenewal:
        return 14;
      case Table::NamedLease:
        return 12;
      case Table::Namespace:
        return 11;
      case Table::OfflineScan:
        return 10;
      case Table::CreationKey:
        return 9;
      case Table::GcState:
        return 7;
      default:
        return 0;
    }
  }
};

class RowWriter {
 public:
  std::string data;
  template <class... T>
  void operator()(const T&... values) {
    (Write(values), ...);
  }

 private:
  void Write(const kytestore_lease_renewal_t& item) {
    (*this)(std::string_view(item.resource.data, item.resource.size), item.owner, item.fence);
  }
  void Write(const GroupGrant& grant) {
    if (!grant.WithinLimits()) RecordFormat::Invalid();
    const auto start = data.size();
    Write(grant.groups);
    if (data.size() - start > GroupGrant::kMaxEncodedBytes) RecordFormat::TooLarge();
  }
  void Bytes(std::string_view bytes) {
    if (bytes.size() > RecordFormat::kMaxBytes - data.size()) RecordFormat::TooLarge();
    data.append(bytes);
  }
  void Count(size_t size) {
    if (size > RecordFormat::kMaxBytes) RecordFormat::TooLarge();
    Write(static_cast<uint32_t>(size));
  }
  template <class T>
  void Write(const T& value) {
    if constexpr (std::is_integral_v<T>) {
      uint64_t n = static_cast<uint64_t>(value);
      char bytes[sizeof(T)];
      for (auto& b : bytes) {
        b = static_cast<char>(n);
        n >>= 8;
      }
      Bytes({bytes, sizeof(bytes)});
    } else if constexpr (std::is_enum_v<T>)
      Write(static_cast<uint32_t>(value));
    else
      RecordFormat::Fields(*this, value);
  }
  template <size_t N>
  void Write(const char (&s)[N]) {
    Bytes({s, N});
  }
  void Write(std::string_view s) {
    Count(s.size());
    Bytes(s);
  }
  void Write(const std::string& s) { Write(std::string_view(s)); }
  template <class T>
  void Write(const std::optional<T>& v) {
    Write(v.has_value());
    if (v) Write(*v);
  }
  template <class... T>
  void Write(const std::variant<T...>& v) {
    Write(static_cast<uint8_t>(v.index()));
    std::visit([this](const auto& x) { Write(x); }, v);
  }
  template <class T>
  void Write(const std::vector<T>& v) {
    Count(v.size());
    for (const auto& x : v) Write(x);
  }
  void Write(const std::vector<bool>& v) {
    Count(v.size());
    for (bool x : v) Write(x);
  }
  template <class T, size_t N>
  void Write(const std::array<T, N>& v) {
    if constexpr (std::is_same_v<T, uint8_t>)
      Bytes({reinterpret_cast<const char*>(v.data()), N});
    else
      for (const auto& x : v) Write(x);
  }
};

class RowReader {
 public:
  explicit RowReader(std::string_view input, kytestore::memory::InstanceBudget::Lease* memory = nullptr)
      : bytes(input), memory_(memory) {}
  std::string_view bytes;
  template <class... T>
  void operator()(T&... values) {
    (Read(values), ...);
  }

 private:
  kytestore::memory::InstanceBudget::Lease* memory_;
  void Charge(size_t bytes) {
    if (memory_ && bytes) memory_->Grow(bytes + 32);
  }
  std::string_view Take(size_t n) {
    if (n > bytes.size()) RecordFormat::Invalid();
    auto result = bytes.substr(0, n);
    bytes.remove_prefix(n);
    return result;
  }
  template <class T>
  void Read(T& value) {
    if constexpr (std::is_integral_v<T>) {
      auto field = Take(sizeof(T));
      uint64_t n = 0;
      for (size_t i = 0; i < field.size(); ++i) n |= uint64_t(static_cast<uint8_t>(field[i])) << (8 * i);
      if constexpr (std::is_same_v<T, bool>) {
        if (n > 1) RecordFormat::Invalid();
      }
      value = static_cast<T>(n);
    } else if constexpr (std::is_enum_v<T>) {
      uint32_t n;
      Read(n);
      value = static_cast<T>(n);
    } else
      RecordFormat::Fields(*this, value);
  }
  template <size_t N>
  void Read(char (&s)[N]) {
    auto data = Take(N);
    std::copy(data.begin(), data.end(), s);
  }
  void Read(std::string_view& s) {
    uint32_t n;
    Read(n);
    s = Take(n);
  }
  void Read(std::string& s) {
    std::string_view data;
    Read(data);
    if (data.size() > s.capacity()) Charge(data.size() + 1);
    s = data;
  }
  void Read(kytestore::BlobNamespace& entry) {
    std::string_view name, description;
    (*this)(entry.id, name, description, entry.soft_deleted);
    if (!entry.id || !BlobValidation::ValidNamespaceName(name) ||
        !BlobValidation::ValidNamespaceDescription(description))
      RecordFormat::Invalid();
    Charge(name.size() + description.size() + 2);
    entry.name = name;
    entry.description = description;
  }
  void Read(kytestore::NamespacePage& page) {
    uint32_t count;
    Read(count);
    if (count > KYTESTORE_NAMESPACE_PAGE_MAX) RecordFormat::Invalid();
    Charge(size_t(count) * sizeof(kytestore::BlobNamespace));
    page.entries.resize(count);
    uint16_t previous = 0;
    for (auto& entry : page.entries) {
      Read(entry);
      if (entry.id <= previous) RecordFormat::Invalid();
      previous = entry.id;
    }
    Read(page.has_more);
    if (!count && page.has_more) RecordFormat::Invalid();
  }
  void Read(kytestore::BlobListPage& page) {
    uint32_t count;
    Read(count);
    if (count > KYTESTORE_BLOB_NAME_PAGE_MAX) RecordFormat::Invalid();
    Charge(size_t(count) * sizeof(kytestore::BlobBinding));
    page.entries.reserve(count);
    for (uint32_t i = 0; i < count; ++i) {
      std::string_view name;
      BlobId id{};
      (*this)(name, id);
      if (!BlobValidation::ValidName({name.data(), name.size()}) || !BlobValidation::ValidId(id) ||
          (i && name <= page.entries.back().name))
        RecordFormat::Invalid();
      Charge(name.size() + 1);
      page.entries.push_back({std::string(name), id});
    }
    Read(page.has_more);
  }
  void Read(kytestore::BlobNamePage& page) {
    uint32_t count;
    Read(count);
    if (count > KYTESTORE_BLOB_NAME_PAGE_MAX) RecordFormat::Invalid();
    Charge(size_t(count) * sizeof(std::string));
    page.names.reserve(count);
    for (uint32_t i = 0; i < count; ++i) {
      std::string_view name;
      Read(name);
      if (!BlobValidation::ValidName({name.data(), name.size()}) || (i && name <= page.names.back()))
        RecordFormat::Invalid();
      Charge(name.size() + 1);
      page.names.emplace_back(name);
    }
    Read(page.has_more);
  }
  template <class T>
  void Read(std::optional<T>& v) {
    bool present;
    Read(present);
    if (present)
      Read(v.emplace());
    else
      v.reset();
  }
  template <size_t I = 0, class... T>
  void Alternative(uint8_t tag, std::variant<T...>& v) {
    if constexpr (I == sizeof...(T))
      RecordFormat::Invalid();
    else if (I == tag)
      Read(v.template emplace<I>());
    else
      Alternative<I + 1>(tag, v);
  }
  template <class... T>
  void Read(std::variant<T...>& v) {
    uint8_t tag;
    Read(tag);
    Alternative(tag, v);
  }
  template <class T>
  void Read(std::vector<T>& v) {
    uint32_t count;
    Read(count);
    // Every vector element in version 1 occupies at least one byte.
    if (count > bytes.size()) RecordFormat::Invalid();
    for (uint32_t i = 0; i < count; ++i) {
      T item{};
      Read(item);
      if (memory_ && v.size() == v.capacity()) {
        const auto capacity = std::min<size_t>(count, v.empty() ? 1 : 2 * v.size());
        Charge(capacity * sizeof(T));
        v.reserve(capacity);
      }
      v.push_back(std::move(item));
    }
  }
  // Bound every allocation in a routing block before trusting its wire count.
  template <class T>
  void ReadBounded(std::vector<T>& v, size_t limit) {
    uint32_t n;
    Read(n);
    if (n > limit || n > bytes.size()) RecordFormat::Invalid();
    Charge(size_t(n) * sizeof(T));
    v.resize(n);
    for (auto& item : v) Read(item);
  }
  void Read(kytestore_lease_renewal_t& item) {
    std::string_view name;
    (*this)(name, item.owner, item.fence);
    item.resource = {name.data(), name.size()};
  }
  void Read(std::vector<kytestore_lease_renewal_t>& requests) {
    ReadBounded(requests, KYTESTORE_LEASE_RENEW_BATCH_MAX);
  }
  void Read(std::vector<kytestore_lease_renewal_result_t>& results) {
    ReadBounded(results, KYTESTORE_LEASE_RENEW_BATCH_MAX);
  }
  void Read(std::vector<BlobRange>& ranges) { ReadBounded(ranges, SealedChunk::kMaxRanges); }
  void Read(std::vector<ReplicaSlot>& slots) { ReadBounded(slots, ReadMapInfo::kMaxSlots); }
  void Read(GroupGrant& v) {
    const auto prefix = bytes.substr(0, GroupGrant::kMaxEncodedBytes);
    RowReader grant(prefix, memory_);
    grant.ReadBounded(v.groups, GroupGrant::kMaxWindow);
    if (!v.WithinLimits()) RecordFormat::Invalid();
    bytes.remove_prefix(prefix.size() - grant.bytes.size());
  }
  void Read(PrivateProgress& v) {
    Read(v.started);
    if (v.started > GroupGrant::kMaxWindow) RecordFormat::Invalid();
    ReadBounded(v.completed, v.started);
  }
  void Read(ReadMapBlock& v) {
    ReadBounded(v.groups, ReadMapBlock::kMaxGroups);
    const size_t limit = v.groups.size() * ReadMapInfo::kMaxSlots;
    ReadBounded(v.targets, limit);
    ReadBounded(v.chunk_ids, limit);
    ReadBounded(v.target_indices, v.chunk_ids.size());
    ReadBounded(v.unique_ids, v.chunk_ids.size());
    ReadBounded(v.tails, v.groups.size());
    ReadBounded(v.discarded, v.groups.size() * SealedChunk::kMaxRanges);
  }
  template <class T, size_t N>
  void Read(std::array<T, N>& v) {
    if constexpr (std::is_same_v<T, uint8_t>) {
      auto field = Take(N);
      std::copy(field.begin(), field.end(), v.begin());
    } else
      for (auto& x : v) Read(x);
  }
};

}  // namespace kyte::meta
