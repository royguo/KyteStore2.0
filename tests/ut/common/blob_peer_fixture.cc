#include "blob_peer_fixture.h"

#include <cassert>
#include <stdexcept>
#include <thread>

#include "metaserver/arguments.h"
#include "metaserver/blob_validation.h"
#include "protocol/chunk_rpc.h"
#include "protocol/coordinator_rpc.h"
#include "protocol/meta_catalog.h"
#include "protocol/multi_read_chunk.h"
#include "sdk/runtime/blob_io_plan.h"

namespace kytestore::tests::blob_peer {
using Catalog = kyte::protocol::MetaCatalogWire;
using MapWire = kyte::protocol::MetaIoWire;
using Coordinator = kyte::coordinator::CoordinatorWire;
using Socket = kyte::protocol::ControlSocket;

BlobPeers::BlobPeers(Fault fault, std::string data, Acknowledge acknowledge, std::optional<CodedImage> image,
                     std::optional<PrivateGroups> groups, uint16_t namespace_id)
    : blob_id_{kId.high, (uint64_t{namespace_id} << KYTESTORE_BLOB_SEQUENCE_BITS) | (kId.low & kMaxBlobSequence)},
      acknowledge_(std::move(acknowledge)),
      image_(std::move(image)),
      groups_(std::move(groups)),
      fault_(fault),
      data_(std::move(data)),
      append_calls_(image_ ? image_->units.size() : (fault == Fault::SparseTwoStalls ? 3 : 2)),
      disks_(append_calls_.size()) {
  if (groups_ && (!groups_->group_bytes || data_.empty())) throw std::invalid_argument("invalid private group image");
  // Disk() retains one blocking listener worker per persistent connection.
  // Multi-group reads may fill every budgeted lane before returning the first one.
  // A smaller listener would block a new bind behind an already connected idle stream.
  const unsigned workers = image_ ? 2 : (groups_ ? blob::BlobIoPlan::kMaxAutomaticLanes : 4);
  for (size_t i = 0; i < disks_.size(); ++i) {
    if (!disks_[i].Start("127.0.0.1", 0, workers, [this, i](int fd, unsigned) { Disk(fd, i); }).ok())
      throw std::runtime_error("start mock disk");
  }
  if (!meta_.Start("127.0.0.1", 0, 1, [this](int fd, unsigned) { Meta(fd); }).ok() ||
      !coordinator_.Start("127.0.0.1", 0, 1, [this](int fd, unsigned) { Discover(fd); }).ok())
    throw std::runtime_error("start mock metadata peer");
}
ChunkServerTarget BlobPeers::Target(size_t i) const {
  if (i < 2) return {std::string(32, static_cast<char>('a' + i)), std::string(32, static_cast<char>('0' + i))};
  // Use the decimal slot as a suffix so all node and disk IDs remain valid hex even past slot five.
  const auto suffix = std::to_string(i);
  return {std::string(32 - suffix.size(), 'a') + suffix, std::string(32 - suffix.size(), 'd') + suffix};
}

void BlobPeers::Discover(int fd) {
  Deadline deadline(1'000'000);
  Coordinator::Frame frame;
  Coordinator::Request request;
  if (!Socket::Transfer(fd, frame, false, deadline) || !Coordinator::Decode(frame, request).ok()) return;
  ++coordinator_requests_;
  if (request.op == Coordinator::Request::List) {
    Coordinator::Reply reply{};
    reply.cluster_id = kId.high;
    std::vector<Coordinator::Frame> records;
    {
      std::lock_guard lock(routes_mutex_);
      for (const auto& disk : listing_) {
        if (disk.disk_id > request.page.after_disk_id && records.size() < request.page.limit)
          Coordinator::Encode(disk, records.emplace_back());
      }
    }
    reply.count = records.size();
    Coordinator::Encode(reply, frame);
    if (Socket::Transfer(fd, frame, true, deadline) && !records.empty())
      Socket::Transfer(fd, Coordinator::PageBytes(records), true, deadline);
    return;
  }
  if (request.op == Coordinator::Request::Resolve) {
    for (size_t i = 0; i < disks_.size(); ++i) {
      const auto target = Target(i);
      if (request.report.node_id != target.node_id || request.report.disk_ids[0] != target.disk_id) continue;
      Coordinator::Reply reply{};
      reply.cluster_id = kId.high;
      reply.heartbeat.session = 1;
      reply.endpoint = {"127.0.0.1", disks_[i].port()};
      if (fault_ == Fault::MissingDiskRoute && i == 0) {
        ++hits_;
        reply.heartbeat.status = {kyte::coordinator::Code::kNotFound, "missing disk route"};
      }
      Coordinator::Encode(reply, frame);
      Socket::Transfer(fd, frame, true, deadline);
      break;
    }
    return;
  }
  if (request.op != Coordinator::Request::Discover) return;
  if (enabled_ && fault_ == Fault::Discovery) {
    ++hits_;
    return;
  }
  Coordinator::Reply reply{};
  reply.count = 1;
  reply.cluster_id = kId.high;
  Coordinator::Encode(reply, frame);
  if (!Socket::Transfer(fd, frame, true, deadline)) return;
  Coordinator::Encode(ChunkServerEndpoint{"127.0.0.1", meta_.port()}, frame);
  Socket::Transfer(fd, frame, true, deadline);
}

void BlobPeers::Meta(int fd) {
  Deadline deadline(1'000'000);
  Catalog::Frame frame;
  if (!Socket::Transfer(fd, frame, false, deadline)) return;
  ++meta_requests_;
  if (Catalog::Matches(frame)) {
    Catalog::Request req;
    Catalog::NameBuffer name;
    auto payload = Catalog::NameBody(frame, name);
    if (!Socket::Transfer(fd, payload, false, deadline) || !Catalog::Decode(frame, payload, req).ok()) return;
    Catalog::Reply reply{kId.high, {}, blob_id_};
    auto id = std::pair{req.operation_high, req.operation_low};
    if (req.blob.namespace_id != kytestore_blob_namespace_id(blob_id_)) {
      reply.status.code = client::Code::kNamespaceNotFound;
    } else if (fault_ == Fault::UnlinkRace && req.op == Catalog::Op::Lookup) {
      ++hits_;
      if (req.blob.blob_name == "batch/c")
        ++reply.id.low;
      else {
        if (req.blob.blob_name != "batch/a" && req.blob.blob_name != "batch/b") operation_changed_ = true;
        reply.status.code = client::Code::kNotFound;
      }
    } else if (req.op == Catalog::Op::Create) {
      {
        std::lock_guard lock(observation_mutex_);
        catalog_ids_.push_back({id.first, id.second});
      }
      ++catalog_creates_;
      if (fault_ == Fault::CreateBeforeCommit && catalog_creates_ == 1) return;
      if (created_ && operation_ != id) operation_changed_ = true;
      operation_ = id;
      created_ = true;
      if (enabled_ && (fault_ == Fault::CreateReply || fault_ == Fault::CreateAndReceiptUnavailable)) {
        ++hits_;
        return;
      }
      if (fault_ == Fault::NameCollision) reply.status.code = client::Code::kAlreadyExists;
      if (fault_ == Fault::UnknownCreateCommit) reply.status.code = client::Code::kOutcomeUnknown;
    } else if (req.op == Catalog::Op::ResolveCreate) {
      ++receipt_queries_;
      if (fault_ == Fault::CreateAndReceiptUnavailable && enabled_) return;
      if (!created_ || operation_ != id)
        reply.status.code = client::Code::kNotFound;
      else {
        reply.status.control_hint.execution = kyte::control::Execution::OperationDecided;
        if (fault_ == Fault::NameCollision) reply.status.code = client::Code::kAlreadyExists;
      }
    } else if (!created_)
      reply.status.code = client::Code::kNotFound;
    if (!reply.status.ok()) reply.id = {};
    Catalog::Encode(reply, frame);
    Socket::Transfer(fd, frame, true, deadline);
    return;
  }
  MapWire::Header request;
  std::string body;
  if (!MapWire::Decode(frame, request) || !MapWire::Receive(fd, request, body, deadline)) return;
  if (request.op == MapWire::Op::AcquireOperationIssuer) {
    assert(body.empty() && !request.id.high && !request.id.low);
    const auto issuer = ++issued_;
    if (fault_ == Fault::IssuerReplyLost && issuer == 1) return;
    kyte::meta::RowWriter reply;
    reply(kyte::meta::Status{}, uint32_t{0}, uint64_t{issuer});
    MapWire::Encode(request, reply.data, frame);
    if (Socket::Transfer(fd, frame, true, deadline)) Socket::Transfer(fd, reply.data, true, deadline);
    return;
  }
  if (fault_ == Fault::NamePage || fault_ == Fault::PendingRemoval || fault_ == Fault::UnlinkRace) {
    NamespaceReply(fd, request, body, deadline);
    return;
  }
  const bool compare = request.op == MapWire::Op::RefreshReadMap;
  if (!compare && request.op != MapWire::Op::OpenRead) {
    WriterReply(fd, request, body, deadline);
    return;
  }
  ++map_reads_;
  std::function<void()> map_hook;
  {
    std::lock_guard lock(gate_mutex_);
    map_hook = map_hook_;
  }
  if (map_hook) map_hook();
  if (compare) {
    ++conditional_reads_;
  } else {
    kyte::meta::BlobId id;
    kyte::meta::RowReader input(body);
    input(id);
    if (!input.bytes.empty()) {
      bool reload = false;
      input(reload);
      assert(reload && input.bytes.empty());
      ++forced_reads_;
    }
  }
  if (fault_ == Fault::BadMapRefresh && map_reads_ > 1) {
    kyte::meta::RowWriter reply;
    reply(kyte::meta::Status{KYTESTORE_CORRUPTION, "damaged map"}, uint32_t{0});
    MapWire::Encode(request, reply.data, frame);
    if (Socket::Transfer(fd, frame, true, deadline)) Socket::Transfer(fd, reply.data, true, deadline);
    return;
  }
  if (enabled_ && fault_ == Fault::MapReply) {
    ++hits_;
    kyte::meta::RowWriter reply;
    reply(kyte::meta::Status{}, uint32_t{0});
    MapWire::Encode(request, reply.data, frame);
    if (Socket::Transfer(fd, frame, true, deadline))
      Socket::Transfer(fd, std::span(reply.data).first(reply.data.size() / 2), true, deadline);
    return;
  }
  kyte::meta::BlobReadMap map;
  const auto eof = data_.size() - (fault_ == Fault::AllReadCrc && !publish_last_byte_);
  const uint64_t first = fault_ == Fault::MultiReadNewMap ? KYTESTORE_BLOB_MAX_CAPACITY_BYTES : 0;
  map.info = {blob_id_, 65536, first, first + eof, 1, ReplicaType::Replica, {}, 2};
  const bool replaced = fault_ == Fault::MultiReadNewMap && map_reads_ > 1;
  if (replaced) ++map.info.map_version;
  if (image_) {
    map.info.replica_type = ReplicaType::EcAw;
    map.info.ec = image_->geometry;
    map.info.replica_count = 0;
  }
  auto& block = map.blocks.emplace_back();
  block.groups.push_back({first, 1});
  if (fault_ == Fault::MultiReadCrc) block.groups.back().eligible_slots = 1;
  if (fault_ == Fault::SparseTwoStalls) map.info.replica_count = 3;
  for (size_t i = 0; i < disks_.size(); ++i) {
    block.targets.push_back({Target(i), {"127.0.0.1", disks_[i].port()}});
    if (fault_ == Fault::MissingDiskRoute && i == 0) block.targets.back().endpoint = {};
    block.chunk_ids.push_back(1);
    block.unique_ids.push_back(i + 1 + (replaced ? 10 : 0));
    block.target_indices.push_back(i);
  }
  // Read-only handles use the same group boundaries and Chunk IDs as
  // unit_bytes() on the mock disks. Every group shares the same targets.
  if (groups_) {
    for (size_t start = groups_->group_bytes; start < eof; start += groups_->group_bytes) {
      const uint64_t id = block.groups.size() + 1;
      block.groups.push_back({first + start, id});
      for (size_t i = 0; i < disks_.size(); ++i) {
        block.chunk_ids.push_back(id);
        block.unique_ids.push_back(i + 1);
        block.target_indices.push_back(i);
      }
    }
  }
  if (fault_ == Fault::SlowDisk) {
    BlobId id{};
    kyte::meta::RowReader input(body);
    input(id);
    if (id.high != kId.high || id.low < blob_id_.low || id.low > blob_id_.low + 1) return;
    const auto disk = id.low - blob_id_.low;
    map.info.blob = id;
    map.info.replica_count = 1;
    block.targets = {block.targets[disk]};
    block.unique_ids = {disk + 1};
    block.chunk_ids = {1};
    block.target_indices = {0};
  }
  {
    std::lock_guard lock(routes_mutex_);
    if (read_disk_) {
      const auto& [disk, uid] = *read_disk_;
      map.info.replica_count = 1;
      block.targets = {{{disk.node_id, disk.disk_id}, disk.endpoint}};
      block.unique_ids = {uid};
      block.chunk_ids = {1};
      block.target_indices = {0};
    }
  }
  if (compare) {
    kyte::meta::ReadMapStamp stamp;
    kyte::meta::RowReader input(body);
    input(stamp);
    assert(input.bytes.empty() && stamp.blob.high == map.info.blob.high && stamp.blob.low == map.info.blob.low);
    if (stamp.first == map.info.first && stamp.eof == map.info.eof && stamp.map_version == map.info.map_version) {
      kyte::meta::RowWriter reply;
      reply(kyte::meta::Status{}, uint32_t{0}, true, stamp);
      MapWire::Encode(request, reply.data, frame);
      if (Socket::Transfer(fd, frame, true, deadline)) Socket::Transfer(fd, reply.data, true, deadline);
      return;
    }
  }
  MapWire::SendReadMap(fd, request, map, deadline);
}

void BlobPeers::NamespaceReply(int fd, const MapWire::Header& h, std::string_view input, const Deadline& deadline) {
  using namespace kyte::meta;
  using Op = MapWire::Op;
  RowWriter reply;
  reply(Status{}, uint32_t{0});
  if (h.op == Op::ListNames) {
    switch (hits_++) {
      case 0:
        reply(BlobNamePage{{"d", "c"}, false});
        break;
      case 1:
        reply(BlobNamePage{{"b"}, false});
        break;
      case 2:
        reply(BlobNamePage{{"c"}, true});
        break;
      case 3:
        reply(uint32_t{KYTESTORE_BLOB_NAME_PAGE_MAX + 1});
        break;
      default:
        reply(BlobNamePage{{"c", "d"}, false});
        break;
    }
  } else if (fault_ == Fault::UnlinkRace && h.op == Op::ListBlobs) {
    RowReader request(input);
    std::string_view prefix, after;
    uint32_t limit;
    uint16_t ns;
    request(prefix, after, limit, ns);
    if (!request.bytes.empty() || ns != kytestore_blob_namespace_id(blob_id_) || prefix != "batch/" || limit != 4 ||
        after != (enabled_ ? "" : "batch/b"))
      operation_changed_ = true;
    if (enabled_)
      reply(BlobListPage{{{"batch/a", blob_id_}, {"batch/b", blob_id_}, {"batch/c", blob_id_}, {"batch/d", blob_id_}},
                         true});
    else
      reply(BlobListPage{{{"batch/c", {blob_id_.high, blob_id_.low + 1}}, {"batch/e", blob_id_}}, false});
  } else if (fault_ == Fault::UnlinkRace && h.op == Op::Unlink) {
    ++removals_;
    RowReader request(input);
    BlobId id;
    std::string_view name;
    request(id, name);
    // Only the resumed listing authorizes removing the replacement binding.
    const bool replacement = !enabled_ && name == "batch/c";
    if (!request.bytes.empty() || id.high != blob_id_.high || id.low != blob_id_.low + replacement)
      operation_changed_ = true;
    if (enabled_ && (name == "batch/a" || name == "batch/b" || name == "batch/c")) {
      reply.data.clear();
      reply(Status{name == "batch/b" ? KYTESTORE_CONFLICT : KYTESTORE_NOT_FOUND, "binding changed"}, uint32_t{0});
    } else {
      if (!replacement && name != (enabled_ ? "batch/d" : "batch/e")) operation_changed_ = true;
      reply(Decision<std::monostate>{std::monostate{}});
    }
  } else if (h.op == Op::ListBlobs) {
    BlobListPage page{{{"a/1", blob_id_}}, false};
    if (enabled_) {
      ++hits_;
      page.entries.push_back({"a/2", kId});  // A binding from the default namespace in the tenant's page.
    }
    reply(page);
  } else if (h.op == Op::HardLink) {
    reply(uint8_t{1});  // A successful HardLink has no result body.
  } else if (h.op == Op::DeleteBlob || h.op == Op::Unlink || h.op == Op::Rename) {
    ++removals_;
    removal_id_ = h.id;
    removal_op_ = h.op;
    if (h.op == Op::Rename) {
      RowReader request(input);
      BlobId source;
      std::string_view from, to;
      RenameMode mode;
      request(source, from, to, mode);
      if (!request.bytes.empty() || source.high != kId.high || source.low != blob_id_.low || from != "staged" ||
          to != "current" || mode != RenameMode::ReplaceExisting)
        operation_changed_ = true;
    }
    reply(Decision<std::monostate>{Pending{1000}});
  } else if (h.op == Op::QueryOperation) {
    OperationQuery q;
    RowReader reader(input);
    reader(q);
    const bool unlink = removal_op_ == Op::Unlink, rename = removal_op_ == Op::Rename;
    const auto method = rename   ? MutationMethod::RenameBlob
                        : unlink ? MutationMethod::UnlinkBlob
                                 : MutationMethod::DeleteBlob;
    const auto args =
        rename ? Arguments::Rename(blob_id_, "staged", "current", RenameMode::ReplaceExisting)
               : Arguments::Removal(blob_id_, unlink ? std::optional<std::string_view>("seeded") : std::nullopt);
    if (!reader.bytes.empty() || removal_id_ == OperationId{} || q.operation_id != removal_id_ || q.method != method ||
        !q.blob || q.blob->high != kId.high || q.blob->low != blob_id_.low || q.arguments_digest != args.Hash())
      operation_changed_ = true;
    if (++hits_ >= 2 && (unlink || rename))
      reply(OperationState{CompletedOperation{}});
    else
      reply(OperationState{Pending{unlink || rename ? uint64_t{1000} : UINT64_MAX}});
  } else
    return;
  Catalog::Frame frame;
  MapWire::Encode(h, reply.data, frame);
  if (Socket::Transfer(fd, frame, true, deadline)) Socket::Transfer(fd, reply.data, true, deadline);
}

kyte::meta::ChunkPlan BlobPeers::WritePlan(BlobId blob, kyte::meta::ChunkKey key, bool committed, bool offline) const {
  using namespace kyte::meta;
  const bool small = fault_ == Fault::DiskRetryStorm && blob.low == blob_id_.low + kHealthyBlob;
  ChunkPlan plan;
  plan.key = key;
  plan.writer_epoch = 1;
  plan.capacity_bytes = plan.unit_capacity_bytes = small ? data_.size() : 65536;
  if (groups_) plan.capacity_bytes = plan.unit_capacity_bytes = groups_->group_bytes;
  plan.replica_count = small ? 1 : 2;
  if (image_) {
    plan.replica_type = ReplicaType::EcAw;
    plan.ec = image_->geometry;
    plan.replica_count = 0;
    plan.layout_version = BlobValidation::EcLayoutVersion(plan.replica_type);
    plan.packet_bytes = plan.ec.stripe_size_bytes / plan.ec.data_units;
    plan.capacity_bytes = data_.size();
    plan.unit_capacity_bytes = plan.capacity_bytes / plan.ec.data_units;
  }
  plan.blob_start = key.index * plan.capacity_bytes;
  const size_t slots = image_ ? image_->units.size() : plan.replica_count;
  for (uint16_t i = 0; i < slots; ++i) {
    const unsigned disk = offline ? 1 : i;
    const auto role = !image_ ? UnitRole::Replica : i < plan.ec.data_units ? UnitRole::Data : UnitRole::Parity;
    const uint16_t ordinal = role == UnitRole::Parity ? i - plan.ec.data_units : i;
    plan.replicas.push_back(
        {i, Target(disk), committed ? disk + 1U : 0U, role, ordinal, key.chunk_id, {"127.0.0.1", disks_[disk].port()}});
  }
  return plan;
}

void BlobPeers::WriterReply(int fd, const MapWire::Header& h, std::string_view input, const Deadline& deadline) {
  using namespace kyte::meta;
  using Op = MapWire::Op;
  RowWriter body;
  body(kyte::meta::Status{}, uint32_t{0});
  RowReader script_input(input);
  if (groups_ && groups_->reply(*this, h, script_input, body)) {
    assert(script_input.bytes.empty());
  } else if (h.op == Op::Stat && reject_stat_) {
    ++map_reads_;
    body.data.clear();
    body(kyte::meta::Status{KYTESTORE_BUSY, "inspection temporarily busy"}, uint32_t{0});
  } else if (h.op == Op::Session || h.op == Op::Renew) {
    body(SessionLease{kId.high, 1, 1, 60'000'000});
  } else if (h.op == Op::OpenWrite || h.op == Op::CommitChunkGroup || h.op == Op::Stat) {
    BlobId blob{};
    ChunkKey key{};
    RowReader reader(input);
    if (h.op == Op::CommitChunkGroup) {
      CommitChunkGroupRequest request;
      reader(request);
      blob = request.writer.position.owner.blob;
      key = request.candidate;
    } else
      reader(blob);
    if (!key.chunk_id) key = {blob.low - blob_id_.low + 1, 0, 1};
    auto plan = WritePlan(blob, key, h.op != Op::OpenWrite);
    if (h.op == Op::Stat) {
      ++map_reads_;
      BlobState state;
      state.blob = blob;
      state.capacity_bytes = 65536;
      state.replica_type = plan.replica_type;
      state.ec = plan.ec;
      state.replica_count = plan.replica_count;
      state.map_version = 2;
      state.open_tail = OpenTail{std::move(plan)};
      body(state);
    } else if (h.op == Op::OpenWrite) {
      WriteView view;
      view.owner = {blob, 1, 1};
      auto& state = view.view.state;
      state.blob = blob;
      state.capacity_bytes = 65536;
      state.map_version = 1;
      state.replica_type = plan.replica_type;
      state.ec = plan.ec;
      state.replica_count = plan.replica_count;
      view.candidate = PreparedChunkGroup{std::move(plan), {}, 5};
      body(Decision<WriteView>{std::move(view)});
    } else {
      const auto end = plan.blob_start;
      body(CommittedChunkGroup{std::move(plan), end, end, 2 + key.index});
    }
  } else if (h.op == Op::PrepareChunkGroup && fault_ == Fault::DiskRetryStorm) {
    PrepareChunkGroupRequest request;
    RowReader reader(input);
    reader(request);
    const auto blob = request.position.owner.blob;
    const ChunkKey initial{kHealthyBlob + 1, 0, 1}, offline{kHealthyBlob + 2, 1, 1}, spare{kHealthyBlob + 3, 1, 1};
    const bool replace = request.replace_candidate.has_value();
    if (blob.low != blob_id_.low + kHealthyBlob || request.predecessor != initial ||
        (replace && (request.replace_candidate != offline || request.failed_create_slots != 1)))
      operation_changed_ = true;
    if (replace) ++replacements_;
    body(PreparedChunkGroup{WritePlan(blob, replace ? spare : offline, false, !replace), initial, 6});
  } else if (h.op == Op::RequestChunkCheck) {
    ChunkCheckHint hint;
    RowReader reader(input);
    reader(hint);
    if (hint.read_end) {
      if (hint.blob.high != kId.high || hint.blob.low != blob_id_.low || hint.group_id != 1 || hint.unit_id != 1 ||
          hint.slot >= disks_.size() || (!short_all_ && hint.slot != short_disk_) || hint.target != Target(hint.slot) ||
          hint.unique_id != unsigned(hint.slot) + 1 || hint.read_end != short_end_ || !reader.bytes.empty())
        operation_changed_ = true;
      else
        short_reports_.fetch_or(1U << hint.slot);
    } else if (hint.blob.high != kId.high || hint.group_id != hint.blob.low - blob_id_.low + 1 ||
               hint.unit_id != hint.group_id || hint.slot != 1 || hint.target != Target(1) || hint.unique_id != 2 ||
               !reader.bytes.empty())
      operation_changed_ = true;
    ++check_hints_;
    body(std::monostate{});
  } else if (h.op == Op::Sync) {
    WriterProgress w;
    uint64_t end;
    RowReader reader(input);
    reader(w, end);
    const uint64_t expected_end = fault_ == Fault::CloseReply ? data_.size() : 0;
    if (!reader.bytes.empty() || end != expected_end || !w.tail || w.tail->confirmed_length != end ||
        (sync_operation_ != OperationId{} && sync_operation_ != h.id))
      operation_changed_ = true;
    sync_operation_ = h.id;
    if (enabled_ && fault_ == Fault::SyncReply) {
      ++hits_;
      return;
    }
    body(Decision<PublishedEnd>{PublishedEnd{end, 2}});
  } else if (h.op == Op::ConfirmSync) {
    WriterPosition position;
    std::optional<ChunkKey> key;
    uint64_t end;
    RowReader reader(input);
    reader(position, key, end);
    if (!reader.bytes.empty() || !key || end || position.owner.blob.high != kId.high || h.id != OperationId{})
      operation_changed_ = true;
    body(PublishedEnd{end, 2});
  } else if (h.op == Op::Truncate && fault_ == Fault::ResizeReplyLost) {
    BlobId blob;
    uint64_t end;
    TailCutAuthority authority;
    RowReader reader(input);
    reader(blob, end, authority);
    const auto* progress = std::get_if<WriterProgress>(&authority);
    if (!reader.bytes.empty() || blob.low != blob_id_.low || end != 5 || !progress || !progress->tail ||
        progress->tail->confirmed_length != data_.size() || h.id == OperationId{} ||
        (resize_operation_ != OperationId{} && resize_operation_ != h.id))
      operation_changed_ = true;
    resize_operation_ = h.id;
    if (enabled_) {
      ++hits_;
      return;
    }
    body(ResizeReply<AdoptedEnd>{AdoptedEnd{end, 3}, {}, {}});
  } else if (h.op == Op::CloseHandle) {
    WriterProgress w;
    RowReader reader(input);
    reader(w);
    if (fault_ == Fault::CloseReply) {
      // Drop the reply after fixing the decision. Recovery must retry that exact request without sending data again.
      if (close_operation_ == OperationId{}) {
        close_operation_ = h.id;
        close_request_ = input;
      }
      if (!reader.bytes.empty() || !w.tail || w.tail->confirmed_length != data_.size() || h.id == OperationId{} ||
          h.id != close_operation_ || input != close_request_)
        operation_changed_ = true;
      if (enabled_) {
        ++hits_;
        return;
      }
      body(WriterCloseReply{AdoptedEnd{data_.size(), 3}, {}});
    } else if (fault_ == Fault::SyncReply && w.tail && w.tail->confirmed_length == data_.size())
      body(WriterCloseReply{AdoptedEnd{data_.size(), 3}, {{w.tail->key.chunk_id, 42, 2, 1000}}});
    else
      body(WriterCloseReply{Pending{1000}, {}});
  } else if (h.op == Op::EndSession)
    body(std::monostate{});
  else
    return;
  Catalog::Frame frame;
  MapWire::Encode(h, body.data, frame);
  if (Socket::Transfer(fd, frame, true, deadline)) Socket::Transfer(fd, body.data, true, deadline);
}

void BlobPeers::Disk(int fd, size_t i) {
  using Codec = wire::FrameCodec;
  using Slot = wire::HeaderSlot;
  for (;;) {
    Deadline deadline(2'000'000);
    wire::Header h;
    auto bytes = [](wire::Header& header) { return std::span(reinterpret_cast<char*>(header.data()), header.size()); };
    if (!Socket::Transfer(fd, bytes(h), false, deadline)) return;
    const auto op = Codec::GetOperation(Codec::Decode(h, Slot::OperationOrStatus));
    const auto len = Codec::Decode(h, Slot::Length);
    std::string body;
    bool corrupt = false;
    auto reply = Codec::ResponseHeader(h);
    auto unit_bytes = [&]() -> std::string_view {
      if (image_) return image_->units.at(i);
      if (!groups_) return data_;
      const auto id = Codec::Decode(h, Slot::ChunkId);
      if (!id || id - 1 > (data_.size() - 1) / groups_->group_bytes) return {};
      return std::string_view(data_).substr((id - 1) * groups_->group_bytes, groups_->group_bytes);
    };
    if (op == wire::Operation::BindTarget) {
      if (len > Codec::kMaxTargetBytes) return;
      body.resize(len);
      if (!Socket::Transfer(fd, body, false, deadline)) return;
      body = Codec::EncodeTarget(Target(i));
    } else if (op == wire::Operation::Seal && fault_ == Fault::SyncReply) {
      if (Codec::Decode(h, Slot::SealMode) != static_cast<unsigned>(wire::SealMode::NotifyBatch) ||
          Codec::Decode(h, Slot::Offset) != kId.high || len != sizeof(wire::DiskSealFields))
        return;
      body.resize(len);
      if (!Socket::Transfer(fd, body, false, deadline)) return;
      const auto seal = Codec::DecodeDiskSeal(body.data());
      if (seal.task != 42 + i || seal.chunk != 1 || seal.uid != i + 1 || seal.revision != 2 || seal.time != 1000 ||
          seal.end != data_.size() || (notified_.fetch_or(1U << i) & (1U << i)))
        operation_changed_ = true;
      if (i) return;  // Drop this connection before performing any physical work.
      continue;       // The other target processes the notification without sending a reply.
    } else if (op == wire::Operation::Create) {
      ++creates_;
      Codec::Encode(reply, Slot::CreatedUid, i + 1);
    } else if (op == wire::Operation::Info && fault_ == Fault::DiskRetryStorm) {
      ++disk_probes_;
      if (i && enabled_) return;
      client::ChunkInfo info{};
      info.capacity = 65536;
      info.unique_id = i + 1;
      auto fields = Codec::EncodeInfo(info);
      body.assign(reinterpret_cast<const char*>(fields.data()), fields.size());
    } else if (op == wire::Operation::Append) {
      ++append_calls_[i];
      const auto at = Codec::Decode(h, Slot::Offset);
      const auto expected = unit_bytes();
      if (Codec::Decode(h, Slot::UniqueId) != i + 1 || at > expected.size() || len > expected.size() - at ||
          (!image_ && !groups_ && (at || len != expected.size())))
        return;
      body.resize(len);
      if (!Socket::Transfer(fd, body, false, deadline) || body != expected.substr(at, len)) return;
      ++hits_;
      if (acknowledge_ && !acknowledge_(i)) return;
      if (fault_ == Fault::AppendReply || (fault_ == Fault::DiskRetryStorm && i && enabled_)) return;
      if (i && (fault_ == Fault::LateWriteReceipt || fault_ == Fault::PartialWriteReceipt))
        std::this_thread::sleep_for(std::chrono::milliseconds(fault_ == Fault::LateWriteReceipt ? 195 : 375));
      const bool reject = (fault_ == Fault::RejectedWrite && enabled_) || (fault_ == Fault::MixedWriteRejection && i);
      corrupt = fault_ == Fault::CorruptWriteReceipt && i;
      const auto id = Codec::Decode(h, Slot::ChunkId);
      wire::AppendFields fields{};
      const auto target = Target(i);
      Codec::Encode(fields, wire::AppendSlot::Chunk, id);
      Codec::Encode(fields, wire::AppendSlot::UniqueId, i + 1);
      Codec::Encode(fields, wire::AppendSlot::ObservedEof, reject ? at : at + len);
      Codec::Encode(fields, wire::AppendSlot::NodeBytes, target.node_id.size());
      body.assign(reinterpret_cast<const char*>(fields.data()), fields.size());
      body += target.node_id;
      body += target.disk_id;
      Codec::Encode(reply, Slot::ChunkId, body.size());
      Codec::Encode(reply, Slot::Offset, reject ? UINT64_MAX : at);
      Codec::Encode(reply, Slot::OperationOrStatus, reject ? KYTESTORE_BUSY : KYTESTORE_OK);
    } else if (Codec::IsRead(op)) {
      ++disk_reads_;
      const auto read_one = [&](uint64_t at, uint64_t len, wire::Header& reply, std::string& body, bool& corrupt) {
        const auto uid = Codec::Decode(h, Slot::UniqueId);
        const bool replaced = fault_ == Fault::MultiReadNewMap && map_reads_ > 1 && uid == i + 11;
        const auto source = unit_bytes();
        if ((!groups_ && Codec::Decode(h, Slot::ChunkId) != 1) || (uid != i + 1 && !replaced) || at > source.size() ||
            len > source.size() - at)
          return false;
        std::function<void(uint64_t)> hook;
        {
          std::lock_guard lock(gate_mutex_);
          hook = read_hook_;
        }
        if (hook) hook(at);
        if (fault_ == Fault::SlowDisk) {
          std::unique_lock lock(gate_mutex_);
          if (hold_disk_) {
            if (i)
              healthy_arrived_ = true;
            else
              ++slow_arrived_;
            gate_.notify_all();
            if (!i && !gate_.wait_for(lock, std::chrono::seconds(2), [&] { return !hold_disk_; })) return false;
          }
        }
        body = source.substr(at, len);
        if (image_) {
          read_slots_.fetch_or(uint64_t{1} << i);
          corrupt = (image_->bad_crc & (uint64_t{1} << i)) != 0;
          if (corrupt) ++hits_;
        }
        // Corrupt the first selected replica regardless of the SDK's affinity seed.
        int unset = -1;
        if (fault_ == Fault::ReadCrc) bad_disk_.compare_exchange_strong(unset, static_cast<int>(i));
        int no_short = -1;
        if (short_end_ && at + len == short_end_) short_disk_.compare_exchange_strong(no_short, static_cast<int>(i));
        const auto scripted = reply_offset_.load();
        if (enabled_ && !replaced && scripted < at + len && (at <= scripted || at - scripted < reply_length_)) {
          read_slots_.fetch_or(uint64_t{1} << i);
          int first = -1;
          first_slot_.compare_exchange_strong(first, static_cast<int>(i));
          const auto code = first_slot_ == static_cast<int>(i) ? first_reply_.load() : alternate_reply_.load();
          if (code == KYTESTORE_CRC_FAILED) {
            corrupt = true;
          } else if (code != KYTESTORE_OK) {
            Codec::Encode(reply, Slot::OperationOrStatus, code);
            body.clear();
          }
        } else if (short_end_ && (short_all_ || short_disk_ == static_cast<int>(i))) {
          Codec::Encode(reply, Slot::OperationOrStatus, KYTESTORE_READ_PAST_END);
          body.clear();
        } else if (fault_ == Fault::MultiReadCrc && at <= 4096 && 4096 < at + len) {
          ++hits_;
          if (at == 4080 && len == 48) ++merged_crc_;
          corrupt = true;
        } else if (fault_ == Fault::MultiReadNewMap && replaced) {
          for (auto& byte : body) byte ^= 0x55;
        } else if (fault_ == Fault::MultiReadNewMap && at <= 4096 && 4096 < at + len) {
          ++hits_;
          Codec::Encode(reply, Slot::OperationOrStatus, KYTESTORE_CONFLICT);
          body.clear();
        } else if (fault_ == Fault::CrcAndBusy && i == 1) {
          ++hits_;
          Codec::Encode(reply, Slot::OperationOrStatus, static_cast<uint64_t>(client::Code::kBusy));
          body.clear();
        } else if (enabled_ &&
                   (fault_ == Fault::AllReadCrc || fault_ == Fault::CrcAndBusy || bad_disk_ == static_cast<int>(i))) {
          ++hits_;
          corrupt = true;
        }

        return true;
      };
      if (op == wire::Operation::Read) {
        if (!read_one(Codec::Decode(h, Slot::Offset), len, reply, body, corrupt)) return;
      } else {
        using Frame = wire::MultiReadFrame;
        const auto count = Codec::Decode(h, Slot::Offset);
        if (!Frame::ValidHeader(Codec::Decode(h, Slot::UniqueId), count, len)) return;
        Frame::Request request;
        std::span raw(reinterpret_cast<char*>(request.data()), Frame::RequestBytes(count));
        std::array<Frame::Range, Frame::kMaxRanges> items;
        if (!Socket::Transfer(fd, raw, false, deadline) ||
            kyte::v2::local::ExtendCrc32c(Codec::HeaderCrc(h), {raw.data(), raw.size()}) !=
                Codec::Decode(h, Slot::Crc) ||
            !Frame::Decode(request, std::span(items).first(count), len))
          return;
        sparse_ranges_ += count;
        const auto ordinal = ++sparse_reads_;
        Frame::Results states;
        body.resize(Frame::ResultBytes(count));
        for (size_t j = 0; j < count; ++j) {
          std::string part;
          bool damaged = false;
          auto row = Codec::ResponseHeader(h);
          if (!read_one(items[j].offset, items[j].length, row, part, damaged)) return;
          const auto status = damaged ? uint64_t(KYTESTORE_CRC_FAILED) : Codec::Decode(row, Slot::OperationOrStatus);
          Codec::Encode(states, j, status);
          if (!status) body += part;
        }
        if (fault_ == Fault::SparseBadStatus && enabled_) Codec::Encode(states, 0, UINT64_MAX);
        std::memcpy(body.data(), states.data(), Frame::ResultBytes(count));
        if (fault_ == Fault::SparseBadSize && enabled_) body.pop_back();
        if (fault_ == Fault::SparseTwoStalls) {
          // Fail two complete frames in affinity order, even if the SDK picks a different disk first.
          read_slots_.fetch_or(uint64_t{1} << i);
          if (enabled_ && ordinal <= 2) {
            ++hits_;
            Codec::Encode(reply, Slot::OperationOrStatus, ordinal == 1 ? KYTESTORE_IO_TIMEOUT : KYTESTORE_UNAVAILABLE);
            body.clear();
          }
        }
        corrupt = fault_ == Fault::SparseFrameCrc && enabled_;
      }
    } else
      return;
    Codec::Encode(reply, Slot::Length, body.size());
    Codec::Encode(reply, Slot::Crc, kyte::v2::local::ExtendCrc32c(Codec::HeaderCrc(reply), body));
    if (corrupt && !body.empty()) body.back() ^= 1;
    if (!Socket::Transfer(fd, bytes(reply), true, deadline) || !Socket::Transfer(fd, body, true, deadline)) return;
  }
}

}  // namespace kytestore::tests::blob_peer
