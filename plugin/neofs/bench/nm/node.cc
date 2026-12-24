#include "node.h"

#include "format/bootstrap.h"
#include "server/receive.h"

namespace neofs::bench {
Node::Node(const Settings& settings) : settings_(settings), wal_(WalBudget::Limit(settings.resources.bytes)) {
  auto& c = settings.config;
  if (settings.backend == "blob") {
    kytestore::SdkOptions options;
    options.coordinator_endpoints = c.options.coordinator_endpoints;
    settings.resources.ConfigureBlob(options);
    options.write_timeout_ms = 3000;
    auto ns = c.options.namespace_id;
    std::unique_ptr<kytestore::Sdk> client;
    Check(format::Connect(options, ns, client, nullptr), "connect");
    sdk_ = std::move(client);
  } else {
    kytestore::SdkOptions options{"127.0.0.1:1"};
    settings.resources.ConfigureBlob(options);
    sdk_ = std::make_shared<kytestore::Sdk>();
    Check(sdk_->Initialize(options), "offline runtime");
  }
  Check(sdk_->GetRuntime(runtime_), "get NM runtime");
  helpers_ = components::Fanout(runtime_);
  OnRuntime([&] {
    if (settings.backend == "blob") {
      auto ns = c.options.namespace_id;
      // Only a confirmed fresh namespace authorizes formatting and sweeping.
      Check(sdk_->CreateNamespace(ns, "nm-bench-" + std::to_string(ns)), "create fresh namespace");
      FilesystemInfo fs;
      Check(format::Initialize(*sdk_, c, fs), "initialize");
      leases_ = std::make_unique<ShardLeases>(*sdk_, ns, c.lease_ms);
    }
    Mount();
  });
}

void Node::Mount() {
  for (auto& owner : owners_) owner->service.Stop();
  owners_.clear();
  // Reacquire actual MS leases on restart. Memory images remain in the harness.
  if (leases_) disks_.clear();
  auto c = settings_.config;
  for (c.shard = 0; c.shard < c.options.shard_count; ++c.shard) {
    if (leases_)
      disks_.push_back(std::make_unique<BlobBackend>(*sdk_, *leases_, c));
    else if (disks_.size() == c.shard)
      disks_.push_back(std::make_unique<MemoryStorage>(c.shard));
    owners_.push_back(std::make_shared<Owner>(c, *disks_[c.shard], telemetry_.scheduling, helpers_, wal_));
  }
  auto exchange = [this](uint16_t shard, const Request& req, Reply& reply) {
    std::string result;
    auto s = Receive(kOwner, EncodeForShard(shard, req), result);
    return s.ok() ? DecodeReply(result, reply) : s;
  };
  for (auto& owner : owners_) {
    Check(owner->service.Start(
              kOwner,
              [exchange](Inode id) {
                Reply reply;
                return exchange(static_cast<uint16_t>(id), {Op::CheckDirectory, id}, reply);
              },
              exchange),
          "mount");
  }
}

// Both calls have uncertain outcomes for a caller. The recovered name
// must exist only when the journal really crossed its durability barrier.
void Node::ProbeFailures() {
  for (auto fault : {MemoryStorage::Fault::Append, MemoryStorage::Fault::LostSync}) {
    const bool durable = fault == MemoryStorage::Fault::LostSync;
    const std::string name = durable ? "sync-probe" : "append-probe";
    auto shard = Route(kRoot, name, owners_.size());
    static_cast<MemoryStorage&>(*disks_.at(shard)).FailOnce(fault);
    Call(2, shard, {Op::Create, kRoot, name}, KYTESTORE_OUTCOME_UNKNOWN);
    Call(2, shard, {Op::Lookup, kRoot, name}, durable ? KYTESTORE_OK : KYTESTORE_NOT_FOUND);
    if (durable) Call(2, shard, {Op::Unlink, kRoot, name});
  }
}

void Node::Timing(Delays delays) {
  if (!leases_)
    for (auto& disk : disks_) static_cast<MemoryStorage&>(*disk).Timing(delays);
}

Status Node::Receive(uint64_t sender, std::string_view frame, std::string& response) {
  if (runtime_.CurrentWorker() == kytestore::BlobSdkRuntime::kAnyWorker) return Error(KYTESTORE_INTERNAL);
  return ReceiveShard(
      sender, frame, owners_.size(), telemetry_, [this](uint16_t id) { return owners_[id]; },
      [](uint64_t peer) { return peer == kOwner ? Status{} : Error(KYTESTORE_INVALID_ARGUMENT); },
      [&](uint16_t, Service& service, bool trusted) { return service.Handle(frame, response, trusted, sender); });
}

Reply Node::Call(uint64_t sender, uint16_t shard, const Request& req, kytestore_status_t expected) {
  std::string response;
  const bool locate = req.op == Op::PRead;
  Check(Receive(sender, EncodeForShard(shard, req, locate, locate), response), "frame admission");
  Reply reply;
  auto status = DecodeReply(response, reply, BatchLimit(req.op), false, locate);
  if (status.code != expected)
    throw std::runtime_error("operation=" + std::to_string(unsigned(req.op)) + " expected=" + std::to_string(expected) +
                             " status=" + std::to_string(status.code));
  return reply;
}

std::vector<Stats> Node::Snapshot() {
  std::vector<Stats> stats(owners_.size());
  for (size_t i = 0; i < owners_.size(); ++i) Check(owners_[i]->service.Snapshot(stats[i]), "snapshot");
  return stats;
}

std::unique_ptr<Segment> Node::Data(uint16_t shard, SegmentId id) {
  std::unique_ptr<Segment> segment;
  Check(disks_.at(shard)->Open(id, segment), "open data stream");
  return segment;
}
}  // namespace neofs::bench
