#include "workload.h"

#include <random>

#include "format/direct.h"

namespace neofs::bench {
Stream::Stream(Node& node, const Settings& options, unsigned lane)
    : node_(node), options_(options), seed_(uint64_t(options.seed) + lane), peer_(lane + 2), shard_(lane % Count()) {}

std::string Stream::Name(size_t index, bool target) const {
  auto prefix = std::to_string(peer_) + (target ? "-dst-" : "-src-") + std::to_string(index) + "-";
  for (unsigned n = 0;; ++n) {
    auto name = prefix + std::to_string(n);
    if (Route(kRoot, name, Count()) == (target ? Target() : shard_)) return name;
  }
}
Reply Stream::Send(const Request& req, kytestore_status_t expected) { return node_.Call(peer_, shard_, req, expected); }
Request Stream::Handle(Op op, uint64_t block) const {
  Request r{op, handle_.inode, "_", block * kMaxFileBytes};
  if (op == Op::PRead) r.limit = kMaxFileBytes;
  r.token = handle_.token;
  r.direct = true;
  return r;
}
void Stream::Renew() {
  if (!handle_.token || Clock::now() < renew_) return;
  Send(Handle(Op::RenewFile));
  renew_ = Clock::now() + std::chrono::milliseconds(kFileLeaseMs / 3);
}
static Encoder Grant(SegmentId id) {
  Encoder e;
  e.U32(direct::kVersion);
  e.U64(id.high);
  e.U64(id.low);
  return e;
}
void Stream::Release(SegmentId id) { Send({Op::ReleaseData, kRoot, "", 0, Grant(id).bytes, kDeferred}); }

// Create real mappings for every logical block before sampling overwrites.
// A synchronized Data Blob can run ahead of publication. Submit only valid
// contiguous prefixes, with the exact bytes and grant used by the SDK.
void Stream::PrepareData(bool seed) {
  auto stream = Send({Op::AllocateData, kRoot, "", 0, "", kDeferred});
  Decoder d(stream.data);
  Require(d.U32() == direct::kVersion, "allocate response version");
  auto& id = seed ? initial_ : writes_;
  id = {d.U64(), d.U64()};
  Require(id.high && id.low && d.U64() && d.U32() == options_.config.inlined_filesize_upper_limit && d.Done(),
          "invalid grant");
  auto grant = Grant(id);
  grant.U64(handle_.inode);
  grant.U64(handle_.token);
  Send({Op::InspectData, kRoot, "", 0, std::move(grant.bytes), kDeferred});
  auto blob = node_.Data(shard_, id);
  Require(blob->Size() == 0, "new Data Blob is not empty");
  const auto blocks = options_.Blocks();
  const auto total = seed ? blocks : options_.operations;
  const auto width = seed ? Batch::kBurstBlocks : options_.batch;
  const auto window = options_.window ? options_.window : blocks;
  std::mt19937_64 rng(seed_);
  Batch batch{id, 0, {}};
  Encoder payload;
  for (uint64_t i = 0; i < total;) {
    Renew();
    batch.blocks.clear();
    payload.bytes.clear();
    for (size_t j = 0; j < width && i < total; ++i, ++j) {
      const auto pos = seed || options_.workload == "sequential" ? i % blocks : rng() % window;
      if (!seed) latest_[pos] = i + 1;
      BackPointer record{handle_.inode, pos, kMaxFileBytes, handle_.token & ~kSingleWriterToken};
      record.Append(payload);
      payload.bytes.append(kMaxFileBytes, '\0');
      batch.blocks.push_back(record);
    }
    // A wide receipt models several contiguous confirmed flights. Keep
    // the prefill and physical append size independent of that wire limit.
    std::string_view bytes = payload.bytes;
    while (!bytes.empty()) {
      auto part = bytes.substr(0, Batch::kBurstBlocks * Batch::kStride);
      Check(blob->Append(part), "prepare data append");
      bytes.remove_prefix(part.size());
    }
    batch.published_end = batch.End();
    Require(blob->Size() == batch.End(), "append prefix mismatch");
    Request req{Op::PublishData, kRoot, "", 0, batch.Encode(), kDeferred};
    if (seed) {
      Check(blob->Sync(), "seed sync");
      Send(req);
    } else {
      frames_.push_back(EncodeForShard(shard_, req));
    }
    batch.begin = batch.End();
  }
  // The measured prefix sequence cannot start until the complete replay
  // input has been synchronized. No SDK append or data sync enters timing.
  if (!seed) Check(blob->Sync(), "synchronize replay data");
  blob.reset();
  if (seed) Release(id);
}

void Stream::PrepareNames() {
  const auto& work = options_.workload;
  for (uint32_t i = 0; i < options_.operations; ++i) {
    auto name = Name(i);
    Request r{Op::Create, kRoot, name};
    if (work != "create") Send(r);
    if (work == "lookup") r.op = Op::Lookup;
    if (work == "list") r = {Op::List, kRoot, name, 0, {}, 64};
    if (work == "unlink") r.op = Op::Unlink;
    if (work == "rename" || work == "move") {
      r = {Op::Rename, kRoot, name, kRoot, Name(i, true)};
      if (work == "move") r = {Op::Coordinate, kRoot, "", 0, EncodeRequest(r)};
    }
    frames_.push_back(EncodeForShard(shard_, r));
  }
}

void Stream::Prepare() {
  if (!options_.FileIO() && options_.workload != "stat" && options_.workload != "renew") {
    PrepareNames();
    return;
  }
  auto open = Send({Op::OpenFile, kRoot, Name(0), 0, {}, kOpenCreate | kOpenSingleWriter});
  Require(DecodeHandle(open.data, handle_) && (handle_.token & kSingleWriterToken), "exclusive handle");
  renew_ = Clock::now() + std::chrono::milliseconds(kFileLeaseMs / 3);
  if (options_.FileIO()) {
    PrepareData(true);
    latest_.resize(options_.Blocks());
  }
  if (options_.Writes()) {
    PrepareData(false);
    return;
  }
  std::mt19937_64 rng(seed_);
  for (size_t i = 0; i < options_.operations; ++i) {
    const bool read = options_.workload == "read";
    auto req = read ? Handle(Op::PRead, rng() % (options_.window ? options_.window : options_.Blocks()))
                    : Handle(options_.workload == "stat" ? Op::Lookup : Op::RenewFile);
    frames_.push_back(EncodeForShard(shard_, req, read, read));
  }
}

void Stream::Issue(size_t begin, size_t end) {
  latency_ns.clear();
  request_bytes = 0;
  const auto width = options_.Writes() ? options_.batch : 1;
  latency_ns.reserve((end - begin + width - 1) / width);
  for (auto i = begin; i < end; i += width) {
    Renew();
    const auto& frame = frames_.at(i / width);
    std::string wire;
    const auto start = Clock::now();
    auto status = node_.Receive(peer_, frame, wire);
    const auto elapsed = Clock::now() - start;
    Check(status, "receive");
    latency_ns.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
    request_bytes += frame.size();
    Reply reply;
    const bool read = options_.workload == "read";
    Check(DecodeReply(wire, reply, kMaxBatch, false, read), "reply");
    if (read)
      Require(reply.extents.size() == 1 && reply.extents.front().length == kMaxFileBytes, "expected a mapped block");
    if (options_.workload == "stat" || options_.workload == "lookup")
      Require(reply.entries.size() == 1, "missing attributes");
  }
}

void Stream::Finish() {
  if (options_.Writes()) {
    // Model an acknowledgement lost after commit, then a different peer
    // trying to reuse the same writer receipt. Neither may change the map.
    const auto& frame = frames_.back();
    for (auto sender : {peer_, peer_ + 1000}) {
      std::string result;
      Check(node_.Receive(sender, frame, result), "receipt retry");
      Reply reply;
      auto s = DecodeReply(result, reply);
      Require(s.code == (sender == peer_ ? KYTESTORE_OK : KYTESTORE_CONFLICT), "receipt ownership");
    }
    Release(writes_);
    std::string response;
    Check(node_.Receive(peer_, frame, response), "stale grant");
    Reply reply;
    Require(DecodeReply(response, reply).code == KYTESTORE_CONFLICT, "retired grant accepted");
  }
  if (handle_.token) {
    Send(Handle(Op::CloseFile));
    Send(Handle(Op::RenewFile), KYTESTORE_CLOSED);
  }
}

size_t Stream::Verify() {
  if (handle_.token) {
    auto reply = Send({Op::Lookup, kRoot, Name(0)});
    Require(reply.entries.size() == 1 && reply.entries[0].inode == handle_.inode &&
                reply.entries[0].size == (options_.FileIO() ? options_.file_mib * kMiB : 0),
            "incorrect file identity or size");
    if (!options_.FileIO()) return 1;
    const auto samples = std::min<uint64_t>(options_.sample, options_.Blocks());
    // Include a known overwritten block even for very sparse updates.
    std::mt19937_64 rng(seed_);
    for (uint64_t i = 0; i < samples; ++i) {
      uint64_t pos = i * options_.Blocks() / samples;
      if (i == 0 && samples < options_.Blocks() && options_.workload == "overwrite")
        pos = rng() % (options_.window ? options_.window : options_.Blocks());
      auto result = Send({Op::PRead, kRoot, Name(0), pos * kMaxFileBytes, {}, kMaxFileBytes});
      const auto ordinal = latest_[pos];
      auto id = ordinal ? writes_ : initial_;
      auto offset = (ordinal ? ordinal - 1 : pos) * Batch::kStride + kDataHeader;
      Require(result.extents.size() == 1, "missing extent");
      const auto& x = result.extents.front();
      Require(x.blob == id.low && x.cluster == id.high && x.offset == offset && x.target == 0 &&
                  x.length == kMaxFileBytes && x.size == kMaxFileBytes,
              "last-write mapping mismatch");
    }
    return samples;
  }
  const auto n = std::min(options_.sample, options_.operations);
  for (size_t i = 0; i < n; ++i) {
    auto k = i * options_.operations / n;
    const bool moved = options_.workload == "rename" || options_.workload == "move";
    Send({Op::Lookup, kRoot, Name(k)}, moved || options_.workload == "unlink" ? KYTESTORE_NOT_FOUND : KYTESTORE_OK);
    if (moved) node_.Call(peer_, Target(), {Op::Lookup, kRoot, Name(k, true)});
  }
  return n;
}
}  // namespace neofs::bench
