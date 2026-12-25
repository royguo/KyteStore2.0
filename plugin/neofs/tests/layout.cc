#include <array>
#include <set>

#include "components/shard_assignment.h"
#include "format/superblock.h"
#include "memory.h"
#include "server/node_options.h"
#include "shard_routes.h"

namespace neofs::test {
static void MultiShardPlacement() {
  NodeOptions round_robin{.index = 1, .nodes = 3};
  OK(round_robin.Resolve(7));
  CHECK(round_robin.preferred == std::vector<uint16_t>({1, 4}));
  CHECK(round_robin.CachePages(400, 7, true) == 150 && round_robin.CachePages(400, 7, false) == 20);
  round_robin.takeover = false;
  CHECK(round_robin.CachePages(400, 7, true) == 200 && round_robin.CachePages(400, 7, false) == 0);
  for (auto bad : {NodeOptions{.index = 0}, NodeOptions{.nodes = 1}, NodeOptions{.index = 2, .nodes = 2},
                   NodeOptions{.index = 0, .nodes = 7}, NodeOptions{.preferred = {0}, .index = 0, .nodes = 1},
                   NodeOptions{.preferred = {1, 6}}})
    CHECK(bad.Resolve(6).code == KYTESTORE_INVALID_ARGUMENT);
  using components::AssignShards;
  using components::ShardMember;
  // Missing slots zero and three land on different survivors. CO may
  // allocate the peers in any order, including after a complete restart.
  std::vector<ShardMember> slots = {{}, {99, true}, {22, true}, {}, {99, true}, {22, true}};
  auto assignment = AssignShards(slots);
  CHECK(assignment.nodes == 2);
  CHECK(assignment.source == std::vector<uint16_t>({1, 1, 2, 2, 4, 5}));
  slots[3] = slots[0] = {100, true};
  assignment = AssignShards(slots);
  CHECK(assignment.nodes == 3);
  CHECK(assignment.source == std::vector<uint16_t>({0, 1, 2, 3, 4, 5}));
  slots = {{7, false}, {}, {7, false}, {}, {8, true}};
  assignment = AssignShards(slots);
  CHECK(assignment.nodes == 2);
  CHECK(assignment.source == std::vector<uint16_t>({0, 4, 2, 4, 4}));
  slots.back().takeover = false;
  CHECK(AssignShards(slots).source == std::vector<uint16_t>({0, 1, 2, 3, 4}));
  slots = {{}, {5, true}, {6, true}, {5, true}, {5, true}, {}};
  CHECK(AssignShards(slots).source == std::vector<uint16_t>({2, 1, 2, 3, 4, 2}));
  slots.assign(65535, {});
  CHECK(!AssignShards(slots).nodes);
  slots.back() = {1, true};
  assignment = AssignShards(slots);
  CHECK(assignment.nodes == 1 && assignment.source[0] == 65534 && assignment.source.back() == 65534);
}
static void Handoff() {
  // A and B can fail on the same slot without losing their other slots.
  std::array<kytestore::TopologyMember, 6> primaries{};
  for (size_t i = 0; i < 6; ++i) {
    primaries[i].sdk_id = 20 - i / 2;
    primaries[i].capabilities = kTakeover;
  }
  ShardMap map;
  std::vector<kytestore_topology_position_t> terms{{20, 7, 1, KYTESTORE_POSITION_READY},
                                                   {20, 8, 0, KYTESTORE_POSITION_READY}};
  map.Build(primaries, terms, 3);
  CHECK(map.Preferred(1) && map.Epoch(1) == 7 && map.Owner(1).sdk_id == 20);
  terms[0].state = KYTESTORE_POSITION_WITHDRAWN;
  map.Build(primaries, terms, 4);
  CHECK(map.Registered(1) == 20 && !map.Preferred(1) && map.Owner(1).sdk_id == 19 && !map.Epoch(1));
  CHECK(map.Preferred(0) && map.Epoch(0) == 8);
  terms.push_back({19, 6, 1, KYTESTORE_POSITION_READY});
  map.Build(primaries, terms, 5);
  CHECK(!map.Epoch(1));
  terms.back().epoch = 9;
  map.Build(primaries, terms, 6);
  CHECK(map.Epoch(1) == 9);
  terms.back().state = KYTESTORE_POSITION_RELEASED;
  map.Build(primaries, terms, 7);
  CHECK(map.Owner(1).sdk_id == 19 && !map.Epoch(1));
  terms.back().state = KYTESTORE_POSITION_WITHDRAWN;
  map.Build(primaries, terms, 8);
  CHECK(map.Owner(1).sdk_id == 18 && !map.Epoch(1));
  terms.push_back({18, 10, 1, KYTESTORE_POSITION_WITHDRAWN});
  map.Build(primaries, terms, 9);
  CHECK(!map.Owner(1).sdk_id && !map.Epoch(1));
  terms[0] = {20, 11, 1, KYTESTORE_POSITION_READY};
  map.Build(primaries, terms, 10);
  CHECK(map.Preferred(1) && map.Epoch(1) == 11 && map.Epoch(0) == 8);
  // Conflict at the maximum fence must not depend on ordering.
  terms.push_back({18, 11, 1, KYTESTORE_POSITION_READY});
  map.Build(primaries, terms, 11);
  CHECK(!map.Epoch(1));
}
static void AddressedRequests() {
  Request decoded;
  uint16_t shard;
  auto raw = EncodeRequest({Op::Stats});
  CHECK(!RequestShard(raw, 6, shard));
  auto frame = EncodeForShard(5, {Op::Stats});
  CHECK(frame.size() == raw.size());
  CHECK(RequestShard(frame, 6, shard) && shard == 5);
  CHECK(!RequestShard(frame, 5, shard));
  CHECK(!RequestShard(frame.substr(0, 4), 6, shard));
  CHECK(DecodePeerRequest(frame, decoded) && decoded.op == Op::Stats);
  CHECK(!DecodeRequest(frame, decoded));  // Never accept an addressed frame as a journal record.
  frame[3] = 0;
  CHECK(!DecodePeerRequest(frame, decoded));
  auto command = EncodeForShard(0, {Op::Transaction});
  CHECK(IsParticipantCommand(command) && !IsParticipantCommand(raw));
  auto data = EncodeForShard(65534, {Op::Create, kRoot, "key", 0, "payload"});
  CHECK(RequestShard(data, 65535, shard) && shard == 65534);
  CHECK(DecodePeerRequest(data, decoded) && decoded.Bytes() == "payload");
  CHECK(data.find(decoded.Bytes()) != std::string::npos);
  uint64_t target, source;
  std::string_view wire = data;
  CHECK(!TakeGrant(wire, target, source));
  BindGrant(data, UINT64_MAX);
  wire = data;
  CHECK(TakeGrant(wire, target, source) && target == UINT64_MAX && !source);
  CHECK(RequestShard(wire, UINT16_MAX, shard) && shard == UINT16_MAX - 1);
  CHECK(DecodePeerRequest(wire, decoded) && decoded.Bytes() == "payload" && !DecodeRequest(wire, decoded));
  BindGrant(command, 11, 27);
  wire = command;
  CHECK(TakeGrant(wire, target, source) && target == 11 && source == 27 && IsParticipantCommand(wire));
  for (size_t n = 0; n < 21; ++n) {
    wire = std::string_view(command).substr(0, n);
    CHECK(!TakeGrant(wire, target, source));
  }
  for (auto op : {Op::Stats, Op::Transaction}) {
    auto missing = EncodeForShard(0, {op});
    BindGrant(missing, op == Op::Stats ? 0 : 1, 0);
    wire = missing;
    CHECK(!TakeGrant(wire, target, source));
  }
}
// Exercise sharding independent of transport, including non-power-of-two widths and exhausted IDs.
static void FixedPlacement() {
  for (uint16_t shards : {2, 3, 7, 64, 65535}) {
    for (uint16_t width : {uint16_t{2}, static_cast<uint16_t>(shards > 3 ? shards - 1 : shards), shards}) {
      for (Inode next : std::array<Inode, 5>{1, 103, Inode{1} << 40, kSequenceLimit - 1, kSequenceLimit}) {
        const auto sequence = StripedSequence(next, shards, width);
        CHECK(sequence >= next && sequence - next <= static_cast<unsigned>(shards - 2));
        if (sequence >= kSequenceLimit) continue;
        const auto dir = kStriped | (sequence << 16) | (shards - 1);
        const auto selection = Placement(dir, shards);
        CHECK(selection.Size() == width && Sequence(dir) == sequence);
        for (uint32_t j = 0; j < width; ++j) {
          const auto owner = selection.At(j);
          CHECK(owner < shards && selection.Slot(owner) == j);
          CHECK(RouteRank(dir, j, shards) == owner);
          CHECK(Validate({Op::List, dir, "", 0, "", 1}, owner, shards).ok());
          if (width == shards) CHECK(owner == j);
        }
      }
    }
  }
  CHECK(StripedSequence(kSequenceLimit - 1, 4, 4) >= kSequenceLimit);
  Request r{Op::MkdirStriped, kRoot, "wide"};
  r.stripe_count = 3;
  auto wire = EncodeRequest(r);
  Request decoded;
  CHECK(DecodeRequest(wire, decoded) && decoded.stripe_count == 3);
  for (size_t n = 0; n < wire.size(); ++n) CHECK(!DecodeRequest(std::string_view(wire).substr(0, n), decoded));
  // Removing a wire opcode shifts later opcodes. Never reinterpret an older request.
  wire[3] = 14;
  CHECK(!DecodeRequest(wire, decoded));
  CHECK(DecodeRequest(EncodeRequest({Op::Lookup, kRoot, "other"}), decoded) && !decoded.stripe_count);
  for (uint16_t invalid : {1, 5, 65535}) {
    r.stripe_count = invalid;
    CHECK(Validate(r, Route(kRoot, r.name, 4), 4).code == KYTESTORE_INVALID_ARGUMENT);
  }
  r.op = Op::Mkdir;
  r.stripe_count = 2;
  CHECK(Validate(r, Route(kRoot, r.name, 4), 4).code == KYTESTORE_INVALID_ARGUMENT);
}

static std::string OnShard(Inode parent, std::string name, uint16_t owner, uint16_t count) {
  for (unsigned i = 0; i < 4096; ++i) {
    auto candidate = name + std::to_string(i);
    if (Route(parent, candidate, count) == owner) return candidate;
  }
  CHECK(false);
  return {};
}

static void NestedPlacement() {
  Config c;
  c.options.shard_count = 4;
  Memory disk;
  FileSystem db(c, disk);
  OK(db.Open());
  const auto name = OnShard(kRoot, "parent", 0, 4);
  const auto ancestor = Run(db, {Op::Mkdir, kRoot, name}).entries[0].inode;
  auto child = Run(db, {Op::Mkdir, ancestor, "child"}).entries[0].inode;
  Request mkdir{Op::MkdirStriped, child, "nested"};
  mkdir.stripe_count = 3;
  auto striped = Run(db, mkdir).entries[0].inode;
  CHECK(IsStriped(striped) && Placement(striped, 4).Size() == 3);
  auto before = db.Counters().appends;
  mkdir.stripe_count = 2;
  Run(db, mkdir, KYTESTORE_ALREADY_EXISTS);
  Run(db, {Op::Rmdir, child, "nested"}, KYTESTORE_UNSUPPORTED);
  CHECK(db.Counters().appends == before);
  // A same-parent rename does not change the placement of the directory.
  Run(db, {Op::Rename, child, "nested", child, "new"});
  CHECK(Run(db, {Op::Lookup, child, "new"}).entries[0].inode == striped);
  Run(db, {Op::Rename, child, "new", child, "nested"});

  // A remote anchor can be below our subtree on another shard. Losing its
  // ancestry on replay must not turn a potential cycle into a successful move.
  const auto remote = kStriped | (Inode{3} << 16) | 1;
  auto target = OnShard(remote, "cycle", 0, 4);
  Request hazard{Op::Rename, kRoot, name, remote, target};
  db.Attach(hazard);
  Run(db, hazard, KYTESTORE_UNSUPPORTED);
  db.Attach({Op::Lookup});
  FileSystem recovered(c, disk);
  OK(recovered.Open());
  CHECK(Run(recovered, {Op::Lookup, child, "nested"}).entries[0].inode == striped);
  recovered.Attach(hazard);
  Run(recovered, hazard, KYTESTORE_UNSUPPORTED);
  auto dest_name = OnShard(kRoot, "dest", 0, 4);
  auto dest = Run(recovered, {Op::Mkdir, kRoot, dest_name}).entries[0].inode;
  // A parent change on a multi-shard filesystem requires the distributed
  // transaction coordinator, even for two names local to this owner.
  Run(recovered, {Op::Rename, ancestor, "child", dest, "moved"}, KYTESTORE_UNSUPPORTED);
  CHECK(Run(recovered, {Op::Lookup, ancestor, "child"}).entries[0].inode == child);
  Run(recovered, {Op::Lookup, dest, "moved"}, KYTESTORE_NOT_FOUND);
  FileSystem again(c, disk);
  OK(again.Open());
  CHECK(!again.Confirmed(remote));
  CHECK(Run(again, {Op::Lookup, child, "nested"}).entries[0].inode == striped);
  again.Attach(hazard);
  Run(again, hazard, KYTESTORE_UNSUPPORTED);
}

static void Spread() {
  // Repeated sibling creation shares a home, but must not force every directory onto the same pair.
  Config c;
  c.options.shard_count = 7;
  Memory disk;
  FileSystem db(c, disk);
  OK(db.Open());
  const auto parent = Run(db, {Op::Mkdir, kRoot, OnShard(kRoot, "sibling", 0, 7)}).entries[0].inode;
  std::array<unsigned, 7> usage{};
  bool wrapped = false;
  for (unsigned i = 0; i < 280; ++i) {
    Request r{Op::MkdirStriped, parent, "dir-" + std::to_string(i)};
    r.stripe_count = 2;
    auto dir = Run(db, r).entries[0].inode;
    const auto range = Placement(dir, 7);
    CHECK(range.Size() == 2);
    wrapped |= range.At(0) > range.At(1);
    for (uint16_t s = 0; s < 7; ++s) {
      auto status = Validate({Op::List, dir, "", 0, "", 5}, s, 7);
      if (range.Contains(s)) {
        OK(status);
        ++usage[s];
      } else
        CHECK(status.code == KYTESTORE_INVALID_ARGUMENT);
    }
  }
  CHECK(wrapped);
  for (auto count : usage) CHECK(count > 40 && count < 120);
  std::printf("280 sibling directories, two stripes each:");
  for (auto count : usage) std::printf(" %u", count);
  std::puts("");
}

static void Superblock() {
  Config c;
  CHECK(c.options.shard_count == 1);
  c.options.shard_count = 17;
  c.capacity_bytes = 123456789012345ULL;
  c.rpc_merge_filesize_upper_limit = 65536;
  c.options.namespace_id = 9;
  const SegmentId identity{171, 1234};
  const auto expected = format::Describe(c, identity);
  auto bytes = format::Encode(expected);
  CHECK(bytes.size() == format::kSuperblockBytes);
  FilesystemInfo got;
  OK(format::Decode(bytes, identity, 9, got));
  CHECK(got == expected);
  for (size_t i = 0; i < bytes.size(); ++i) {
    CHECK(format::Decode(std::string_view(bytes).substr(0, i), identity, 9, got).code == KYTESTORE_CORRUPTION);
    if (i < 4 || (i >= 16 && i < 42)) {
      bytes[i] ^= 1;
      CHECK(format::Decode(bytes, identity, 9, got).code == KYTESTORE_CORRUPTION);
      bytes[i] ^= 1;
    }
  }
  CHECK(format::Decode(bytes, {172, 1234}, 9, got).code == KYTESTORE_CORRUPTION);
  CHECK(format::Decode(bytes, {171, 1235}, 9, got).code == KYTESTORE_CORRUPTION);
  CHECK(format::Decode(bytes, identity, 8, got).code == KYTESTORE_CORRUPTION);
  auto bad = expected;
  ++bad.version;
  CHECK(format::Decode(format::Encode(bad), identity, 9, got).code == KYTESTORE_UNSUPPORTED);
  for (size_t offset : {6, 7, 8}) {
    auto incompatible = bytes;
    // Bits zero and one select symbolic links and inode attributes.
    incompatible[offset] ^= offset == 8 ? 4 : 1;
    CHECK(format::Decode(incompatible, identity, 9, got).code == KYTESTORE_UNSUPPORTED);
  }
  for (unsigned i = 0; i < 6; ++i) {
    bad = expected;
    if (!i) bad.shard_count = 0;
    if (i == 1) bad.segment_bytes = 32767;
    if (i == 2) bad.segments = kMaxSegments + 1;
    if (i == 3) bad.segments = 0;
    if (i == 4) bad.rpc_merge_filesize_upper_limit = kMaxFileBytes - 1;
    if (i == 5) bad.rpc_merge_filesize_upper_limit = kMaxRpcMergeFileSizeUpperLimit + 1;
    CHECK(format::Decode(format::Encode(bad), identity, 9, got).code == KYTESTORE_CORRUPTION);
  }
  CHECK(got == expected);
  Config requested;
  requested.options.namespace_id = 9;
  requested.shard = 16;
  requested.cache_pages = 7;
  requested.inlined_filesize_upper_limit = 512;
  CHECK(format::Resolve(requested, {.shards = true}, got).code == KYTESTORE_CONFLICT);
  CHECK(format::Resolve(requested, {.rpc_merge_filesize_upper_limit = true}, got).code == KYTESTORE_CONFLICT);
  OK(format::Resolve(requested, {}, got));
  CHECK(requested.rpc_merge_filesize_upper_limit == 65536);
  CHECK(requested.inlined_filesize_upper_limit == 512);
  CHECK(format::Encode(format::Describe(requested, identity)) == bytes);
  CHECK(requested.cache_pages == 7 && requested.options.shard_count == 17);
  requested.shard = 17;
  CHECK(format::Resolve(requested, {}, got).code == KYTESTORE_INVALID_ARGUMENT);
}

static std::string Name(bool upper, unsigned n) {
  auto name = "file-" + std::to_string(n);
  while (bool(DirectoryHash(name) >> 63) != upper) name += "x";
  return name;
}
static void LocalMoves(bool cached) {
  Config c;
  c.cache_pages = cached ? 32 : 0;
  Memory disk;
  FileSystem db(c, disk);
  OK(db.Open());
  auto dir = Run(db, {Op::Mkdir, kRoot, "d"}).entries.front().inode;
  auto other = Run(db, {Op::Mkdir, kRoot, "other"}).entries.front().inode;
  auto low = Name(false, 0), high = Name(true, 1), child = Name(true, 2), last = Name(false, 3);
  auto nested = Run(db, {Op::Mkdir, dir, child}).entries.front().inode;
  Run(db, {Op::Create, nested, "a"});
  Request create{Op::Create, dir};
  create.batch = {{low, "a"}, {high, "b"}, {low, "c"}};
  auto batch = Run(db, create);
  CHECK(batch.results[2].status.code == KYTESTORE_ALREADY_EXISTS);
  Run(db, {Op::Write, dir, low, 0, "d"});
  Run(db, {Op::Create, dir, high}, KYTESTORE_ALREADY_EXISTS);
  Run(db, {Op::Rename, dir, high, dir, low}, KYTESTORE_ALREADY_EXISTS);
  CHECK(Run(db, {Op::List, dir, "", 0, "", 10}).entries.size() == 3);
  Run(db, {Op::Unlink, dir, high});
  Run(db, {Op::Create, dir, high, 0, "v"});
  auto cursor = Run(db, {Op::List, dir, "", 0, "", 1}).entries.front().name;
  auto before = db.Counters();
  Run(db, {Op::Create, dir, last, 0, "e"});
  CHECK(db.Counters().appends == before.appends + 1 && db.Counters().syncs == before.syncs + 1);
  CHECK(db.Counters().content_ranges == before.content_ranges && db.Counters().data_appends == before.data_appends);
  CHECK(Run(db, {Op::List, other, "", 0, "", 10}).entries.empty());
  auto resumed = Run(db, {Op::List, dir, cursor, 0, "", 10});
  for (const auto& row : resumed.entries) CHECK(Key(row.name) > Key(cursor));
  Run(db, {Op::Rename, dir, low, dir, Name(true, 4)});
  Run(db, {Op::Lookup, dir, low}, KYTESTORE_NOT_FOUND);
  Run(db, {Op::Rename, dir, Name(true, 4), other, "k"});
  Run(db, {Op::Lookup, dir, Name(true, 4)}, KYTESTORE_NOT_FOUND);
  Run(db, {Op::Replace, dir, last, dir, high});
  Run(db, {Op::Lookup, dir, last}, KYTESTORE_NOT_FOUND);
  CHECK(Run(db, {Op::Read, dir, high}).data == "e");
  Run(db, {Op::Rename, kRoot, "d", other, "moved"});
  FileSystem reopened(c, disk);
  OK(reopened.Open());
  for (auto id : {dir, other}) CHECK(Run(reopened, {Op::List, id, "", 0, "", 10}).entries.size() == 2);
  Run(reopened, {Op::Lookup, kRoot, "d"}, KYTESTORE_NOT_FOUND);
  CHECK(Run(reopened, {Op::Read, nested, "a"}).data.empty());
  CHECK(Run(reopened, {Op::Lookup, other, "moved"}).entries[0].inode == dir);
  CHECK(Run(reopened, {Op::Read, other, "k"}).data == "d");
  Run(reopened, {Op::Unlink, nested, "a"});
  Run(reopened, {Op::Rmdir, dir, child});
  Run(reopened, {Op::Unlink, dir, high});
  CHECK(Run(reopened, {Op::List, dir, "", 0, "", 10}).entries.empty());
  c.pack_on_open = true;
  FileSystem packed(c, disk);
  OK(packed.Open());
  CHECK(Run(packed, {Op::List, dir, "", 0, "", 10}).entries.empty());
  Run(packed, {Op::Create, dir, high, 0, "x"});
  Run(packed, {Op::Create, dir, last, 0, "y"});
  CHECK(Run(packed, {Op::List, dir, "", 0, "", 10}).entries.size() == 2);
  Run(packed, {Op::Unlink, dir, high});
  Run(packed, {Op::Unlink, dir, last});
  Run(packed, {Op::Rmdir, other, "moved"});
  FileSystem cleared(c, disk);
  OK(cleared.Open());
  Run(cleared, {Op::List, dir, "", 0, "", 1}, KYTESTORE_NOT_FOUND);
}

// A replacement must never expose half of a move. Simulate every prefix of a
// two-parent commit, including loss of the Sync reply after the whole frame.
static void FailedMove(bool uncertain) {
  Config c;
  Memory disk;
  FileSystem db(c, disk);
  OK(db.Open());
  const auto a = Run(db, {Op::Mkdir, kRoot, "a"}).entries[0].inode;
  const auto b = Run(db, {Op::Mkdir, kRoot, "b"}).entries[0].inode;
  const auto source = Run(db, {Op::Create, a, "src", 0, "incoming"}).entries[0].inode;
  const auto target = Run(db, {Op::Create, b, "dst", 0, "previous"}).entries[0].inode;
  const auto begin = disk.head->size();
  Reply r;
  OK(db.Apply({Op::Replace, a, "src", b, "dst"}, r));
  disk.faults.fail_sync = !uncertain;
  disk.faults.lose_sync = uncertain;
  auto status = db.Commit(1);
  CHECK(status.code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(status.cause_code == (uncertain ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_IO_ERROR));
  disk.faults = {};
  CHECK((disk.head->size() > begin) == uncertain);
  for (size_t end = begin; end <= disk.head->size(); ++end) {
    Memory torn = disk;
    torn.objects[torn.active] = torn.head = std::make_shared<std::string>(disk.head->substr(0, end));
    FileSystem recovered(c, torn);
    OK(recovered.Open());
    const bool committed = uncertain && end == disk.head->size();
    if (committed) {
      Run(recovered, {Op::Lookup, a, "src"}, KYTESTORE_NOT_FOUND);
    } else {
      CHECK(Run(recovered, {Op::Lookup, a, "src"}).entries[0].inode == source);
      CHECK(Run(recovered, {Op::Read, a, "src"}).data == "incoming");
    }
    CHECK(Run(recovered, {Op::Lookup, b, "dst"}).entries[0].inode == (committed ? source : target));
    CHECK(Run(recovered, {Op::Read, b, "dst"}).data == (committed ? "incoming" : "previous"));
  }
}

// Validate the service path without trusting the SDK to reject mixed placements.
static void CrossShardMoves() {
  Config c;
  c.options.shard_count = 4;
  Memory disk;
  FileSystem db(c, disk);
  OK(db.Open());
  const auto src = OnShard(kRoot, "before", 0, 4);
  const auto local = OnShard(kRoot, "after", 0, 4);
  const auto remote = OnShard(kRoot, "other", 1, 4);
  const auto dir = Run(db, {Op::Mkdir, kRoot, OnShard(kRoot, "dir", 0, 4)}).entries[0].inode;
  const auto id = Run(db, {Op::Create, kRoot, src, 0, "value"}).entries[0].inode;
  const auto before = db.Counters();
  for (auto op : {Op::Rename, Op::Replace}) {
    Run(db, {op, kRoot, src, kRoot, remote}, KYTESTORE_UNSUPPORTED);
    Run(db, {op, kRoot, remote, dir, "file"}, KYTESTORE_INVALID_ARGUMENT);
    Request mixed{op, kRoot, "", kRoot};
    mixed.batch = {{src, local}, {local, remote}};
    Run(db, mixed, KYTESTORE_UNSUPPORTED);
    mixed.batch.back().data = "invalid/name";
    Run(db, mixed, KYTESTORE_INVALID_ARGUMENT);
  }
  CHECK(db.Counters().appends == before.appends && db.Counters().mutations == before.mutations);
  Run(db, {Op::Lookup, kRoot, local}, KYTESTORE_NOT_FOUND);
  CHECK(Run(db, {Op::Lookup, kRoot, src}).entries[0].inode == id);
  // A striped parent and a local parent can share an owner for this name.
  Run(db, {Op::Rename, kRoot, src, dir, remote});
  FileSystem reopened(c, disk);
  OK(reopened.Open());
  Run(reopened, {Op::Lookup, kRoot, src}, KYTESTORE_NOT_FOUND);
  CHECK(Run(reopened, {Op::Lookup, dir, remote}).entries[0].inode == id);
  CHECK(Run(reopened, {Op::Read, dir, remote}).data == "value");
}

// A batch move changes the bindings only. Verify inode identity and content
// after a cold remount, with both inline and external file data.
static void NoCopy() {
  Config c;
  c.cache_pages = 0;
  Memory disk;
  FileSystem db(c, disk);
  OK(db.Open());
  auto from = Run(db, {Op::Mkdir, kRoot, "a"}).entries.front().inode;
  auto to = Run(db, {Op::Mkdir, kRoot, "b"}).entries.front().inode;
  constexpr unsigned lengths[] = {1, 2, 127, 128, 129, 4096};
  Request create{Op::Create, from}, move{Op::Rename, from, "", to};
  for (unsigned i = 0; i < std::size(lengths); ++i) {
    auto name = Name(i % 2, i);
    create.batch.push_back({name, std::string(lengths[i], char(i + 1))});
    move.batch.push_back({name, Name(!(i % 2), i + 10)});
  }
  auto rows = Run(db, create);
  auto prior = db.Counters();
  auto moved = Run(db, move);
  CHECK(Run(db, {Op::List, from, "", 0, "", kMaxList}).entries.empty());
  CHECK(Run(db, {Op::List, to, "", 0, "", kMaxList}).entries.size() == create.batch.size());
  for (const auto& result : moved.results) OK(result.status);
  CHECK(db.Counters().content_ranges == prior.content_ranges &&
        db.Counters().data_gc_read_bytes == prior.data_gc_read_bytes);
  CHECK(db.Counters().data_appends == prior.data_appends);
  CHECK(db.Counters().data_syncs == prior.data_syncs);
  FileSystem recovered(c, disk);
  OK(recovered.Open());
  for (unsigned i = 0; i < move.batch.size(); ++i) {
    Run(recovered, {Op::Read, from, move.batch[i].name}, KYTESTORE_NOT_FOUND);
    CHECK(Run(recovered, {Op::Lookup, to, move.batch[i].data}).entries[0].inode == rows.results[i].entry.inode);
    CHECK(Run(recovered, {Op::Read, to, move.batch[i].data}).data == create.batch[i].data);
  }
}

static void FullHead(uint32_t segments) {
  Config c;
  c.capacity = 32768;
  c.cache_pages = 0;
  c.segments = segments;
  Memory disk;
  FileSystem db(c, disk);
  OK(db.Open());
  const std::string bytes(4096, 'z');
  std::string a = "a", b = "b";
  auto inode = Run(db, {Op::Create, kRoot, a, 0, bytes}).entries[0].inode;
  auto old = disk.active;
  const auto data = db.Counters().data_appends;
  for (size_t i = 0; i < 1024 && old == disk.active; ++i) {
    Run(db, {Op::Rename, kRoot, a, kRoot, b});
    std::swap(a, b);
  }
  CHECK(old != disk.active && db.Counters().collections > 0);
  CHECK(db.Counters().data_appends == data && db.Counters().content_ranges == 0);
  CHECK(Run(db, {Op::Read, kRoot, a}).data == bytes);
  Run(db, {Op::Lookup, kRoot, b}, KYTESTORE_NOT_FOUND);
  FileSystem reopened(c, disk);
  OK(reopened.Open());
  CHECK(Run(reopened, {Op::Lookup, kRoot, a}).entries[0].inode == inode);
  CHECK(Run(reopened, {Op::Read, kRoot, a}).data == bytes);
}

static void LargeDirectory() {
  Config c;
  c.cache_pages = 0;
  Memory disk;
  FileSystem db(c, disk);
  OK(db.Open());
  auto dir = Run(db, {Op::Mkdir, kRoot, "large"}).entries[0].inode;
  auto dest = Run(db, {Op::Mkdir, kRoot, "dest"}).entries[0].inode;
  Run(db, {Op::Create, dest, "existing", 0, "keep"});
  std::vector<Position> ordered;
  for (uint64_t i = 0; i < 320000; ++i) ordered.push_back(Key("sample-" + std::to_string(i)));
  std::sort(ordered.begin(), ordered.end());
  for (size_t i = 0; i < ordered.size();) {
    Request batch{Op::Create, dir};
    while (i < ordered.size() && batch.batch.size() < kCreateItems)
      batch.batch.push_back({ordered[i++].name, "sample"});
    auto created = Run(db, batch);
    for (const auto& r : created.results) OK(r.status);
  }
  // The first move can pay for a checkpoint left by the preceding creates.
  // Repeat the move to distinguish repacking from scanning the child index.
  auto move = [&](Request request) {
    const auto before = db.Counters();
    Run(db, request);
    const auto after = db.Counters();
    CHECK(after.data_appends == before.data_appends && after.content_ranges == before.content_ranges);
    CHECK(after.data_gc_bytes == before.data_gc_bytes && after.data_gc_read_bytes == before.data_gc_read_bytes);
    CHECK(after.appends == before.appends + 1 && after.syncs == before.syncs + 1);
    CHECK(after.appended_bytes - before.appended_bytes < kPageBytes);
    if (after.collections == before.collections) CHECK(after.page_reads - before.page_reads < before.pages);
    std::printf(
        "move files=%zu pages=%lu page_reads=%lu append_bytes=%lu appends=%lu syncs=%lu checkpoint_bytes_written=%lu "
        "collections=%lu\n",
        ordered.size(), after.pages, after.page_reads - before.page_reads, after.appended_bytes - before.appended_bytes,
        after.appends - before.appends, after.syncs - before.syncs, after.copied_bytes - before.copied_bytes,
        after.collections - before.collections);
  };
  move({Op::Rename, kRoot, "large", dest, "published"});
  move({Op::Rename, dest, "published", kRoot, "large"});
  move({Op::Rename, kRoot, "large", dest, "published"});
  FileSystem reopened(c, disk);
  OK(reopened.Open());
  Run(reopened, {Op::Lookup, kRoot, "large"}, KYTESTORE_NOT_FOUND);
  CHECK(Run(reopened, {Op::Lookup, dest, "published"}).entries[0].inode == dir);
  CHECK(Run(reopened, {Op::Read, dest, "existing"}).data == "keep");
  for (size_t i = 0; i < ordered.size(); i += 997)
    CHECK(Run(reopened, {Op::Read, dir, ordered[i].name}).data == "sample");
  std::string cursor;
  size_t i = 0;
  for (;;) {
    auto page = Run(reopened, {Op::List, dir, cursor, 0, "", kMaxList});
    for (const auto& row : page.entries) CHECK(i < ordered.size() && ordered[i++].name == row.name);
    if (!page.more) break;
    cursor = page.entries.back().name;
  }
  CHECK(i == ordered.size());
}
}  // namespace neofs::test
int main(int argc, char** argv) {
  using namespace neofs::test;
  MultiShardPlacement();
  Handoff();
  AddressedRequests();
  Superblock();
  FixedPlacement();
  NestedPlacement();
  Spread();
  CrossShardMoves();
  NoCopy();
  FullHead(1);
  FullHead(2);
  if (argc == 2 && std::string_view(argv[1]) == "--scale") LargeDirectory();
  for (bool on : {false, true}) {
    LocalMoves(on);
    FailedMove(on);
  }
  std::puts("NeoFS superblock, fixed placement, atomic moves and torn commit recovery passed");
}
