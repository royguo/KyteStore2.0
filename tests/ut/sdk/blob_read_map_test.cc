#include <sys/socket.h>
#include <unistd.h>

#include <cassert>
#include <thread>

#include "protocol/meta_io.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::blob_read_map {
using namespace meta_fixture;
using Wire = kyte::protocol::MetaIoWire;
using Socket = kyte::protocol::ControlSocket;
using Frame = kyte::protocol::ControlFrame::Frame;

// Force both overestimates and underestimates at block and group boundaries.
// Include a full hole at each block end and a singleton last block.
static void CheckIrregularMap(const ReadMapInfo& info) {
  constexpr uint64_t width = ReadMapBlock::kMaxGroups;
  for (bool short_first : {false, true}) {
    BlobReadMap map;
    map.info = info;
    map.info.eof = map.info.first;
    std::vector<uint64_t> starts;
    for (uint64_t i = 0; i <= width * 5; ++i) {
      if (!(i % width)) map.blocks.emplace_back().targets.push_back({{"node", "disk"}, {}});
      auto& b = map.blocks.back();
      const auto at = map.info.eof;
      const auto length = ((i < width || !(i % width)) == short_first) ? 1 : 13 + i % 7;
      const bool hole = (i + 1) % width == 0;
      starts.push_back(at);
      b.groups.push_back({at, i + 100, uint64_t(!hole)});
      b.chunk_ids.push_back(hole ? 0 : i + 7);
      b.unique_ids.push_back(hole ? 0 : i + 23);
      b.target_indices.push_back(0);
      if (hole) b.discarded.push_back({at, length});
      map.info.eof += length;
    }
    assert(map.Valid(info.blob));
    starts.push_back(map.info.eof);
    for (size_t i = 0; i + 1 < starts.size(); ++i) {
      const bool hole = (i + 1) % width == 0;
      for (auto at : {starts[i], starts[i + 1] - 1}) {
        auto r = map.Locate(at, UINT64_MAX);
        assert(r.group_id == i + 100 && r.offset == at - starts[i] && r.length == starts[i + 1] - at);
        assert(r.Discarded(at, 1) == hole && bool(r.target) == !hole && r.chunk_id == (hole ? 0 : i + 7));
      }
    }
  }
}

int Entry(int, char**) {
  Fixture f;
  BlobId id{};
  assert(f.a->CreateBlob(f.Mut(), {KYTESTORE_BLOB_MAX_CAPACITY_BYTES + 1, ReplicaType::Replica, "too-large", {}, 1}, id)
                 .code == KYTESTORE_OUT_OF_RANGE &&
         !id.low);
  assert(f.a->CreateBlob(f.Mut(), {KYTESTORE_BLOB_MAX_CAPACITY_BYTES, ReplicaType::Replica, "fragmented", {}, 1}, id)
             .ok());
  BlobReadMap empty;
  assert(f.a->OpenRead(f.call, id, empty).ok() && empty.Valid(id) && empty.blocks.empty());
  constexpr uint64_t first = KYTESTORE_BLOB_MAX_CAPACITY_BYTES - 1, count = ReadMapBlock::kMaxGroups + 3,
                     base = 1ULL << 58;
  assert(f.store
             .Run(f.call, true,
                  [&](Transaction& tx) -> Status {
                    auto b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    b.state.first_valid_offset = first;
                    b.state.sealed_prefix_end = first + count;
                    ++b.state.map_version;
                    tx.Put({Table::Blob, id.low}, b);
                    for (size_t i = 0; i < count; ++i) {
                      GroupRecord g;
                      g.state = GroupState::Sealed;
                      g.blob = id;
                      g.chunk.seal_length = g.chunk.mapped_length = 1;
                      auto& p = g.chunk.plan;
                      p.replica_type = ReplicaType::Replica;
                      p.replica_count = 1;
                      p.blob_start = first + i;
                      p.key = {base + i, i, 1};
                      p.writer_epoch = p.capacity_bytes = p.unit_capacity_bytes = 1;
                      p.replicas.emplace_back().target = {"node", "disk"};
                      p.replicas.back().unit_chunk_id = p.key.chunk_id;
                      p.replicas.back().unique_id = i + 1;
                      tx.Put({Table::Mapping, id.low, first + i}, base + i);
                      tx.Put({Table::Group, base + i}, std::move(g));
                    }
                    return {};
                  })
             .ok());
  BlobReadMap map;
  assert(f.b->OpenRead(f.call, id, map).ok() && map.Valid(id));
  CheckIrregularMap(map.info);
  assert(map.blocks.size() == 2 && map.blocks[0].targets.size() == 1 && map.blocks[1].targets.size() == 1);
  assert(map.info.eof == first + count && !map.Locate(first - 1, 1).target && !map.Locate(map.info.eof, 1).target);
  for (uint64_t i = count; i--;) {
    const auto r = map.Locate(first + i, 99);
    assert(r.chunk_id == base + i && r.group_end == first + i + 1 && !r.offset && r.length == 1 &&
           r.target->disk_id == "disk");
  }

  // Exercise the real first and continuation frames, including a truncated connection.
  const Wire::Header h{Wire::Op::OpenRead, id.high, 3'000'000};
  const kyte::v2::local::IoDeadline deadline(h.timeout_us);
  int pair[2];
  assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
  std::thread writer([&] {
    assert(Wire::SendReadMap(pair[1], h, map, deadline));
    ::close(pair[1]);
  });
  Frame frame;
  Wire::Header reply;
  std::string body;
  assert(Socket::Transfer(pair[0], frame, false, deadline) && Wire::Decode(frame, reply));
  assert(Wire::Receive(pair[0], reply, body, deadline));
  RowReader reader(body);
  Status status;
  uint32_t hint;
  reader(status, hint);
  const auto first_block = reader.bytes;
  assert(status.ok() && !hint && Wire::ReceiveReadMap(pair[0], h, reader, id, empty, deadline).ok());
  assert(empty.Locate(first + count - 1, 1).chunk_id == base + count - 1);
  writer.join();
  RowReader truncated(first_block);
  BlobReadMap previous;
  previous.info.map_version = 77;
  assert(Wire::ReceiveReadMap(pair[0], h, truncated, id, previous, deadline).code == client::Code::kUnavailable);
  assert(previous.info.map_version == 77 && previous.blocks.empty());
  memory::InstanceBudget budget(512);
  memory::InstanceBudget::Lease old(budget);
  old.Grow(37);
  RowReader limited(first_block);
  try {
    Wire::ReceiveReadMap(pair[0], h, limited, id, previous, deadline, &old);
    assert(false);
  } catch (const std::bad_alloc&) {
  }
  assert(old.Size() == 37 && budget.Used() == 37 && previous.info.map_version == 77);
  ::close(pair[0]);

  // Reject a malformed header before reading blocks or replacing a caller's budgeted snapshot.
  auto header = [&](uint64_t start, uint64_t end, uint64_t capacity, uint32_t blocks) {
    auto info = map.info;
    info.first = start;
    info.eof = end;
    info.capacity = capacity;
    RowWriter body;
    body(info, blocks);
    RowReader input(body.data);
    return Wire::ReceiveReadMap(-1, h, input, id, previous, deadline, &old).code;
  };
  for (auto code :
       {header(10, 9, 1, 1), header(0, UINT64_MAX, 1, 1), header(0, 0, KYTESTORE_BLOB_MAX_CAPACITY_BYTES + 1, 0),
        header(0, 0, 0, 0), header(first, first + 1, 1, 2), header(first, first + 1, 1, 0)})
    assert(code == client::Code::kProtocolError);
  assert(previous.info.map_version == 77 && old.Size() == 37 && budget.Used() == 37);
  assert(header(UINT64_MAX, UINT64_MAX, 1, 0) == client::Code::kOk && previous.Valid(id));

  Decision<RetainedStart> cut;
  assert(f.a->FTruncateBlob(f.Mut(), id, first + 2, cut).ok());
  assert(std::get<RetainedStart>(cut).first_valid_offset == first + 1);
  assert(f.b->OpenRead(f.call, id, map).ok() && map.Valid(id));
  assert(!map.Locate(first, 1).target && map.Locate(first + 1, 1).chunk_id == base + 1);

  // Losing a persisted group aborts the whole refresh. Previously verified routes survive.
  assert(f.store
             .Run(f.call, true,
                  [&](Transaction& tx) -> Status {
                    tx.Erase({Table::Group, base + count - 1});
                    return {};
                  })
             .ok());
  assert(f.a->OpenRead(f.call, id, map).code == KYTESTORE_CORRUPTION && map.Valid(id));
  auto& last = map.blocks.back();
  last.target_indices.back() = uint16_t(last.targets.size());
  assert(!map.Valid(id));
  return 0;
}
}  // namespace kytestore::tests::blob_read_map
