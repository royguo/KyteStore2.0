#include "format/direct.h"

#include "index/filesystem.h"
#include "memory.h"

namespace neofs::test {
namespace {
constexpr uint64_t peer = 91;
constexpr uint64_t length = kMaxFileBytes + kDataHeader;
Reply Execute(FileSystem& fs, Request r, int expected = KYTESTORE_OK, uint64_t from = peer) {
  Request received;
  CHECK(DecodeRequest(EncodeRequest(r), received));
  received.sender = from;
  fs.Attach(received);
  Reply reply;
  auto s = fs.Apply(received, reply);
  if (s.code != expected) std::fprintf(stderr, "direct op=%d expected=%d got=%d\n", int(r.op), expected, int(s.code));
  CHECK(s.code == expected);
  if (s.ok() && Mutates(r.op)) OK(fs.Commit(1));
  return reply;
}
direct::Transfer Allocate(FileSystem& fs) {
  auto reply = Execute(fs, {Op::AllocateData});
  Decoder d(reply.data);
  CHECK(d.U32() == direct::kVersion);
  SegmentId id{d.U64(), d.U64()};
  direct::Transfer t;
  t.op = Op::Create;
  auto& r = t.rows.emplace_back();
  r.name = "key";
  r.inode = d.U64() << 16;
  r.slices.push_back({0, kMaxFileBytes});
  t.parts.push_back({id, 0, length});
  CHECK(d.U32() == kMaxInlinedFileSize && d.Done());
  return t;
}
void Persist(Memory& disk, const direct::Transfer& t, char c) {
  Encoder e;
  BackPointer{t.rows.front().inode, 0, kMaxFileBytes}.Append(e);
  e.bytes.append(kMaxFileBytes, c);
  *disk.objects.at(t.parts.front().id) += e.bytes;
}
Request Publish(const direct::Transfer& t) { return {Op::PublishData, kRoot, "", 0, t.Encode()}; }
void Publication() {
  Config config;
  Memory disk;
  uint64_t now = 1000;
  direct::Transfer t;
  {
    FileSystem fs(config, disk, [&] { return now; });
    OK(fs.Open());
    Execute(fs, {Op::AllocateData}, KYTESTORE_INVALID_ARGUMENT, 0);
    t = Allocate(fs);
    auto r = Publish(t);
    CHECK(r.data.size() < 160 && Mutates(r.op) && ChangesReadView(r.op, 0));
    Execute(fs, r, KYTESTORE_OFFSET_MISMATCH);
    Execute(fs, {Op::Lookup, kRoot, "key"}, KYTESTORE_NOT_FOUND);
    Persist(disk, t, 'a');
    Execute(fs, r, KYTESTORE_CONFLICT, peer + 1);
    auto broken = r;
    broken.data.pop_back();
    Execute(fs, broken, KYTESTORE_INVALID_ARGUMENT);
    auto forged = t;
    forged.rows[0].inode += 1ull << 16;
    Execute(fs, Publish(forged), KYTESTORE_CONFLICT);
    forged = t;
    forged.rows[0].slices[0].size--;
    Execute(fs, Publish(forged), KYTESTORE_INVALID_ARGUMENT);
    auto out = Execute(fs, r);
    CHECK(out.entries.front().inode == t.rows.front().inode);
    Execute(fs, r, KYTESTORE_CONFLICT);
    OpenToken h;
    CHECK(DecodeHandle(Execute(fs, {Op::OpenFile, kRoot, "key", 0, {}, kOpenSingleWriter}).data, h));
    Request close{Op::CloseFile, h.inode, "_"};
    close.direct = true;
    close.token = h.token;
    Execute(fs, close);
    t.op = Op::PWrite;
    t.rows[0].name.clear();
    t.rows[0].token = h.token;
    t.parts[0].begin = length;
    t.parts[0].end = 2 * length;
    Persist(disk, t, 'b');
    auto rejected = Execute(fs, Publish(t));
    CHECK(rejected.results.size() == 1 && rejected.results[0].status.code == KYTESTORE_CLOSED);
    CHECK(Execute(fs, {Op::Read, kRoot, "key"}).data == std::string(kMaxFileBytes, 'a'));
    // The bytes of the rejected overwrite are garbage but remain accounted.
    CHECK(fs.Counters().data_bytes == 2 * length);
    auto stale = Allocate(fs);
    Persist(disk, stale, 'x');
    now += kFileLeaseMs;
    Execute(fs, Publish(stale), KYTESTORE_CONFLICT);
    t = Allocate(fs);
    Persist(disk, t, 'z');
  }
  FileSystem recovered(config, disk, [&] { return now; });
  OK(recovered.Open());
  Execute(recovered, Publish(t), KYTESTORE_CONFLICT);
  CHECK(Execute(recovered, {Op::Read, kRoot, "key"}).data == std::string(kMaxFileBytes, 'a'));
}
void CompareBeforePublish() {
  Memory disk;
  Config config;
  FileSystem fs(config, disk);
  OK(fs.Open());
  auto t = Allocate(fs);
  Persist(disk, t, 'a');
  Execute(fs, Publish(t));
  auto& row = t.rows.front();
  t.op = Op::PWrite;
  row.slices = {{10, 3}};
  auto part = t.parts.front();
  t.parts.clear();
  Execute(fs, {Op::InspectData, kRoot, "", 0, t.Encode()}, KYTESTORE_INVALID_ARGUMENT);
  OpenToken handle;
  CHECK(DecodeHandle(Execute(fs, {Op::OpenFile, kRoot, "key"}).data, handle));
  row.name.clear();
  row.token = handle.token;
  auto plan = Execute(fs, {Op::InspectData, kRoot, "", 0, t.Encode()});
  Decoder d(plan.data);
  CHECK(d.U64() == row.inode && row.basis.Decode(d) && d.Done());
  CHECK(row.basis.edges.size() == 1 && row.basis.edges.at(0).id == part.id);
  // A concurrent writer replaces the original block between Inspect and Publish.
  Execute(fs, {Op::PWrite, kRoot, "key", 11, "x"});
  t.parts = {{part.id, length, length * 2}};
  Persist(disk, t, 'b');
  auto rejected = Execute(fs, Publish(t));
  CHECK(rejected.results.size() == 1 && rejected.results[0].status.code == KYTESTORE_CONFLICT);
  std::string expected(kMaxFileBytes, 'a');
  expected[11] = 'x';
  CHECK(Execute(fs, {Op::Read, kRoot, "key"}).data == expected);
}
void BatchRecovery(bool durable) {
  Memory disk;
  Config config;
  {
    FileSystem fs(config, disk);
    OK(fs.Open());
    auto t = Allocate(fs);
    t.op = Op::Write;
    t.many = true;
    t.rows.resize(2);
    t.parts[0].end = 2 * length;
    Encoder data;
    for (size_t i = 0; i < 2; i++) {
      auto& row = t.rows[i];
      row.name = i ? "right" : "left";
      row.inode = Execute(fs, {Op::Create, kRoot, row.name, 0, "old"}).entries[0].inode;
      row.slices = {{0, kMaxFileBytes}};
      BackPointer{row.inode, 0, kMaxFileBytes}.Append(data);
      data.bytes.append(kMaxFileBytes, 'a' + i);
    }
    *disk.objects.at(t.parts[0].id) = std::move(data.bytes);
    auto r = Publish(t);
    r.sender = peer;
    Reply result;
    fs.Attach(r);
    OK(fs.Apply(r, result));
    CHECK(result.results.size() == 2 && result.results[0].status.ok() && result.results[1].status.ok());
    // A failed metadata sync leaves neither replacement visible. A lost
    // receipt after sync leaves both visible, even though the caller failed.
    disk.faults.fail_sync = !durable;
    disk.faults.lose_sync = durable;
    CHECK(!fs.Commit(1).ok());
  }
  disk.faults.fail_sync = false;
  disk.faults.lose_sync = false;
  FileSystem recovered(config, disk);
  OK(recovered.Open());
  for (size_t i = 0; i < 2; i++) {
    auto out = Execute(recovered, {Op::Read, kRoot, i ? "right" : "left"});
    CHECK(out.data == (durable ? std::string(kMaxFileBytes, 'a' + i) : "old"));
  }
}
void Bounds() {
  direct::Row row;
  direct::Transfer t;
  row.slices = {{0, kMaxFileBytes}};
  CHECK(t.Inspect(row, true) && !t.Inspect(row, false));
  t.many = true;
  CHECK(!t.Inspect(row, true));
  t.op = Op::Write;
  CHECK(!t.Inspect(row, true));
  row.slices = {{4090, 15}, {4091, 5}, {4096, 100}};
  direct::Layout blocks;
  uint64_t end = 0;
  CHECK(direct::Plan(Op::PWrite, row, blocks, end));
  CHECK(end == 4196 && blocks.size() == 2 && blocks[0].length == 4096 && blocks[1].length == 100);
  row.basis.size = INT64_MAX;
  CHECK(!direct::Plan(Op::Append, row, blocks, end));
  row.basis.edges[5] = {};
  CHECK(!direct::Plan(Op::PWrite, row, blocks, end));
}
}  // namespace
}  // namespace neofs::test

int main() {
  neofs::test::Publication();
  neofs::test::CompareBeforePublish();
  neofs::test::Bounds();
  neofs::test::BatchRecovery(false);
  neofs::test::BatchRecovery(true);
}
