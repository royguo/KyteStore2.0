#include "format/direct.h"
#include "fsck/check.h"
#include "owner.h"

namespace neofs::test {
namespace {
using fsck::Result;
struct Offline final : fsck::Source {
  explicit Offline(Memory& disk) : disks{&disk} {}
  std::vector<Memory*> disks;
  bool busy = false, remount = false;
  unsigned visits = 0;
  bool unpublished = false;
  unsigned missing_visits = 0;
  Status Inspect(uint16_t shard, fsck::Anchor& out) override {
    if (busy) return Error(KYTESTORE_BUSY);
    if (unpublished) return Error(KYTESTORE_NOT_FOUND);
    auto& disk = *disks.at(shard);
    ++visits;
    out = {1u + (remount && visits > disks.size()), disk.active, disk.head->size()};
    if (visits <= missing_visits) return Error(KYTESTORE_NOT_FOUND);
    return {};
  }
  Status Inventory(uint16_t shard, std::set<SegmentId>& out) override {
    for (auto& [id, _] : disks.at(shard)->objects) out.insert(id);
    return {};
  }
  Status Open(SegmentId id, std::unique_ptr<Segment>& out) override {
    for (auto* disk : disks)
      if (disk->objects.contains(id)) return disk->Open(id, out);
    return Error(KYTESTORE_NOT_FOUND);
  }
  auto Images() {
    std::map<SegmentId, std::string> images;
    for (auto* disk : disks)
      for (auto& [id, bytes] : disk->objects) CHECK(images.emplace(id, *bytes).second);
    return images;
  }
  fsck::Report Check(Result expected, uint64_t limit = 10000, uint32_t pages = 8) {
    visits = 0;
    Config c;
    c.options.shard_count = disks.size();
    c.cache_pages = pages;
    auto before = Images();
    auto report = fsck::Check(*this, c, limit);
    if (report.result != expected)
      std::fprintf(stderr, "result=%d expected=%d stage=%s inode=%lu status=%d %s\n", int(report.result), int(expected),
                   report.stage, report.inode, report.status.code, report.status.message.c_str());
    CHECK(report.result == expected && before == Images());
    return report;
  }
};

// Stage logically inconsistent but well-framed WAL images through the real codec.
void Edit(Memory& disk, Config c, auto apply) {
  Parents parents(c.shard);
  Journal journal(c, disk);
  OK(journal.Recover(parents, {}));
  Tables t(journal);
  apply(t);
  OK(t.Stage(c.capacity));
  OK(journal.Commit(1));
}

void Bindings() {
  Owner o;
  auto dir = o.Call({Op::Mkdir, kRoot, "sub"}).entries.at(0).inode;
  auto file = o.Call({Op::Create, dir, "file", 0, "small"}).entries.at(0).inode;
  o.Call({Op::Link, dir, "file", kRoot, "alias"});
  Offline src(o.disk);
  auto report = src.Check(Result::Clean);
  CHECK(report.names == 3 && report.files == 1 && report.directories == 2);
  CHECK(src.Check(Result::Incomplete, 1).status.code == KYTESTORE_NO_SPACE);
  src.busy = true;
  CHECK(!src.Check(Result::Incomplete).checked);
  src.busy = false;
  o.disk.faults.read_timeouts = 3;
  CHECK(src.Check(Result::Incomplete).status.code == KYTESTORE_IO_TIMEOUT);
  src.Check(Result::Clean);
  o.fs.reset();
  Edit(o.disk, o.config, [&](Tables& t) {
    std::string bytes;
    OK(t.Get(kInodes, file, 0, bytes));
    File f;
    CHECK(f.Decode(bytes) && f.nlink == 2);
    f.nlink = 1;
    OK(t.Put(kInodes, file, 0, f.Encode()));
  });
  CHECK(src.Check(Result::Corrupt).inode == file);
  src.remount = true;
  CHECK(src.Check(Result::Incomplete).status.code == KYTESTORE_CONFLICT);
}

void PublishedHead() {
  Owner o;
  Offline src(o.disk);
  src.unpublished = true;
  CHECK(src.Check(Result::Incomplete).status.code == KYTESTORE_NOT_FOUND);
  src.unpublished = false;
  src.missing_visits = 1;
  CHECK(src.Check(Result::Incomplete).status.code == KYTESTORE_CONFLICT);
  src.missing_visits = 2;
  auto damaged = src.Check(Result::Corrupt);
  CHECK(damaged.status.cause_code == KYTESTORE_NOT_FOUND && damaged.blob == o.disk.active);
  src.remount = true;
  CHECK(src.Check(Result::Incomplete).status.code == KYTESTORE_CONFLICT);
}

void PhysicalRecords() {
  Owner o;
  o.Call({Op::Create, kRoot, "a", 0, std::string(kMaxFileBytes, 'x')});
  o.Call({Op::Append, kRoot, "a", 0, std::string(kMaxFileBytes, 'y')});
  o.Call({Op::PWrite, kRoot, "a", 10 * kMaxFileBytes, "sparse"});
  auto id = o.disk.data_ids.front();
  auto& bytes = *o.disk.objects.at(id);
  Offline src(o.disk);
  CHECK(src.Check(Result::Clean).records == 3);
  // Corrupt only the second header inside the merged mapping.
  auto p = kMaxFileBytes + kDataHeader + sizeof(uint32_t);
  bytes.at(p) ^= 1;
  CHECK(src.Check(Result::Corrupt).offset == kMaxFileBytes + kDataHeader);
  bytes.at(p) ^= 1;
  o.disk.faults.damaged = &bytes;
  o.disk.faults.bad_offset = kDataHeader + 42;
  CHECK(src.Check(Result::Corrupt).status.code == KYTESTORE_CRC_FAILED);
  o.disk.faults.damaged = nullptr;
  o.disk.objects[{1, 987654}] = std::make_shared<std::string>("leftover");
  CHECK(src.Check(Result::Clean).candidates == 1);
  auto last = bytes.back();
  bytes.pop_back();
  src.Check(Result::Corrupt);
  bytes.push_back(last);
  o.disk.objects.erase(id);
  src.Check(Result::Corrupt);
}

void MultiWindowExtent() {
  Owner o;
  const std::string block(kMaxFileBytes, 'z');
  o.Call({Op::Create, kRoot, "wide", 0, block});
  for (unsigned i = 1; i <= kMaxBatch; ++i) o.Call({Op::Append, kRoot, "wide", 0, block});
  o.Call({Op::Append, kRoot, "wide", 0, "end"});
  Offline src(o.disk);
  auto clean = src.Check(Result::Clean);
  CHECK(clean.extents == 1 && clean.records == kMaxBatch + 2);
  // The first header after a full read window belongs to the same mapping.
  auto& image = *o.disk.objects.at(o.disk.data_ids.front());
  const uint64_t offset = kMaxBatch * (kMaxFileBytes + kDataHeader);
  image.at(offset) ^= 1;
  auto bad = src.Check(Result::Corrupt);
  CHECK(bad.records == kMaxBatch && bad.offset == offset);
}

void UnreportedWrite() {
  Memory disk;
  Config c;
  SegmentId id;
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    Request create{Op::OpenFile, kRoot, "x", 0, {}, kOpenCreate | kOpenSingleWriter};
    create.sender = 71;
    OpenToken file;
    CHECK(DecodeHandle(Run(fs, create).data, file));
    Request allocate{Op::AllocateData, kRoot, "", 0, "", kDeferred};
    allocate.sender = 71;
    auto reply = Run(fs, allocate);
    Decoder d(reply.data);
    CHECK(d.U32() == direct::kVersion);
    id = {d.U64(), d.U64()};
    Offline grant(disk);
    auto pending = grant.Check(Result::RecoveryRequired);
    CHECK(pending.streams == 1 && !pending.unpublished_records);
    Encoder e;
    BackPointer{file.inode, 0, kMaxFileBytes, file.token & ~kSingleWriterToken}.Append(e);
    e.bytes.append(kMaxFileBytes, 'j');
    *disk.objects.at(id) = e.bytes;
  }
  Offline src(disk);
  CHECK(src.Check(Result::RecoveryRequired).unpublished_records == 1);
  disk.objects.at(id)->pop_back();
  src.Check(Result::Corrupt);
  disk.objects.at(id)->push_back('j');
  FileSystem next(c, disk);
  OK(next.Open());
  CHECK(src.Check(Result::Clean).records == 1);
}

void CatalogDamage() {
  Owner o;
  o.Call({Op::Create, kRoot, "catalog", 0, std::string(kMaxFileBytes, 'z')});
  o.fs.reset();
  auto id = o.disk.data_ids.front();
  Edit(o.disk, o.config, [&](Tables& t) {
    std::string bytes;
    OK(t.Get(kDataCatalog, id.low, id.high, bytes));
    UsageRecord usage;
    CHECK(usage.Decode(bytes) && usage.live);
    --usage.live;
    OK(t.Put(kDataCatalog, id.low, id.high, usage.Encode()));
  });
  Offline src(o.disk);
  CHECK(std::string_view(src.Check(Result::Corrupt).stage) == "gc_catalog");
}

void NamespaceDamage() {
  Owner o;
  auto a = o.Call({Op::Mkdir, kRoot, "a"}).entries.at(0).inode;
  auto b = o.Call({Op::Mkdir, a, "b"}).entries.at(0).inode;
  Offline src(o.disk);
  src.Check(Result::Clean);
  o.fs.reset();
  // Preserve link counts and local directory rows, but disconnect the subtree from root.
  Edit(o.disk, o.config, [&](Tables& t) {
    OK(t.Set(kRoot, Key("a"), std::nullopt));
    OK(t.Set(b, Key("loop"), Record{a, true, {}}));
  });
  CHECK(std::string_view(src.Check(Result::Corrupt).stage) == "ancestry");
}

void CrossShard() {
  Config a, b;
  a.options.shard_count = b.options.shard_count = 2;
  b.shard = 1;
  Memory left, right;
  right.next = 10000;
  auto name = [](int shard) {
    std::string n = "alias";
    while (Route(kRoot, n, 2) != shard) n += "x";
    return n;
  };
  Inode file;
  {
    FileSystem fs(a, left), other(b, right);
    OK(fs.Open());
    OK(other.Open());
    file = Run(fs, {Op::Create, kRoot, name(0), 0, "value"}).entries.at(0).inode;
  }
  Offline src(left);
  src.disks.push_back(&right);
  src.Check(Result::Clean);
  // Each local image is well-formed. Only the global link count can reject the second binding.
  Edit(right, b, [&](Tables& t) { OK(t.Set(kRoot, Key(name(1)), Record{file, false, {}})); });
  CHECK(src.Check(Result::Corrupt).inode == file);
  Edit(left, a, [&](Tables& t) {
    std::string bytes;
    OK(t.Get(kInodes, file, 0, bytes));
    File f;
    CHECK(f.Decode(bytes));
    ++f.nlink;
    OK(t.Put(kInodes, file, 0, f.Encode()));
  });
  CHECK(src.Check(Result::Clean).checked == 2);
  transaction::Receipt pending;
  pending.serial = 1;
  pending.lock = transaction::Lock::Prepared;
  Edit(right, b, [&](Tables& t) { OK(t.Put(kTransactions, kParticipant, 0, pending.Encode())); });
  CHECK(src.Check(Result::RecoveryRequired).transactions == 1);
  pending.lock = transaction::Lock::Released;
  Edit(right, b, [&](Tables& t) { OK(t.Put(kTransactions, kParticipant, 0, pending.Encode())); });
  src.Check(Result::Clean);
  Edit(right, b, [&](Tables& t) { OK(t.Put(kTransactions, kParticipant, 0, "invalid")); });
  CHECK(std::string_view(src.Check(Result::Corrupt).stage) == "transaction");
}

void Pins() {
  {
    // The offline image must explain a zero-link inode even though the
    // reader that kept it alive existed only in the previous owner's memory.
    Owner o;
    o.Call({Op::Create, kRoot, "file", 0, "old"});
    o.Call({Op::OpenFile, kRoot, "file", 0, {}, kOpenReader});
    o.Call({Op::Unlink, kRoot, "file"});
    o.fs.reset();
    Offline src(o.disk);
    CHECK(src.Check(Result::Clean).files == 1);
  }
  Owner o;
  // A shared writer still owns a durable pin with the exact handle key.
  auto opened = o.Call({Op::OpenFile, kRoot, "open", 0, {}, kOpenCreate});
  o.Call({Op::Unlink, kRoot, "open"});
  Offline src(o.disk);
  CHECK(src.Check(Result::Clean).files == 1);
  OpenToken handle;
  CHECK(DecodeHandle(opened.data, handle));
  o.fs.reset();
  Edit(o.disk, o.config, [&](Tables& t) { OK(t.Drop(kOpenFiles, handle.inode, handle.token)); });
  CHECK(src.Check(Result::Corrupt).inode == handle.inode);
}

// A stale queue entry alone must never authorize a release. Build well-framed
// WALs to test both the offline checker and a new owner after replay.
void RetirementGuards() {
  enum class Damage { Linked, Pinned, WrongSize };
  constexpr uint64_t offset = 2u << 20;
  for (auto damage : {Damage::Linked, Damage::Pinned, Damage::WrongSize}) {
    Owner o;
    auto id = o.Call({Op::Create, kRoot, "live"}).entries.at(0).inode;
    o.Call({Op::PWrite, kRoot, "live", offset, "kept"});
    OpenToken h;
    if (damage == Damage::Pinned) CHECK(DecodeHandle(o.Call({Op::OpenFile, kRoot, "live"}).data, h));
    if (damage == Damage::Linked) o.Call({Op::Link, kRoot, "live", kRoot, "alias"});
    o.Call({Op::Unlink, kRoot, "live"});
    o.fs.reset();
    Edit(o.disk, o.config, [&](Tables& t) {
      Encoder e;
      e.U64(offset + 4 + (damage == Damage::WrongSize));
      OK(t.Put(kRetiredFiles, id, 0, std::move(e.bytes)));
    });
    Offline src(o.disk);
    CHECK(src.Check(Result::Corrupt).inode == id);
    o.Restart();
    auto images = src.Images();
    o.Call({Op::Maintain}, KYTESTORE_CORRUPTION);
    CHECK(images == src.Images());
    if (damage == Damage::WrongSize) continue;
    Request read{Op::PRead, kRoot, "alias", offset, "", 4};
    if (damage == Damage::Pinned) {
      read.direct = true;
      read.parent = h.inode;
      read.token = h.token;
    }
    CHECK(o.Call(read).data == "kept");
  }
}

void ColdReplay() {
  Owner o;
  o.config.cache_pages = 4096;
  o.Restart();
  for (size_t i = 0; i < 640; ++i) o.Call({Op::Create, kRoot, std::to_string(i), 0, std::string(256, 'k')});
  Offline src(o.disk);
  auto clean = src.Check(Result::Clean, 640, 4);
  CHECK(clean.names == 640 && clean.files == 640 && clean.scratch_segments > 0);
  o.disk.head->pop_back();
  src.Check(Result::Corrupt);
}
}  // namespace
}  // namespace neofs::test
int main() {
  neofs::test::Bindings();
  neofs::test::PublishedHead();
  neofs::test::PhysicalRecords();
  neofs::test::MultiWindowExtent();
  neofs::test::UnreportedWrite();
  neofs::test::CatalogDamage();
  neofs::test::NamespaceDamage();
  neofs::test::CrossShard();
  neofs::test::Pins();
  neofs::test::RetirementGuards();
  neofs::test::ColdReplay();
}
