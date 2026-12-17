#include <map>
#include <random>

#include "index/filesystem.h"
#include "memory.h"

namespace neofs::test {
// Exercise the same request, reply and durability boundaries as a single FIFO.
struct Owner {
  Config config;                   // One shard, with full verification on restart.
  Memory disk;                     // Published heads survive all simulated restarts.
  uint64_t now = 100000;           // Lease clock in milliseconds.
  std::unique_ptr<FileSystem> fs;  // Only volatile state replaced by Restart.
  Owner() {
    config.cache_pages = 0;
    config.verify_on_open = true;
    Restart();
  }
  void Restart() {
    fs.reset();
    fs = std::make_unique<FileSystem>(config, disk, [&] { return now; });
    OK(fs->Open());
  }
  Reply Call(const Request& r, kytestore_status_t expected = KYTESTORE_OK) {
    Request wire;
    CHECK(DecodeRequest(EncodeRequest(r), wire));
    Reply out;
    fs->Attach(wire);
    auto s = fs->Apply(wire, out);
    if (s.code != expected)
      std::fprintf(stderr, "op=%d name=%s status=%d expected=%d\n", int(r.op), r.name.c_str(), s.code, expected);
    CHECK(s.code == expected);
    if (s.ok() && Mutates(wire.op)) OK(fs->Commit(1));
    Reply decoded;
    CHECK(DecodeReply(EncodeReply(out, s.code), decoded, BatchLimit(r.op)).code == expected);
    return decoded;
  }
  Entry Stat(std::string name) { return Call({Op::Lookup, kRoot, name}).entries.at(0); }
};

static void CompactCount() {
  for (auto count : {0u, 1u, 2u, 127u, 128u, UINT32_MAX}) {
    File file;
    file.small = "x";
    file.size = 1;
    file.nlink = count;
    auto bytes = file.Encode();
    CHECK(bytes.size() == 3 + (count < 2 ? 0 : count < 128 ? 1 : count == 128 ? 2 : 5));
    FileView view;
    CHECK(view.Decode(bytes) && view.nlink == count && view.small == "x");
    File copy;
    CHECK(copy.Decode(bytes) && copy.Encode() == bytes);
    bytes.pop_back();
    CHECK(!copy.Decode(bytes));
  }
  for (uint64_t count : {0ull, 1ull, 1ull << 32}) {
    Encoder e;
    e.VarUInt(0);
    e.U8(8);
    e.VarUInt(count);
    CHECK(!File{}.Decode(e.bytes));
  }
  CHECK(!File{}.Decode(std::string("\0\x0c", 2)));
  Reply out;
  out.entries.push_back({"dir", 65536, true, 0, 1});
  Reply decoded;
  CHECK(DecodeReply(EncodeReply(out, KYTESTORE_OK), decoded).code == KYTESTORE_PROTOCOL_ERROR);
  auto old = EncodeRequest({Op::Link, kRoot, "a", kRoot, "b"});
  old[3] = 20;
  Request wire;
  CHECK(!DecodeRequest(old, wire));
}

static void SharedContents() {
  Owner o;
  auto create = o.Call({Op::Create, kRoot, "a", 0, std::string(1024, 'i')}).entries.at(0);
  CHECK(create.nlink == 1);
  auto dir = o.Call({Op::Mkdir, kRoot, "dir"}).entries.at(0);
  CHECK(dir.nlink == 0);
  o.Call({Op::Link, kRoot, "dir", kRoot, "no"}, KYTESTORE_INVALID_ARGUMENT);
  o.Call({Op::Link, kRoot, "missing", kRoot, "no"}, KYTESTORE_NOT_FOUND);
  o.Call({Op::Link, kRoot, "a", kRoot, "a"}, KYTESTORE_ALREADY_EXISTS);
  o.Call({Op::Link, kRoot, "a", kRoot, "dir"}, KYTESTORE_ALREADY_EXISTS);
  const auto before = o.fs->Counters();
  o.Call({Op::Link, kRoot, "a", kRoot, "same-page"});
  const auto after = o.fs->Counters();
  // One name leaf and the inode leaf, no third read to insert the new name.
  CHECK(after.page_reads - before.page_reads == 2);
  o.Call({Op::Unlink, kRoot, "same-page"});
  o.Call({Op::Link, kRoot, "a", dir.inode, "nested"});
  o.Call({Op::Link, dir.inode, "nested", kRoot, "b"});
  o.Call({Op::Link, kRoot, "a", kRoot, "b"}, KYTESTORE_ALREADY_EXISTS);
  o.Call({Op::Rename, kRoot, "a", kRoot, "b"}, KYTESTORE_ALREADY_EXISTS);
  o.Call({Op::Replace, kRoot, "a", kRoot, "b"});
  CHECK(o.Stat("a").inode == o.Stat("b").inode && o.Stat("b").nlink == 3);
  o.Call({Op::Write, kRoot, "a", 0, std::string(4096, 'f')});
  o.Call({Op::Truncate, kRoot, "b", 3});
  o.Call({Op::PWrite, dir.inode, "nested", 1, "x"});
  o.Call({Op::Append, kRoot, "b", 0, "!"});
  o.Restart();
  CHECK(o.Call({Op::Read, kRoot, "a"}).data == "fxf!");
  CHECK(o.Stat("b").nlink == 3);
  Request writes{Op::Write};
  writes.batch = {{"a", "first"}, {"b", "last"}};
  auto results = o.Call(writes).results;
  OK(results.at(0).status);
  OK(results.at(1).status);
  CHECK(o.Call({Op::Read, dir.inode, "nested"}).data == "last");
  o.Call({Op::Create, kRoot, "replacement", 0, "other"});
  o.Call({Op::Replace, kRoot, "replacement", dir.inode, "nested"});
  CHECK(o.Stat("a").nlink == 2 && o.Call({Op::Read, dir.inode, "nested"}).data == "other");
  Request drop{Op::Unlink};
  drop.batch = {{"a"}, {"b"}, {"a"}};
  results = o.Call(drop).results;
  OK(results.at(0).status);
  OK(results.at(1).status);
  CHECK(results.at(2).status.code == KYTESTORE_NOT_FOUND);
  o.Restart();
  o.Call({Op::Lookup, kRoot, "a"}, KYTESTORE_NOT_FOUND);
  o.Call({Op::Lookup, kRoot, "b"}, KYTESTORE_NOT_FOUND);
  CHECK(o.Call({Op::Lookup, dir.inode, "nested"}).entries.at(0).nlink == 1);
}

// Interleave external payloads and inline files so one reverse-record
// window covers dozens of cold inode leaves. A serial page walk would
// issue one metadata read per leaf even though all IDs are known up front.
static void ColdRelocation() {
  Owner o;
  for (int base = 0; base < 128; base += 16) {
    Request r{Op::Create};
    for (int i = base; i < base + 16; i++) {
      r.batch.emplace_back(std::to_string(i), std::string(4096, char(i)));
      for (int j = 0; j < 3; ++j)
        r.batch.emplace_back(std::to_string(i) + "_" + std::to_string(j), std::string(1024, 'b'));
    }
    auto result = o.Call(r);
    for (auto& item : result.results) OK(item.status);
  }
  o.Call({Op::Link, kRoot, "44", kRoot, "pin"});
  o.Call({Op::Unlink, kRoot, "43"});
  o.Restart();
  auto before = o.fs->Counters();
  o.Call({Op::Maintain, kRoot, "", 0, "", 1});
  auto after = o.fs->Counters();
  const auto calls = after.read_calls - before.read_calls;
  const auto pages = after.page_reads - before.page_reads;
  CHECK(pages >= 32 && calls < pages / 2);
  CHECK(after.data_gc_bytes == 127 * kMaxFileBytes && after.data_gc_retired == 1);
  o.Restart();
  CHECK(o.Stat("pin").nlink == 2 && o.Stat("44").nlink == 2);
  o.Call({Op::Unlink, kRoot, "44"});
  CHECK(o.Call({Op::Read, kRoot, "pin"}).data == std::string(4096, char(44)));
  CHECK(o.Stat("pin").nlink == 1);
}

// A failed relocation cannot advance the cursor or publish a pending
// retirement. The next turn must recompute liveness after an alias write.
static void RetryRelocation() {
  Owner o;
  for (auto name : {"live", "obsolete"}) o.Call({Op::Create, kRoot, name, 0, std::string(4096, 'a')});
  o.Call({Op::Link, kRoot, "live", kRoot, "alias"});
  o.Call({Op::Unlink, kRoot, "obsolete"});
  o.disk.faults.create_data_error = Error(KYTESTORE_IO_ERROR);
  o.Call({Op::Maintain}, KYTESTORE_IO_ERROR);
  auto failed = o.fs->Counters();
  CHECK(failed.data_gc_errors == 1 && !failed.data_gc_retired && !failed.data_gc_pending);
  CHECK(failed.data_live_bytes == kDataHeader + 4096 && failed.ObsoleteDataBytes() == failed.data_live_bytes);
  o.Call({Op::PWrite, kRoot, "alias", 0, "new"});
  o.Call({Op::Maintain});
  CHECK(o.fs->Counters().data_gc_retired == 1);
  o.Restart();
  auto actual = o.Call({Op::Read, kRoot, "live"});
  CHECK(actual.data == "new" + std::string(4093, 'a') && o.Stat("live").nlink == 2 && o.Stat("alias").nlink == 2);
  CHECK(o.fs->Counters().data_live_bytes == kDataHeader + 4096 && !o.fs->Counters().ObsoleteDataBytes());
}

static void LastPin(bool expire) {
  Owner o;
  Request ingest{Op::Ingest, kRoot, "huge", 0, std::string(kMaxRangeBytes, 'q')};
  ingest.input_size = 5 * kMaxRangeBytes;
  for (int i = 0; i < 5; ++i) {
    auto entry = o.Call(ingest).entries.at(0);
    CHECK(entry.nlink == unsigned(i == 4));
    ingest.destination += kMaxRangeBytes;
    ingest.token = entry.inode;
    if (i < 4) o.Call({Op::Link, kRoot, "huge", kRoot, "alias"}, KYTESTORE_NOT_FOUND);
  }
  const auto before = o.fs->Counters();
  o.Call({Op::Link, kRoot, "huge", kRoot, "alias"});
  CHECK(o.fs->Counters().data_appends == before.data_appends);
  CHECK(o.fs->Counters().data_live_bytes == before.data_live_bytes && before.data_live_bytes);
  OpenToken h;
  CHECK(DecodeHandle(o.Call({Op::OpenFile, kRoot, "alias"}).data, h));
  Request stat{Op::Lookup, h.inode, "_"};
  stat.direct = true;
  stat.token = h.token;
  o.Call({Op::Unlink, kRoot, "huge"});
  CHECK(o.Call(stat).entries.at(0).nlink == 1);
  o.Call({Op::Unlink, kRoot, "alias"});
  o.Call({Op::Create, kRoot, "alias", 0, "fresh"});
  o.Restart();
  CHECK(o.Call(stat).entries.at(0).nlink == 0 && o.Stat("alias").inode != h.inode);
  Request read = stat;
  read.op = Op::PRead;
  read.limit = 5;
  CHECK(o.Call(read).data == "qqqqq");
  read.token = 0;
  o.Call(read, KYTESTORE_NOT_FOUND);
  if (expire) {
    o.now += kFileLeaseMs;
  } else {
    auto close = stat;
    close.op = Op::CloseFile;
    o.Call(close);
  }
  o.Call(stat, KYTESTORE_CLOSED);
  for (int i = 0; i < 8; ++i) o.Call({Op::Maintain});
  o.Restart();
  CHECK(!o.fs->Counters().data_live_bytes);
  CHECK(o.Call({Op::Read, kRoot, "alias"}).data == "fresh");
}

// Compare the entire visible namespace to independent bindings after each
// edit. Restart frequently to check compact counts and data GC together.
static void Model() {
  Owner o;
  std::map<std::string, Inode> names;
  std::map<Inode, std::string> data;
  std::mt19937 rng(8403);
  for (int i = 0; i < 450; ++i) {
    auto a = std::to_string(rng() % 16);
    auto b = std::to_string(rng() % 16);
    if (!names.contains(a)) {
      auto bytes = std::string(1 + rng() % 3000, char(i));
      auto entry = o.Call({Op::Create, kRoot, a, 0, bytes}).entries.at(0);
      names.emplace(a, entry.inode);
      data.emplace(entry.inode, std::move(bytes));
    } else {
      auto id = names.at(a);
      switch (rng() % 4) {
        case 0:
          o.Call({Op::Link, kRoot, a, kRoot, b}, names.contains(b) ? KYTESTORE_ALREADY_EXISTS : KYTESTORE_OK);
          names.try_emplace(b, id);
          break;
        case 1:
          o.Call({Op::Replace, kRoot, a, kRoot, b});
          if (!names.contains(b) || names.at(b) != id) {
            names.erase(a);
            names[b] = id;
          }
          break;
        case 2:
          o.Call({Op::Unlink, kRoot, a});
          names.erase(a);
          break;
        case 3:
          data[id] = std::string(rng() % 3000, char(i));
          o.Call({Op::Write, kRoot, a, 0, data[id]});
          break;
      }
    }
    if (i % 13 == 0) o.Call({Op::Maintain, kRoot, "", 0, "", 1});
    if (i % 41 == 0) o.Restart();
    auto list = o.Call({Op::List, kRoot, "", 0, "", 32}).entries;
    CHECK(list.size() == names.size());
    std::map<Inode, uint32_t> counts;
    for (auto& [name, id] : names) ++counts[id];
    for (auto& e : list) {
      CHECK(names.at(e.name) == e.inode && counts.at(e.inode) == e.nlink);
      CHECK(data.at(e.inode).size() == e.size);
    }
    if (!names.empty()) {
      auto& [name, id] = *names.begin();
      CHECK(o.Call({Op::Read, kRoot, name}).data == data.at(id));
    }
  }
}
}  // namespace neofs::test

int main() {
  using namespace neofs::test;
  CompactCount();
  SharedContents();
  ColdRelocation();
  RetryRelocation();
  LastPin(false);
  LastPin(true);
  Model();
}
