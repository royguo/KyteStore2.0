#include <map>
#include <random>

#include "format/advisory_lock.h"
#include "owner.h"

namespace neofs::test {
static void CompactCount() {
  for (auto count : {0u, 1u, 2u, 127u, 128u, UINT32_MAX}) {
    File file;
    file.small = "x";
    file.size = 1;
    file.nlink = count;
    auto bytes = file.Encode();
    CHECK(bytes.size() == 4 + (count < 2 ? 0 : count < 128 ? 1 : count == 128 ? 2 : 5));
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
  // The name and inode may share an active delta. No third lookup IO to insert the alias.
  CHECK(after.page_reads - before.page_reads <= 2);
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
  o.Call({Op::SetTimes, kRoot, "44", 123});
  o.Call({Op::Link, kRoot, "44", kRoot, "pin"});
  o.now += 1000;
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
  CHECK(o.Stat("pin").modification_time_ms == 123 && o.Stat("44").creation_time_ms == 100000);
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
    Stats usage;
    CHECK(DecodeStats(o.Call({Op::Stats}).data, usage));
    CHECK(usage.file_count == unsigned(i == 4) && usage.user_bytes == (i == 4 ? ingest.input_size : 0));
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
  Stats unlinked;
  CHECK(DecodeStats(o.Call({Op::Stats}).data, unlinked));
  CHECK(!unlinked.user_bytes && !unlinked.file_count && unlinked.data_live_bytes);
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

static OpenToken OpenFile(Owner& o, uint32_t flags = kOpenReader) {
  Request r{Op::OpenFile, kRoot, "file", 0, {}, flags};
  r.sender = 17;
  OpenToken h;
  CHECK(DecodeHandle(o.Call(r).data, h));
  return h;
}

static Request ByToken(OpenToken h, Op op, std::string data = {}) {
  Request r{op, h.inode, "_", 0, std::move(data)};
  r.direct = true;
  r.sender = 17;
  r.token = h.token;
  if (op == Op::PRead) r.limit = 3;
  return r;
}

static void ReaderRollover() {
  Owner o;
  o.Call({Op::Create, kRoot, "file", 0, "old"});
  const auto before = o.fs->Counters().appends;
  auto first = OpenFile(o), last = first;
  for (unsigned i = 1; i < 65536; ++i) {
    auto h = OpenFile(o);
    CHECK(h.token == last.token + 1);
    o.Call(ByToken(h, Op::CloseFile));
    last = h;
  }
  CHECK(o.fs->Counters().appends == before + 1);
  auto next = OpenFile(o);
  CHECK(next.token > last.token && o.fs->Counters().appends == before + 2);
  CHECK(o.Call(ByToken(first, Op::PRead)).data == "old");
  o.Restart();
  auto fresh = OpenFile(o);
  CHECK(fresh.token > next.token);
  o.Call(ByToken(first, Op::PRead), KYTESTORE_CLOSED);
  o.Call(ByToken(next, Op::CloseFile), KYTESTORE_CLOSED);
  CHECK(o.Call(ByToken(fresh, Op::PRead)).data == "old");
}

static void ReaderEdits() {
  Owner o;
  o.Call({Op::Create, kRoot, "file", 0, "old"});
  // Allow one initial sequence reservation before measuring ordinary opens.
  auto a = OpenFile(o);
  const auto before = o.fs->Counters();
  auto b = OpenFile(o);
  CHECK(a.inode == b.inode && a.token != b.token && (b.token & kReadOnlyPin) && !IsWritePin(b.token));
  o.now += kFileLeaseMs - 1;
  o.Call(ByToken(a, Op::RenewFile));
  o.Call(ByToken(b, Op::CloseFile));
  o.now += 2;
  CHECK(o.Call(ByToken(a, Op::PRead)).data == "old");
  auto c = OpenFile(o);
  CHECK(c.token != b.token && c.token != a.token);
  Request renew{Op::RenewFile, a.inode};
  renew.direct = true;
  renew.sender = 17;
  renew.batch = {{EncodeHandle(b)}, {EncodeHandle(c)}};
  o.now += kFileLeaseMs - 2;
  auto rows = o.Call(renew).results;
  CHECK(rows.size() == 2 && rows[0].status.code == KYTESTORE_CLOSED && rows[1].status.ok());
  o.now += 2;
  o.Call(ByToken(a, Op::PRead), KYTESTORE_CLOSED);
  o.Call(ByToken(a, Op::RenewFile), KYTESTORE_CLOSED);
  CHECK(o.Call(ByToken(c, Op::PRead)).data == "old");
  o.Call(ByToken(c, Op::CloseFile));
  o.Call(ByToken(c, Op::PRead), KYTESTORE_CLOSED);
  const auto after = o.fs->Counters();
  CHECK(after.appends == before.appends && after.syncs == before.syncs && after.mutations == before.mutations);
  CHECK(after.tail_bytes == before.tail_bytes && after.collections == before.collections);
}

// No namespace edit separates the two opens. A late read, renewal or close
// from the previous owner must not act on a new reader of the same inode.
static void ReaderRestart() {
  Owner o;
  o.Call({Op::Create, kRoot, "file", 0, "old"});
  auto writer = OpenFile(o, 0);
  auto mount = OpenFile(o, kOpenReader | kOpenWritePin);
  auto stale = OpenFile(o);
  o.Restart();
  auto fresh = OpenFile(o);
  CHECK(fresh.inode == stale.inode && fresh.token != stale.token);
  o.Call(ByToken(writer, Op::PWrite, "new"));
  Request renew{Op::RenewFile, fresh.inode};
  renew.direct = true;
  renew.sender = 17;
  renew.batch = {{EncodeHandle(stale)}, {EncodeHandle(mount)}, {EncodeHandle(fresh)}};
  auto rows = o.Call(renew).results;
  CHECK(rows.size() == 3 && rows[0].status.code == KYTESTORE_CLOSED && rows[1].status.ok() && rows[2].status.ok());
  for (auto op : {Op::PRead, Op::Lookup, Op::RenewFile, Op::CloseFile}) o.Call(ByToken(stale, op), KYTESTORE_CLOSED);
  CHECK(o.Call(ByToken(fresh, Op::PRead)).data == "new");
  for (auto h : {writer, mount, fresh}) o.Call(ByToken(h, Op::CloseFile));
}

enum class ReleaseReader { Close, Expire, Restart };
static void ReaderOrphan(ReleaseReader release) {
  Owner o;
  o.Call({Op::Create, kRoot, "file", 0, std::string(4096, 'x')});
  auto a = OpenFile(o), b = OpenFile(o);
  if (release == ReleaseReader::Expire) {
    o.Call({Op::Create, kRoot, "other", 0, "new"});
    o.Call({Op::Replace, kRoot, "other", kRoot, "file"});
  } else {
    o.Call({Op::Unlink, kRoot, "file"});
    o.Call({Op::Create, kRoot, "file", 0, "new"});
  }
  CHECK(o.Stat("file").inode != a.inode && o.Call(ByToken(a, Op::Lookup)).entries.at(0).nlink == 0);
  o.Call(ByToken(a, Op::CloseFile));
  o.Call(ByToken(a, Op::PRead), KYTESTORE_CLOSED);
  CHECK(o.Call(ByToken(b, Op::PRead)).data == "xxx");
  if (release == ReleaseReader::Restart) {
    o.Restart();
    o.Call(ByToken(b, Op::PRead), KYTESTORE_CLOSED);
    CHECK(o.fs->Counters().data_live_bytes);
  } else {
    // A renewal can outlive the protection installed by the last unlink.
    o.now += kFileLeaseMs - 1;
    o.Call(ByToken(b, Op::RenewFile));
    o.now += 2;
    o.Call({Op::Maintain});
    CHECK(o.Call(ByToken(b, Op::PRead)).data == "xxx");
    if (release == ReleaseReader::Close) o.Call(ByToken(b, Op::CloseFile));
  }
  o.now += kFileLeaseMs + 1;
  o.Call(ByToken(b, Op::RenewFile), KYTESTORE_CLOSED);
  for (int i = 0; i < 8; ++i) o.Call({Op::Maintain});
  o.Restart();
  CHECK(!o.fs->Counters().data_live_bytes);
  CHECK(o.Call({Op::Read, kRoot, "file"}).data == "new");
}

static void OrphanBatch() {
  Owner o;
  std::vector<OpenToken> pinned;
  // Fill several expiration batches with multiple extents per inode.
  for (unsigned i = 0; i < 37; ++i) {
    o.Call({Op::Create, kRoot, "file", 0, std::string(4096, 'a' + i % 26)});
    o.Call({Op::PWrite, kRoot, "file", 8192, "end"});
    auto h = OpenFile(o);
    o.Call({Op::Unlink, kRoot, "file"});
    if (i % 4 == 0)
      pinned.push_back(h);
    else
      o.Call(ByToken(h, Op::CloseFile));
  }
  o.Call({Op::Create, kRoot, "file", 0, "new"});
  for (unsigned pass = 0; pass < 50; ++pass) o.Call({Op::Maintain});
  CHECK(o.fs->Counters().data_live_bytes);
  for (size_t i = 0; i < pinned.size(); ++i) {
    CHECK(o.Call(ByToken(pinned[i], Op::PRead)).data == std::string(3, 'a' + 4 * i % 26));
    o.Call(ByToken(pinned[i], Op::CloseFile));
  }
  o.Call({Op::Maintain});
  o.Restart();  // The last orphans are in the bounded retirement queue.
  for (unsigned pass = 0; pass < 50; ++pass) o.Call({Op::Maintain});
  CHECK(!o.fs->Counters().data_live_bytes);
  CHECK(o.Call({Op::Read, kRoot, "file"}).data == "new");
}

static void ReaderLock() {
  Owner o;
  o.Call({Op::Create, kRoot, "file", 0, "old"});
  auto held = OpenFile(o), rejected = OpenFile(o);
  auto lock = [](OpenToken h, LockType type) { return ByToken(h, Op::SetLock, locks::Encode({type, true})); };
  o.Call(lock(held, LockType::kRead));
  o.Call(lock(rejected, LockType::kWrite), KYTESTORE_CONFLICT);
  o.Restart();
  // Only the granted lock needs a durable lease.
  o.Call(ByToken(rejected, Op::PRead), KYTESTORE_CLOSED);
  CHECK(o.Call(ByToken(held, Op::PRead)).data == "old");
  auto next = OpenFile(o);
  o.Call(lock(next, LockType::kWrite), KYTESTORE_CONFLICT);
  o.Call(ByToken(held, Op::CloseFile));
  o.Call(lock(next, LockType::kWrite));
  o.Call(ByToken(next, Op::CloseFile));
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
    uint64_t length = 0;
    for (const auto& [inode, count] : counts) length += data.at(inode).size();
    Stats usage;
    CHECK(DecodeStats(o.Call({Op::Stats}).data, usage));
    CHECK(usage.user_bytes == length && usage.file_count == counts.size() && usage.directory_count == 1);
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
  ReaderRollover();
  ReaderEdits();
  ReaderRestart();
  for (auto release : {ReleaseReader::Close, ReleaseReader::Expire, ReleaseReader::Restart}) ReaderOrphan(release);
  OrphanBatch();
  ReaderLock();
  Model();
}
