#include <future>

#include "../owner.h"
#include "runtime.h"
#include "sdk/lease/recovery.h"
#include "sdk/lease/token_renewal.h"
#include "sdk/path/paths.h"

namespace neofs::test {
static Request ByLease(OpenToken handle, Op op, std::string bytes = {}) {
  Request r{op, handle.inode, "_", 0, std::move(bytes)};
  r.direct = true;
  r.token = handle.token;
  return r;
}
static OpenToken OpenLease(Owner& owner, uint32_t flags) {
  OpenToken handle;
  CHECK(DecodeHandle(owner.Call({Op::OpenFile, kRoot, "file", 0, {}, flags}).data, handle));
  return handle;
}

static void WriterAdmission() {
  Owner o;
  const auto first = OpenLease(o, kOpenCreate | kOpenSingleWriter);
  o.Call(ByLease(first, Op::PWrite, "original"));
  o.Call({Op::Link, kRoot, "file", kRoot, "alias"});
  o.Call({Op::Create, kRoot, "free", 0, "before"});
  const auto reader = OpenLease(o, kOpenReader);
  for (auto flags : {kOpenReader | kOpenSingleWriter, kOpenReader | kOpenAtEnd, kOpenReader | kOpenTruncate,
                     kOpenReader | kOpenReplace | kOpenCreate})
    o.Call({Op::OpenFile, kRoot, "alias", 0, {}, flags}, KYTESTORE_INVALID_ARGUMENT);
  o.Call(ByLease(reader, Op::PWrite, "x"), KYTESTORE_INVALID_ARGUMENT);
  o.Call(ByLease(reader, Op::Truncate), KYTESTORE_INVALID_ARGUMENT);
  auto multi = ByLease(reader, Op::PWrite);
  multi.batch = {{WriteOffset(0), "x"}};
  o.Call(multi, KYTESTORE_INVALID_ARGUMENT);
  multi.token = first.token;
  o.Call(multi);
  o.Call(ByLease(first, Op::PWrite, "o"));
  // Changing the token tag cannot turn an existing reader into a writer.
  auto fake = reader;
  fake.token &= ~kReadOnlyPin;
  o.Call(ByLease(fake, Op::Append, "x"), KYTESTORE_CLOSED);
  o.Restart();
  auto before = o.fs->Counters().syncs;
  for (auto flags : {0u, kOpenTruncate, kOpenSingleWriter, kOpenAtEnd, kOpenCreate | kOpenReplace,
                     kOpenCreate | kOpenReplace | kOpenSingleWriter})
    o.Call({Op::OpenFile, kRoot, "alias", 0, {}, flags}, KYTESTORE_BUSY);
  o.Call({Op::Write, kRoot, "file", 0, "lost"}, KYTESTORE_BUSY);
  o.Call({Op::PWrite, kRoot, "alias", 0, "x"}, KYTESTORE_BUSY);
  o.Call({Op::Append, kRoot, "alias", 0, "x"}, KYTESTORE_BUSY);
  o.Call({Op::Truncate, kRoot, "alias"}, KYTESTORE_BUSY);
  CHECK(o.fs->Counters().syncs == before);
  CHECK(o.Call({Op::Read, kRoot, "file"}).data == "original");

  Request batch{Op::Write};
  batch.batch = {{"alias", "lost"}, {"free", "changed"}, {"file", "lost again"}};
  const auto changed = o.Call(batch).results;
  CHECK(changed.size() == 3 && changed[0].status.code == KYTESTORE_BUSY && changed[1].status.ok() &&
        changed[2].status.code == KYTESTORE_BUSY);
  CHECK(o.Call({Op::Read, kRoot, "free"}).data == "changed");
  CHECK(o.Call({Op::Read, kRoot, "alias"}).data == "original");
  o.Call(ByLease(first, Op::CloseFile));
  const auto a = OpenLease(o, 0);
  const auto b = OpenLease(o, 0);
  o.Restart();
  o.Call(ByLease(a, Op::CloseFile));
  o.Call({Op::OpenFile, kRoot, "file", 0, {}, kOpenSingleWriter | kOpenTruncate}, KYTESTORE_BUSY);
  o.Call({Op::OpenFile, kRoot, "file", 0, {}, kOpenSingleWriter | kOpenCreate | kOpenReplace}, KYTESTORE_BUSY);
  o.Call(ByLease(b, Op::CloseFile));
  const auto next = OpenLease(o, kOpenSingleWriter);
  o.Call(ByLease(next, Op::Append, "!"));
  auto read = ByLease(reader, Op::PRead);
  read.limit = 12;
  CHECK(o.Call(read).data == "original!");
  o.Call(ByLease(next, Op::CloseFile));
  o.Call(ByLease(reader, Op::CloseFile));
}

static void WriterExpiry() {
  Owner o;
  const auto old = OpenLease(o, kOpenCreate | kOpenSingleWriter);
  o.now += kFileLeaseMs - 1;
  Request renew{Op::RenewFile, old.inode};
  renew.direct = true;
  renew.batch = {{EncodeHandle(old), {}}};
  CHECK(o.Call(renew).results.at(0).status.ok());
  o.Restart();
  ++o.now;
  o.Call({Op::OpenFile, kRoot, "file"}, KYTESTORE_BUSY);
  o.now += kFileLeaseMs - 1;
  // No maintenance pass between expiry and admission. Replaying the edit
  // must not re-authorize the former writer even if the clock moves back.
  const auto next = OpenLease(o, kOpenSingleWriter);
  CHECK(next.token != old.token);
  --o.now;
  o.Restart();
  CHECK(o.Call(renew).results.at(0).status.code == KYTESTORE_CLOSED);
  o.Call(ByLease(old, Op::Append, "bad"), KYTESTORE_CLOSED);
  o.Call(ByLease(old, Op::CloseFile), KYTESTORE_CLOSED);
  o.Call(ByLease(next, Op::Append, "ok"));
  o.Call(ByLease(next, Op::RenewFile));
  o.now += kFileLeaseMs;
  o.Call({Op::Maintain});
  const auto shared = OpenLease(o, 0);
  o.Call(ByLease(shared, Op::Append, "!"));
  o.Call(ByLease(next, Op::Append, "late"), KYTESTORE_CLOSED);
  CHECK(o.Call({Op::Read, kRoot, "file"}).data == "ok!");
  o.Call(ByLease(shared, Op::CloseFile));

  // An expired prefix longer than a scan batch cannot hide the live tail.
  for (size_t i = 0; i < kMaxBatch + 3; ++i) OpenLease(o, 0);
  ++o.now;
  const auto live = OpenLease(o, 0);
  o.now += kFileLeaseMs - 1;
  o.Call({Op::OpenFile, kRoot, "file", 0, {}, kOpenSingleWriter}, KYTESTORE_BUSY);
  o.Call(ByLease(live, Op::Append, "x"));
  ++o.now;
  const auto last = OpenLease(o, kOpenSingleWriter);
  o.Restart();
  o.Call(ByLease(live, Op::Append, "bad"), KYTESTORE_CLOSED);
  o.Call(ByLease(last, Op::Append, "y"));
  CHECK(o.Call({Op::Read, kRoot, "file"}).data == "ok!xy");
}

static WriterLease Inspect(Owner& o, std::string name = "file") {
  WriterLease lease;
  const auto syncs = o.fs->Counters().syncs;
  CHECK(DecodeWriterLease(o.Call({Op::GetWriterLease, kRoot, name}).data, 1, lease));
  CHECK(o.fs->Counters().syncs == syncs);
  return lease;
}

static void WriterRecovery() {
  Owner o;
  o.Call({Op::GetWriterLease, kRoot, "file"}, KYTESTORE_NOT_FOUND);
  o.Call({Op::Mkdir, kRoot, "dir"});
  o.Call({Op::GetWriterLease, kRoot, "dir"}, KYTESTORE_INVALID_ARGUMENT);
  auto writer = OpenLease(o, kOpenCreate | kOpenSingleWriter);
  o.Call({Op::Link, kRoot, "file", kRoot, "alias"});
  auto reader = OpenLease(o, kOpenReader);
  o.Call(ByLease(writer, Op::Append, "committed"));
  auto before = o.Stat("file");
  ++o.now;
  auto observed = Inspect(o, "alias");
  CHECK(observed.inode == writer.inode && observed.grant && observed.grant != writer.token &&
        observed.remaining_ms == kFileLeaseMs - 1);
  Request recover{Op::RecoverLease, kRoot, "file", observed.inode, EncodeGrant(observed.grant)};
  o.Call(ByLease(writer, Op::RenewFile));
  o.Restart();
  CHECK(Inspect(o).grant == observed.grant && Inspect(o).remaining_ms == kFileLeaseMs);
  const auto syncs = o.fs->Counters().syncs;
  o.Call(recover);
  o.Call(recover);
  CHECK(o.fs->Counters().syncs == syncs + 1);
  o.Restart();
  auto closed = Inspect(o, "alias");
  CHECK(!closed.grant && !closed.remaining_ms && closed.inode == writer.inode);
  auto after = o.Stat("file");
  CHECK(before.modification_time_ms == after.modification_time_ms && before.size == after.size && after.nlink == 2);
  for (auto op : {Op::RenewFile, Op::CloseFile, Op::Append, Op::PWrite, Op::Truncate, Op::Lookup})
    o.Call(ByLease(writer, op, op == Op::Append || op == Op::PWrite ? "bad" : ""), KYTESTORE_CLOSED);
  Request renew{Op::RenewFile, writer.inode};
  renew.direct = true;
  renew.batch = {{EncodeHandle(writer)}, {EncodeHandle(reader)}};
  auto result = o.Call(renew);
  CHECK(result.results[0].status.code == KYTESTORE_CLOSED && result.results[1].status.ok());
  auto read = ByLease(reader, Op::PRead);
  read.limit = 32;
  CHECK(o.Call(read).data == "committed");

  const auto next = OpenLease(o, kOpenSingleWriter);
  o.Call(recover, KYTESTORE_CONFLICT);
  o.Call({Op::RecoverLease, kRoot, "alias", writer.inode, EncodeGrant(0)}, KYTESTORE_CONFLICT);
  o.Call(ByLease(next, Op::Append, "!"));
  CHECK(o.Call(read).data == "committed!");
  o.Call(ByLease(next, Op::CloseFile));
  o.Call(ByLease(reader, Op::CloseFile));
  const auto replacement = OpenLease(o, kOpenCreate | kOpenReplace | kOpenSingleWriter);
  o.Call(recover, KYTESTORE_CONFLICT);
  o.Call(ByLease(replacement, Op::RenewFile));
  o.Call(ByLease(replacement, Op::CloseFile));
  o.Call(recover, KYTESTORE_CONFLICT);
  o.Call({Op::Unlink, kRoot, "file"});
  o.Call(recover, KYTESTORE_NOT_FOUND);
}

static void RecoveryBoundary() {
  Owner o;
  auto writer = OpenLease(o, kOpenCreate | kOpenSingleWriter);
  auto expected = Inspect(o);
  Request recover{Op::RecoverLease, kRoot, "file", expected.inode, EncodeGrant(expected.grant)};
  o.now += kFileLeaseMs;
  CHECK(!Inspect(o).remaining_ms);
  o.Call(recover);
  --o.now;
  o.Restart();
  o.Call(ByLease(writer, Op::RenewFile), KYTESTORE_CLOSED);
  for (size_t i = 0; i < kMaxBatch + 1; ++i) OpenLease(o, 0);
  o.now += 5;
  auto shared = OpenLease(o, 0);
  CHECK(Inspect(o).remaining_ms == kFileLeaseMs && !Inspect(o).grant);
  o.now += kFileLeaseMs - 5;
  CHECK(Inspect(o).remaining_ms == 5);
  o.Call(recover, KYTESTORE_BUSY);
  o.Call(ByLease(shared, Op::Append, "ok"));
  o.Call(ByLease(shared, Op::CloseFile));
  o.Call(recover);
  CHECK(!Inspect(o).remaining_ms);
}

static void RecoveryWire() {
  const Inode id = 1ULL << 16;
  Request r{Op::RecoverLease, kRoot, "file", id, EncodeGrant(8)};
  CHECK(Validate(r, 0, 1).ok() && Mutates(r.op) && !Mutates(Op::GetWriterLease));
  for (const auto& bad :
       {std::string{}, EncodeGrant(kSingleWriterToken | 8), EncodeGrant(kSequenceLimit), EncodeGrant(8) + "x"}) {
    r.data = bad;
    CHECK(Validate(r, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
  }
  r.data = EncodeGrant(8);
  r.direct = true;
  r.parent = id;
  CHECK(Validate(r, 0, 1).ok());
  CHECK(ValidLeaseReply(0, 1, r, {}));
  Reply invalid;
  invalid.data = "bad";
  CHECK(!ValidLeaseReply(0, 1, r, invalid));
  r.token = 8;
  CHECK(!Validate(r, 0, 1).ok());
  r.token = 0;
  r.destination = id * 2;
  CHECK(!Validate(r, 0, 1).ok());
  r.op = Op::GetWriterLease;
  CHECK(!Validate(r, 0, 1).ok());
  r.destination = 0;
  r.data.clear();
  CHECK(Validate(r, 0, 1).ok());
  for (auto bad : {WriterLease{id * 2, 8, 1}, WriterLease{id, 8, 0}, WriterLease{kRoot, 0, 0},
                   WriterLease{id, kSingleWriterToken | 8, 1}}) {
    invalid.data = EncodeWriterLease(bad);
    CHECK(!ValidLeaseReply(0, 1, r, invalid));
  }
  invalid.data = EncodeWriterLease({id, 8, 1});
  CHECK(ValidLeaseReply(0, 1, r, invalid));
  invalid.data.pop_back();
  CHECK(!ValidLeaseReply(0, 1, r, invalid));
}

static void ConcurrentRecoveries() {
  sdk::internal::RecoveryAttempts attempts;
  std::promise<void> started, resume;
  auto observe = [](WriterLease& target) {
    target = {1ULL << 16, 9, 1};
    return Status{};
  };
  auto finish = [](const WriterLease&) { return Status{}; };
  auto in_flight = std::async(std::launch::async, [&] {
    return attempts.Run("/first", observe, [&](const WriterLease&) {
      started.set_value();
      resume.get_future().wait();
      return Status{};
    });
  });
  started.get_future().wait();
  CHECK(attempts.Run("/first", observe, finish).code == KYTESTORE_BUSY);
  OK(attempts.Run("/other", observe, finish));
  resume.set_value();
  OK(in_flight.get());
  for (size_t i = 0; i < sdk::internal::RecoveryAttempts::kMaxPending; ++i) {
    auto lose = [](const WriterLease&) { return Error(KYTESTORE_OUTCOME_UNKNOWN); };
    CHECK(attempts.Run(std::to_string(i), observe, lose).code == KYTESTORE_OUTCOME_UNKNOWN);
  }
  CHECK(attempts.Run("/full", observe, finish).code == KYTESTORE_BUSY);
  auto fail = [](WriterLease&) { return Error(KYTESTORE_INTERNAL); };
  OK(attempts.Run("0", fail, finish));
  auto missing = [](const WriterLease&) { return Error(KYTESTORE_NOT_FOUND); };
  CHECK(attempts.Run("1", fail, missing).code == KYTESTORE_NOT_FOUND);
  CHECK(attempts.Run("1", fail, finish).code == KYTESTORE_INTERNAL);  // New decision must query again.
  OK(attempts.Run("/full", observe, finish));
}

static void WriterGrouping() {
  Owner o;
  const auto writer = OpenLease(o, kOpenCreate | kOpenSingleWriter);
  auto accepted = ByLease(writer, Op::PWrite, std::string(kMaxFileBytes, 'a'));
  Request blocked{Op::PWrite, kRoot, "file", kMaxFileBytes, std::string(kMaxFileBytes, 'b')};
  const Request* requests[] = {&accepted, &blocked};
  uint64_t offsets[2];
  bool staged = true;
  OK(o.fs->TryWriteRanges(requests, offsets, staged));
  CHECK(!staged && o.Stat("file").size == 0);
  o.Call(blocked, KYTESTORE_BUSY);
  blocked.parent = writer.inode;
  blocked.direct = true;
  OK(o.fs->TryWriteRanges(requests, offsets, staged));
  CHECK(!staged);
  blocked.token = writer.token;
  OK(o.fs->TryWriteRanges(requests, offsets, staged));
  CHECK(staged);
  OK(o.fs->Commit(2));
  o.Restart();
  CHECK(o.Stat("file").size == 2 * kMaxFileBytes);
  o.Call({Op::Truncate, kRoot, "file"}, KYTESTORE_BUSY);
}

static void AppendOpenAndShrink() {
  Owner o;
  o.Call({Op::Create, kRoot, "data", 0, "12345"});
  Request open{Op::OpenFile, kRoot, "data", 0, {}, kOpenAtEnd};
  auto bytes = o.Call(open).data;
  OpenToken token;
  uint64_t end;
  CHECK(!DecodeHandle(bytes, token));
  CHECK(DecodeHandle(bytes, token, &end) && end == 5);
  CHECK(!DecodeHandle(EncodeHandle(token), token, &end));
  CHECK(!DecodeHandle(EncodeHandle(token, UINT64_MAX), token, &end));
  CHECK(!DecodeHandle(bytes + "x", token, &end));
  for (auto extra : {kOpenCreate, kOpenReplace, kOpenExclusive, kOpenTruncate}) {
    auto invalid = open;
    invalid.limit |= extra;
    o.Call(invalid, KYTESTORE_INVALID_ARGUMENT);
  }
  o.Call({Op::Truncate, kRoot, "data", 2, {}, kShrinkOnly});
  o.Call({Op::Truncate, kRoot, "data", 3, {}, kShrinkOnly}, KYTESTORE_INVALID_ARGUMENT);
  o.Call({Op::Truncate, kRoot, "data", 1, {}, 2}, KYTESTORE_INVALID_ARGUMENT);
  o.Restart();
  CHECK(o.Call({Op::Read, kRoot, "data"}).data == "12");
  o.Call({Op::Truncate, kRoot, "data", 5});
  CHECK(o.Stat("data").size == 5);
}

static void ReplacementAndGuards() {
  Owner o;
  auto old = o.Call({Op::Create, kRoot, "slot", 0, "original"}).entries.at(0);
  o.Call({Op::Link, kRoot, "slot", kRoot, "other"});
  OpenToken pinned, fresh;
  CHECK(DecodeHandle(o.Call({Op::OpenFile, kRoot, "slot"}).data, pinned));
  Request create{Op::OpenFile, kRoot, "slot", 0, {}, kOpenCreate | kOpenReplace};
  for (auto bits :
       {kOpenReplace, kOpenCreate | kOpenReplace | kOpenExclusive, kOpenCreate | kOpenReplace | kOpenTruncate}) {
    auto invalid = create;
    invalid.limit = bits;
    o.Call(invalid, KYTESTORE_INVALID_ARGUMENT);
  }
  const auto before = o.fs->Counters();
  CHECK(DecodeHandle(o.Call(create).data, fresh));
  CHECK(fresh.inode != old.inode && o.fs->Counters().syncs == before.syncs + 1);
  o.Restart();
  CHECK(o.Stat("slot").size == 0 && o.Stat("slot").inode == fresh.inode);
  CHECK(o.Stat("other").nlink == 1 && o.Stat("other").inode == old.inode);
  o.Call({Op::Unlink, kRoot, "other"});
  Request read{Op::PRead, pinned.inode, "_", 0, {}, 100};
  read.direct = true;
  read.token = pinned.token;
  CHECK(o.Call(read).data == "original");
  for (auto invalid : {std::string("x"), RemovalGuard(0), RemovalGuard(kRoot), RemovalGuard(65537),
                       RemovalGuard(kStriped | old.inode)}) {
    o.Call({Op::Unlink, kRoot, "slot", 0, invalid}, KYTESTORE_INVALID_ARGUMENT);
  }
  o.Call({Op::Unlink, kRoot, "slot", 0, RemovalGuard(old.inode)}, KYTESTORE_CONFLICT);
  auto live = o.Call({Op::Create, kRoot, "live"}).entries.at(0);
  Request batch{Op::Unlink};
  batch.batch = {{"live", RemovalGuard(live.inode)}, {"slot", "bad"}};
  o.Call(batch, KYTESTORE_INVALID_ARGUMENT);
  CHECK(o.Stat("live").inode == live.inode);
  batch.batch[1].data = RemovalGuard(old.inode);
  const auto rows = o.Call(batch).results;
  CHECK(rows.at(0).status.ok() && rows.at(1).status.code == KYTESTORE_CONFLICT);
  o.Restart();
  CHECK(o.Stat("slot").inode == fresh.inode);
  o.Call({Op::Lookup, kRoot, "live"}, KYTESTORE_NOT_FOUND);
  auto dir = o.Call({Op::Mkdir, kRoot, "dir"}).entries.at(0);
  o.Call({Op::Rmdir, kRoot, "dir", 0, RemovalGuard(old.inode)}, KYTESTORE_CONFLICT);
  create.name = "dir";
  o.Call(create, KYTESTORE_INVALID_ARGUMENT);
  o.Call({Op::Rmdir, kRoot, "dir", 0, RemovalGuard(dir.inode)});
  o.Call({Op::Unlink, kRoot, "slot", 0, RemovalGuard(fresh.inode)});
  o.Restart();
  CHECK(o.Call(read).data == "original");
  CHECK(DecodeHandle(o.Call(create).data, fresh));
  CHECK(o.Stat("dir").inode == fresh.inode);
}

static void TimesAndReplay() {
  Owner owner;
  constexpr int64_t created = 1750000000000;
  owner.now = created;
  auto dir = owner.Call({Op::Mkdir, kRoot, "dir"}).entries.at(0);
  CHECK(dir.creation_time_ms == created && dir.modification_time_ms == created);
  ++owner.now;
  auto f = owner.Call({Op::Create, dir.inode, "file", 0, "abc"}).entries.at(0);
  CHECK(f.creation_time_ms == created + 1 && f.modification_time_ms == created + 1);
  CHECK(owner.Stat("dir").modification_time_ms == created + 1);
  auto initial = owner.fs->Counters();
  auto name = owner.Call({Op::Lookup, kRoot, "dir", 0, {}, kLookupIdentity});
  CHECK(name.entries.at(0).inode == dir.inode && name.entries.at(0).creation_time_ms == -1);
  CHECK(owner.fs->Counters().page_reads == initial.page_reads + 1);
  ++owner.now;
  owner.Call({Op::Append, dir.inode, "file", 0, "x"});
  auto after = owner.fs->Counters();
  CHECK(after.appends == initial.appends + 1 && after.syncs == initial.syncs + 1);
  owner.Call({Op::Link, dir.inode, "file", kRoot, "alias"});
  CHECK(owner.Stat("alias").creation_time_ms == created + 1);
  CHECK(owner.Stat("alias").modification_time_ms == created + 2);
  ++owner.now;
  owner.Call({Op::SetTimes, kRoot, "alias", 0});
  owner.Call({Op::Rename, dir.inode, "file", dir.inode, "renamed"});
  owner.Call({Op::Unlink, dir.inode, "renamed"});
  owner.Restart();
  CHECK(owner.Stat("alias").modification_time_ms == 0);
  CHECK(owner.Stat("dir").modification_time_ms == created + 3);
  CHECK(owner.Stat("dir").creation_time_ms == created);
  owner.Call({Op::SetTimes, kRoot, "alias", UINT64_MAX}, KYTESTORE_INVALID_ARGUMENT);
  owner.Call({Op::SetTimes, kRoot, "dir", 42});
  owner.Call({Op::Create, dir.inode, "bad", 0, "test"});
  owner.Call({Op::SetTimes, kRoot, "dir", 52});
  owner.Call({Op::Create, dir.inode, "bad"}, KYTESTORE_ALREADY_EXISTS);
  CHECK(owner.Stat("dir").modification_time_ms == 52);
  ++owner.now;
  owner.Call({Op::Write, kRoot, "alias", 0, "changed"});
  CHECK(owner.Stat("alias").modification_time_ms == created + 4);
  ++owner.now;
  owner.Call({Op::PWrite, kRoot, "alias", 0, "X"});
  CHECK(owner.Stat("alias").modification_time_ms == created + 5);
  ++owner.now;
  owner.Call({Op::Truncate, kRoot, "alias", 1});
  ++owner.now;
  owner.Call({Op::Truncate, kRoot, "alias", 1});
  owner.Call({Op::Append, kRoot, "alias"});
  auto before = owner.fs->Counters();
  CHECK(owner.Call({Op::Read, kRoot, "alias"}).data == "X");
  CHECK(owner.Stat("alias").creation_time_ms == created + 1 && owner.Stat("alias").modification_time_ms == created + 6);
  CHECK(owner.fs->Counters().appends == before.appends && owner.fs->Counters().syncs == before.syncs);
  owner.Call({Op::Unlink, kRoot, "alias"});
  owner.Call({Op::Create, kRoot, "alias"});
  owner.Restart();
  CHECK(owner.Stat("alias").creation_time_ms == created + 7);
  Request upload{Op::Ingest, kRoot, "large", 0, std::string(kMaxRangeBytes, 'x')};
  upload.input_size = kMaxRangeBytes + 1;
  auto hidden = owner.Call(upload).entries.at(0);
  owner.Call({Op::Lookup, kRoot, "large"}, KYTESTORE_NOT_FOUND);
  upload.destination = kMaxRangeBytes;
  upload.token = hidden.inode;
  upload.data = "!";
  ++owner.now;
  owner.Call(upload);
  owner.Restart();
  auto published = owner.Stat("large");
  CHECK(published.creation_time_ms == created + 7 && published.modification_time_ms == created + 8);
  CHECK(owner.Stat("dir").modification_time_ms == 52);
}

static void TimeEncoding() {
  File f;
  f.times = Times::New(1750000000000);
  auto single = f.Encode();
  CHECK(single.size() == 8);
  FileView view;
  CHECK(view.Decode(single) && view.times.created == f.times.created && view.times.modified == f.times.modified);
  f.times.modified = 0;
  auto two = f.Encode();
  CHECK(two.size() == 9 && view.Decode(two) && !view.times.modified);
  for (size_t n = 0; n < two.size(); ++n) CHECK(!view.Decode(std::string_view(two).substr(0, n)));
  f.times.created = UINT64_MAX;
  CHECK(!view.Decode(f.Encode()));
  Encoder e;
  e.VarUInt(0);
  e.U8(16);
  e.VarUInt(9);
  e.VarUInt(9);
  CHECK(!view.Decode(e.bytes));
  Reply reply, decoded;
  reply.entries.push_back({"invalid", 65536, false, 0, 1, -2, 4});
  CHECK(DecodeReply(EncodeReply(reply, KYTESTORE_OK), decoded).code == KYTESTORE_PROTOCOL_ERROR);
  Request bad{Op::SetTimes, kRoot, "x", 1, "extra"};
  CHECK(Validate(bad, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
}

static void Paths() {
  sdk::internal::Paths paths;
  paths.Open({3, 7, 7, 1, 4});
  paths.Set("/a/b");
  std::string storage;
  auto expect = [&](std::string_view in, std::string_view result) {
    CHECK(paths.Normalize(in, storage));
    CHECK(in == result);
  };
  expect("./x", "/a/b/x");
  expect("/x//y/./z/../", "/x/y");
  expect("../..", "/");
  expect("neofs://3-1-7", "/");
  expect("neofs://3-1-7/root", "/root");
  expect(paths.Qualified("/space %?/#/中文"), "/space %?/#/中文");
  for (std::string_view invalid :
       {"neofs://3-1-7/%", "neofs://3-1-7/%00", "neofs://3-1-7/%2F", "neofs://3-1-7/%2e%2E/a", "neofs://3-1-7/a#b"})
    CHECK(!paths.Normalize(invalid, storage));
  for (std::string_view in : {"", "//other/x", "hdfs://other/file", "neofs://3-2-7/a", "../../../above", "/../a"})
    CHECK(!paths.Normalize(in, storage));
  std::string long_name(256, 'x');
  std::string_view path = long_name;
  CHECK(!paths.Normalize(path, storage));
}

static void OwnerRenewal() {
  Owner o;
  Request open{Op::OpenFile, kRoot, "leases"};
  open.limit = kOpenCreate;
  OpenToken early, closed, live;
  CHECK(DecodeHandle(o.Call(open).data, early));
  o.now += 5000;
  CHECK(DecodeHandle(o.Call(open).data, closed));
  CHECK(DecodeHandle(o.Call(open).data, live));
  Request close{Op::CloseFile, closed.inode, "_"};
  close.direct = true;
  close.token = closed.token;
  o.Call(close);
  o.now += kFileLeaseMs - 5000;
  Request batch{Op::RenewFile, early.inode};
  batch.direct = true;
  batch.batch = {{EncodeHandle(early)}, {EncodeHandle(live)}, {EncodeHandle(closed)}};
  auto invalid = batch;
  invalid.batch[1].name.pop_back();
  CHECK(Validate(invalid, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
  invalid = batch;
  invalid.batch[1].name = EncodeHandle({live.inode + 1, live.token});
  CHECK(Validate(invalid, 0, 2).code == KYTESTORE_INVALID_ARGUMENT);
  const auto before = o.fs->Counters();
  auto result = o.Call(batch);
  CHECK(result.results.size() == 3 && result.results[0].status.code == KYTESTORE_CLOSED &&
        result.results[1].status.ok() && result.results[2].status.code == KYTESTORE_CLOSED);
  CHECK(o.fs->Counters().syncs == before.syncs + 1);
  o.Restart();
  o.now += 6000;
  Request check{Op::Lookup, live.inode, "_"};
  check.direct = true;
  check.token = live.token;
  o.Call(check);
  check.token = early.token;
  o.Call(check, KYTESTORE_CLOSED);
  check.token = closed.token;
  o.Call(check, KYTESTORE_CLOSED);
}

static void Renewal() {
  using namespace std::chrono_literals;
  std::promise<void> retried;
  kytestore::BlobSdkEvent release;
  std::atomic<unsigned> calls = 0;
  std::shared_ptr<void> abandoned;
  {
    sdk::internal::TokenRenewal keeper(
        [&](uint16_t shard, auto keys, auto codes) {
          CHECK(!shard);
          CHECK(keys.size() == 1 && codes.size() == 1);
          auto key = keys.front();
          CHECK(key.inode == 65536 && key.token == 1);
          if (++calls == 1) return Error(KYTESTORE_BUSY);
          retried.set_value();
          OK(release.WaitFor(3s));
          return Status{};
        },
        5ms);
    auto runtime = OneWorker();
    OK(keeper.Start(runtime));
    OK(keeper.Start(runtime));
    auto active = keeper.Track({65536, 1});
    auto duplicate = active;
    active.reset();
    CHECK(retried.get_future().wait_for(3s) == std::future_status::ready);
    // Final close must not wait for an in-flight renewal or be re-added by its reply.
    duplicate.reset();
    release.Signal();
    abandoned = keeper.Track({65536, 2});
  }
  abandoned.reset();
  CHECK(calls == 2);
}
}  // namespace neofs::test

int main() {
  neofs::test::WriterAdmission();
  neofs::test::WriterExpiry();
  neofs::test::WriterRecovery();
  neofs::test::RecoveryBoundary();
  neofs::test::RecoveryWire();
  neofs::test::ConcurrentRecoveries();
  neofs::test::WriterGrouping();
  neofs::test::AppendOpenAndShrink();
  neofs::test::ReplacementAndGuards();
  neofs::test::TimeEncoding();
  neofs::test::TimesAndReplay();
  neofs::test::Paths();
  neofs::test::OwnerRenewal();
  neofs::test::Renewal();
}
