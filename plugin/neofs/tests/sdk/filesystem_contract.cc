#include <future>
#include <random>

#include "../owner.h"
#include "format/attributes.h"
#include "index/advisory_locks.h"
#include "runtime.h"
#include "sdk/lease/reader_releases.h"
#include "sdk/lease/recovery.h"
#include "sdk/lease/token_renewal.h"
#include "sdk/path/paths.h"
#include "sdk/rpc/stat_window.h"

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

static void LockIntervals() {
  using locks::Grant;
  using sdk::AdvisoryLock;
  using sdk::LockType;
  locks::Grants held;
  // Check the interval implementation against a byte-by-byte model.
  std::mt19937 random(5771);
  LockType model[5][64]{};
  for (int step = 0; step < 3000; ++step) {
    auto who = random() % 5;
    auto first = random() % 64, last = random() % 64;
    if (first > last) std::swap(first, last);
    auto type = static_cast<LockType>(random() % 3);
    Grant g{who + 1, who + 10, {type, false, 50, first, last, 100}};
    bool blocked = false;
    for (size_t i = 0; i < 5; ++i) {
      if (i == who || type == LockType::kUnlock) continue;
      for (size_t b = first; b <= last; ++b)
        blocked |= model[i][b] != LockType::kUnlock && (type == LockType::kWrite || model[i][b] == LockType::kWrite);
    }
    CHECK(bool(held.Conflict(g)) == blocked);
    if (blocked) continue;
    CHECK(held.Apply(g));
    for (size_t b = first; b <= last; ++b) model[who][b] = type;
    if (!held.Rows().empty()) {
      locks::Grants restored;
      CHECK(restored.Restore(held.Encode()) && restored.Rows() == held.Rows());
    }
    for (size_t i = 0; i < 5; ++i) {
      for (size_t b = 0; b < 64; ++b) {
        auto actual = LockType::kUnlock;
        for (auto& grant : held.Rows())
          if (grant.peer == i + 1 && grant.range.first <= b && b <= grant.range.last) {
            CHECK(actual == LockType::kUnlock);
            actual = grant.range.type;
          }
        CHECK(actual == model[i][b]);
      }
    }
  }
  locks::Grants full;
  for (size_t i = 0; i < locks::Grants::kLimit; ++i)
    CHECK(full.Apply({1, 2, {LockType::kRead, false, 4, 2 * i, 2 * i}}));
  auto original = full.Encode();
  CHECK(!full.Apply({1, 2, {LockType::kRead, false, 4, 999, INT64_MAX}}));
  CHECK(full.Encode() == original && original.size() == MetadataLimit(kFileLocks));
  CHECK(!full.Restore(original.substr(0, original.size() - 1)) && !full.Restore(original + "z"));
  CHECK(full.Apply({1, 2, {LockType::kWrite, false, 4}}) && full.Rows().size() == 1);
}

// The LTP record-lock workload opens one description per process. The
// parent and a hundred children must be able to hold compatible read locks
// concurrently, including across a cold restart of the inode owner.
static void SharedLockFanout() {
  Owner o;
  using sdk::LockType;
  auto writer = OpenLease(o, kOpenCreate);
  const auto unlocked = OpenLease(o, kOpenReader);
  auto record = [&](OpenToken file, uint64_t owner, LockType type, kytestore_status_t code) {
    auto r = ByLease(file, Op::SetLock, locks::Encode({type, false, owner, 0, INT64_MAX}));
    r.sender = 1;
    o.Call(r, code);
  };
  std::vector<OpenToken> pins;
  for (size_t i = 0; i <= 100; ++i) {
    pins.push_back(OpenLease(o, kOpenReader));
    record(pins.back(), i + 1, LockType::kRead, KYTESTORE_OK);
  }
  o.Restart();
  o.Call(ByLease(unlocked, Op::RenewFile), KYTESTORE_CLOSED);
  record(writer, 500, LockType::kWrite, KYTESTORE_CONFLICT);
  for (size_t i = 1; i < pins.size(); ++i) o.Call(ByLease(pins[i], Op::CloseFile));
  record(writer, 500, LockType::kWrite, KYTESTORE_CONFLICT);
  o.Call(ByLease(pins.front(), Op::CloseFile));
  record(writer, 500, LockType::kWrite, KYTESTORE_OK);
  o.Call(ByLease(writer, Op::CloseFile));
  o.Restart();
}

static void AdvisoryLocks() {
  using sdk::AdvisoryLock;
  using sdk::LockType;
  Owner o;
  const auto a = OpenLease(o, kOpenCreate);
  const auto b = OpenLease(o, 0);
  const auto ungranted = OpenLease(o, kOpenReader);
  auto operation = [&](OpenToken h, uint64_t peer, const AdvisoryLock& lock, Op op,
                       kytestore_status_t expected = KYTESTORE_OK) {
    auto r = ByLease(h, op, locks::Encode(lock));
    r.sender = peer;
    return o.Call(r, expected);
  };
  AdvisoryLock first{LockType::kWrite, false, 11, 0, 999, 11};
  AdvisoryLock shared{LockType::kRead, false, 11, 300, 399, 20};
  const AdvisoryLock exclusive{LockType::kWrite, true};
  operation(a, 1, first, Op::SetLock);
  operation(a, 1, exclusive, Op::SetLock);
  operation(ungranted, 2, first, Op::SetLock, KYTESTORE_INVALID_ARGUMENT);
  operation(ungranted, 2, shared, Op::SetLock, KYTESTORE_CONFLICT);
  operation(ungranted, 2, shared, Op::GetLock);
  o.Restart();
  operation(b, 2, exclusive, Op::SetLock, KYTESTORE_CONFLICT);
  AdvisoryLock conflict;
  CHECK(locks::Decode(operation(b, 2, shared, Op::GetLock).data, conflict));
  CHECK(conflict.type == LockType::kWrite && conflict.pid == 11 && conflict.last == 999);
  auto unlock = shared;
  unlock.type = LockType::kUnlock;
  operation(b, 1, unlock, Op::SetLock);
  // Only a granted lock promotes a plain reader to a durable pin.
  operation(ungranted, 2, shared, Op::SetLock, KYTESTORE_CLOSED);
  const auto reader = OpenLease(o, kOpenReader);
  operation(reader, 2, shared, Op::SetLock);
  operation(b, 2, shared, Op::SetLock);
  operation(a, 1, first, Op::SetLock, KYTESTORE_CONFLICT);
  shared.last = 400;
  operation(b, 2, shared, Op::SetLock, KYTESTORE_CONFLICT);
  o.Call({Op::Unlink, kRoot, "file"});
  o.Call(ByLease(a, Op::CloseFile));
  operation(a, 1, exclusive, Op::SetLock, KYTESTORE_CLOSED);
  operation(reader, 2, exclusive, Op::SetLock);
  o.Restart();
  operation(b, 2, exclusive, Op::SetLock, KYTESTORE_CONFLICT);
  o.now += sdk::kFileLeaseMs / 2;
  o.Call(ByLease(b, Op::RenewFile));
  o.now += sdk::kFileLeaseMs / 2;
  operation(b, 2, exclusive, Op::SetLock);
  o.Call(ByLease(b, Op::CloseFile));
  o.now += sdk::kFileLeaseMs;
  o.Call({Op::Maintain});
  o.Restart();
}

// Hold the scheduling edge explicitly. Grouping depends on callers already
// waiting when dispatch starts, never on how fast a test machine happens to run.
struct StatRuntime {
  mutable std::vector<std::function<void(kytestore_status_t)>> jobs;  // Accepted sends, in scheduling order.
  mutable std::vector<uint32_t> workers;                              // Explicit affinity of each send.
  Status Post(auto job, uint32_t worker) const {
    workers.push_back(worker);
    jobs.emplace_back(std::move(job));
    return {};
  }
};

static void StatDispatch() {
  using Window = sdk::internal::StatWindow;
  Window window;
  StatRuntime runtime;
  const Request point{Op::StatNode, kRoot, "sample"};
  auto start = [&](uint32_t worker, auto send) { return window.Start(0, point, 4, runtime, worker, send); };
  auto scalar = [&](uint16_t, const Request& request, Reply& reply) {
    CHECK(request.name == point.name && request.batch.empty());
    reply.data = "after";
    return Status{};
  };
  // Even the same name must use separate windows on two workers. A
  // lookup arriving during the send must observe a new scheduling edge.
  std::optional<Window::Slot> later;
  auto first = start(3, [&](uint16_t, const Request& request, Reply& reply) {
    CHECK(request.batch.size() == 2 && request.name.empty());
    later = start(3, scalar);
    reply.results.resize(2);
    reply.results[0].data = "before";
    reply.results[1].data = "before";
    return Status{};
  });
  auto other = start(7, scalar);
  auto same = start(3, scalar);
  CHECK(runtime.workers == std::vector<uint32_t>({3, 7}));
  auto dispatch = std::move(runtime.jobs.front());  // The nested Start can reallocate the job array.
  dispatch(KYTESTORE_OK);
  CHECK(later && runtime.workers == std::vector<uint32_t>({3, 7, 3}));
  runtime.jobs[2](KYTESTORE_OK);
  runtime.jobs[1](KYTESTORE_OK);
  for (auto* slot : {&first, &same, &other, &*later}) {
    Reply out;
    OK(slot->Finish(out).value());
    CHECK(out.data == (slot == &first || slot == &same ? "before" : "after"));
  }
  // A rejected startup releases all waiters before any wire request.
  auto left = start(3, scalar);
  auto right = start(3, scalar);
  runtime.jobs.back()(KYTESTORE_BUSY);
  Reply out;
  CHECK(!left.Finish(out) && !right.Finish(out));
  // A scalar RPC rejected by NM is final, unlike an old NM rejecting
  // the shape of a batch. Never issue the same point request twice.
  auto invalid = start(3, [](uint16_t, const Request&, Reply&) { return Status{KYTESTORE_UNSUPPORTED, {}}; });
  runtime.jobs.back()(KYTESTORE_OK);
  CHECK(invalid.Finish(out)->code == KYTESTORE_UNSUPPORTED);

  // The caller and its posted send share a single real Photon worker.
  // Finish must park only this coroutine, leaving the send runnable.
  auto one = OneWorker();
  kytestore::BlobSdkEvent done;
  OK(one.Post([&](auto code) noexcept {
    CHECK(!code && one.CurrentWorker() == 0);
    auto slot = window.Start(0, point, 4, one, one.CurrentWorker(), [&](auto shard, const auto& req, auto& reply) {
      CHECK(one.CurrentWorker() == 0);
      return scalar(shard, req, reply);
    });
    Reply result;
    OK(slot.Finish(result).value());
    CHECK(result.data == "after");
    done.Signal();
  }));
  OK(done.WaitFor(std::chrono::seconds(5)));
}

static void StatProjectionBatch() {
  Owner owner;
  const sdk::CreationAttributes permission{0640, 1000, 1001};
  const auto dir = owner.Call({Op::Mkdir, kRoot, "dir", 0, attributes::Creation(permission)}).entries.at(0).inode;
  owner.Call({Op::Mkdir, dir, "child"});
  const auto file = owner.Call({Op::Create, kRoot, "file", 0, "abc"}).entries.at(0).inode;
  owner.Call({Op::Link, kRoot, "file", kRoot, "alias"});
  owner.Restart();
  sdk::internal::StatWindow window;
  StatRuntime runtime;
  size_t calls = 0;
  auto send = [&](uint16_t shard, const Request& request, Reply& reply) {
    CHECK(request.op == Op::StatNode);
    if (shard) {
      CHECK(request.batch.empty() && request.name == "x");
      return Status{KYTESTORE_NOT_FOUND, {}};
    }
    if (!request.batch.empty()) {
      CHECK(request.batch.size() == 4);
      ++calls;
    }
    reply = owner.Call(request);
    return Status{};
  };
  auto start = [&](Inode parent, std::string name, uint16_t shard = 0) {
    return window.Start(shard, {Op::StatNode, parent, std::move(name)}, 4, runtime, 0, send);
  };
  auto a = start(kRoot, "alias");
  auto b = start(kRoot, "missing");
  auto c = start(dir, "child");
  auto d = start(kRoot, "dir");
  auto e = start(kRoot, "file");
  auto f = start(kRoot, "file");  // The first four names already fill a frame.
  auto g = start(kRoot, "x", 1);  // Same parent, different shard.
  CHECK(runtime.jobs.size() == 4);
  for (auto& job : runtime.jobs) job(KYTESTORE_OK);
  Reply reply;
  CHECK(calls == 1 && g.Finish(reply)->code == KYTESTORE_NOT_FOUND);
  Reply child, scalar;
  OK(c.Finish(child).value());
  OK(f.Finish(scalar).value());
  CHECK(child.entries.at(0).directory && child.entries.front().name == "child");
  CHECK(scalar.entries.at(0).inode == file && scalar.entries.front().name == "file");
  CHECK(b.Finish(reply)->code == KYTESTORE_NOT_FOUND && reply.entries.empty());
  OK(d.Finish(reply).value());
  sdk::InodeAttributes fields;
  CHECK(reply.entries.at(0).inode == dir && reply.entries[0].directory && reply.entries[0].name == "dir");
  CHECK(attributes::DecodeReply(reply.data, fields) && fields.subdirectories == 1 && fields.owner == permission);
  for (auto* slot : {&a, &e}) {
    Reply result;
    OK(slot->Finish(result).value());
    const auto& item = result.entries.at(0);
    CHECK(item.inode == file && item.size == 3 && item.nlink == 2 && item.name == (slot == &a ? "alias" : "file"));
    CHECK(attributes::DecodeReply(result.data, fields) && fields.subdirectories == 0 && fields.extended.empty());
  }
  // Arrays of descriptors, invalid names and file payloads cannot use this operation.
  Request bad{Op::StatNode, kRoot};
  bad.batch.emplace_back("file", "payload");
  owner.Call(bad, KYTESTORE_INVALID_ARGUMENT);
  bad.batch.clear();
  bad.batch.emplace_back("file");
  bad.batch.emplace_back("bad/name");
  owner.Call(bad, KYTESTORE_INVALID_ARGUMENT);
  bad.batch.pop_back();
  bad.direct = true;
  owner.Call(bad, KYTESTORE_INVALID_ARGUMENT);
  bad.direct = false;
  bad.batch.resize(BatchLimit(Op::StatNode) + 1, {"file"});
  CHECK(Validate(bad, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);

  // An old owner can reject an unknown batch shape. A bad reply or a
  // transport failure must surface to every waiter instead of being replayed.
  for (auto code : {KYTESTORE_OK, KYTESTORE_INVALID_ARGUMENT, KYTESTORE_UNAVAILABLE}) {
    auto next = [&] {
      return window.Start(0, {Op::StatNode, kRoot, "file"}, 3, runtime, 0, [code](uint16_t, const Request&, Reply&) {
        return Status{code, {}};
      });
    };
    auto first = next();
    auto second = next();
    runtime.jobs.back()(KYTESTORE_OK);
    auto x = first.Finish(reply), y = second.Finish(reply);
    if (code == KYTESTORE_INVALID_ARGUMENT)
      CHECK(!x && !y);
    else
      CHECK(x && y && x->code == (code ? code : KYTESTORE_PROTOCOL_ERROR) && y->code == x->code);
  }
  auto rejected = window.Start(0, {Op::StatNode, kRoot, "file"}, 4, kytestore::BlobSdkRuntime{}, 0, send);
  CHECK(!rejected.Finish(reply));
  struct ThrowingPost {
    Status Post(std::function<void(kytestore_status_t)>, uint32_t) const { throw std::bad_alloc(); }
  };
  auto failed = window.Start(0, {Op::StatNode, kRoot, "file"}, 4, ThrowingPost{}, 0, send);
  CHECK(!failed.Finish(reply));
  // One event wakes all blocked callers, even on a single runtime worker.
  auto one = OneWorker();
  auto left = start(kRoot, "missing");
  auto right = start(kRoot, "file");
  auto third = start(kRoot, "file");
  auto fourth = start(kRoot, "dir");
  kytestore::BlobSdkEvent entered[4], done[4];
  auto run = [&](size_t i, auto slot) {
    OK(one.Post([&, i, slot](auto code) mutable noexcept {
      CHECK(!code);
      entered[i].Signal();
      Reply out;
      auto status = slot.Finish(out);
      CHECK(status && status->code == (i == 0 ? KYTESTORE_NOT_FOUND : KYTESTORE_OK));
      done[i].Signal();
    }));
  };
  run(0, left);
  run(1, right);
  run(2, third);
  run(3, fourth);
  for (auto& event : entered) OK(event.WaitFor(std::chrono::seconds(5)));
  runtime.jobs.back()(KYTESTORE_OK);
  for (auto& event : done) OK(event.WaitFor(std::chrono::seconds(5)));
  CHECK(calls == 2);
}

static void AttributeEdits() {
  using sdk::AttributeChange;
  using sdk::AttributeOp;
  Owner o;
  const sdk::CreationAttributes owner{0640, 1000, 1001};
  OpenToken h;
  const auto raw = attributes::Creation(owner);
  CHECK(DecodeHandle(o.Call({Op::OpenFile, kRoot, "file", 0, raw, kOpenCreate | kOpenExclusive}).data, h));
  auto request = [](Inode id, std::string bytes = {}) {
    Request r{bytes.empty() ? Op::GetAttributes : Op::SetAttributes, id, "_", 0, std::move(bytes)};
    r.direct = true;
    return r;
  };
  auto get = [&](Inode id) {
    sdk::InodeAttributes a;
    CHECK(attributes::DecodeReply(o.Call(request(id)).data, a));
    return a;
  };
  auto edit = [&](Inode id, const AttributeChange& c, kytestore_status_t expected = KYTESTORE_OK) {
    o.Call(request(id, attributes::Encode(c)), expected);
  };
  auto image = get(h.inode);
  CHECK(image.owner == owner);
  o.Call({Op::Link, kRoot, "file", kRoot, "alias"});
  o.Call({Op::OpenFile, kRoot, "file", 0, attributes::Creation({0600, 4, 5}), kOpenCreate | kOpenExclusive},
         KYTESTORE_ALREADY_EXISTS);
  CHECK(get(o.Stat("alias").inode) == image);
  AttributeChange touch;
  touch.access_time_ms = touch.modification_time_ms = attributes::kNow;
  o.now += 1000;
  edit(h.inode, touch);
  o.Restart();
  CHECK(get(h.inode).access_time_ms == int64_t(o.now));
  CHECK(o.Stat("alias").modification_time_ms == int64_t(o.now));
  touch.access_time_ms = sdk::kTimeUnavailable;
  o.now += 1000;
  edit(h.inode, touch);
  CHECK(get(h.inode).access_time_ms == int64_t(o.now - 1000));
  CHECK(o.Stat("alias").modification_time_ms == int64_t(o.now));
  touch.modification_time_ms = -3;
  edit(h.inode, touch, KYTESTORE_INVALID_ARGUMENT);
  auto stored = image;
  stored.access_time_ms = attributes::kNow;
  CHECK(!attributes::Decode(attributes::Encode(stored), stored));
  AttributeChange patch;
  patch.owner.mode = 0701;
  patch.access_time_ms = 123;
  patch.modification_time_ms = 456;
  edit(h.inode, patch);
  CHECK(o.Stat("alias").modification_time_ms == 456);
  AttributeChange tag;
  tag.op = AttributeOp::kCreate;
  tag.name = "user.binary";
  tag.value.assign("a\0b", 3);
  edit(h.inode, tag);
  edit(h.inode, tag, KYTESTORE_ALREADY_EXISTS);
  o.Restart();
  auto after = get(h.inode);
  CHECK(after.owner.uid == 1000 && after.owner.gid == 1001 && after.owner.mode == 0701);
  CHECK(after.access_time_ms == 123 && after.extended.at(tag.name) == tag.value);
  // Both name and descriptor lookups must return the same owner snapshot
  // in a single reply. Large xattr values never accompany ordinary stat.
  for (auto read : {Request{Op::StatNode, kRoot, "alias"}, ByLease(h, Op::StatNode)}) {
    auto result = o.Call(read);
    CHECK(result.entries.size() == 1 && result.entries[0].inode == h.inode);
    sdk::InodeAttributes header;
    CHECK(attributes::DecodeReply(result.data, header));
    CHECK(header.owner == after.owner && header.access_time_ms == 123 && header.extended.empty());
  }
  // The ordinary list retains its original budget and reply. READDIRPLUS
  // emits one aligned projection per entry and never transmits the xattr.
  Request list{Op::List, kRoot, "", 0, {}, 2};
  CHECK(o.Call(list).data.empty());
  list.limit |= kListWithAttributes;
  auto page = o.Call(list);
  CHECK(page.entries.size() == 2 && !page.more);
  Decoder headers(page.data);
  for (const auto& e : page.entries) {
    sdk::InodeAttributes header;
    CHECK(attributes::DecodeReply(headers.String(kMaxFileBytes), header));
    CHECK(e.inode == h.inode && header.owner == after.owner && header.extended.empty());
  }
  CHECK(headers.Done());
  list.limit = kListWithAttributes | 1;
  CHECK(o.Call(list).more);
  list.limit = kListWithAttributes;
  o.Call(list, KYTESTORE_INVALID_ARGUMENT);
  list.limit |= kMaxList + 1;
  o.Call(list, KYTESTORE_INVALID_ARGUMENT);
  o.Call({Op::StatNode, kRoot, "missing"}, KYTESTORE_NOT_FOUND);
  o.Call({Op::StatNode, kRoot, "alias", 0, "payload"}, KYTESTORE_INVALID_ARGUMENT);
  tag.op = AttributeOp::kReplace;
  tag.value.resize(attributes::kMaxBytes, 'x');
  edit(h.inode, tag, KYTESTORE_METADATA_LIMIT_EXCEEDED);
  CHECK(get(h.inode) == after);
  tag.value.clear();
  tag.name = "trusted.bad";
  edit(h.inode, tag, KYTESTORE_INVALID_ARGUMENT);
  tag.name = "user.bad";
  edit(h.inode, tag, KYTESTORE_NOT_FOUND);
  tag.name = "user.binary";
  edit(h.inode, tag);
  CHECK(get(h.inode).extended.at(tag.name).empty());
  tag.op = AttributeOp::kRemove;
  o.Call({Op::Unlink, kRoot, "file"});
  o.Call({Op::Unlink, kRoot, "alias"});
  edit(h.inode, tag);
  edit(h.inode, tag, KYTESTORE_NOT_FOUND);
  o.Call(ByLease(h, Op::CloseFile));
  o.Call(request(h.inode), KYTESTORE_NOT_FOUND);

  for (auto op : {Op::Mkdir, Op::MkdirStriped}) {
    auto id = o.Call({op, kRoot, "dir", 0, raw}).entries.front().inode;
    CHECK(get(id).owner == owner);
    CHECK(get(kRoot).subdirectories == 1 && get(id).subdirectories == 0);
    o.Call({Op::Mkdir, id, "child"});
    CHECK(get(id).subdirectories == 1);
    edit(id, patch);
    o.Restart();
    CHECK(get(id).subdirectories == 1 && get(kRoot).subdirectories == 1);
    o.Call({Op::Rmdir, id, "child"});
    CHECK(get(id).subdirectories == 0);
    CHECK(get(id).access_time_ms == 123);
    // Striped removal requires the directory transaction coordinator.
    if (IsStriped(id)) {
      o.Call({Op::Rmdir, kRoot, "dir"}, KYTESTORE_UNSUPPORTED);
      CHECK(get(id).owner.mode == 0701);
      continue;
    }
    o.Call({Op::Rmdir, kRoot, "dir"});
    o.Call(request(id), KYTESTORE_NOT_FOUND);
  }
  edit(kRoot, patch);
  CHECK(get(kRoot).directory_time_ms == 456);
  auto invalid = request(kRoot);
  invalid.direct = false;
  o.Call(invalid, KYTESTORE_INVALID_ARGUMENT);
  invalid = request(h.inode);
  CHECK(!Validate(invalid, 1, 2).ok());
  auto bytes = attributes::Encode(after);
  for (size_t n = 0; n < bytes.size(); ++n) CHECK(!attributes::Decode(std::string_view(bytes).substr(0, n), image));
  CHECK(!attributes::Decode(bytes + "x", image));
  auto observed = attributes::EncodeReply(after, 31);
  for (size_t n = 0; n < observed.size(); ++n)
    CHECK(!attributes::DecodeReply(std::string_view(observed).substr(0, n), image));
  CHECK(attributes::DecodeReply(observed, image) && image.subdirectories == 31);
  CHECK(attributes::Encode(image) == bytes);
  Owner legacy;
  legacy.config.inode_attributes = false;
  legacy.Restart();
  legacy.Call(request(kRoot), KYTESTORE_UNSUPPORTED);
  legacy.Call({Op::Mkdir, kRoot, "legacy", 0, raw}, KYTESTORE_UNSUPPORTED);
  legacy.Call({Op::Lookup, kRoot, "legacy"}, KYTESTORE_NOT_FOUND);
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
  o.Call(ByLease(reader, Op::Lookup), KYTESTORE_CLOSED);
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
  const auto fresh = OpenLease(o, kOpenReader);
  CHECK(fresh.inode == reader.inode && fresh.token != reader.token);
  o.Call(ByLease(next, Op::Append, "!"));
  auto read = ByLease(reader, Op::PRead);
  read.limit = 12;
  o.Call(read, KYTESTORE_CLOSED);
  o.Call(ByLease(reader, Op::CloseFile), KYTESTORE_CLOSED);
  read.token = fresh.token;
  CHECK(o.Call(read).data == "original!");
  o.Call(ByLease(next, Op::CloseFile));
  o.Call(ByLease(fresh, Op::CloseFile));
}

static void MountWriterPins() {
  Owner o;
  const auto flags = kOpenReader | kOpenWritePin;
  auto pin = [&](uint64_t peer, uint32_t extra = 0) {
    Request r{Op::OpenFile, kRoot, "file", 0, {}, flags | extra};
    r.sender = peer;
    OpenToken h;
    CHECK(DecodeHandle(o.Call(r).data, h) && IsWritePin(h.token));
    return h;
  };
  auto call = [&](OpenToken h, uint64_t peer, Op op, uint32_t options = 0, kytestore_status_t expected = KYTESTORE_OK,
                  std::string bytes = {}) {
    auto r = ByLease(h, op, std::move(bytes));
    r.sender = peer;
    r.limit = options;
    return o.Call(r, expected);
  };
  auto grant = [&](OpenToken h, uint64_t peer, uint32_t mode) {
    OpenToken w;
    CHECK(DecodeHandle(call(h, peer, Op::OpenFile, mode).data, w));
    CHECK(w.inode == h.inode && (w.token & kSingleWriterToken) == LeaseTag(mode));
    return w;
  };
  o.Call({Op::OpenFile, kRoot, "file", 0, {}, kOpenWritePin}, KYTESTORE_INVALID_ARGUMENT);
  o.Call({Op::OpenFile, kRoot, "file", 0, {}, flags | kOpenCreate}, KYTESTORE_INVALID_ARGUMENT);
  auto a = pin(41, kOpenCreate | kOpenExclusive);
  auto b = pin(42);
  auto reader = OpenLease(o, kOpenReader);
  call(reader, 41, Op::OpenFile, kOpenSingleWriter, KYTESTORE_INVALID_ARGUMENT);
  call(a, 41, Op::PWrite, 0, KYTESTORE_INVALID_ARGUMENT, "no");
  call(a, 41, Op::OpenFile, kOpenTruncate, KYTESTORE_INVALID_ARGUMENT);
  call(a, 42, Op::OpenFile, kOpenSingleWriter, KYTESTORE_CLOSED);
  call(a, 41, Op::RenewFile);
  const auto w = grant(a, 41, kOpenSingleWriter);
  auto other = pin(41);
  Request renew{Op::RenewFile, w.inode};
  renew.direct = true;
  renew.sender = 41;
  renew.batch = {{EncodeHandle(a)}, {EncodeHandle(w)}, {EncodeHandle(b)}};
  auto rows = o.Call(renew).results;
  CHECK(rows.size() == 3 && rows[0].status.ok() && rows[1].status.ok() && rows[2].status.code == KYTESTORE_CLOSED);
  call(a, 42, Op::RenewFile, 0, KYTESTORE_CLOSED);
  call(a, 42, Op::CloseFile, 0, KYTESTORE_CLOSED);
  o.Restart();
  call(reader, 41, Op::RenewFile, 0, KYTESTORE_CLOSED);
  call(b, 42, Op::OpenFile, 0, KYTESTORE_BUSY);
  call(b, 42, Op::OpenFile, kOpenSingleWriter, KYTESTORE_BUSY);
  call(other, 41, Op::OpenFile, kOpenSingleWriter, KYTESTORE_BUSY);
  call(a, 41, Op::CloseFile);
  call(a, 41, Op::OpenFile, 0, KYTESTORE_CLOSED);
  o.Call({Op::Unlink, kRoot, "file"});
  o.Call({Op::Create, kRoot, "file", 0, "replacement"});
  o.Restart();
  call(w, 41, Op::PWrite, 0, KYTESTORE_OK, "old");
  call(w, 41, Op::CloseFile);
  const auto next = grant(b, 42, kOpenSingleWriter);
  CHECK(next.token != w.token);
  call(w, 41, Op::PWrite, 0, KYTESTORE_CLOSED, "bad");
  CHECK(call(next, 42, Op::PRead, 4).data == "old");
  CHECK(o.Call({Op::Read, kRoot, "file"}).data == "replacement");
  call(next, 42, Op::CloseFile);
  const auto first = grant(other, 41, 0);
  const auto second = grant(b, 42, 0);
  call(first, 41, Op::CloseFile);
  call(second, 42, Op::CloseFile);
  o.now += kFileLeaseMs;
  call(b, 42, Op::OpenFile, 0, KYTESTORE_CLOSED);
  o.Restart();
  call(other, 41, Op::OpenFile, kOpenSingleWriter, KYTESTORE_CLOSED);

  // A different peer's writable description must not change the normal
  // last-unlink behavior for a native writer.
  auto unrelated = pin(42);
  Request native{Op::OpenFile, kRoot, "file", 0, {}, kOpenSingleWriter};
  native.sender = 43;
  OpenToken plain;
  CHECK(DecodeHandle(o.Call(native).data, plain));
  o.Call({Op::Unlink, kRoot, "file"});
  o.Restart();
  call(plain, 43, Op::PWrite, 0, KYTESTORE_CLOSED, "bad");
  auto usable = grant(unrelated, 42, kOpenSingleWriter);
  call(usable, 42, Op::CloseFile);
  call(unrelated, 42, Op::CloseFile);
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
  const auto prior = OpenLease(o, kOpenReader);
  const auto syncs = o.fs->Counters().syncs;
  o.Call(recover);
  o.Call(recover);
  CHECK(o.fs->Counters().syncs == syncs + 1);
  o.Call(ByLease(prior, Op::Lookup));
  o.Restart();
  auto closed = Inspect(o, "alias");
  CHECK(!closed.grant && !closed.remaining_ms && closed.inode == writer.inode);
  auto after = o.Stat("file");
  CHECK(before.modification_time_ms == after.modification_time_ms && before.size == after.size && after.nlink == 2);
  for (auto op : {Op::RenewFile, Op::CloseFile, Op::Append, Op::PWrite, Op::Truncate, Op::Lookup})
    o.Call(ByLease(writer, op, op == Op::Append || op == Op::PWrite ? "bad" : ""), KYTESTORE_CLOSED);
  Request renew{Op::RenewFile, writer.inode};
  renew.direct = true;
  const auto reader = OpenLease(o, kOpenReader);
  renew.batch = {{EncodeHandle(writer)}, {EncodeHandle(prior)}, {EncodeHandle(reader)}};
  auto result = o.Call(renew);
  CHECK(result.results.size() == 3 && result.results[0].status.code == KYTESTORE_CLOSED &&
        result.results[1].status.code == KYTESTORE_CLOSED && result.results[2].status.ok());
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

static void SparseAllocation() {
  using sdk::RangeMode;
  Owner o;
  o.Call({Op::Create, kRoot, "file", 0, "tiny"});
  auto h = OpenLease(o, 0);
  auto change = [&](uint64_t at, uint64_t length, RangeMode mode) {
    Request r = ByLease(h, Op::AllocateRange, WriteOffset(length));
    r.destination = at;
    r.limit = static_cast<uint32_t>(mode);
    return r;
  };
  auto read = [&] {
    Request r = ByLease(h, Op::PRead);
    r.limit = kMaxRangeBytes;
    return o.Call(r).data;
  };
  CHECK(!ValidAllocation(0, 0, RangeMode::kPunchHole));
  CHECK(!ValidAllocation(INT64_MAX - 1, 2, RangeMode::kZeroRange));
  auto cmd = change(1, 2, RangeMode::kPunchHole);
  auto bad = cmd;
  bad.token |= kReadOnlyPin;
  CHECK(!Validate(bad, 0, 1).ok());
  bad = cmd;
  bad.data.pop_back();
  CHECK(!Validate(bad, 0, 1).ok());
  bad = cmd;
  bad.direct = false;
  CHECK(!Validate(bad, 0, 1).ok());
  bad = cmd;
  bad.limit = UINT32_MAX;
  CHECK(!Validate(bad, 0, 1).ok());
  o.Call(cmd);
  CHECK(read() == std::string("t\0\0y", 4));
  o.Call(change(0, 100, RangeMode::kPunchHole));
  CHECK(read() == std::string(4, 0));

  std::mt19937 random(5767);
  std::string image(4, 0);
  for (size_t i = 0; i < 220; ++i) {
    const auto at = random() % 65000, n = random() % 16384 + 1;
    const auto end = at + n;
    if (i % 3 == 0) {
      std::string data(n, char(i + 1));
      Request r = ByLease(h, Op::PWrite, data);
      r.destination = at;
      o.Call(r);
      if (end > image.size()) image.resize(end);
      image.replace(at, n, data);
    } else {
      auto mode = static_cast<RangeMode>(1 + random() % 5);
      o.Call(change(at, n, mode));
      if ((mode == RangeMode::kExtend || mode == RangeMode::kZeroRange) && image.size() < end) image.resize(end);
      if (mode >= RangeMode::kPunchHole && at < image.size())
        std::fill(image.begin() + at, image.begin() + std::min<size_t>(end, image.size()), 0);
    }
    if (i % 29 == 0) o.Restart();
    CHECK(read() == image);
  }
  // A huge sparse hole requires no buffer proportional to its length.
  o.Call(change(0, 1ull << 40, RangeMode::kExtend));
  o.Call(change(0, 1ull << 40, RangeMode::kPunchHole));
  o.Restart();
  CHECK(o.Stat("file").size == (1ull << 40) && read() == std::string(kMaxRangeBytes, 0));
  o.Call(ByLease(h, Op::CloseFile));
  o.Call(cmd, KYTESTORE_CLOSED);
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
  CHECK(owner.fs->Counters().page_reads <= initial.page_reads + 1);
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

static void ReleaseBatches() {
  Owner o;
  o.Call({Op::Create, kRoot, "file", 0, "old"});
  const auto old = OpenLease(o, kOpenReader);
  const auto held = OpenLease(o, kOpenReader);
  const auto promoted = OpenLease(o, kOpenReader);
  auto lock = ByLease(promoted, Op::SetLock, locks::Encode({sdk::LockType::kRead, true}));
  lock.sender = 9;
  o.Call(lock);
  const auto writer = OpenLease(o, kOpenSingleWriter);
  Request close{Op::CloseFile, old.inode};
  close.direct = true;
  close.batch = {{EncodeHandle(old)}, {EncodeHandle(held)}};
  // Validation must reject the entire frame before touching its valid prefix.
  for (auto token : {kOrphanPin, writer.token, kWritePin | 1, uint64_t{1}, kReadOnlyPin | kSingleWriterToken | 1}) {
    auto bad = close;
    bad.batch.back().name = EncodeHandle({old.inode, token});
    o.Call(bad, KYTESTORE_INVALID_ARGUMENT);
  }
  auto wrong = close;
  wrong.batch.back().name = EncodeHandle({old.inode + 1, held.token});
  CHECK(Validate(wrong, 0, 2).code == KYTESTORE_INVALID_ARGUMENT);
  wrong = close;
  wrong.limit = kRenewReader;
  o.Call(wrong, KYTESTORE_INVALID_ARGUMENT);
  wrong = close;
  wrong.parent += 65536;
  o.Call(wrong, KYTESTORE_INVALID_ARGUMENT);
  o.Call(ByLease(writer, Op::CloseFile));
  o.Call({Op::Unlink, kRoot, "file"});
  o.Call({Op::Create, kRoot, "file", 0, "new"});
  const auto fresh = OpenLease(o, kOpenReader);
  const auto next = OpenLease(o, kOpenReader);
  close.batch = {{EncodeHandle(old)}, {EncodeHandle(old)}, {EncodeHandle(promoted)}, {EncodeHandle(next)}};
  auto syncs = o.fs->Counters().syncs;
  const auto result = o.Call(close);
  CHECK(result.results.size() == 4 && result.results[0].status.ok() &&
        result.results[1].status.code == KYTESTORE_CLOSED && result.results[2].status.code == KYTESTORE_CLOSED &&
        result.results[3].status.ok());
  CHECK(o.fs->Counters().syncs == syncs);
  o.Call(ByLease(old, Op::RenewFile), KYTESTORE_CLOSED);
  o.Call(ByLease(next, Op::RenewFile), KYTESTORE_CLOSED);
  o.Call(ByLease(promoted, Op::CloseFile));  // Still holds the durable lock.
  o.Call({Op::Maintain});
  auto read = ByLease(held, Op::PRead);
  read.limit = 3;
  CHECK(o.Call(read).data == "old");
  read.token = fresh.token;
  read.parent = fresh.inode;
  CHECK(o.Call(read).data == "new");
  o.Restart();
  const auto after = OpenLease(o, kOpenReader);
  close.parent = fresh.inode;
  close.batch = {{EncodeHandle(fresh)}, {EncodeHandle(next)}};
  for (auto& row : o.Call(close).results) CHECK(row.status.code == KYTESTORE_CLOSED);
  o.Call({Op::Maintain});
  read.token = after.token;
  CHECK(o.Call(read).data == "new");
}

static void ReleaseWindow() {
  using namespace std::chrono_literals;
  using sdk::internal::ReaderReleases;
  auto runtime = OneWorker();
  kytestore::BlobSdkEvent entered, resume;
  uint32_t groups = 0;
  std::array<unsigned, kMaxBatch + 1> received{};
  const OpenToken first{65536, kReadOnlyPin | 1};
  {
    ReaderReleases closed({}, [](auto, auto) -> Status { std::abort(); });
    CHECK(!closed.Submit(first));
    ReaderReleases queue(runtime, [&](uint16_t shard, auto keys) -> Status {
      CHECK(runtime.CurrentWorker() == 0);
      for (auto h : keys) {
        CHECK(static_cast<uint16_t>(h.inode) == shard);
        ++received.at((h.token & ~kReadOnlyPin) - 1);
      }
      if (++groups == 1) {
        CHECK(keys.size() == 1);
        entered.Signal();
        OK(resume.WaitFor(3s));
        return Error(KYTESTORE_IO_TIMEOUT);
      }
      CHECK(keys.size() == kMaxBatch / 2);
      if (!shard) throw std::bad_alloc{};  // The other shard must still run.
      return {};
    });
    CHECK(!queue.Submit({65536, kWritePin | 1}) && !queue.Submit({65536, kOrphanPin}));
    CHECK(queue.Submit(first));
    OK(entered.WaitFor(3s));
    for (size_t i = 0; i < kMaxBatch; ++i) CHECK(queue.Submit({65536 + i % 2, kReadOnlyPin | (i + 2)}));
    CHECK(!queue.Submit(first));
    resume.Signal();
  }
  CHECK(groups == 3);
  for (auto n : received) CHECK(n == 1);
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
  neofs::test::LockIntervals();
  neofs::test::AdvisoryLocks();
  neofs::test::SharedLockFanout();
  neofs::test::AttributeEdits();
  neofs::test::StatDispatch();
  neofs::test::StatProjectionBatch();
  neofs::test::WriterAdmission();
  neofs::test::MountWriterPins();
  neofs::test::WriterExpiry();
  neofs::test::WriterRecovery();
  neofs::test::RecoveryBoundary();
  neofs::test::RecoveryWire();
  neofs::test::ConcurrentRecoveries();
  neofs::test::WriterGrouping();
  neofs::test::AppendOpenAndShrink();
  neofs::test::SparseAllocation();
  neofs::test::ReplacementAndGuards();
  neofs::test::TimeEncoding();
  neofs::test::TimesAndReplay();
  neofs::test::Paths();
  neofs::test::ReleaseBatches();
  neofs::test::ReleaseWindow();
  neofs::test::OwnerRenewal();
  neofs::test::Renewal();
}
