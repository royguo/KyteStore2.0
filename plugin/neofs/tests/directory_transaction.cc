#include <chrono>
#include <future>

#include "memory.h"
#include "server/service.h"
#include "server/sizing.h"

namespace neofs::test {
using namespace std::chrono_literals;

// Two independent durable media. Only the transport is synthetic. In particular
// every local call goes through the real wire decoder, FIFO and commit path.
class DirectoryPair {
 public:
  DirectoryPair() { Restart(); }
  void Restart() {
    offline = false;
    for (uint16_t i = 0; i < 2; ++i) {
      Config c;
      c.options.shard_count = 2;
      c.shard = i;
      owners_[i].reset();
      owners_[i] = std::make_unique<Service>(c, disks_[i]);
      OK(owners_[i]->Start(
          i + 1,
          [this](Inode id) {
            Reply out;
            auto s = Invoke(static_cast<uint16_t>(id), {Op::CheckDirectory, id}, out);
            if (after_confirmation) after_confirmation();
            return s;
          },
          [this](uint16_t shard, const Request& r, Reply& out) {
            if (offline) return Error(KYTESTORE_UNAVAILABLE);
            // Model the synchronous Peer pool. A call holds one channel until the reply arrives.
            if (++active_ > per_peer) {
              --active_;
              return Error(KYTESTORE_BUSY);
            }
            auto s = Invoke(shard, r, out, true);
            if (after_command) after_command(r);
            --active_;
            return offline ? Error(KYTESTORE_OUTCOME_UNKNOWN) : s;
          }));
    }
  }
  Status Invoke(uint16_t owner, const Request& r, Reply& out, bool internal = false) {
    std::string wire;
    auto s = owners_[owner]->Handle(EncodeRequest(r), wire, internal);
    return s.ok() ? DecodeReply(wire, out, BatchLimit(r.op), false, false, r.op == Op::SyncTokens) : s;
  }
  Reply Call(uint16_t owner, const Request& r, kytestore_status_t code = KYTESTORE_OK) {
    Reply out;
    auto s = Invoke(owner, r, out);
    if (s.code != code)
      std::fprintf(stderr, "shard %u op %u name %s expected %d got %d\n", owner, unsigned(r.op), r.name.c_str(), code,
                   s.code);
    CHECK(s.code == code);
    return out;
  }
  void Coordinate(Request r, kytestore_status_t code = KYTESTORE_OK) {
    Call(0, {Op::Coordinate, kRoot, "", 0, EncodeRequest(r)}, code);
  }
  Inode Make(const std::string& name) {
    return Call(Route(kRoot, name, 2), {Op::MkdirStriped, kRoot, name}).entries.at(0).inode;
  }
  static std::string Name(uint16_t owner, std::string name) {
    while (Route(kRoot, name, 2) != owner) name += "x";
    return name;
  }
  void Recover() {
    OK(owners_[0]->Maintain());
    OK(owners_[0]->Maintain());
  }
  std::function<void(const Request&)> after_command;  // Deliver a participant command, then lose or delay the response.
  std::function<void()> after_confirmation;           // Delay the positive existence check before its cache insertion.
  unsigned per_peer = UINT32_MAX;                     // Simulated outbound limit to the sole remote participant.
  bool offline = false;                               // Disconnect the coordinator from its peer until restart.
 private:
  std::atomic<unsigned> active_{0};     // Concurrent requests awaiting a participant reply.
  Memory disks_[2];                     // Retain published heads while restarting both services.
  std::unique_ptr<Service> owners_[2];  // Each shard owns its own service FIFO.
};

// A competing local edit wins after the remote destination probe.
// The no-replace loser must report the same result as a local rename.
static void RenameRace() {
  DirectoryPair p;
  auto a = p.Name(0, "loser"), b = p.Name(1, "winner");
  p.Call(0, {Op::Create, kRoot, a, 0, "left"});
  bool created = false;
  p.after_command = [&](const Request& r) {
    if (!created && r.limit == static_cast<uint32_t>(Phase::Inspect) && r.name == b) {
      created = true;
      p.Call(1, {Op::Create, kRoot, b, 0, "right"});
    }
  };
  p.Coordinate({Op::Rename, kRoot, a, kRoot, b}, KYTESTORE_ALREADY_EXISTS);
  CHECK(created);
  p.Restart();
  CHECK(p.Call(0, {Op::Read, kRoot, a}).data == "left");
  CHECK(p.Call(1, {Op::Read, kRoot, b}).data == "right");
}

static void Decisions() {
  for (auto phase : {Phase::Prepare, Phase::Apply, Phase::Release}) {
    DirectoryPair p;
    auto name = p.Name(0, "victim"), other = p.Name(1, "sibling");
    auto dir = p.Make(name);
    p.Call(1, {Op::Create, kRoot, other, 0, "unrelated"});
    Request late;
    p.after_command = [&](const Request& r) {
      if (r.limit == static_cast<uint32_t>(Phase::Prepare)) late = r;
      if (r.limit == static_cast<uint32_t>(phase)) p.offline = true;
    };
    p.Coordinate({Op::Rmdir, kRoot, name, 0, RemovalGuard(dir)},
                 phase == Phase::Prepare ? KYTESTORE_UNAVAILABLE : KYTESTORE_OUTCOME_UNKNOWN);
    CHECK(p.offline);
    p.after_command = {};
    p.Restart();
    // A pending decision must not fence unrelated users of either owner.
    CHECK(p.Call(1, {Op::Read, kRoot, other}).data == "unrelated");
    p.Call(0, {Op::Create, kRoot, p.Name(0, "normal")});
    // A different transaction on owner zero must not first try to finish
    // the offline stripe's decision. This also tests the startup scan.
    p.offline = true;
    auto separate = p.Name(0, "separate");
    p.Call(0, {Op::Mkdir, kRoot, separate});
    p.Coordinate({Op::Rmdir, kRoot, separate});
    p.offline = false;
    if (phase == Phase::Prepare) p.Call(1, {Op::Mkdir, dir, p.Name(1, "race")}, KYTESTORE_BUSY);
    p.Recover();
    Reply out;
    CHECK(p.Invoke(1, late, out, true).code == KYTESTORE_CONFLICT);
    if (phase == Phase::Prepare) {
      CHECK(p.Call(0, {Op::Lookup, kRoot, name}).entries[0].inode == dir);
      p.Coordinate({Op::Rmdir, kRoot, name});
    }
    p.Restart();
    p.Call(0, {Op::Lookup, kRoot, name}, KYTESTORE_NOT_FOUND);
    auto replacement = p.Make(name);
    CHECK(replacement != dir);
    p.Coordinate({Op::Rmdir, kRoot, name, 0, RemovalGuard(dir)}, KYTESTORE_CONFLICT);
    p.Call(1, {Op::Mkdir, dir, p.Name(1, "stale")}, KYTESTORE_NOT_FOUND);
    p.Call(0, {Op::List, dir, "", 0, "", 8}, KYTESTORE_NOT_FOUND);
    p.Call(1, {Op::List, dir, "", 0, "", 8}, KYTESTORE_NOT_FOUND);
    p.Call(1, {Op::Mkdir, replacement, p.Name(1, "fresh")});
  }
}

static void IndependentProgress() {
  DirectoryPair p;
  Config config;
  config.options.resources = {2, 1024 * kMiB};
  config.options.shard_count = 2;
  Resources resources;
  OK(SizeServer(config, {}, config.options.resources, resources));
  p.per_peer = resources.MakePeerOptions(config.options).max_per_peer;
  auto name = p.Name(0, "victim"), sibling = p.Name(0, "sibling"), other = p.Name(1, "another");
  auto id = p.Make(name);
  p.Make(other);
  p.Call(0, {Op::Create, kRoot, sibling, 0, "safe"});
  const auto on0 = p.Call(0, {Op::SyncTokens}).data, on1 = p.Call(1, {Op::SyncTokens}).data;
  std::promise<void> ready, proceed;
  auto gate = proceed.get_future().share();
  std::atomic<bool> pause = true;
  p.after_command = [&](const Request& r) {
    if (r.limit == static_cast<uint32_t>(Phase::Prepare) && pause.exchange(false)) {
      ready.set_value();
      gate.wait();
    }
  };
  auto work = std::async(std::launch::async, [&] { p.Coordinate({Op::Rmdir, kRoot, name}); });
  CHECK(ready.get_future().wait_for(5s) == std::future_status::ready);
  p.Call(0, {Op::Mkdir, id, p.Name(0, "child")}, KYTESTORE_BUSY);
  p.Call(1, {Op::Mkdir, id, p.Name(1, "child")}, KYTESTORE_BUSY);
  p.Call(0, {Op::Rename, kRoot, name, kRoot, p.Name(0, "other")}, KYTESTORE_BUSY);
  Request batch{Op::Create, kRoot};
  auto independent = p.Name(0, "independent");
  batch.batch = {{name, "blocked"}, {independent, "ok"}};
  auto results = p.Call(0, batch).results;
  CHECK(results.size() == 2 && results[0].status.code == KYTESTORE_BUSY && results[1].status.ok());
  CHECK(p.Call(0, {Op::Read, kRoot, independent}).data == "ok");
  // Take a new baseline after the independent file creation.
  const auto updated = p.Call(0, {Op::SyncTokens}).data;
  CHECK(updated != on0);
  for (int i = 0; i < 50; ++i) CHECK(p.Call(0, {Op::Read, kRoot, sibling}).data == "safe");
  p.Call(0, {Op::List, kRoot, "", 0, "", 16});
  p.Coordinate({Op::Rmdir, kRoot, other});
  proceed.set_value();
  work.get();
  CHECK(p.Call(0, {Op::SyncTokens}).data == updated);
  CHECK(p.Call(1, {Op::SyncTokens}).data == on1);
}
static void LateConfirmation() {
  DirectoryPair p;
  auto name = p.Name(0, "victim"), child = p.Name(1, "late");
  auto id = p.Make(name);
  std::promise<void> ready, proceed;
  auto gate = proceed.get_future().share();
  p.after_confirmation = [&] {
    ready.set_value();
    gate.wait();
  };
  auto work = std::async(std::launch::async, [&] { p.Call(1, {Op::Create, id, child}, KYTESTORE_UNAVAILABLE); });
  CHECK(ready.get_future().wait_for(5s) == std::future_status::ready);
  p.Coordinate({Op::Rmdir, kRoot, name});
  proceed.set_value();
  work.get();
  p.after_confirmation = {};
  p.Call(1, {Op::Create, id, child}, KYTESTORE_NOT_FOUND);
}
static void ResumeWalk() {
  DirectoryPair p;
  auto root = p.Name(0, "root"), local = p.Name(0, "local"), remote = p.Name(1, "remote");
  auto id = p.Make(root);
  auto file = p.Call(1, {Op::Create, id, remote, 0, "bytes"}).entries.at(0).inode;
  Request chunk{Op::Ingest, id, local, 0, std::string(kMaxRangeBytes, 'x')};
  chunk.input_size = chunk.data.size() + 1;
  chunk.token = p.Call(0, chunk).entries.at(0).inode;
  chunk.destination = kMaxRangeBytes;
  chunk.data = "z";
  p.Coordinate({Op::Rmdir, kRoot, root}, KYTESTORE_BUSY);
  Request freeze{Op::FreezeDirectory, kRoot, root, 0, RemovalGuard(id)};
  p.Coordinate(freeze);
  p.Restart();
  p.Call(0, {Op::Mkdir, id, local}, KYTESTORE_BUSY);
  p.Call(0, {Op::Create, id, local}, KYTESTORE_BUSY);
  p.Call(0, {Op::OpenFile, id, local, 0, {}, kOpenCreate}, KYTESTORE_BUSY);
  p.Call(0, {Op::Link, kRoot, local, id, local}, KYTESTORE_BUSY);
  p.Call(1, {Op::Rename, id, remote, kRoot, remote}, KYTESTORE_BUSY);
  p.Call(1, {Op::Unlink, id, remote}, KYTESTORE_BUSY);
  p.Coordinate({Op::Unlink, id, remote}, KYTESTORE_BUSY);
  p.Call(0, chunk, KYTESTORE_BUSY);
  p.Call(1, {Op::Create, kRoot, remote});
  p.Coordinate({Op::Rename, kRoot, remote, id, local}, KYTESTORE_BUSY);
  Request upload{Op::Ingest, id, local, 0, "abc"};
  upload.input_size = 3;
  p.Call(0, upload, KYTESTORE_BUSY);
  p.Coordinate(freeze);
  p.Call(1, {Op::Unlink, id, remote, 0, RemovalGuard(file)});
  p.Coordinate({Op::Rmdir, kRoot, root, 0, RemovalGuard(id)});
  p.Restart();
  auto fresh = p.Make(root);
  p.Call(0, chunk, KYTESTORE_NOT_FOUND);
  p.Call(0, {Op::Lookup, fresh, local}, KYTESTORE_NOT_FOUND);
  p.Call(1, {Op::Create, fresh, remote});
  p.Call(1, {Op::Create, id, remote}, KYTESTORE_NOT_FOUND);
}
static void ManyFrozenDirectories() {
  DirectoryPair p;
  std::vector<Request> frozen;
  for (size_t i = 0; i < kMaxBatch + 3; ++i) {
    auto name = p.Name(0, "tree-" + std::to_string(i));
    auto dir = p.Make(name);
    frozen.push_back({Op::FreezeDirectory, kRoot, name, 0, RemovalGuard(dir)});
    p.Coordinate(frozen.back());
  }
  p.Restart();
  for (auto& request : frozen) {
    p.Call(1, {Op::Mkdir, ExpectedInode(request.data), p.Name(1, "blocked")}, KYTESTORE_BUSY);
    request.op = Op::Rmdir;
    p.Coordinate(request);
  }
  p.Restart();
  // Fully completed walks leave no reservation on the old names.
  for (auto& request : frozen) p.Call(0, {Op::Create, kRoot, request.name});
}
static void GuardedLink() {
  for (uint16_t target : {0, 1}) {
    DirectoryPair p;
    auto src = p.Name(0, "source"), dst = p.Name(target, "linked");
    auto stale = p.Call(0, {Op::Create, kRoot, src, 0, "old"}).entries.at(0).inode;
    p.Call(0, {Op::Unlink, kRoot, src});
    auto live = p.Call(0, {Op::Create, kRoot, src, 0, "live"}).entries.at(0).inode;
    auto guard = [&](Inode id, kytestore_status_t status) {
      p.Call(0, {Op::Coordinate, kRoot, "", id, EncodeRequest({Op::Link, kRoot, src, kRoot, dst})}, status);
    };
    guard(stale, KYTESTORE_CONFLICT);
    p.Call(target, {Op::Lookup, kRoot, dst}, KYTESTORE_NOT_FOUND);
    CHECK(p.Call(0, {Op::Lookup, kRoot, src}).entries.at(0).nlink == 1);
    guard(live, KYTESTORE_OK);
    guard(live, KYTESTORE_ALREADY_EXISTS);
    p.Restart();
    CHECK(p.Call(target, {Op::Lookup, kRoot, dst}).entries.at(0).inode == live);
    CHECK(p.Call(0, {Op::Lookup, kRoot, src}).entries.at(0).nlink == 2);
  }
}
static void LastLink() {
  DirectoryPair p;
  auto original = p.Name(0, "original"), alias = p.Name(1, "alias");
  const auto id = p.Call(0, {Op::Create, kRoot, original, 0, "abc"}).entries.at(0).inode;
  p.Coordinate({Op::Link, kRoot, original, kRoot, alias});
  auto open = [&](uint32_t flags) {
    OpenToken result;
    CHECK(DecodeHandle(p.Call(0, {Op::OpenFile, kRoot, original, 0, {}, flags}).data, result));
    return result;
  };
  auto writer = open(kOpenSingleWriter), reader = open(kOpenReader);
  auto by_handle = [](OpenToken h, Op op) {
    Request r{op, h.inode, "_"};
    r.direct = true;
    r.token = h.token;
    if (op == Op::PRead) r.limit = 3;
    if (op == Op::Append) r.data = "d";
    return r;
  };
  p.Call(0, {Op::Unlink, kRoot, original});
  p.Call(0, by_handle(writer, Op::RenewFile));
  p.Call(0, by_handle(writer, Op::Append));
  // Losing Prepare must not revoke a writer whose last name survived.
  p.after_command = [&](const Request& r) {
    if (r.limit == static_cast<uint32_t>(Phase::Prepare)) p.offline = true;
  };
  Request drop{Op::Unlink, kRoot, alias, 0, RemovalGuard(id)};
  p.Coordinate(drop, KYTESTORE_UNAVAILABLE);
  p.after_command = {};
  p.Restart();
  p.Recover();
  p.Call(0, by_handle(writer, Op::RenewFile));
  p.Call(0, by_handle(reader, Op::PRead), KYTESTORE_CLOSED);
  // The alias still names this inode on the other shard. Follow the
  // redirect to its owner before committing the last unlink.
  Request reopen{Op::OpenFile, id, "_", 0, {}, kOpenReader};
  reopen.direct = true;
  OpenToken current;
  CHECK(DecodeHandle(p.Call(0, reopen).data, current));
  CHECK(current.inode == id && current.token != reader.token);
  p.Coordinate(drop);
  CHECK(p.Call(0, by_handle(current, Op::PRead)).data == "abc");
  p.Restart();
  p.Call(0, by_handle(writer, Op::RenewFile), KYTESTORE_CLOSED);
  p.Call(0, by_handle(writer, Op::Append), KYTESTORE_CLOSED);
  p.Call(0, by_handle(current, Op::PRead), KYTESTORE_CLOSED);
  p.Call(0, by_handle(current, Op::CloseFile), KYTESTORE_CLOSED);
  p.Call(0, {Op::Create, kRoot, original, 0, "new"});
  p.Call(0, by_handle(writer, Op::Append), KYTESTORE_CLOSED);
  CHECK(p.Call(0, {Op::Read, kRoot, original}).data == "new");
}
static void ReplayValidation() {
  using namespace transaction;
  constexpr auto id = kStriped | (1ull << 16);
  NamespaceEdit edit{(1ull << 56) + 1, Decision::Preparing, {Op::Rmdir, kRoot, "x", 0, RemovalGuard(id)}, id, 0, true};
  Receipt receipt{edit.serial, Lock::Prepared, edit}, restored;
  auto bytes = receipt.Encode();
  CHECK(restored.Decode(bytes, 4));
  for (size_t n = 0; n < bytes.size(); ++n) CHECK(!restored.Decode(std::string_view(bytes).substr(0, n), 4));
  CHECK(!restored.Decode(bytes + "!", 4));
  receipt.intent.edit.data = RemovalGuard(id + 1);
  CHECK(!restored.Decode(receipt.Encode(), 4));
  receipt.intent = edit;
  receipt.lock = Lock::Applied;
  CHECK(!restored.Decode(receipt.Encode(), 4));
  for (uint16_t n = 2; n <= 16; ++n)
    for (Inode seq = 1; seq <= 32; ++seq) {
      edit.source = kStriped | (seq << 16) | (seq % n);
      auto owners = edit.Participants(n);
      for (uint16_t i = 0; i < n; ++i) CHECK(owners.contains(i) == edit.Participates(i, n));
    }
}
static void ReplaceDirectory() {
  DirectoryPair p;
  auto a = p.Name(0, "before"), b = p.Name(1, "after"), x = p.Name(0, "child");
  auto source = p.Make(a), victim = p.Make(b);
  p.Call(0, {Op::Create, victim, x});
  p.Coordinate({Op::Replace, kRoot, a, kRoot, b}, KYTESTORE_BUSY);
  p.Call(0, {Op::Unlink, victim, x});
  p.Coordinate({Op::Replace, kRoot, a, kRoot, b});
  p.Call(0, {Op::Create, victim, x}, KYTESTORE_NOT_FOUND);
  p.Restart();
  p.Call(0, {Op::Lookup, kRoot, a}, KYTESTORE_NOT_FOUND);
  CHECK(p.Call(1, {Op::Lookup, kRoot, b}).entries.at(0).inode == source);
}
}  // namespace neofs::test
int main() {
  using namespace neofs::test;
  RenameRace();
  Decisions();
  IndependentProgress();
  LateConfirmation();
  ResumeWalk();
  LastLink();
  GuardedLink();
  ManyFrozenDirectories();
  ReplayValidation();
  ReplaceDirectory();
}
