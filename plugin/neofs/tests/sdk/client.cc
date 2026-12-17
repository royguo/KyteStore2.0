#include "../check.h"
#include "sdk/io/lookup.h"
#include "sdk/path/path.h"
#include "sdk/path/temporary.h"
#include "sdk/rpc/inode_client.h"

namespace neofs::test {
template <typename T>
concept HasLookup = requires(T sdk, Inode id, Entry entry) { sdk.Lookup(id, "name", entry); };
template <typename T>
concept HasLookupMany = requires(T sdk, Inode id, std::vector<BatchResult> out) { sdk.LookupMany(id, {"name"}, out); };
static_assert(!HasLookup<Client> && !HasLookupMany<Client>);
static_assert(HasLookup<sdk::internal::InodeClient> && HasLookupMany<sdk::internal::InodeClient>);
static_assert(!std::is_constructible_v<DirectoryRef, Inode>);
static_assert(!std::is_constructible_v<DirectoryHandle, Inode>);

static void TemporaryNames() {
  std::string path = "/stage/tmp-XXXXXX";
  unsigned seed = 0, calls = 0;
  auto random = [&](sdk::internal::TempSuffix& bytes) {
    bytes.fill(seed++);
    return Status{};
  };
  OK(sdk::internal::CreateTemporary(path, random, [&](std::string_view name) {
    ++calls;
    CHECK(name == (calls == 1 ? "/stage/tmp-aaaaaa" : "/stage/tmp-bbbbbb"));
    return calls == 1 ? Error(KYTESTORE_ALREADY_EXISTS) : Status{};
  }));
  CHECK(path == "/stage/tmp-bbbbbb" && calls == 2);
  path = "/stage/XXXXXX";
  auto failed = sdk::internal::CreateTemporary(path, random, [&](std::string_view) {
    ++calls;
    return Error(KYTESTORE_OUTCOME_UNKNOWN);
  });
  CHECK(failed.code == KYTESTORE_OUTCOME_UNKNOWN && calls == 3 && path == "/stage/cccccc");
  path = "/stage/XXXXXX";
  failed = sdk::internal::CreateTemporary(path, random, [&](std::string_view) { return Error(KYTESTORE_NO_SPACE); });
  CHECK(failed.code == KYTESTORE_NO_SPACE && path == "/stage/XXXXXX");
  failed =
      sdk::internal::CreateTemporary(path, random, [&](std::string_view) { return Error(KYTESTORE_ALREADY_EXISTS); });
  CHECK(failed.code == KYTESTORE_ALREADY_EXISTS && seed == 132 && path == "/stage/XXXXXX");
  failed = sdk::internal::CreateTemporary(
      path, [](auto&) { return Error(KYTESTORE_IO_ERROR); },
      [&](auto) {
        ++calls;
        return Status{};
      });
  CHECK(failed.code == KYTESTORE_IO_ERROR && calls == 3);
}

static void BeforeOpen() {
  Client sdk;
  DirectoryHandle dir;
  FileInfo info{"unchanged"};
  std::vector<StatResult> results(1);
  FileHandle h;
  std::string bytes = "unchanged";
  uint64_t position = 99;
  CHECK(sdk.OpenFile("/a/b", h, {.exclusive = true}).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.OpenFile("/a/b", h, {.access = FileAccess::kReadOnly, .truncate = true}).code ==
        KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.OpenFile("/a/b", h, {.access = FileAccess::kReadOnly, .append = true}).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.OpenFile("/a/b", h, {.access = FileAccess(42)}).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.OpenFile("/a", h, {.create = true}).code == KYTESTORE_CLOSED);
  CHECK(!h.inode && !h.token);
  CHECK(sdk.FStat(h, info).code == KYTESTORE_CLOSED);
  CHECK(sdk.Read(h, 4, bytes).code == KYTESTORE_CLOSED && bytes == "unchanged");
  CHECK(sdk.Write(h, "data").code == KYTESTORE_CLOSED);
  CHECK(sdk.Seek(h, 0, SeekWhence::kEnd, position).code == KYTESTORE_CLOSED);
  CHECK(sdk.Tell(h, position).code == KYTESTORE_CLOSED && position == 99);
  CHECK(sdk.FSync(h).code == KYTESTORE_CLOSED && sdk.FDataSync(h).code == KYTESTORE_CLOSED);
  DirectoryStream stream;
  DirectoryPosition bookmark;
  FileHandle duplicate;
  FileFlags flags;
  CHECK(sdk.Dup(h, duplicate).code == KYTESTORE_CLOSED && !duplicate.token);
  CHECK(sdk.GetFileFlags(h, flags).code == KYTESTORE_CLOSED);
  CHECK(sdk.SetAppend(h, true).code == KYTESTORE_CLOSED);
  CHECK(sdk.GetDirHandle(stream, dir).code == KYTESTORE_CLOSED);
  CHECK(sdk.OpenDir(dir, stream).code == KYTESTORE_CLOSED);
  CHECK(sdk.FSync(dir).code == KYTESTORE_CLOSED);
  CHECK(sdk.TellDir(stream, bookmark).code == KYTESTORE_CLOSED);
  CHECK(sdk.SeekDir(stream, bookmark).code == KYTESTORE_CLOSED);
  std::string temp = "/tmp/XXXXXX";
  CHECK(sdk.Mkstemp(temp, h).code == KYTESTORE_CLOSED && temp == "/tmp/XXXXXX");
  CHECK(sdk.Mkdtemp(temp).code == KYTESTORE_CLOSED && temp == "/tmp/XXXXXX");
  FilesystemUsage usage{11, 22};
  CHECK(sdk.StatFS(usage).code == KYTESTORE_CLOSED && usage.physical_bytes == 22);
  bool found = true;
  CHECK(sdk.Exists("/", found).code == KYTESTORE_CLOSED && found);
  CHECK(sdk.MkdirAll("/a/b").code == KYTESTORE_CLOSED);
  CHECK(sdk.Remove("/a").code == KYTESTORE_CLOSED);
  CHECK(sdk.OpenDir("/", stream, 0).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.OpenDir("/", stream, kMaxList + 1).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.OpenDir("/", stream).code == KYTESTORE_CLOSED);
  std::optional<FileInfo> entry = info;
  CHECK(sdk.ReadDir(stream, entry).code == KYTESTORE_CLOSED && entry->name == "unchanged");
  CHECK(sdk.RewindDir(stream).code == KYTESTORE_CLOSED);
  CHECK(sdk.CloseDir(stream).code == KYTESTORE_CLOSED);
  uint32_t n = 42;
  std::vector<iovec> bad{{bytes.data(), 1}, {nullptr, 1}};
  CHECK(sdk.ReadV(h, bad, n).code == KYTESTORE_INVALID_ARGUMENT && n == 42);
  CHECK(sdk.WriteV(h, bad).code == KYTESTORE_INVALID_ARGUMENT);
  bad[1] = {bytes.data(), SIZE_MAX};
  CHECK(sdk.PWriteV(h, 0, bad).code == KYTESTORE_REQUEST_TOO_LARGE);
  CHECK(sdk.PReadV(h, 0, bad, n).code == KYTESTORE_REQUEST_TOO_LARGE && n == 42);
  bad.assign(1025, {nullptr, 0});
  CHECK(sdk.ReadV(h, bad, n).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.PReadV(h, 0, {}, n).code == KYTESTORE_CLOSED && n == 42);
  CHECK(sdk.CopyFileRange(h, 0, h, 10, 1, position).code == KYTESTORE_CLOSED && position == 0);
  CHECK(sdk.Stat("/", info).code == KYTESTORE_CLOSED);
  CHECK(sdk.Stat("/file", info).code == KYTESTORE_CLOSED);
  CHECK(sdk.Stat(dir, "file", info).code == KYTESTORE_CLOSED);
  CHECK(sdk.OpenDir("/", dir).code == KYTESTORE_CLOSED);
  CHECK(sdk.StatMany("/", {"a", "b"}, results).code == KYTESTORE_CLOSED);
  CHECK(info.name == "unchanged" && results.size() == 1);
  CHECK(sdk.GetClientStats().peer_rpcs == 0);
}

static void Resolution() {
  using sdk::internal::PathResolver;
  sdk::internal::Leaf leaf;
  CHECK(!leaf.Split("/") && !leaf.Split("//file") && !leaf.Split("file"));
  CHECK(leaf.Split("/file") && leaf.parent == "/" && leaf.name == "file");
  CHECK(leaf.Split("/a/file") && leaf.parent == "/a" && leaf.name == "file");
  Inode a, b;
  std::vector<std::string> visited;
  auto lookup = [&](Inode parent, std::string_view name, Entry& out) {
    visited.push_back(std::to_string(parent) + "/" + std::string(name));
    if (name == "missing") return Error(KYTESTORE_NOT_FOUND);
    if (name == "offline") return Error(KYTESTORE_UNAVAILABLE);
    out = {std::string(name), parent + name.size(), name != "file", 0};
    return Status{};
  };
  OK(PathResolver::Resolve("/", a, lookup));
  CHECK(a == kRoot && visited.empty());
  const std::vector<std::string> invalid{
      "", "x", "//", "/a/", "/a//b", "/a/.", "/a/../b", std::string("/a/\0b", 5), "/" + std::string(256, 'a')};
  for (const auto& path : invalid) {
    CHECK(PathResolver::Resolve(path, a, lookup).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(PathResolver::Pair("/good", path, a, b, lookup).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(visited.empty());
  }
  std::string longest;
  for (unsigned i = 0; i < 16; ++i) longest += "/" + std::string(255, 'x');
  CHECK(longest.size() == kMaxPathBytes && sdk::internal::ValidPath(longest));
  CHECK(!sdk::internal::ValidPath(longest + "/x") && !leaf.Split(longest + "/x"));
  OK(PathResolver::Pair("/train/images", "/train/images", a, b, lookup));
  CHECK(a == b && visited == std::vector<std::string>({"1/train", "6/images"}));
  visited.clear();
  OK(PathResolver::Pair("/train/images", "/train/image", a, b, lookup));
  CHECK(a != b && visited == std::vector<std::string>({"1/train", "6/images", "6/image"}));
  visited.clear();
  OK(PathResolver::Pair("/a/b", "/a", a, b, lookup));
  CHECK(a == 3 && b == 2 && visited.size() == 2);
  visited.clear();
  CHECK(PathResolver::Resolve("/file/child", a, lookup).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(PathResolver::Pair("/missing/a", "/missing/b", a, b, lookup).code == KYTESTORE_NOT_FOUND);
  CHECK(PathResolver::Resolve("/offline/child", a, lookup).code == KYTESTORE_UNAVAILABLE);
  CHECK(visited == std::vector<std::string>({"1/file", "1/missing", "1/offline"}));
}

// Directory shards 1, 2 and 3 each contribute a file owned by 0. The fourth
// name belongs to 1. A failure must stay scoped to its own direct frame.
static void Redirects() {
  sdk::internal::Dispatcher workers(1);
  sdk::internal::Plan plan;
  for (size_t i = 0; i < 7; ++i) plan.Add(1 + i % 3, i);
  const auto groups = plan.Split(1);
  std::vector<StatResult> rows(7);
  for (unsigned i = 0; i < 3; ++i) rows[i].entry = {std::to_string(i), Inode{3 - i} << 16, false, 0};
  rows[3].entry = {"local", 65537, false, 42};
  rows[4].entry = {"dir", 65538, true, 0};  // Local to its name owner.
  rows[5].status = Error(KYTESTORE_NOT_FOUND);
  rows[6].entry = {"other", 65538, false, 0};
  unsigned calls = 0;
  auto send = [&](uint16_t owner, const Request& req, Reply& reply) {
    ++calls;
    CHECK(req.direct && req.op == Op::Lookup && req.batch.size() <= 2);
    OK(Validate(req, owner, 4));
    if (owner == 2) return Error(KYTESTORE_UNAVAILABLE);
    CHECK(owner == 0);
    for (const auto& item : req.batch) {
      Decoder d(item.name);
      auto id = d.U64();
      CHECK(d.Done());
      if (id == 131072)
        reply.results.push_back({Error(KYTESTORE_NOT_FOUND), {}});
      else
        reply.results.push_back({{}, {"", id, false, id + 1}});
    }
    return Status{};
  };
  CHECK(sdk::internal::CompleteReads(Op::Lookup, workers, groups, 2, rows, send).code == KYTESTORE_UNAVAILABLE);
  CHECK(calls == 3 && rows[0].entry.name == "0" && rows[0].entry.size == rows[0].entry.inode + 1);
  CHECK(rows[1].status.code == KYTESTORE_NOT_FOUND && rows[1].entry.inode == 0);
  CHECK(rows[2].entry.name == "2" && rows[2].entry.size == 65537);
  CHECK(rows[3].entry.size == 42 && rows[4].entry.directory && rows[5].status.code == KYTESTORE_NOT_FOUND);
  CHECK(rows[6].status.code == KYTESTORE_UNAVAILABLE && rows[6].entry.inode == 0);
  for (unsigned fault = 0; fault < 4; ++fault) {
    auto copy = rows;
    auto invalid = [&](uint16_t owner, const Request& req, Reply& reply) {
      OK(send(owner, req, reply));
      CHECK(reply.results.size() == 2);
      if (fault == 0) reply.results.pop_back();
      if (fault == 1) ++reply.results.back().entry.inode;
      if (fault == 2) reply.results.back().entry.directory = true;
      if (fault == 3) reply.results.back().data = "unexpected";
      return Status{};
    };
    CHECK(sdk::internal::CompleteReads(Op::Lookup, workers, groups, 2, copy, invalid).code == KYTESTORE_PROTOCOL_ERROR);
    for (unsigned i : {0, 2}) CHECK(copy[i].status.code == KYTESTORE_PROTOCOL_ERROR && !copy[i].entry.inode);
    CHECK(copy[3].entry.size == 42);
  }
}

// One inode owner receives a single second hop across directory shards when the
// requests fit. Enforce both reply bounds again after joining the first-hop frames.
static void ReadRedirects() {
  sdk::internal::Dispatcher workers(1);
  sdk::internal::Plan plan;
  std::vector<RangeInput> ranges;
  std::vector<BatchResult> initial(6);
  for (size_t i = 0; i < initial.size(); ++i) {
    plan.Add(1 + i % 3, i);
    ranges.push_back({std::to_string(i), i, kMaxRangeBytes});
    initial[i].entry = {ranges.back().name, (i + 1) << 16, false, 0};
  }
  const auto groups = plan.Split(1);
  for (auto op : {Op::Read, Op::ReadRanges}) {
    for (bool malformed : {false, true}) {
      auto rows = initial;
      size_t calls = 0;
      auto send = [&](uint16_t owner, const Request& req, Reply& reply) {
        CHECK(owner == 0 && req.direct && req.op == op);
        OK(Validate(req, owner, 4));
        ++calls;
        for (const auto& input : req.batch) {
          Decoder d(input.name);
          auto id = d.U64();
          CHECK(d.Done());
          size_t offset = 0;
          if (op == Op::ReadRanges) {
            uint32_t length = 0;
            CHECK(DecodeRangeSpec(input.data, offset, length) && length == kMaxRangeBytes &&
                  offset + 1 == Sequence(id));
          }
          reply.results.push_back({{}, {"", id, false, 8}, std::string(8 - offset, 'x')});
        }
        if (malformed && calls == 1) reply.results.back().data.pop_back();
        return Status{};
      };
      auto result = sdk::internal::CompleteReads(op, workers, groups, kMaxReadRpcItems, rows, send, ranges);
      CHECK(result.code == (malformed ? KYTESTORE_PROTOCOL_ERROR : KYTESTORE_OK));
      CHECK(calls == (op == Op::Read ? 1u : 2u));
      size_t failed = 0;
      for (size_t i = 0; i < rows.size(); ++i) {
        const auto& row = rows[i];
        if (!row.status.ok()) {
          CHECK(row.status.code == KYTESTORE_PROTOCOL_ERROR && !row.entry.inode && row.data.empty());
          ++failed;
          continue;
        }
        CHECK(row.entry.name == ranges[i].name && row.entry.size == 8 && row.entry.inode == initial[i].entry.inode);
        CHECK(row.data == std::string(op == Op::Read ? 8 : 8 - i, 'x'));
      }
      CHECK(failed == (malformed ? (op == Op::Read ? 6u : 4u) : 0u));
    }
  }
}
}  // namespace neofs::test

int main() {
  neofs::test::TemporaryNames();
  neofs::test::BeforeOpen();
  neofs::test::Resolution();
  neofs::test::Redirects();
  neofs::test::ReadRedirects();
}
