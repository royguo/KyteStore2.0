// Installed-interface coverage. Run on four real owners after warming the peer routes.
#include <algorithm>
#include <barrier>
#include <filesystem>
#include <thread>

#include "../check.h"
#include "../link_audit.h"

namespace neofs::test {
void FilesystemOperations(Client& a, Client& b);
void IdleLease(const Options& options, Client& a);
static std::string Placed(Client& sdk, DirectoryRef parent, std::string prefix, uint16_t owner) {
  for (size_t i = 0;; ++i) {
    auto name = prefix + std::to_string(i);
    uint16_t shard;
    OK(sdk.ShardFor(parent, name, shard));
    if (shard == owner) return name;
  }
}

// The integration binary has no application thread pool. Count all tasks to
// catch unbudgeted native threads, including ones outside the SDK counters.
static size_t ThreadCount() {
  return std::distance(std::filesystem::directory_iterator("/proc/self/task"), std::filesystem::directory_iterator{});
}

// Keep multiple read and batch lanes on one actual Photon worker. Both peer
// replies and direct Blob completions must continue while a sibling is parked.
static void SharedWorker(Client& sdk) {
  CHECK(sdk.GetClientStats().settings.connections.blob_io_threads == 1);
  std::vector<FileSource> files;
  std::vector<std::string> names;
  std::vector<RangeInput> ranges;
  const auto caller = std::this_thread::get_id();
  for (unsigned i = 0; i < 8; ++i) {
    auto name = Placed(sdk, "/", "runtime-" + std::to_string(i) + "-", i % 4);
    names.push_back(name);
    ranges.push_back({name, 32, 1024});
    files.push_back({name, 4096, [caller, i](uint64_t, uint32_t n, std::string& bytes) {
                       CHECK(std::this_thread::get_id() == caller);
                       bytes.assign(n, 'a' + i);
                       return Status{};
                     }});
  }
  std::vector<BatchResult> rows;
  OK(sdk.IngestFiles("/", files, rows, {.max_files_per_rpc = 1}));
  CHECK(rows.size() == files.size());
  for (auto& row : rows) OK(row.status);
  std::vector<std::future<ReadBatchResult>> pending;
  for (unsigned i = 0; i < 12; ++i) pending.emplace_back(sdk.MultiPReadAsync("/", ranges));
  for (auto& f : pending) {
    CHECK(f.wait_for(std::chrono::seconds(8)) == std::future_status::ready);
    auto result = f.get();
    OK(result.status);
    CHECK(result.rows.size() == ranges.size());
    for (size_t i = 0; i < ranges.size(); ++i) {
      OK(result.rows[i].status);
      CHECK(result.rows[i].data == std::string(1024, 'a' + i));
    }
  }
  FileHandle writer;
  OK(sdk.OpenFile("/" + names.front(), writer, {.writer_mode = WriterMode::kExclusive}));
  for (unsigned i = 0; i < 8; ++i) {
    const std::string block(kMaxFileBytes, 'A' + i);
    OK(sdk.PWrite(writer, 0, block));
    auto result = sdk.PReadAsync(writer, 0, block.size()).get();
    OK(result.status);
    CHECK(result.data == block);
  }
  // The queue, publication barrier and Peer reactor must all make progress
  // on this single worker. Neither FSync nor CloseFile may rely on get().
  for (int pass = 0; pass < 2; ++pass) {
    std::vector<std::future<Status>> writes;
    std::string expected, got;
    for (unsigned i = 0; i < 4; ++i) {
      std::string bytes(kMaxFileBytes, 'j' + 4 * pass + i);
      writes.push_back(sdk.PWriteAsync(writer, expected.size(), bytes));
      expected += bytes;
    }
    if (pass) {
      OK(sdk.CloseFile(writer));
    } else {
      OK(sdk.FSync(writer));
    }
    for (auto& w : writes) OK(w.get());
    OK(sdk.PRead("/" + names.front(), 0, expected.size(), got));
    CHECK(got == expected);
  }
  OK(sdk.UnlinkMany("/", names, rows));
  for (auto& row : rows) OK(row.status);
}

static void BatchedWrites(Client& a, Options observer) {
  // Flush must make data visible at the NM immediately. An independent
  // reader can still reuse a prior mapping until its next token heartbeat.
  // Query the owner on every read so a cache hit cannot mask a failed flush.
  observer.cache_extents = false;
  Client b;
  OK(b.Open(observer));
  FileHandle file;
  const auto path = "/exclusive-blocks";
  OK(a.OpenFile(path, file, {.create = true, .writer_mode = WriterMode::kExclusive}));
  auto before = a.GetClientStats();
  std::string expected(kMaxFileBytes * 8, 0), got;
  for (int i = 0; i < 48; ++i) {
    auto at = (i % 8) * kMaxFileBytes;
    std::string block(kMaxFileBytes, 'a' + i);
    OK(a.PWrite(file, at, block));
    expected.replace(at, block.size(), block);
  }
  OK(a.FSync(file));
  auto after = a.GetClientStats();
  const auto n = after.direct_publishes - before.direct_publishes;
  CHECK(n > 0 && n == after.direct_syncs - before.direct_syncs);
  CHECK(after.direct_appends == before.direct_appends + 48 && after.direct_errors == before.direct_errors);
  std::printf("exclusive PWrite blocks=48 publishes=%lu syncs=%lu\n", n, after.direct_syncs - before.direct_syncs);
  OK(b.PRead(path, 0, expected.size(), got));
  CHECK(got == expected);
  OK(a.PWrite(file, 0, std::string(8 * kMaxFileBytes, 'q')));
  auto r = a.PReadAsync(file, 0, expected.size()).get();
  OK(r.status);
  CHECK(r.data == std::string(expected.size(), 'q'));
  OK(a.PWrite(file, 0, std::string(kMaxFileBytes, 'r')));
  OK(a.Flush(file));
  OK(b.PRead(path, 0, 1, got));
  CHECK(got == "r");
  OK(a.PWrite(file, 0, std::string(kMaxFileBytes, 's')));
  OK(a.CloseFile(file));
  OK(b.PRead(path, 0, 1, got));
  CHECK(got == "s");
  OK(a.Unlink(path));
  // Repeated overwrites of two files on one shard. Drop the futures,
  // force a partial edit, and observe both barriers from a second client.
  auto one = Placed(a, "/", "ordered-a-", 0);
  auto two = Placed(a, "/", "ordered-b-", 0);
  FileHandle files[2];
  std::string contents[2];
  for (int i = 0; i < 2; ++i) {
    OK(a.OpenFile("/" + (i ? two : one), files[i], {.create = true, .writer_mode = WriterMode::kExclusive}));
    contents[i].assign(64 << 10, 'x');
    OK(a.PWrite(files[i], 0, contents[i]));
  }
  for (int i = 0; i < 24; ++i) {
    auto& image = contents[i % 2];
    image.assign(image.size(), 'a' + i);
    a.PWriteAsync(files[i % 2], 0, image);
  }
  a.PWriteAsync(files[0], 21, "patch");
  contents[0].replace(21, 5, "patch");
  OK(a.FSync(files[0]));
  OK(a.CloseFile(files[1]));
  for (int i = 0; i < 2; ++i) {
    auto name = "/" + (i ? two : one);
    OK(b.PRead(name, 0, contents[i].size(), got));
    CHECK(got == contents[i]);
    if (!i) OK(a.CloseFile(files[i]));
    OK(a.Unlink(name));
  }
}

static void HardLinks(Client& a, Client& b) {
  DirectoryHandle root;
  OK(a.OpenDir("/", root));
  auto src = Placed(a, root, "link-src", 1);
  auto dst = Placed(a, root, "link-dst", 2);
  auto third = Placed(a, root, "link-3", 3);
  auto fourth = Placed(a, root, "link-4", 2);
  FileInfo original, info;
  OK(a.CreateFile(root, src, original, "training"));
  CHECK(original.nlink == 1);
  CHECK(b.Link("/" + src, "/../name").code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(b.Link(root, src, DirectoryHandle{}, dst).code == KYTESTORE_INVALID_ARGUMENT);
  OK(b.Link("/" + src, "/" + dst));
  CHECK(a.Link(root, src, root, dst).code == KYTESTORE_ALREADY_EXISTS);
  // Three distinct owners and then two local names with a remote inode.
  OK(a.Link(root, dst, root, third));
  OK(b.Link(root, dst, root, fourth));
  OK(a.Rename(root, dst, root, third, RenameMode::kReplace));
  std::vector<StatResult> rows;
  OK(b.StatMany(root, {src, dst, third, fourth, dst}, rows));
  CHECK(rows.size() == 5);
  for (auto& row : rows) {
    OK(row.status);
    CHECK(row.entry.inode == original.inode && row.entry.nlink == 4 && row.entry.size == 8);
  }
  Listing page;
  OK(a.ListShard(root, 2, "", 128, page));
  unsigned aliases = 0;
  for (auto& e : page.entries) {
    if (e.inode != original.inode) continue;
    CHECK(e.nlink == 4);
    ++aliases;
  }
  CHECK(aliases == 2);
  CheckLinkCounts(b);
  // The caller may reuse the FileInfo that provided the name. Read-only
  // Open obtains attributes from the inode owner, even across redirects.
  FileHandle projection;
  info.name = third;
  const auto before = a.GetClientStats().peer_rpcs;
  OK(a.OpenRead(root, info.name, projection, info));
  CHECK(a.GetClientStats().peer_rpcs == before + 2);
  CHECK(info.inode == original.inode && projection.inode == original.inode && info.name == third);
  CHECK(info.nlink == 4 && info.size == 8 && !info.directory);
  CHECK(a.PWrite(projection, 0, "no").code == KYTESTORE_INVALID_ARGUMENT);
  OK(a.CloseFile(projection));
  const auto before_local = a.GetClientStats().peer_rpcs;
  OK(a.OpenRead("/" + src, projection, info));
  CHECK(a.GetClientStats().peer_rpcs == before_local + 1);
  CHECK(info.name == src && info.inode == original.inode && info.size == 8);
  OK(a.CloseFile(projection));
  FileHandle handle;
  OK(a.OpenFile(root, third, handle));
  OK(b.WriteFile(root, fourth, "shared"));
  CHECK(a.ReadFileAsync("/" + src).get().data == "shared");
  OK(a.Unlink(root, src));
  OK(a.Unlink(root, dst));
  OK(a.Unlink(root, fourth));
  OK(b.Stat(root, third, info));
  CHECK(info.nlink == 1 && info.inode == original.inode);
  OK(b.Unlink(root, third));
  OK(a.FStat(handle, info));
  CHECK(!info.nlink && info.inode == original.inode);
  CHECK(a.PReadAsync(handle, 0, 6).get().data == "shared");
  OK(a.CloseFile(handle));
  // An exclusive target can have only one winner even on concurrent clients.
  OK(a.CreateFile(root, src, original, "one"));
  auto local = Placed(a, root, "link-local", 1);
  std::barrier start(2);
  auto other = std::async(std::launch::async, [&] {
    start.arrive_and_wait();
    return b.Link(root, src, root, local);
  });
  start.arrive_and_wait();
  auto left = a.Link(root, src, root, local);
  auto right = other.get();
  CHECK(left.ok() != right.ok() && (left.ok() ? right : left).code == KYTESTORE_ALREADY_EXISTS);
  OK(b.Stat(root, local, info));
  CHECK(info.nlink == 2);
  OK(a.Unlink(root, src));
  OK(b.Unlink(root, local));
}

static void AsyncPaths(Client& sdk, DirectoryHandle images) {
  auto attempts = sdk.GetClientStats().peer_rpcs;
  auto native = sdk.GetClientStats().async_peer_rpcs;
  CHECK(sdk.ReadFileAsync("/a/../../b").get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.PReadAsync(DirectoryHandle{}, "a", 0, 1).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.MultiPReadAsync(images, {{"a", 0, 1}, {"bad/name", 0, 2}}).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.GetClientStats().peer_rpcs == attempts);
  Entry info;
  OK(sdk.CreateFile(images, "large", info, "abc"));
  OK(sdk.PWrite(images, "large", 8192, "tail"));
  FileHandle handle;
  OK(sdk.OpenFile(images, "large", handle));
  std::vector<std::string> names{"a", "b", "missing", "a", "large"};
  auto files = sdk.PReadAsync(images, names, ReadOrder::kDirectoryHash);
  names.clear();
  auto ranges =
      sdk.MultiPReadAsync(images, {{"large", 8191, 8}, {"absent", 2, 1}, {"b", 2, 3}, {"large", 8191, 8}, {"a", 0, 0}});
  auto whole = sdk.ReadFileAsync(std::string("/sdk/images/large"));
  auto first = sdk.PReadAsync(std::string("/sdk/images/large"), 0, 4096);
  auto last = sdk.PReadAsync(images, std::string("large"), 8192, 12);
  auto by_path = sdk.ReadFileAsync("/sdk/images/a");
  auto named = sdk.ReadFileAsync(images, "b");
  auto all = files.get();
  OK(all.status);
  CHECK(all.rows.size() == 5 && all.rows[0].data == "test" && all.rows[1].data == "bb");
  CHECK(all.rows[2].status.code == KYTESTORE_NOT_FOUND && all.rows[3].data == "test");
  CHECK(all.rows[4].status.code == KYTESTORE_REQUEST_TOO_LARGE && all.rows[4].data.empty());
  auto spans = ranges.get();
  OK(spans.status);
  CHECK(spans.rows.size() == 5 && spans.rows[0].data == std::string("\0tail", 5));
  CHECK(spans.rows[0].entry.size == 8196 && spans.rows[1].status.code == KYTESTORE_NOT_FOUND);
  CHECK(spans.rows[2].status.ok() && spans.rows[2].data.empty() && spans.rows[3].data == spans.rows[0].data);
  CHECK(spans.rows[4].status.ok() && spans.rows[4].data.empty());
  CHECK(whole.get().status.code == KYTESTORE_REQUEST_TOO_LARGE);
  CHECK(first.get().data == "abc" + std::string(4093, 0));
  CHECK(last.get().data == "tail" && by_path.get().data == "test" && named.get().data == "bb");
  FileHandle closed;
  OK(sdk.OpenFile(images, "large", closed));
  OK(sdk.CloseFile(closed));
  OK(sdk.Unlink(images, "large"));
  OK(sdk.CreateFile(images, "large", info, "replacement"));
  FileHandle replacement;
  OK(sdk.OpenFile(images, "large", replacement));
  std::vector<std::future<ReadResult>> pending;
  for (unsigned i = 0; i < 32; ++i) {
    pending.push_back(sdk.PReadAsync(closed, 0, 3));
    pending.push_back(sdk.PReadAsync(handle, 0, 3));
    pending.push_back(sdk.PReadAsync(replacement, 0, 3));
    pending.push_back(sdk.PReadAsync(handle, 8192, 8));
  }
  for (size_t i = 0; i < pending.size(); ++i) {
    auto row = pending[i].get();
    if (i % 4 == 0) {
      CHECK(row.status.code == KYTESTORE_CLOSED && row.data.empty());
    } else {
      OK(row.status);
      CHECK(row.data == (i % 4 == 1 ? "abc" : i % 4 == 2 ? "rep" : "tail"));
    }
  }
  OK(sdk.CloseFile(replacement));
  OK(sdk.Unlink(images, "large"));
  CHECK(sdk.PReadAsync(handle, 8192, 8).get().data == "tail");
  OK(sdk.CloseFile(handle));
  CHECK(sdk.PReadAsync(handle, 0, 1).get().status.code == KYTESTORE_CLOSED);
  CHECK(sdk.ReadFileAsync(images, "large").get().status.code == KYTESTORE_NOT_FOUND);
  CHECK(sdk.GetClientStats().async_peer_rpcs > native);
}

static void Positions(Client& a, Client& b) {
  const auto src = Placed(a, "/", "cursor-", 0);
  const auto dst = Placed(a, "/", "moved-cursor-", 1);
  FileHandle file, reader;
  DirectoryHandle root;
  OK(a.OpenDir("/", root));
  CHECK(a.OpenFile("/" + src, file).code == KYTESTORE_NOT_FOUND);
  auto calls = [&] { return a.GetClientStats().peer_rpcs; };
  auto before = calls();
  OK(a.OpenFile(root, src, file, {.create = true, .exclusive = true}));
  CHECK(calls() == before + 1);
  auto copy = file;
  OK(b.OpenFile("/" + src, reader, {.access = FileAccess::kReadOnly, .create = true}));
  CHECK(file.inode == reader.inode && file.token != reader.token);
  OK(a.Write(file, "abc"));
  OK(a.Write(copy, "def"));
  uint64_t pos = 99;
  before = calls();
  OK(a.Tell(file, pos));
  CHECK(pos == 6);
  OK(a.Seek(copy, -4, SeekWhence::kCurrent, pos));
  CHECK(pos == 2);
  CHECK(a.Seek(copy, -3, SeekWhence::kCurrent, pos).code == KYTESTORE_INVALID_ARGUMENT && pos == 2);
  CHECK(a.Seek(file, INT64_MIN, SeekWhence::kCurrent, pos).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.Seek(file, 0, SeekWhence(42), pos).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.Write(file, std::string(kMaxRangeBytes + 1, 'x')).code == KYTESTORE_REQUEST_TOO_LARGE);
  std::string bytes = "unchanged";
  CHECK(a.Read(copy, kMaxRangeBytes + 1, bytes).code == KYTESTORE_REQUEST_TOO_LARGE && bytes == "unchanged");
  CHECK(calls() == before);
  OK(a.Read(file, 0, bytes));
  CHECK(bytes.empty());
  OK(a.Read(file, 9, bytes));
  CHECK(bytes == "cdef");
  OK(a.Read(copy, 2, bytes));
  CHECK(bytes.empty());
  OK(a.Tell(copy, pos));
  CHECK(pos == 6);
  OK(b.Read(reader, 1, bytes));
  CHECK(bytes == "a");
  before = calls();
  const WriteRange forbidden[]{{0, "x"}};
  CHECK(a.MultiPWrite(reader, forbidden).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.Write(reader, "x").code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.Truncate(reader, 0).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.PWrite(reader, 0, "x").code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.Append(reader, "x", pos).code == KYTESTORE_INVALID_ARGUMENT);
  auto altered = file;
  ++altered.token;
  CHECK(a.Read(altered, 1, bytes).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(calls() == before);

  OK(a.Seek(file, INT64_MAX, SeekWhence::kSet, pos));
  CHECK(a.Write(file, "x").code == KYTESTORE_INVALID_ARGUMENT);
  OK(a.Tell(file, pos));
  CHECK(pos == INT64_MAX);
  OK(a.Seek(file, 2, SeekWhence::kEnd, pos));
  CHECK(pos == 8);
  OK(a.Write(copy, "x"));
  OK(a.PRead(file, 5, 9, bytes));
  CHECK(bytes == std::string("f\0\0x", 4));
  OK(a.PWrite(file, 0, "A"));
  CHECK(a.PReadAsync(file, 0, 3).get().data == "Abc");
  OK(a.Truncate(file, 3));
  OK(a.Tell(copy, pos));
  CHECK(pos == 9);
  OK(a.FDataSync(file));
  OK(a.FSync(copy));
  OK(b.Rename("/", src, "/", dst));
  before = calls();
  CHECK(a.OpenFile(root, dst, file, {.create = true, .exclusive = true, .truncate = true}).code ==
        KYTESTORE_ALREADY_EXISTS);
  CHECK(calls() == before + 1 && file.token == copy.token);
  FileInfo info;
  OK(a.FStat(file, info));
  CHECK(calls() == before + 2 && info.inode == file.inode && info.size == 3 && info.name.empty());
  FileHandle moved;
  OK(b.OpenFile("/", dst, moved, {.create = true, .truncate = true}));
  CHECK(moved.inode == file.inode);
  OK(a.FStat(file, info));
  CHECK(!info.size);
  // A redirected write still borrows the original payload until the second reply.
  const std::string binary("a\0b", 3);
  OK(a.PWrite(root, dst, 0, binary));
  OK(a.Append(root, dst, "!", pos));
  CHECK(pos == 3);
  OK(b.PRead(moved, 0, 8, bytes));
  CHECK(bytes == binary + "!");
  OK(b.Truncate(moved, 0));
  OK(b.Write(moved, "old"));
  OK(b.Unlink("/", dst));
  OK(b.CreateFile("/", dst, info, "replacement"));
  CHECK(info.inode != file.inode);
  OK(a.FStat(reader, info));
  CHECK(info.inode == file.inode && info.size == 3);
  OK(b.Read(reader, 8, bytes));
  CHECK(bytes == "ld");
  OK(b.CloseFile(reader));
  OK(b.CloseFile(moved));
  OK(a.CloseFile(copy));
  CHECK(a.Tell(file, pos).code == KYTESTORE_CLOSED);
  CHECK(a.FSync(file).code == KYTESTORE_CLOSED);
  CHECK(a.Write(file, "lost").code == KYTESTORE_CLOSED);
  CHECK(a.CloseFile(file).code == KYTESTORE_CLOSED);
  OK(a.ReadFile("/", dst, bytes));
  CHECK(bytes == "replacement");
  OK(a.Unlink("/", dst));
}

// Compete through two independent clients and two name owners. The inode
// owner alone must admit the open, even when its caller used a remote alias.
static void CompetingWriters(Client& a, Client& b) {
  const auto local = "/" + Placed(a, "/", "writer-", 1);
  const auto alias = "/" + Placed(a, "/", "writer-link-", 2);
  const auto moved = "/" + Placed(a, "/", "writer-renamed-", 3);
  FileInfo before;
  OK(a.CreateFile(local, before, "start"));
  OK(a.Link(local, alias));
  FileHandle reader;
  OK(b.OpenFile(alias, reader, {.access = FileAccess::kReadOnly}));
  for (int round = 0; round < 8; ++round) {
    FileHandle first, second, duplicate, rejected;
    std::barrier gate(2);
    auto other = std::async(std::launch::async, [&] {
      gate.arrive_and_wait();
      return b.OpenAppend(alias, second, WriterMode::kExclusive);
    });
    gate.arrive_and_wait();
    auto left = a.OpenFile(local, first, {.writer_mode = WriterMode::kExclusive});
    auto right = other.get();
    CHECK(left.ok() != right.ok() && (left.ok() ? right : left).code == KYTESTORE_BUSY);
    Client& winner = left.ok() ? a : b;
    Client& loser = left.ok() ? b : a;
    auto& file = left.ok() ? first : second;
    CHECK(file.inode == before.inode && !(left.ok() ? second : first).token);
    OK(winner.Dup(file, duplicate));
    OK(winner.CloseFile(file));
    FileFlags flags;
    OK(winner.GetFileFlags(duplicate, flags));
    CHECK(flags.writer_mode == WriterMode::kExclusive);
    CHECK(loser.OpenFile(alias, rejected, {.truncate = true}).code == KYTESTORE_BUSY);
    CHECK(loser.OpenFile(local, rejected).code == KYTESTORE_BUSY);
    CHECK(loser.WriteFile(alias, "bad").code == KYTESTORE_BUSY);
    CHECK(loser.Truncate(alias, 0).code == KYTESTORE_BUSY);
    OK(winner.RenewFile(duplicate));
    OK(winner.PWrite(duplicate, 0, "s"));
    OK(winner.CloseFile(duplicate));
  }
  FileHandle holder, other;
  OK(a.OpenFile(local, holder));
  CHECK(b.OpenAppend(alias, other, WriterMode::kExclusive).code == KYTESTORE_BUSY);
  OK(a.CloseFile(holder));
  OK(b.OpenAppend(alias, holder, WriterMode::kExclusive));
  OK(a.Rename(alias, moved));
  CHECK(a.PWrite(moved, 0, "bad").code == KYTESTORE_BUSY);
  WriterLeaseInfo observed, alias_lease;
  OK(a.GetWriterLease(local, observed));
  OK(b.GetWriterLease(moved, alias_lease));
  CHECK(observed.lease_id == alias_lease.lease_id);
  OK(a.Unlink(local));
  // Both clients can retry the same decision across a cross-shard link.
  auto remote = std::async(std::launch::async, [&] { return a.RecoverLease(moved, observed.lease_id); });
  OK(b.RecoverLease(moved, observed.lease_id));
  OK(remote.get());
  CHECK(b.RenewFile(holder).code == KYTESTORE_CLOSED);
  CHECK(b.Write(holder, "bad").code == KYTESTORE_CLOSED);
  OK(a.OpenAppend(moved, other, WriterMode::kExclusive));
  CHECK(b.RecoverLease(moved, observed.lease_id).code == KYTESTORE_CONFLICT);
  CHECK(b.CloseFile(holder).code == KYTESTORE_CLOSED);
  OK(a.Write(other, "!"));
  OK(a.CloseFile(other));
  std::string data;
  OK(b.PRead(reader, 0, 6, data));
  CHECK(data == "start!");
  OK(b.CloseFile(reader));
  OK(a.OpenFile(moved, other));
  OK(a.CloseFile(other));
  OK(a.Unlink(moved));
}

// Independent client opens must use the owner's EOF, regardless of the local cursor.
static void CompetingOpens(Client& a, Client& b) {
  constexpr auto path = "/competing-opens";
  OpenOptions options{.access = FileAccess::kWriteOnly, .create = true, .exclusive = true, .append = true};
  FileHandle first, second;
  std::barrier start(2);
  auto opened = std::async(std::launch::async, [&] {
    start.arrive_and_wait();
    return b.OpenFile(path, second, options);
  });
  start.arrive_and_wait();
  auto left = a.OpenFile(path, first, options);
  auto right = opened.get();
  CHECK(left.ok() != right.ok());
  CHECK((left.ok() ? right : left).code == KYTESTORE_ALREADY_EXISTS);
  options.exclusive = false;
  if (!left.ok()) {
    CHECK(!first.token);
    OK(a.OpenFile(path, first, options));
  } else {
    CHECK(!second.token);
    OK(b.OpenFile(path, second, options));
  }
  CHECK(first.inode == second.inode && first.token != second.token);
  std::string data;
  CHECK(a.Read(first, 1, data).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.PRead(first, 0, 1, data).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.PReadAsync(first, 0, 1).get().status.code == KYTESTORE_INVALID_ARGUMENT);
  uint64_t pos, other;
  OK(a.Seek(first, 1000, SeekWhence::kSet, pos));
  OK(a.Write(first, ""));
  OK(a.Tell(first, pos));
  CHECK(pos == 1000);
  auto written = std::async(std::launch::async, [&] {
    start.arrive_and_wait();
    return b.Write(second, "bbb");
  });
  start.arrive_and_wait();
  OK(a.Write(first, "aaa"));
  OK(written.get());
  OK(a.Tell(first, pos));
  OK(b.Tell(second, other));
  OK(a.ReadFile(path, data));
  CHECK((data == "aaabbb" && pos == 3 && other == 6) || (data == "bbbaaa" && pos == 6 && other == 3));
  // Two concurrent reads through copies consume distinct slices of one cursor.
  FileHandle shared;
  OK(a.OpenFile(path, shared, {.access = FileAccess::kReadOnly}));
  auto peer = std::async(std::launch::async, [&, shared] {
    std::string slice;
    start.arrive_and_wait();
    OK(b.Read(shared, 3, slice));
    return slice;
  });
  std::string slice;
  start.arrive_and_wait();
  OK(a.Read(shared, 3, slice));
  auto next = peer.get();
  CHECK(slice + next == data || next + slice == data);
  OK(a.Tell(shared, pos));
  CHECK(pos == 6);
  OK(a.CloseFile(shared));

  OK(a.PWrite(first, 0, "X"));
  OK(a.ReadFile(path, data));
  CHECK(data == "Xaabbb" || data == "Xbbaaa");
  OK(a.CloseFile(first));
  OK(b.CloseFile(second));
  OK(a.Unlink(path));
}

// All temporary inodes reside on one owner. After publication, separate
// batches contact that same owner concurrently to drop the last names.
static void PublishedDirectory(Client& a, Client& b) {
  DirectoryHandle root, stage, output;
  OK(a.OpenDir("/", root));
  const auto temporary = "/" + Placed(a, root, "staging-", 1);
  OK(a.MkdirAll(temporary, {.stripe_count = 1}));
  OK(a.MkdirAll("/published", {.stripe_count = DirectoryOptions::kAllShards}));
  OK(a.OpenDir(temporary, stage));
  OK(a.OpenDir("/published", output));
  FileInfo info;
  for (unsigned i = 0; i < 24; ++i) {
    const auto name = Placed(a, output, "part-" + std::to_string(i) + "-", i % 2 ? 2 : 3);
    OK(a.CreateFile(stage, name, info, "data"));
    const auto id = info.inode;
    CHECK(static_cast<uint16_t>(id) == 1);
    OK(a.Rename(stage, name, output, name));
    OK(b.Stat(output, name, info));
    CHECK(info.inode == id);
  }
  OK(a.CreateFile(stage, "keep", info, "safe"));
  // One attempt on a healthy cluster. An SDK retry here would hide pool exhaustion.
  OK(b.RemoveTree("/published"));
  bool exists = true;
  OK(a.Exists("/published", exists));
  CHECK(!exists);
  std::string bytes;
  OK(a.ReadFile(stage, "keep", bytes));
  CHECK(bytes == "safe");
  OK(a.RemoveTree(temporary));
}

static void DirectoryOperations(Client& a, Client& b) {
  bool found = false;
  OK(a.Exists("/", found));
  CHECK(found);
  OK(a.MkdirAll("/"));
  auto before = a.GetClientStats().peer_rpcs;
  CHECK(a.MkdirAll("/bad/suffix/../../../above-root").code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.MkdirAll("/bad/suffix", {5}).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.GetClientStats().peer_rpcs == before);
  OK(a.Exists("/bad", found));
  CHECK(!found);
  std::barrier start(2);
  auto create = std::async(std::launch::async, [&] {
    start.arrive_and_wait();
    return b.MkdirAll("/scan/parts");
  });
  start.arrive_and_wait();
  OK(a.MkdirAll("/scan/parts"));
  OK(create.get());
  FileInfo file;
  for (auto path : {"/scan/parts/a", "/scan/parts/b", "/scan/parts/c"}) OK(a.CreateFile(path, file, path));
  CHECK(a.MkdirAll("/scan/parts/b/sub").code == KYTESTORE_ALREADY_EXISTS);
  CHECK(b.Remove("/scan/parts").code == KYTESTORE_BUSY);
  DirectoryStream stream;
  OK(a.OpenDir("/scan/parts", stream, 2));
  std::optional<FileInfo> current;
  OK(a.ReadDir(stream, current));
  CHECK(current.has_value());
  auto first = current->name;
  CHECK(a.OpenDir("/missing", stream).code == KYTESTORE_NOT_FOUND);
  DirectoryHandle saved;
  OK(a.GetDirHandle(stream, saved));
  OK(b.Rename("/scan/parts", "/scan/moved"));
  OK(a.FSync(saved));
  before = a.GetClientStats().peer_rpcs;
  OK(a.ReadDir(stream, current));
  CHECK(current && current->name != first && a.GetClientStats().peer_rpcs == before);
  auto second = current->name;
  OK(a.ReadDir(stream, current));
  CHECK(current && current->name != first && current->name != second);
  OK(a.ReadDir(stream, current));
  CHECK(!current);
  before = a.GetClientStats().peer_rpcs;
  OK(a.ReadDir(stream, current));
  OK(a.RewindDir(stream));
  CHECK(!current && a.GetClientStats().peer_rpcs == before);
  OK(a.ReadDir(stream, current));
  CHECK(current && current->name == first);
  OK(a.CloseDir(stream));
  CHECK(a.ReadDir(stream, current).code == KYTESTORE_CLOSED && current->name == first);
  for (auto path : {"/scan/moved/a", "/scan/moved/b", "/scan/moved/c"}) OK(b.Remove(path));
  OK(a.OpenDir("/scan/moved", stream));
  OK(a.ReadDir(stream, current));
  CHECK(!current);
  OK(a.CloseDir(stream));
  OK(a.Remove("/scan/moved"));
  CHECK(a.FSync(saved).code == KYTESTORE_NOT_FOUND);
  OK(a.Remove("/scan"));
  OK(a.Exists("/scan/moved/a", found));
  CHECK(!found);
  FilesystemUsage usage;
  OK(a.StatFS(usage));
  CHECK(usage.logical_bytes && usage.physical_bytes >= usage.logical_bytes);
}

static void DirectoryBookmarks(Client& a, Client& b) {
  DirectoryHandle root;
  OK(a.OpenDir("/", root));
  std::vector<std::string> names;
  for (uint16_t shard = 0; shard < 4; ++shard) {
    names.push_back(Placed(a, root, "cookie-" + std::to_string(shard) + "-", shard));
    FileInfo file;
    OK(a.CreateFile(root, names.back(), file));
  }
  DirectoryStream stream, other;
  OK(a.OpenDir(root, stream, 3));
  DirectoryHandle handle;
  OK(b.GetDirHandle(stream, handle));
  CHECK(handle == root);
  OK(b.OpenDir(handle, other, 1));
  std::vector<DirectoryPosition> positions;
  std::vector<std::string> seen;
  std::optional<FileInfo> entry;
  for (;;) {
    positions.emplace_back();
    const auto before = a.GetClientStats().peer_rpcs;
    OK(a.TellDir(stream, positions.back()));
    CHECK(a.GetClientStats().peer_rpcs == before);
    OK(a.ReadDir(stream, entry));
    if (!entry) break;
    seen.push_back(entry->name);
    CHECK(seen.size() <= 512);
  }
  CHECK(seen.size() >= 4);
  for (const auto& name : names) CHECK(std::count(seen.begin(), seen.end(), name) == 1);
  DirectoryPosition end;
  OK(b.TellDir(stream, end));
  CHECK(b.SeekDir(other, end).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(b.SeekDir(stream, DirectoryPosition{}).code == KYTESTORE_INVALID_ARGUMENT);
  OK(a.RewindDir(stream));
  OK(a.SeekDir(stream, end));
  OK(a.ReadDir(stream, entry));
  CHECK(!entry);
  // Includes page boundaries, interior positions and shard transitions.
  for (size_t i = positions.size(); i-- > 0;) {
    const auto before = b.GetClientStats().peer_rpcs;
    OK(b.SeekDir(stream, positions[i]));
    CHECK(b.GetClientStats().peer_rpcs == before);
    OK(b.ReadDir(stream, entry));
    if (i == seen.size())
      CHECK(!entry);
    else
      CHECK(entry && entry->name == seen[i]);
  }
  OK(a.CloseDir(stream));
  CHECK(a.GetDirHandle(stream, handle).code == KYTESTORE_CLOSED);
  OK(a.OpenDir(root, stream));
  CHECK(a.SeekDir(stream, positions.front()).code == KYTESTORE_INVALID_ARGUMENT);
  OK(a.CloseDir(stream));
  OK(b.CloseDir(other));
  for (const auto& name : names) OK(a.Unlink(root, name));
}

static void Descriptors(Client& a, Client& b) {
  std::string dir = "/tmp-XXXXXX";
  OK(a.Mkdtemp(dir));
  std::string name = dir + "/checkpoint-XXXXXX";
  FileHandle first, second, reader;
  OK(b.Mkstemp(name, first));
  CHECK(first.token);
  auto alias = first;
  OK(a.OpenFile(name, reader, {.access = FileAccess::kReadOnly}));
  CHECK(a.SetAppend(reader, true).code == KYTESTORE_INVALID_ARGUMENT);
  OK(a.Write(first, "abcdef"));
  const auto attempts = a.GetClientStats().peer_rpcs;
  CHECK(a.Dup(first, first).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.Dup(first, reader).code == KYTESTORE_INVALID_ARGUMENT);
  OK(a.Dup(first, second));
  CHECK(first.inode == second.inode && first.token == second.token);
  uint64_t pos = 0;
  OK(a.Seek(second, 1, SeekWhence::kSet, pos));
  OK(a.Tell(first, pos));
  CHECK(pos == 1);
  FileFlags flags;
  OK(a.SetAppend(first, true));
  OK(a.GetFileFlags(second, flags));
  CHECK(flags.append && flags.access == FileAccess::kReadWrite);
  OK(a.GetFileFlags(reader, flags));
  CHECK(!flags.append && flags.access == FileAccess::kReadOnly);
  CHECK(a.GetClientStats().peer_rpcs == attempts);
  OK(b.Write(second, "!"));
  OK(a.Tell(first, pos));
  CHECK(pos == 7);
  OK(b.SetAppend(second, false));
  OK(a.Seek(first, 1, SeekWhence::kSet, pos));
  OK(a.Write(first, "x"));
  OK(b.Tell(second, pos));
  CHECK(pos == 2);
  OK(b.CloseFile(reader));
  OK(b.Unlink(name));
  auto before = a.GetClientStats().peer_rpcs;
  OK(a.CloseFile(first));
  CHECK(a.GetClientStats().peer_rpcs == before);
  CHECK(a.Tell(alias, pos).code == KYTESTORE_CLOSED);
  CHECK(a.Dup(first, alias).code == KYTESTORE_CLOSED);
  CHECK(a.GetFileFlags(first, flags).code == KYTESTORE_CLOSED);
  OK(b.RenewFile(second));
  FilesystemUsage usage;
  OK(b.FStatFS(second, usage));
  CHECK(usage.logical_bytes && usage.physical_bytes >= usage.logical_bytes);
  std::string bytes;
  OK(a.PRead(second, 0, 8, bytes));
  CHECK(bytes == "axcdef!");
  constexpr uint64_t distant = 1ULL << 32;
  OK(a.PWrite(second, distant, "tail"));
  before = a.GetClientStats().peer_rpcs;
  OK(a.Seek(second, 0, SeekWhence::kHole, pos));
  CHECK(pos == 7);
  OK(a.Seek(second, pos, SeekWhence::kData, pos));
  CHECK(pos == distant);
  OK(a.Read(second, 8, bytes));
  CHECK(bytes == "tail" && a.GetClientStats().peer_rpcs == before + 3);
  pos = 99;
  CHECK(a.Seek(second, -1, SeekWhence::kHole, pos).code == KYTESTORE_INVALID_ARGUMENT && pos == 99);
  CHECK(a.Seek(second, distant + 4, SeekWhence::kData, pos).code == KYTESTORE_NOT_FOUND && pos == 99);
  OK(a.Tell(second, pos));
  CHECK(pos == distant + 4);
  {
    FileHandle dropped;
    OK(a.Dup(second, dropped));
  }
  before = a.GetClientStats().peer_rpcs;
  OK(a.CloseFile(second));
  CHECK(a.GetClientStats().peer_rpcs == before + 1);
  CHECK(a.FStatFS(second, usage).code == KYTESTORE_CLOSED);

  // Both concurrent closes can succeed. Exactly one may release the owner lease.
  std::string concurrent = dir + "/tmp-XXXXXX";
  OK(a.Mkstemp(concurrent, first));
  OK(a.Dup(first, second));
  before = a.GetClientStats().peer_rpcs;
  std::barrier start(2);
  auto task = std::async(std::launch::async, [&] {
    start.arrive_and_wait();
    return a.CloseFile(first);
  });
  start.arrive_and_wait();
  OK(a.CloseFile(second));
  OK(task.get());
  CHECK(a.GetClientStats().peer_rpcs == before + 1);
  OK(b.Unlink(concurrent));
  OK(b.Rmdir(dir));
  for (std::string bad : {"hdfs://bad/name-XXXXXX", "/tmp-XXXXX", "/tmp-XXXXXX.more", "/../XXXXXX"}) {
    CHECK(a.Mkstemp(bad, first).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(a.Mkdtemp(bad).code == KYTESTORE_INVALID_ARGUMENT);
  }
}

static void VectorIO(Client& sdk) {
  FileHandle f, dst, append;
  OK(sdk.OpenFile("/vectors", f, {.create = true}));
  OK(sdk.OpenFile("/vectors", append, {.append = true}));
  OK(sdk.OpenFile("/copy", dst, {.create = true}));
  char a[] = "ab", b[] = "cd";
  iovec parts[]{{a, 3}, {nullptr, 0}, {b, 2}};
  const auto before = sdk.GetClientStats();
  OK(sdk.WriteV(f, parts));
  // One partial-block description, one publication and at most one new stream.
  const auto small = sdk.GetClientStats();
  CHECK(small.peer_rpcs >= before.peer_rpcs + 2 && small.peer_rpcs <= before.peer_rpcs + 3);
  CHECK(small.direct_publishes == before.direct_publishes + 1 && small.direct_syncs == before.direct_syncs + 1);
  CHECK(small.direct_write_bytes == before.direct_write_bytes + 5 + 24);
  uint64_t pos, n;
  uint32_t got;
  OK(sdk.Tell(f, pos));
  CHECK(pos == 5);
  char left[2]{}, right[5] = {'x', 'x', 'x', 'x', 'x'};
  iovec output[]{{left, 2}, {right, 5}};
  OK(sdk.PReadV(f, 1, output, got));
  CHECK(got == 4 && left[0] == 'b' && !left[1] && std::string(right, 5) == "cdxxx");
  OK(sdk.Tell(f, pos));
  CHECK(pos == 5);
  OK(sdk.WriteV(append, parts));
  OK(sdk.Tell(append, pos));
  CHECK(pos == 10);
  OK(sdk.ReadV(f, output, got));
  CHECK(got == 5 && std::string(left, 2) == "ab" && std::string(right, 5) == std::string("\0cdxx", 5));
  OK(sdk.ReadV(f, output, got));
  CHECK(!got);
  OK(sdk.PWriteV(append, 1, parts));
  OK(sdk.WriteV(f, {}));
  OK(sdk.Tell(f, pos));
  CHECK(pos == 10);
  std::string data;
  OK(sdk.PRead(f, 0, 10, data));
  CHECK(data == std::string("aab\0cdb\0cd", 10));
  iovec bad[]{{a, 2}, {nullptr, 2}};
  CHECK(sdk.WriteV(f, bad).code == KYTESTORE_INVALID_ARGUMENT);
  OK(sdk.Tell(f, pos));
  CHECK(pos == 10);
  CHECK(sdk.CopyFileRange(f, 0, append, 12, 4, n).code == KYTESTORE_INVALID_ARGUMENT && !n);
  CHECK(sdk.CopyFileRange(f, 0, f, 1, 4, n).code == KYTESTORE_INVALID_ARGUMENT && !n);
  CHECK(sdk.CopyFileRange(f, 0, dst, INT64_MAX, 1, n).code == KYTESTORE_INVALID_ARGUMENT && !n);
  const std::string payload(kMaxRangeBytes, 'Z');
  OK(sdk.PWrite(f, 10, payload));
  OK(sdk.Unlink("/vectors"));
  OK(sdk.CopyFileRange(f, 1, dst, 3, 2 * kMaxRangeBytes, n));
  CHECK(n == kMaxRangeBytes + 9);
  OK(sdk.PRead(dst, 0, 12, data));
  CHECK(data == std::string("\0\0\0ab\0cdb\0cd", 12));
  OK(sdk.PRead(dst, 12, kMaxRangeBytes, data));
  CHECK(data == payload);
  OK(sdk.Tell(f, pos));
  CHECK(pos == 10);
  OK(sdk.Tell(dst, pos));
  CHECK(!pos);
  const WriteRange edits[]{{kMaxFileBytes, "outside"}, {0, "begin"}, {2, "xyz"}, {kMaxFileBytes + 3, "look"}};
  auto attempts = sdk.GetClientStats().peer_rpcs;
  CHECK(sdk.MultiPWrite(dst, {}).code == KYTESTORE_INVALID_ARGUMENT);
  const WriteRange oversized[]{{0, payload}, {1, "z"}};
  CHECK(sdk.MultiPWrite(dst, oversized).code == KYTESTORE_REQUEST_TOO_LARGE);
  const WriteRange invalid[]{{0, "bad"}, {INT64_MAX, "z"}};
  CHECK(sdk.MultiPWrite(dst, invalid).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(sdk.GetClientStats().peer_rpcs == attempts);
  const auto prior = sdk.GetClientStats();
  OK(sdk.MultiPWrite(dst, edits));
  const auto patched = sdk.GetClientStats();
  CHECK(patched.peer_rpcs == attempts + 2 && patched.direct_publishes == prior.direct_publishes + 1);
  CHECK(patched.direct_write_bytes == prior.direct_write_bytes + 2 * (kMaxFileBytes + 24));
  OK(sdk.Tell(dst, pos));
  CHECK(!pos);
  OK(sdk.PRead(dst, 0, 5, data));
  CHECK(data == "bexyz");
  OK(sdk.PRead(dst, kMaxFileBytes, 7, data));
  CHECK(data == "outlook");
  // A token and an existing stream suffice for an aligned overwrite.
  const auto warm = sdk.GetClientStats();
  OK(sdk.PWrite(dst, 0, std::string(kMaxFileBytes, 'd')));
  const auto written = sdk.GetClientStats();
  CHECK(written.peer_rpcs == warm.peer_rpcs + 1 && written.direct_publishes == warm.direct_publishes + 1);
  CHECK(written.direct_metadata_bytes - warm.direct_metadata_bytes < 160);
  OK(sdk.PRead(dst, 0, kMaxFileBytes, data));
  CHECK(data == std::string(kMaxFileBytes, 'd'));
  OK(sdk.CloseFile(f));
  OK(sdk.CloseFile(append));
  OK(sdk.CloseFile(dst));
  OK(sdk.Remove("/copy"));
}

static void Paths(Client& a, Client& b) {
  auto attempts = [&] { return a.GetClientStats().peer_rpcs; };
  FileInfo info;
  DirectoryHandle root, images;
  const auto initial = attempts();
  OK(a.Stat("/", info));
  CHECK(info.name == "/" && info.directory && info.IsStriped());
  OK(a.OpenDir("/", root));
  CHECK(a.Stat(DirectoryHandle{}, "file", info).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.OpenDir("//train", images).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.Stat("/invalid/../../file", info).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.Rename("/valid/from", "neofs://foreign/invalid/to").code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(attempts() == initial);

  OK(a.Mkdir("/sdk", info));
  OK(a.Mkdir("/sdk/images", info));
  OK(a.OpenDir("/sdk/images", images));
  OK(a.CreateFile(images, "a", info, "test"));
  const auto id = info.inode;
  OK(a.CreateFile("/sdk/images/b", info, "bb"));
  OK(a.Mkdir(images, "child", info));
  CHECK(a.Stat("/sdk/images/a/not-a-directory", info).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.OpenDir("/sdk/images/b", images).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.OpenDir("/sdk/missing", images).code == KYTESTORE_NOT_FOUND);

  const auto before = attempts();
  OK(a.Stat("/sdk/images/a", info));
  CHECK(info.inode == id && info.size == 4 && attempts() == before + 3);
  OK(a.Stat(images, "a", info));
  CHECK(info.inode == id && attempts() == before + 4);
  std::vector<std::string> names{"a", "absent", "child", "b", "a"};
  std::vector<StatResult> results;
  OK(a.StatMany("/sdk/images", names, results));
  CHECK(attempts() == before + 7);
  OK(a.StatMany(images, names, results));
  CHECK(attempts() == before + 8);
  CHECK(results.size() == names.size() && results[1].status.code == KYTESTORE_NOT_FOUND);
  CHECK(results[0].entry.inode == id && results[2].entry.directory && results[3].entry.size == 2);
  CHECK(results[4].entry.inode == id && results[4].entry.name == "a" && results[4].data.empty());
  std::string bytes;
  OK(a.ReadFile("/sdk/images/a", bytes));
  CHECK(attempts() == before + 11 && bytes == "test");
  OK(a.PRead(images, {"a", "b"}, results));
  CHECK(attempts() == before + 12 && results[0].data == "test" && results[1].data == "bb");
  OK(a.Rename("/sdk/images/a", "/sdk/images/child/a"));
  CHECK(attempts() == before + 16);
  OK(a.Rename("/sdk/images/child/a", "/sdk/images/a"));
  OK(a.Rmdir("/sdk/images/child"));
  AsyncPaths(a, images);

  // A second SDK changes the namespace. A fresh path sees the replacement while
  // the original handle continues to address the moved directory, even on the second SDK.
  OK(b.Rename("/sdk/images", "/sdk/moved"));
  CHECK(a.Stat("/sdk/images/a", info).code == KYTESTORE_NOT_FOUND);
  OK(b.Mkdir("/sdk/images", info));
  OK(b.CreateFile("/sdk/images/a", info, "different"));
  OK(a.ReadFile("/sdk/images/a", bytes));
  CHECK(bytes == "different");
  OK(b.Stat(images, "a", info));
  CHECK(info.inode == id);
  OK(a.ReadFile(images, "a", bytes));
  CHECK(bytes == "test");
  CHECK(a.ReadFileAsync("/sdk/images/a").get().data == "different");
  CHECK(a.ReadFileAsync(images, "a").get().data == "test");
  OK(a.Unlink("/sdk/images/a"));
  OK(a.Rmdir("/sdk/images"));
  OK(a.UnlinkMany(images, {"a", "b"}, results));
  OK(a.Rmdir("/sdk/moved"));
  CHECK(b.Stat(images, "a", info).code == KYTESTORE_NOT_FOUND);
  CHECK(b.CreateFile(images, "lost", info).code == KYTESTORE_NOT_FOUND);
  OK(a.Rmdir(root, "sdk"));
}

// The fixed-layout probe creates a local parent and a striped directory
// below it. Its omitted shard goes offline between the two healthy runs.
static void DirectoryBarriers(Client& sdk, bool offline, uint16_t missing) {
  DirectoryHandle root;
  OK(sdk.OpenDir("/", root));
  const auto barrier = sdk.FSync(root);
  CHECK(offline ? !barrier.ok() : barrier.ok());

  uint16_t anchor;
  OK(sdk.ShardFor(root, "dataset", anchor));
  if (offline && anchor == missing) return;
  DirectoryHandle corpus;
  OK(sdk.OpenDir("/dataset/corpus", corpus));
  std::vector<uint16_t> shards;
  OK(sdk.GetDirectoryShards(corpus, shards));
  CHECK(shards.size() == 3 && std::find(shards.begin(), shards.end(), missing) == shards.end());
  const auto before = sdk.GetClientStats().peer_rpcs;
  OK(sdk.FSync(corpus));
  const size_t expected = shards.size() + (std::find(shards.begin(), shards.end(), anchor) == shards.end());
  CHECK(sdk.GetClientStats().peer_rpcs == before + expected);
}

// Three destination shards hold names for files still owned by one other shard.
// Drop that owner, verify an unaffected neighbor, then reopen after all four restart.
static void Foreign(Client& sdk, std::string_view mode, uint16_t home) {
  const bool prepare = mode == "prepare";
  const bool offline = mode == "offline";
  DirectoryBarriers(sdk, offline, home);
  std::vector<std::string> names;
  std::vector<Inode> ids;
  FileInfo info;
  for (unsigned i = 1; i <= 3; ++i) {
    auto dst = Placed(sdk, "/", "path-dst-", (home + i) % 4);
    if (prepare) {
      auto src = Placed(sdk, "/", "path-src-", home);
      OK(sdk.CreateFile("/", src, info, std::string(i, 'x')));
      ids.push_back(info.inode);
      OK(sdk.Rename("/", src, "/", dst));
    }
    names.push_back(dst);
  }
  names.push_back(names[0]);
  names.push_back(Placed(sdk, "/", "path-local-", (home + 1) % 4));
  if (prepare) OK(sdk.CreateFile("/", names.back(), info, "local"));
  std::vector<StatResult> out;
  auto before = sdk.GetClientStats();
  auto result = sdk.StatMany("/", names, out);
  auto after = sdk.GetClientStats();
  CHECK(out.size() == names.size() && after.duplicates == before.duplicates + 1);
  OK(out.back().status);
  CHECK(out.back().entry.name == names.back() && out.back().entry.size == 5);
  // All three name owners redirect to one inode owner. Never propagate a failed
  // redirect to the local neighbor served in the very same first-hop frame.
  std::vector<RangeInput> ranges;
  for (auto& name : names) ranges.push_back({name, 0, 2});
  for (bool positioned : {false, true}) {
    auto start = sdk.GetClientStats().peer_rpcs;
    auto reply = positioned ? sdk.MultiPReadAsync("/", ranges).get() : sdk.PReadAsync("/", names).get();
    CHECK(reply.rows.size() == names.size() && reply.status.ok() != offline);
    OK(reply.rows.back().status);
    CHECK(reply.rows.back().data == (positioned ? "lo" : "local"));
    if (!offline) CHECK(sdk.GetClientStats().peer_rpcs - start == 4);
    for (size_t i = 0; i < 4; ++i) {
      const auto& row = reply.rows[i];
      if (offline) {
        CHECK(!row.status.ok() && row.status.code != KYTESTORE_NOT_FOUND && !row.entry.inode && row.data.empty());
      } else {
        OK(row.status);
        CHECK(row.entry.name == names[i] && row.entry.size == i % 3 + 1);
        CHECK(row.data == std::string(i % 3 + 1, 'x').substr(0, positioned ? 2 : 3));
      }
    }
  }
  // A single owner-local request uses the suspended queue path. It must
  // still resolve a moved inode and preserve a successful neighbor on failure.
  auto start = sdk.GetClientStats().async_peer_rpcs;
  auto pair = sdk.MultiPReadAsync("/", {ranges.front(), ranges.back()}).get();
  CHECK(sdk.GetClientStats().async_peer_rpcs > start);
  CHECK(pair.rows.size() == 2 && pair.status.ok() != offline);
  CHECK(pair.rows[0].status.ok() != offline && pair.rows[0].data == (offline ? "" : "x"));
  CHECK(pair.rows[1].status.ok() && pair.rows[1].data == "lo");
  if (offline) {
    CHECK(!result.ok());
    for (size_t i = 0; i < 4; ++i) {
      CHECK(!out[i].status.ok() && out[i].status.code != KYTESTORE_NOT_FOUND);
      CHECK(!out[i].entry.inode);
    }
    return;
  }
  OK(result);
  for (size_t i = 0; i < 4; ++i) {
    OK(out[i].status);
    CHECK(out[i].entry.name == names[i] && out[i].entry.size == i % 3 + 1 && out[i].data.empty());
    if (prepare) CHECK(out[i].entry.inode == ids[i % 3]);
  }
  std::fprintf(stderr, "StatMany across three destination shards used %lu peer RPCs\n",
               after.peer_rpcs - before.peer_rpcs);
  CHECK(after.peer_rpcs - before.peer_rpcs == 4);
  if (!prepare) {
    for (size_t i = 0; i < 3; ++i) OK(sdk.Unlink("/", names[i]));
    OK(sdk.Unlink("/", names.back()));
  }
}
}  // namespace neofs::test

int main(int argc, char** argv) {
  CHECK(argc == 4);
  const std::string_view mode = argv[2];
  CHECK(mode == "prepare" || mode == "offline" || mode == "recovered");
  unsigned home = std::stoul(argv[3]);
  CHECK(home < 4);
  neofs::sdk::Options options;
  options.resources = {4, 128ull << 20};
  options.coordinator_endpoints = argv[1];
  options.shard_count = 4;
  neofs::sdk::Client a;
  options.async_read_depth = 256;
  OK(a.Open(options));
  if (mode == "offline" && home) {
    neofs::sdk::SpaceUsage space;
    OK(a.GetSpaceUsage(space, 0));
    CHECK(!space.Complete() && space.stale_shards == 1);
    neofs::sdk::FilesystemStatus status;
    CHECK(a.GetStatus(status).code == KYTESTORE_UNAVAILABLE && a.GetClientStats().space_incomplete == 2);
    neofs::sdk::FilesystemUsage storage{7, 19};
    CHECK(a.StatFS(storage).code == KYTESTORE_UNAVAILABLE);
    CHECK(storage.logical_bytes == 7 && storage.physical_bytes == 19);
  }
  auto settings = a.GetClientStats().settings;
  CHECK(settings.resources.cpu_cores && settings.resources.cpu_cores <= 4 &&
        settings.resources.memory_bytes == (128ull << 20));
  CHECK(settings.max_reads_per_rpc == 128 && settings.async_read_depth == 256);
  CHECK(settings.extent_cache_capacity_bytes == (16ull << 20));
  for (unsigned i = 0; i < 4; ++i) {
    if (i == home && mode == "offline") continue;
    neofs::sdk::Stats stats;
    OK(a.GetStats(i, stats));
  }
  if (mode == "prepare") {
    std::vector<std::future<neofs::sdk::ReadResult>> pending;
    neofs::sdk::Entry file;
    OK(a.CreateFile("/drain-read", file, "data"));
    {
      const auto baseline = neofs::test::ThreadCount();
      neofs::sdk::Client minimum;
      auto small = options;
      small.resources = {1, 64ull << 20};
      // Read fanout and three-way replication must both make progress on
      // one physical RPC credit. Keep Peer renewal and barriers independent.
      small.connections.blob_max_inflight_rpcs = 1;
      OK(minimum.Open(small));
      neofs::test::SharedWorker(minimum);
      std::string metrics;
      OK(minimum.GetMetricsText(metrics));
      for (auto name : {"blob_inflight_rpcs_limit", "blob_inflight_rpcs_peak", "read_workers_limit",
                        "write_workers_limit", "read_workers", "write_workers"}) {
        auto pos = metrics.find(std::string("kytestore_neofs_sdk_") + name + "{");
        CHECK(pos != metrics.npos);
        auto end = metrics.find('}', pos);
        CHECK(end != metrics.npos && metrics.compare(end, 4, "} 1\n") == 0);
      }
      const auto active = neofs::test::ThreadCount();
      std::printf("runtime budget=1 memory_mib=64 baseline_threads=%zu active_threads=%zu\n", baseline, active);
      CHECK(active <= baseline + 1);
    }
    {
      neofs::sdk::Client b;
      auto single = options;
      single.connections.blob_io_threads = 1;
      OK(b.Open(single));
      neofs::test::SharedWorker(b);
      neofs::test::HardLinks(a, b);
      neofs::test::Paths(a, b);
      neofs::test::Positions(a, b);
      neofs::test::DirectoryOperations(a, b);
      neofs::test::PublishedDirectory(a, b);
      neofs::test::DirectoryBookmarks(a, b);
      neofs::test::Descriptors(a, b);
      neofs::test::VectorIO(a);
      neofs::test::BatchedWrites(a, single);
      neofs::test::CompetingOpens(a, b);
      neofs::test::CompetingWriters(a, b);
      neofs::test::FilesystemOperations(a, b);
      if (std::getenv("NEOFS_TEST_IDLE_LEASE")) neofs::test::IdleLease(options, a);
      for (unsigned i = 0; i < 128; ++i) pending.push_back(b.ReadFileAsync("/drain-read"));
    }
    for (auto& f : pending) {
      CHECK(f.wait_for(std::chrono::seconds(0)) == std::future_status::ready);
      CHECK(f.get().data == "data");
    }
    OK(a.Unlink("/drain-read"));
  }
  neofs::test::Foreign(a, mode, home);
  if (mode == "recovered") neofs::test::CheckLinkCounts(a);
}
