// Only installed APIs. Run without arguments for local contracts and with
// a Coordinator endpoint for mixed native and HDFS access to the same names.
#include "neofs/hdfs/filesystem.h"

#include <type_traits>
#include <utility>

#include "../check.h"

namespace neofs::test {
static_assert(!std::is_copy_constructible_v<hdfs::InputStream>);
static_assert(!std::is_copy_constructible_v<hdfs::OutputStream>);
static_assert(std::is_nothrow_move_constructible_v<hdfs::InputStream>);
static_assert(std::is_nothrow_move_constructible_v<hdfs::OutputStream>);

static void Closed() {
  Client client;
  hdfs::FileSystem fs(client);
  CHECK(fs.GetDefaultBlockSize() == client.GetDefaultBlockSize());
  CHECK(fs.GetDefaultReplication() == client.GetDefaultReplication());
  hdfs::InputStream input{};
  hdfs::OutputStream output{};
  std::string bytes = "unchanged";
  uint64_t pos = 9;
  CHECK(fs.GetScheme(bytes).code == KYTESTORE_CLOSED && bytes == "unchanged");
  CHECK(fs.GetHomeDirectory(bytes).code == KYTESTORE_CLOSED && bytes == "unchanged");
  CHECK(fs.GetUsed(pos).code == KYTESTORE_CLOSED && pos == 9);
  CHECK(fs.Mkdir("/").code == KYTESTORE_CLOSED);
  CHECK(input.GetVisibleLength(pos).code == KYTESTORE_CLOSED && pos == 9);
  CHECK(output.Flush().code == KYTESTORE_CLOSED);
  CHECK(fs.Open("/absent", input).code == KYTESTORE_CLOSED);
  CHECK(fs.Create("/x", true, output).code == KYTESTORE_CLOSED);
  CHECK(fs.Append("/x", output).code == KYTESTORE_CLOSED);
  CHECK(fs.Rename("x", "y").code == KYTESTORE_CLOSED);
  CHECK(fs.Delete("x", true).code == KYTESTORE_CLOSED);
  bool yes = true;
  CHECK(fs.Rename("x", "y", yes).code == KYTESTORE_CLOSED && yes);
  CHECK(fs.Delete("x", true, yes).code == KYTESTORE_CLOSED && yes);
  CHECK(fs.IsFileClosed("/file", yes).code == KYTESTORE_CLOSED && yes);
  CHECK(fs.RecoverLease("/file", yes).code == KYTESTORE_CLOSED && yes);
  CHECK(fs.IsFile("/file", yes).code == KYTESTORE_CLOSED && yes);
  CHECK(fs.IsDirectory("/", yes).code == KYTESTORE_CLOSED && yes);
  CHECK(fs.ListLocatedStatus("/", {}).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(fs.GlobStatus("/*", {}).code == KYTESTORE_INVALID_ARGUMENT);
  BlockList blocks;
  CHECK(fs.GetFileBlockLocations("x", 0, 100, blocks).code == KYTESTORE_CLOSED);
  CHECK(input.Available(pos).code == KYTESTORE_CLOSED && pos == 9);
  CHECK(input.Skip(2, pos).code == KYTESTORE_CLOSED && pos == 9);
  std::vector<std::string> untouched{"old"};
  CHECK(input.ReadVectored({}, untouched).code == KYTESTORE_CLOSED && untouched.front() == "old");
  CHECK(fs.Create("/absent", output).code == KYTESTORE_CLOSED);
  CHECK(input.Read(1, bytes).code == KYTESTORE_CLOSED);
  CHECK(input.Read(1, 1, bytes).code == KYTESTORE_CLOSED);
  CHECK(input.ReadFully(0, 1, bytes).code == KYTESTORE_CLOSED);
  CHECK(input.Seek(0).code == KYTESTORE_CLOSED);
  CHECK(input.GetPos(pos).code == KYTESTORE_CLOSED);
  CHECK(output.Write("data").code == KYTESTORE_CLOSED);
  CHECK(output.HFlush().code == KYTESTORE_CLOSED && output.HSync().code == KYTESTORE_CLOSED);
  CHECK(output.GetPos(pos).code == KYTESTORE_CLOSED && pos == 9);
  OK(input.Close());
  OK(output.Close());
  hdfs::FileStatus status;
  status.path = "keep";
  CHECK(fs.GetFileStatus("x", status).code == KYTESTORE_CLOSED && status.path == "keep");
  CHECK(fs.SetTimes("/x", 42, 42).code == KYTESTORE_UNSUPPORTED);
  CHECK(fs.ListFiles("x", true, {}).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(fs.ListStatus("x", {}).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(fs.GetWorkingDirectory(bytes).code == KYTESTORE_CLOSED && bytes == "unchanged");
  CHECK(client.GetClientStats().peer_rpcs == 0);
}

static void Streams(Client& client, hdfs::FileSystem& fs) {
  OK(fs.Mkdirs("streams"));
  OK(fs.CreateNewFile("streams/new"));
  CHECK(fs.CreateNewFile("streams/new").code == KYTESTORE_ALREADY_EXISTS);
  CHECK(fs.Truncate("streams/new", 1).code == KYTESTORE_INVALID_ARGUMENT);
  OK(fs.Truncate("streams/new", 0));
  Entry old;
  OK(client.CreateFile("streams/slot", old, "old"));
  OK(client.Link("streams/slot", "streams/link"));
  hdfs::InputStream before;
  hdfs::OutputStream writer;
  OK(fs.Open("streams/slot", before));
  CHECK(fs.Append("streams/missing", writer).code == KYTESTORE_NOT_FOUND);
  CHECK(fs.Create("streams/slot", false, writer).code == KYTESTORE_ALREADY_EXISTS);
  CHECK(fs.Create("streams", true, writer).code == KYTESTORE_INVALID_ARGUMENT);
  OK(fs.Create("streams/slot", writer));
  CHECK(fs.Create("streams/slot", true, writer).code == KYTESTORE_INVALID_ARGUMENT);
  OK(writer.Write("abc"));
  OK(writer.Close());
  Entry current;
  OK(client.Stat("streams/slot", current));
  CHECK(current.inode != old.inode && current.size == 3);
  OK(client.Stat("streams/link", current));
  CHECK(current.inode == old.inode && current.nlink == 1);
  auto before_append = client.GetClientStats().peer_rpcs;
  OK(fs.Append("streams/slot", writer));
  CHECK(client.GetClientStats().peer_rpcs == before_append + 3);
  uint64_t pos;
  OK(writer.GetPos(pos));
  CHECK(pos == 3);
  uint64_t at = 0;
  CHECK(client.Append("streams/slot", "lost", at).code == KYTESTORE_BUSY);
  CHECK(client.Truncate("streams/slot", 0).code == KYTESTORE_BUSY);
  hdfs::OutputStream competing;
  CHECK(fs.Append("streams/slot", competing).code == KYTESTORE_BUSY);
  CHECK(fs.Create("streams/slot", true, competing).code == KYTESTORE_BUSY);
  hdfs::InputStream concurrent;
  OK(fs.Open("streams/slot", concurrent));
  std::string observed;
  OK(concurrent.ReadFully(0, 3, observed));
  CHECK(observed == "abc");
  OK(concurrent.GetVisibleLength(pos));
  CHECK(pos == 3);
  OK(writer.Write("!"));
  OK(writer.Write("def"));
  const auto rpc = client.GetClientStats().peer_rpcs;
  OK(writer.Flush());
  CHECK(client.GetClientStats().peer_rpcs == rpc);
  OK(concurrent.GetVisibleLength(pos));
  CHECK(pos == 7);
  OK(concurrent.GetPos(pos));
  CHECK(pos == 0);
  OK(writer.GetPos(pos));
  CHECK(pos == 7);
  OK(writer.Close());
  OK(concurrent.ReadFully(0, 7, observed));
  CHECK(observed == "abc!def");
  OK(concurrent.Close());

  hdfs::InputStream reader;
  OK(fs.Open("streams/slot", reader));
  OK(reader.Available(pos));
  CHECK(pos == 7);
  auto rpcs = client.GetClientStats().peer_rpcs;
  OK(reader.Skip(-1, pos));
  CHECK(!pos && client.GetClientStats().peer_rpcs == rpcs);
  OK(reader.Skip(2, pos));
  CHECK(pos == 2);
  std::vector<std::string> values{"saved"};
  const ReadRange valid[]{{4, 3}, {0, 3}, {3, 1}}, overlap[]{{2, 1}, {0, 3}}, short_read[]{{0, 1}, {6, 2}};
  rpcs = client.GetClientStats().peer_rpcs;
  CHECK(reader.ReadVectored(overlap, values).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(values.front() == "saved" && client.GetClientStats().peer_rpcs == rpcs);
  CHECK(reader.ReadVectored(short_read, values).code == KYTESTORE_READ_PAST_END && values.front() == "saved");
  rpcs = client.GetClientStats().peer_rpcs;
  OK(reader.ReadVectored(valid, values));
  CHECK(values == std::vector<std::string>({"def", "abc", "!"}));
  CHECK(client.GetClientStats().peer_rpcs == rpcs + 1);
  OK(reader.GetPos(pos));
  CHECK(pos == 2);
  OK(reader.Skip(INT64_MAX, pos));
  CHECK(pos == 5);
  OK(reader.Available(pos));
  CHECK(pos == 0);
  CHECK(reader.Seek(30).code == KYTESTORE_READ_PAST_END);
  OK(reader.Skip(2, pos));
  CHECK(pos == 0);
  OK(reader.GetPos(pos));
  CHECK(pos == 7);

  // Deleting the tree releases both names. Neither stream may start following
  // a different inode after its original name is reused.
  CHECK(fs.Delete("streams", false).code == KYTESTORE_BUSY);
  OK(fs.Delete("streams", true));
  CHECK(fs.Delete("streams", true).code == KYTESTORE_NOT_FOUND);
  OK(fs.Mkdirs("streams"));
  OK(fs.Create("streams/slot", writer));
  OK(writer.Write("new"));
  OK(writer.Close());
  std::string value;
  OK(before.ReadFully(0, 3, value));
  CHECK(value == "old");
  OK(reader.ReadVectored(valid, values));
  CHECK(values == std::vector<std::string>({"def", "abc", "!"}));
  OK(before.Close());
  OK(reader.Close());
  OK(fs.Delete("streams/slot", true));
  OK(fs.Delete("streams", false));
}

static void Directories(Client& client, hdfs::FileSystem& fs) {
  bool found;
  OK(fs.IsDirectory("/", found));
  CHECK(found);
  OK(fs.IsFile("/", found));
  CHECK(!found);
  OK(fs.IsDirectory("unknown/path", found));
  CHECK(!found);
  OK(fs.IsFile("unknown", found));
  CHECK(!found);
  CHECK(fs.Delete("/", true).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(fs.Rename("/", "other").code == KYTESTORE_INVALID_ARGUMENT);
  OK(fs.Mkdirs("views/data[1]/child"));
  OK(fs.Mkdirs("views/data1/child"));
  Entry entry;
  for (const auto* name : {"p3", "p2", "p1", "x*", ".dot"}) OK(client.CreateFile("views/data[1]", name, entry, name));
  OK(client.CreateFile("views/data1/child/p1", entry, "other"));
  OK(fs.SetWorkingDirectory("views/data[1]"));
  std::vector<std::string> names;
  auto add = [&](const hdfs::FileStatus& row) {
    names.push_back(row.path);
    return Status{};
  };
  OK(fs.GlobStatus("{p[1-2],p?,p1}", add));
  CHECK(names.size() == 3 && names[0].ends_with("/p1") && names[1].ends_with("/p2") && names[2].ends_with("/p3"));
  names.clear();
  OK(fs.GlobStatus(R"(x\*)", add));
  OK(fs.GlobStatus(".*", add));
  OK(fs.GlobStatus("../*/child/p1", add));
  CHECK(names.size() == 3 && names[0].ends_with("/x%2A") && names[1].ends_with("/.dot") &&
        names[2].ends_with("data1/child/p1"));
  OK(fs.GlobStatus("z*", add));
  CHECK(names.size() == 3);
  CHECK(fs.GlobStatus("no", add).code == KYTESTORE_NOT_FOUND);
  CHECK(fs.GlobStatus("bad[a", add).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(fs.GlobStatus("*", [](const auto&) { return Status{KYTESTORE_CANCELLED, {}}; }).code == KYTESTORE_CANCELLED);
  OK(fs.Rename("p1", "child"));
  OK(fs.Rename("p2", "p2"));
  OK(fs.IsFile("child/p1", found));
  CHECK(found);
  CHECK(fs.Rename("p2", "p3").code == KYTESTORE_ALREADY_EXISTS);
  CHECK(fs.Rename("child", "child").code == KYTESTORE_INVALID_ARGUMENT);
  OK(fs.Rename("p2", "p1"));
  CHECK(fs.Rename("p1", "child").code == KYTESTORE_ALREADY_EXISTS);
  OK(fs.Delete("p1", false));
  OK(fs.SetWorkingDirectory("../.."));
  CHECK(fs.Rename("views", "views/data1").code == KYTESTORE_INVALID_ARGUMENT);
  OK(fs.Delete("views", true));
}

static void LeaseRecovery(Client& client, hdfs::FileSystem& fs) {
  const std::string path = "/recover";
  bool closed = false, recovered = false;
  CHECK(fs.IsFileClosed(path, closed).code == KYTESTORE_NOT_FOUND && !closed);
  CHECK(fs.RecoverLease(path, recovered).code == KYTESTORE_NOT_FOUND && !recovered);
  CHECK(client.RecoverLease(path, WriterLeaseId{}).code == KYTESTORE_INVALID_ARGUMENT);
  hdfs::OutputStream first, next;
  hdfs::InputStream reader;
  OK(fs.Create(path, first));
  OK(first.Write("original"));
  OK(fs.Open(path, reader));
  WriterLeaseInfo lease;
  auto before = client.GetClientStats().peer_rpcs;
  OK(client.GetWriterLease(path, lease));
  CHECK(lease.active && lease.exclusive && lease.remaining_ms);
  OK(fs.IsFileClosed(path, closed));
  CHECK(!closed && client.GetClientStats().peer_rpcs == before + 2);
  CHECK(fs.Append(path, next).code == KYTESTORE_BUSY);
  before = client.GetClientStats().peer_rpcs;
  OK(fs.RecoverLease("/./recover", recovered));
  CHECK(recovered && client.GetClientStats().peer_rpcs == before + 2);
  before = client.GetClientStats().peer_rpcs;
  OK(fs.RecoverLease(path, recovered));
  CHECK(recovered && client.GetClientStats().peer_rpcs == before + 1);
  OK(fs.IsFileClosed(path, closed));
  CHECK(closed);
  OK(fs.Append(path, next));
  CHECK(client.RecoverLease(path, lease.lease_id).code == KYTESTORE_CONFLICT);
  CHECK(first.Write("stale").code == KYTESTORE_CLOSED);
  CHECK(first.HFlush().code == KYTESTORE_CLOSED);
  CHECK(first.HSync().code == KYTESTORE_CLOSED);
  CHECK(first.Close().code == KYTESTORE_CLOSED);
  OK(next.Write("!"));
  OK(next.Close());
  std::string value;
  OK(reader.Read(32, value));
  CHECK(value == "original!");
  OK(reader.Close());
  FileHandle shared;
  OK(client.OpenFile(path, shared));
  OK(client.GetWriterLease(path, lease));
  CHECK(lease.active && !lease.exclusive && lease.remaining_ms);
  recovered = false;
  CHECK(fs.RecoverLease(path, recovered).code == KYTESTORE_BUSY && !recovered);
  CHECK(client.RecoverLease(path, lease.lease_id).code == KYTESTORE_BUSY);
  OK(client.CloseFile(shared));
  OK(client.Unlink(path));
}

static void CrossOwner(Client& client, hdfs::FileSystem& fs) {
  uint16_t owner, other;
  OK(client.ShardFor("/", "move-from", owner));
  std::string dir;
  for (int i = 0; i < 100; ++i) {
    dir = "move-to-" + std::to_string(i);
    OK(client.ShardFor("/", dir, other));
    if (other != owner) break;
  }
  CHECK(other != owner);
  dir = "/" + dir;
  // Keep this cross-owner redirect case independent of the default directory width.
  OK(client.MkdirAll("/move-from", {1}));
  OK(client.MkdirAll(dir, {1}));
  OK(fs.Mkdirs("/move-from/nested"));
  OK(fs.Mkdirs(dir));
  Entry entry;
  OK(client.CreateFile("/move-from/file", entry, "old"));
  const auto id = entry.inode;
  OK(fs.Rename("/move-from/file", dir));
  OK(fs.Rename("/move-from/nested", dir));
  hdfs::OutputStream output;

  OK(client.Stat(dir + "/file", entry));
  CHECK(entry.inode == id && entry.size == 3);
  auto start = client.GetClientStats().peer_rpcs;
  bool regular;
  OK(fs.IsFile(dir + "/file", regular));
  CHECK(regular && client.GetClientStats().peer_rpcs == start + 2);
  OK(fs.Append(dir + "/file", output));
  hdfs::OutputStream competitor;
  CHECK(fs.Create(dir + "/file", true, competitor).code == KYTESTORE_BUSY);
  FileHandle shared;
  CHECK(client.OpenFile(dir + "/file", shared).code == KYTESTORE_BUSY);
  CHECK(client.PWrite(dir + "/file", 0, "x").code == KYTESTORE_BUSY);
  CHECK(fs.Truncate(dir + "/file", 0).code == KYTESTORE_BUSY);
  hdfs::InputStream reader;
  OK(fs.Open(dir + "/file", reader));
  OK(output.Write("!"));
  bool recovered = false;
  start = client.GetClientStats().peer_rpcs;
  OK(fs.RecoverLease(dir + "/file", recovered));
  // One parent lookup and two name-owner / inode-owner pairs.
  CHECK(recovered && client.GetClientStats().peer_rpcs == start + 5);
  CHECK(output.Close().code == KYTESTORE_CLOSED);
  std::string value;
  OK(client.ReadFile(dir + "/file", value));
  CHECK(value == "old!");
  OK(fs.Append(dir + "/file", output));
  OK(output.Close());
  OK(reader.Close());
  CHECK(fs.Truncate(dir + "/file", 5).code == KYTESTORE_INVALID_ARGUMENT);
  OK(fs.Truncate(dir + "/file", 2));
  OK(client.ReadFile(dir + "/file", value));
  CHECK(value == "ol");
  OK(client.Link(dir + "/file", "/move-from/alias"));
  OK(fs.Open(dir + "/file", reader));
  OK(fs.Create(dir + "/file", true, competitor));
  OK(competitor.Write("fresh"));
  OK(competitor.Close());
  OK(client.Stat(dir + "/file", entry));
  CHECK(entry.inode != id && entry.size == 5);
  OK(reader.Read(10, value));
  CHECK(value == "ol");
  OK(reader.Close());
  OK(client.ReadFile("/move-from/alias", value));
  CHECK(value == "ol");
  OK(fs.Rename("/move-from/alias", dir + "/file", RenameMode::kReplace));
  OK(client.Stat(dir + "/file", entry));
  CHECK(entry.inode == id && entry.size == 2);
  OK(fs.ListStatus(dir, [](const auto& item) {
    CHECK(item.path.find(".neofs-create-") == std::string::npos);
    return Status{};
  }));
  OK(fs.Delete(dir, true));
  OK(fs.Delete("/move-from", false));

  OK(fs.Mkdirs("/tree/sub"));
  OK(client.CreateFile("/tree/keep", entry, "safe"));
  OK(client.Mkdir("/tree/sub/striped", entry, DirectoryLayout::kStriped));
  OK(client.Mkdir("/tree/sub/striped/nested", entry, DirectoryLayout::kStriped));
  OK(fs.Create("/tree/sub/striped/nested/file", output));
  OK(output.Write("stream"));
  OK(fs.Open("/tree/sub/striped/nested/file", reader));
  CHECK(fs.Delete("/tree/sub/striped", false).code == KYTESTORE_BUSY);
  OK(fs.Delete("/tree", true));
  CHECK(output.Write("stale").code == KYTESTORE_CLOSED);
  OK(reader.ReadFully(0, 6, value));
  CHECK(value == "stream");
  OK(reader.Close());
  OK(fs.Mkdirs("/tree/sub/striped/nested"));
  OK(client.CreateFile("/tree/sub/striped/nested/file", entry, "new"));
  OK(client.ReadFile("/tree/sub/striped/nested/file", value));
  CHECK(value == "new");
  OK(fs.Delete("/tree", true));
}

static void PagingAndStreams(Client& client, hdfs::FileSystem& fs) {
  bool yes;
  const auto rpc = client.GetClientStats().peer_rpcs;
  for (auto cap : {"fs.capability.paths.append", "FS.CAPABILITY.PATHS.TRUNCATE", "fs.capability.lease.recoverable",
                   "fs.capability.virtual.block.locations"}) {
    OK(fs.HasPathCapability("future", cap, yes));
    CHECK(yes);
  }
  OK(fs.HasPathCapability("future", "fs.capability.paths.acls", yes));
  CHECK(!yes && client.GetClientStats().peer_rpcs == rpc);
  CHECK(fs.HasPathCapability("future", "", yes).code == KYTESTORE_INVALID_ARGUMENT);
  hdfs::OutputStream writer;
  CHECK(fs.CreateNonRecursive("pages/sub/data", true, writer).code == KYTESTORE_NOT_FOUND);
  OK(fs.Create("pages/sub/data", writer));
  CHECK(writer.HasCapability("hsync") && writer.HasCapability("hflush") && !writer.HasCapability("abort"));
  std::string data(2 * kMaxRangeBytes + 19, 'A'), result;
  data[kMaxRangeBytes] = 'B';
  data.back() = 'C';
  size_t bytes;
  OK(writer.Write(data, bytes));
  CHECK(bytes == data.size());
  OK(writer.Close());
  CHECK(writer.Write("!", bytes).code == KYTESTORE_CLOSED && bytes == 0);
  hdfs::InputStream reader;
  OK(fs.Open("pages/sub/data", reader));
  CHECK(reader.HasCapability("in:readvectored") && !reader.HasCapability("hsync"));
  OK(reader.Read(1, data.size() + 10, result));
  CHECK(result == data.substr(1));
  uint64_t pos;
  OK(reader.GetPos(pos));
  CHECK(!pos);
  OK(reader.Read(data.size() + 1, result));
  CHECK(result == data);
  OK(reader.Seek(data.size()));
  OK(reader.Read(UINT32_MAX, result));
  CHECK(result.empty());
  OK(reader.Close());
  OK(fs.CreateNewFile("pages/items/one", yes));
  CHECK(yes);
  OK(fs.CreateNewFile("pages/items/one", yes));
  CHECK(!yes);
  OK(fs.CreateNewFile("pages/items/two"));
  CHECK(fs.Rename("pages/items/one", "pages/items/two", RenameMode::kNoReplace).code == KYTESTORE_ALREADY_EXISTS);
  hdfs::StatusIterator it;
  std::optional<hdfs::LocatedFileStatus> row;
  CHECK(it.Next(row).code == KYTESTORE_CLOSED);
  CHECK(fs.ListStatusIterator("pages", it, 0).code == KYTESTORE_INVALID_ARGUMENT);
  auto only = [](std::string_view name) { return name.ends_with("/one"); };
  OK(fs.ListStatusIterator("pages/items", it, 1, only));
  std::optional<hdfs::FileStatus> item;
  OK(it.Next(item));
  CHECK(item && only(item->path));
  OK(it.Next(item));
  CHECK(!item);
  OK(fs.ListFiles("pages", true, it, 1));
  size_t count = 0, filled = 0;
  while (true) {
    OK(it.Next(row));
    if (!row) break;
    ++count;
    CHECK(!row->status.directory);
    BlockList blocks;
    const auto before = client.GetClientStats().peer_rpcs;
    OK(fs.GetFileBlockLocations(row->status, 0, UINT64_MAX, blocks));
    CHECK(before == client.GetClientStats().peer_rpcs && blocks.count == row->blocks.count);
    if (blocks.count) {
      ++filled;
      CHECK(blocks.At(0)->length == data.size());
    }
  }
  CHECK(count == 3 && filled == 1);
  OK(it.Next(row));
  CHECK(!row);
  OK(fs.ListStatusIterator("pages/sub/data", it));
  OK(it.Next(row));
  CHECK(row && row->status.length == data.size());
  OK(it.Next(row));
  CHECK(!row);
  const std::string_view paths[]{"pages/items", "pages/sub"};
  count = 0;
  auto visit = [&](const auto&) {
    ++count;
    return Status{};
  };
  OK(fs.ListStatus(paths, only, visit));
  OK(fs.GlobStatus("pages/*/*", only, visit));
  OK(fs.ListLocatedStatus("pages/items", only, visit));
  CHECK(count == 3);
  CHECK(fs.GlobStatus("pages/missing", only, visit).code == KYTESTORE_NOT_FOUND);
  OK(fs.GlobStatus("pages/missing*", only, visit));
  CHECK(count == 3);
  OK(fs.Delete("pages", true));
}

static void PathAndJobContracts(Client& client, hdfs::FileSystem& fs, const std::string& uri) {
  hdfs::FileSystem raw(client, hdfs::PathFormat::kAbsolute);
  std::string path;
  auto rpc = client.GetClientStats().peer_rpcs;
  OK(fs.GetScheme(path));
  CHECK(path == "neofs");
  OK(fs.GetHomeDirectory(path));
  CHECK(path == uri + "/");
  OK(raw.GetHomeDirectory(path));
  CHECK(path == "/" && client.GetClientStats().peer_rpcs == rpc);
  OK(fs.Mkdir("/"));
  CHECK(fs.Mkdir("/job/child").code == KYTESTORE_NOT_FOUND);
  OK(fs.Mkdir("/job"));
  OK(fs.Mkdir(uri + "/job"));
  OK(fs.SetWorkingDirectory("/job"));
  OK(fs.GetHomeDirectory(path));
  CHECK(path == uri + "/");
  OK(raw.GetWorkingDirectory(path));
  CHECK(path == "/job");
  const std::string name = "part #?%";
  const auto encoded = uri + "/job/part%20%23%3F%25";
  hdfs::OutputStream out;
  OK(fs.Create(name, out));
  OK(out.Write("data"));
  OK(out.Close());
  CHECK(out.Flush().code == KYTESTORE_CLOSED);
  CHECK(fs.Mkdir(name).code == KYTESTORE_ALREADY_EXISTS);
  OK(fs.ResolvePath(name, path));
  CHECK(path == encoded);
  OK(raw.ResolvePath(encoded, path));
  CHECK(path == "/job/" + name);
  hdfs::FileStatus info;
  OK(fs.GetFileStatus(encoded, info));
  CHECK(info.path == encoded && info.length == 4);
  for (auto bad : {"neofs://elsewhere/job", "hdfs://elsewhere/job"}) {
    CHECK(fs.GetFileStatus(bad, info).code == KYTESTORE_INVALID_ARGUMENT && info.path == encoded);
  }
  for (auto tail : {"%00", "%2F", "%Z1", "%", "x?query", "#fragment"}) {
    CHECK(fs.ResolvePath(uri + "/job/" + tail, path).code == KYTESTORE_INVALID_ARGUMENT);
  }
  int seen = 0;
  auto filter = [&](std::string_view p) { return p == encoded; };
  auto visit = [&](const hdfs::FileStatus& row) {
    CHECK(row.path == encoded);
    ++seen;
    return Status{};
  };
  OK(fs.ListStatus(".", filter, visit));
  OK(fs.GlobStatus("part*", filter, visit));
  OK(fs.ListLocatedStatus(".", filter, [&](const auto& row) { return visit(row.status); }));
  CHECK(seen == 3);
  hdfs::StatusIterator it;
  std::optional<hdfs::FileStatus> item;
  OK(fs.ListStatusIterator(".", it, 1, filter));
  OK(it.Next(item));
  CHECK(item && item->path == encoded);
  OK(raw.ListFiles(".", true, it, 1));
  OK(it.Next(item));
  CHECK(item && item->path == "/job/" + name);

  uint64_t bytes;
  OK(client.Link(encoded, "alias"));
  OK(fs.GetUsed(".", bytes));
  CHECK(bytes == 8);
  OK(fs.GetUsed(encoded, bytes));
  CHECK(bytes == 4);
  CHECK(fs.GetUsed("missing", bytes).code == KYTESTORE_NOT_FOUND && bytes == 4);
  uint64_t root_bytes;
  OK(fs.GetUsed(root_bytes));
  hdfs::FsStatus sampled;
  OK(fs.GetStatus(sampled));
  CHECK(root_bytes == sampled.used);
  OK(fs.GetUsed("/", bytes));
  CHECK(bytes >= 8);
  bool changed = true;
  OK(fs.Rename("missing", "out", changed));
  CHECK(!changed);
  OK(fs.Rename(name, "alias", changed));
  CHECK(!changed);
  CHECK(fs.Delete(".", false, changed).code == KYTESTORE_BUSY && !changed);
  CHECK(fs.Delete("/", true, changed).code == KYTESTORE_INVALID_ARGUMENT && !changed);
  CHECK(fs.Rename("neofs://elsewhere/job", "x", changed).code == KYTESTORE_INVALID_ARGUMENT && !changed);
  hdfs::InputStream stream;
  OK(fs.Open(encoded, stream));
  OK(fs.Mkdir("committed"));
  OK(fs.Rename(encoded, "committed", changed));
  CHECK(changed);
  OK(fs.Delete("alias", false, changed));
  CHECK(changed);
  OK(fs.Delete("alias", false, changed));
  CHECK(!changed);
  OK(fs.Delete("committed/" + name, true, changed));
  CHECK(changed);
  OK(fs.CreateNewFile(name));
  OK(stream.GetVisibleLength(bytes));
  CHECK(bytes == 4);
  OK(stream.Close());
  CHECK(stream.GetVisibleLength(bytes).code == KYTESTORE_CLOSED && bytes == 4);
  OK(fs.GetUsed(".", bytes));
  CHECK(bytes == 0);
  OK(fs.SetWorkingDirectory("/"));
  OK(fs.Delete("/job", true, changed));
  CHECK(changed);
  OK(fs.Delete("/job", true, changed));
  CHECK(!changed);
  OK(fs.Delete("/job/committed", true, changed));
  CHECK(!changed);
  CHECK(fs.Delete("/job", true).code == KYTESTORE_NOT_FOUND);
}

static void NativeStreams(Client& client, hdfs::FileSystem& fs, const std::string& uri) {
  constexpr std::string_view name = "shared/deep/data";
  std::string data(4 * kMaxRangeBytes + 17, '\0');
  for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i ^ (i >> 11));
  const auto view = std::string_view(data);
  const auto before = client.GetClientStats();
  FileStream writer;
  OK(writer.Create(client, name));
  CHECK(writer.Append(client, name).code == KYTESTORE_INVALID_ARGUMENT);
  OK(writer.WriteBuffered(view.substr(0, 10)));
  uint64_t pos = 0;
  OK(writer.GetPos(pos));
  CHECK(pos == 10 && client.GetClientStats().direct_appends == before.direct_appends);
  size_t confirmed = 0;
  OK(writer.Write(view.substr(10, 9), confirmed));
  CHECK(confirmed == 9);
  OK(writer.Sync());
  OK(writer.Close());
  OK(writer.Close());
  CHECK(writer.WriteBuffered("bad").code == KYTESTORE_CLOSED);

  hdfs::OutputStream append;
  OK(fs.Append(name, append));
  for (size_t i = 19; i < data.size(); i += 4093) OK(append.WriteBuffered(view.substr(i, 4093)));
  OK(append.GetPos(pos));
  CHECK(pos == data.size());
  OK(append.HSync());
  OK(append.Close());
  const auto appends = client.GetClientStats().direct_appends - before.direct_appends;
  CHECK(appends > 0 && appends < 24);

  FileStream reader;
  OK(reader.Open(client, name));
  const auto reads = client.GetClientStats().data_blob_reads;
  std::string result;
  for (size_t i = 0; i < data.size(); i += kMaxFileBytes) {
    OK(reader.Read(kMaxFileBytes, result));
    CHECK(result == view.substr(i, kMaxFileBytes));
  }
  OK(reader.GetPos(pos));
  CHECK(pos == data.size());
  const auto calls = client.GetClientStats().data_blob_reads - reads;
  CHECK(calls > 0 && calls < 64);
  std::fprintf(stderr, "NeoFS C++ stream bytes=%zu appends=%lu blob_reads=%lu\n", data.size(), appends, calls);
  OK(reader.Seek(7));
  OK(reader.Read(3, result));
  CHECK(result == view.substr(7, 3));
  OK(reader.Read(900, 17, result));
  CHECK(result == view.substr(900, 17));
  CHECK(reader.Seek(data.size() + 4).code == KYTESTORE_READ_PAST_END);
  OK(reader.GetPos(pos));
  CHECK(pos == 10);
  OK(reader.Skip(100, pos));
  CHECK(pos == 100);
  OK(reader.Available(pos));
  CHECK(pos == data.size() - 110);
  FileStream moved(std::move(reader));
  CHECK(!reader.IsOpen());
  OK(moved.Read(4100, result));
  CHECK(result == view.substr(110, 4100));
  OK(moved.Skip(70000, pos));
  CHECK(pos == 70000);
  OK(moved.Read(100, result));
  CHECK(result == view.substr(74210, 100));
  OK(moved.Close());

  std::vector<std::string> paths(281, std::string(name));
  paths[3] = "/";
  paths[7] = "shared/deep";
  paths[8] = uri + "/adapters-hdfs/shared/deep/./data";
  std::vector<PathInfo> rows;
  const auto rpcs = client.GetClientStats().peer_rpcs;
  OK(client.StatPaths(paths, rows));
  CHECK(client.GetClientStats().peer_rpcs - rpcs < 20);
  CHECK(rows.size() == paths.size() && rows[3].path == "/" && rows[3].file.directory && rows[7].file.directory);
  CHECK(rows[8].path == rows.front().path && rows.back().file.size == data.size());
  std::vector<hdfs::FileStatus> statuses;
  OK(fs.GetFileStatuses(paths, statuses));
  CHECK(statuses.size() == paths.size() && statuses[3].path == uri + "/" && statuses[8].path == uri + rows[8].path);
  paths[8] = "shared/missing";
  CHECK(client.StatPaths(paths, rows).code == KYTESTORE_NOT_FOUND && rows[8].file.size == data.size());

  OK(writer.Append(client, name));
  OK(writer.WriteBuffered("unsubmitted"));
  bool recovered = false;
  OK(fs.RecoverLease(name, recovered));
  CHECK(recovered);
  OK(fs.Append(name, append));
  CHECK(writer.Flush().code == KYTESTORE_CLOSED);
  CHECK(writer.WriteBuffered("stale").code == KYTESTORE_CLOSED);
  CHECK(writer.Close().code == KYTESTORE_CLOSED);
  OK(append.WriteBuffered("!"));
  OK(append.Close());
  OK(reader.Open(client, name));
  OK(reader.Read(data.size(), 64, result));
  CHECK(result == "!");
  OK(reader.Close());
  OK(fs.Delete("shared", true));
}

static void Mixed(const char* endpoint) {
  Client native;
  Options options;
  options.coordinator_endpoints = endpoint;
  options.resources = {2, 128ull << 20};
  options.cache_extents = false;  // Check the exact RPC split independently of background reader-token timing.
  OK(native.Open(options));
  hdfs::FileSystem fs(native);
  std::string uri, path, name;
  OK(fs.GetUri(uri));
  PathAndJobContracts(native, fs, uri);
  const auto initial = native.GetClientStats().peer_rpcs;
  OK(fs.SetWorkingDirectory("/adapters-hdfs"));
  OK(native.GetWorkingDirectory(path));
  CHECK(path == "/adapters-hdfs");
  OK(fs.MakeQualified("./x", name));
  OK(native.ResolvePath(name, path));
  CHECK(name == uri + "/adapters-hdfs/x" && path == "/adapters-hdfs/x");
  CHECK(fs.ResolvePath("neofs://other/fs", path).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(native.GetClientStats().peer_rpcs == initial);
  CHECK(fs.ResolvePath(name, path).code == KYTESTORE_NOT_FOUND);
  PagingAndStreams(native, fs);
  NativeStreams(native, fs, uri);
  OK(fs.Mkdirs("sub"));
  Streams(native, fs);
  Directories(native, fs);
  LeaseRecovery(native, fs);
  CrossOwner(native, fs);
  OK(native.SetWorkingDirectory("/adapters-hdfs/sub"));
  OK(fs.GetWorkingDirectory(path));
  CHECK(path == uri + "/adapters-hdfs/sub");

  hdfs::OutputStream output{};
  CHECK(fs.CreateNonRecursive("missing/child", output).code == KYTESTORE_NOT_FOUND);
  OK(fs.Create(name, output));
  OK(fs.ResolvePath(name, path));
  CHECK(path == name);
  const auto before = native.GetClientStats().peer_rpcs;
  CHECK(fs.Create("ignored", output).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(native.GetClientStats().peer_rpcs == before);
  hdfs::OutputStream other;
  CHECK(fs.Create(name, false, other).code == KYTESTORE_ALREADY_EXISTS);
  CHECK(fs.Create(name, other).code == KYTESTORE_BUSY);
  CHECK(fs.Create(name, true, other).code == KYTESTORE_BUSY);
  CHECK(fs.Append(name, other).code == KYTESTORE_BUSY);
  CHECK(native.WriteFile(name, "blocked").code == KYTESTORE_BUSY);
  auto moved = std::move(output);
  CHECK(output.Write("bad").code == KYTESTORE_CLOSED);
  CHECK(output.Flush().code == KYTESTORE_CLOSED);
  OK(moved.Write(std::string_view("a\0b", 3)));
  OK(moved.HFlush());
  std::string bytes;
  OK(native.ReadFile(name, bytes));
  CHECK(bytes == std::string("a\0b", 3));
  OK(moved.Write("cd"));
  OK(moved.HSync());
  uint64_t pos;
  OK(moved.GetPos(pos));
  CHECK(pos == 5);
  OK(moved.Close());
  OK(moved.Close());
  CHECK(moved.Write("X").code == KYTESTORE_CLOSED);
  OK(fs.SetTimes(name, 57));
  CHECK(fs.SetTimes(name, 54, 0).code == KYTESTORE_UNSUPPORTED);
  FileInfo native_info;
  OK(native.Stat(name, native_info));
  hdfs::FileStatus status;
  OK(fs.GetFileStatus("../x", status));
  CHECK(status.path == name && !status.directory && status.length == 5 && status.modification_time_ms == 57 &&
        native_info.modification_time_ms == 57 && status.access_time_ms == -1 &&
        status.block_size == fs.GetDefaultBlockSize() && status.replication == fs.GetDefaultReplication());

  hdfs::InputStream input{};
  OK(fs.Open(name, input));
  CHECK(fs.Open("absent", input).code == KYTESTORE_INVALID_ARGUMENT);
  OK(input.Read(1, bytes));
  CHECK(bytes == "a");
  OK(input.Read(3, 10, bytes));
  CHECK(bytes == "cd");
  CHECK(input.ReadFully(3, 3, bytes).code == KYTESTORE_READ_PAST_END && bytes == "cd");
  CHECK(input.Seek(-1).code == KYTESTORE_INVALID_ARGUMENT);
  OK(input.GetPos(pos));
  CHECK(pos == 1);
  auto reader = std::move(input);
  CHECK(input.Read(1, bytes).code == KYTESTORE_CLOSED);
  OK(native.Rename(name, "moved"));
  bool found = true;
  OK(fs.Exists(name, found));
  CHECK(!found);
  OK(native.PWrite("moved", 3, "XY"));
  OK(reader.Seek(3));
  OK(reader.Read(20, bytes));
  CHECK(bytes == "XY");
  OK(reader.Read(1, bytes));
  CHECK(bytes.empty());
  // Native creates, a multi-RPC exact read and a paged HDFS enumeration.
  std::vector<FileSource> entries;
  for (unsigned i = 0; i < 135; ++i) entries.push_back({"item-" + std::to_string(i), 0, {}});
  std::vector<BatchResult> rows;
  OK(native.IngestFiles(".", entries, rows));
  for (const auto& row : rows) OK(row.status);
  std::string full(kMaxRangeBytes + 17, 'r');
  full.back() = '!';
  OK(native.PWrite("item-0", 0, std::string_view(full).substr(0, kMaxRangeBytes)));
  OK(native.PWrite("item-0", kMaxRangeBytes, std::string_view(full).substr(kMaxRangeBytes)));
  OK(fs.Open("item-0", input));
  OK(input.ReadFully(0, full.size(), bytes));
  CHECK(bytes == full);
  const ReadRange whole[]{{0, static_cast<uint32_t>(full.size())}};
  std::vector<std::string> values;
  OK(input.ReadVectored(whole, values));
  CHECK(values.size() == 1 && values.front() == full);
  // Span several RPCs. A short read in the last group must discard even the
  // fully received earlier groups without moving the descriptor.
  const auto limit = native.GetClientStats().settings.max_reads_per_rpc;
  std::vector<ReadRange> sparse;
  for (uint32_t i = 0; i < 2 * limit; ++i) sparse.push_back({2 * i, 1});
  sparse.push_back({full.size() - 1, 1});
  const auto prior = native.GetClientStats().peer_rpcs;
  OK(input.ReadVectored(sparse, values));
  CHECK(values.size() == sparse.size() && values.front() == "r" && values.back() == "!");
  CHECK(native.GetClientStats().peer_rpcs == prior + 3);
  sparse.back().length = 2;
  CHECK(input.ReadVectored(sparse, values).code == KYTESTORE_READ_PAST_END);
  CHECK(values.size() == sparse.size() && values.back() == "!");
  CHECK(input.ReadFully(1, full.size(), bytes).code == KYTESTORE_READ_PAST_END && bytes == full);
  OK(input.GetPos(pos));
  CHECK(pos == 0);
  OK(input.Close());
  size_t count = 0;
  auto start = native.GetClientStats().peer_rpcs;
  OK(native.ListFiles("..", true, [](auto, const auto&) { return Status{}; }));
  auto delta = native.GetClientStats().peer_rpcs - start;
  start = native.GetClientStats().peer_rpcs;
  OK(fs.ListFiles("..", true, [&](const hdfs::FileStatus& entry) {
    CHECK(!entry.directory && entry.path.starts_with(uri + "/adapters-hdfs/sub/"));
    ++count;
    return Status{};
  }));
  CHECK(count == 136 && delta > 0 && native.GetClientStats().peer_rpcs - start == delta);
  count = 0;
  OK(fs.ListStatus("..", [&](const auto& entry) {
    CHECK(entry.directory && entry.path == uri + "/adapters-hdfs/sub" && !entry.block_size && !entry.replication);
    ++count;
    return Status{};
  }));
  CHECK(count == 1);
  CHECK(fs.ListStatus(".", [](const auto&) { return Status{KYTESTORE_CANCELLED, {}}; }).code == KYTESTORE_CANCELLED);
  auto before_list = native.GetClientStats().peer_rpcs;
  OK(fs.ListStatus(".", [](const auto&) { return Status{}; }));
  auto listing_rpcs = native.GetClientStats().peer_rpcs - before_list;
  before_list = native.GetClientStats().peer_rpcs;
  count = 0;
  OK(fs.ListLocatedStatus(".", [&](const hdfs::LocatedFileStatus& row) {
    ++count;
    CHECK(row.blocks.count == (row.status.length ? 1u : 0u));
    if (row.status.length) CHECK(row.blocks.At(0)->length == row.status.length);
    return Status{};
  }));
  CHECK(count == 136 && native.GetClientStats().peer_rpcs - before_list == listing_rpcs);
  BlockList blocks;
  OK(fs.GetFileBlockLocations("item-0", 1, 2, blocks));
  CHECK(blocks.count == 1 && blocks.At(0)->length == full.size());
  ContentSummary totals;
  OK(fs.GetContentSummary("..", totals));
  CHECK(totals.file_count == 136 && totals.length == full.size() + 5 && totals.directory_count == 2);
  hdfs::FsStatus usage;
  OK(fs.GetStatus(usage));
  CHECK(usage.used && !usage.capacity && !usage.remaining);

  // Open reads follow the inode across unlink. Reusing the name must
  // never change the lease held by the original reader.
  OK(native.Unlink("moved"));
  OK(native.CreateFile("moved", native_info, "new"));
  OK(reader.ReadFully(3, 2, bytes));
  CHECK(bytes == "XY");
  OK(reader.Close());
  OK(fs.Open("moved", reader));
  OK(reader.Read(8, bytes));
  CHECK(bytes == "new");
  OK(reader.Close());
  OK(native.Unlink("moved"));
  OK(native.SetWorkingDirectory("/"));
  auto removal = native.GetClientStats().peer_rpcs;
  OK(fs.Delete("/adapters-hdfs/sub", true));
  CHECK(native.GetClientStats().peer_rpcs - removal < 20);
  OK(native.Rmdir("/adapters-hdfs"));
}
}  // namespace neofs::test

int main(int argc, char** argv) {
  neofs::test::Closed();
  if (argc == 2) neofs::test::Mixed(argv[1]);
}
