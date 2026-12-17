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
  CHECK(fs.Open("/absent", input).code == KYTESTORE_CLOSED);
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

static void Mixed(const char* endpoint) {
  Client native;
  Options options;
  options.coordinator_endpoints = endpoint;
  options.resources = {2, 128ull << 20};
  OK(native.Open(options));
  const auto initial = native.GetClientStats().peer_rpcs;
  hdfs::FileSystem fs(native);
  std::string uri, path, name;
  OK(fs.GetUri(uri));
  OK(fs.SetWorkingDirectory("/adapters-hdfs"));
  OK(native.GetWorkingDirectory(path));
  CHECK(path == "/adapters-hdfs");
  OK(fs.MakeQualified("./x", name));
  OK(fs.ResolvePath(name, path));
  CHECK(name == uri + "/adapters-hdfs/x" && path == "/adapters-hdfs/x");
  CHECK(fs.ResolvePath("neofs://other/fs", path).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(native.GetClientStats().peer_rpcs == initial);
  OK(fs.Mkdirs("sub"));
  OK(native.SetWorkingDirectory("/adapters-hdfs/sub"));
  OK(fs.GetWorkingDirectory(path));
  CHECK(path == "/adapters-hdfs/sub");

  hdfs::OutputStream output{};
  CHECK(fs.Create("missing/child", output).code == KYTESTORE_NOT_FOUND);
  OK(fs.Create(name, output));
  const auto before = native.GetClientStats().peer_rpcs;
  CHECK(fs.Create("ignored", output).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(native.GetClientStats().peer_rpcs == before);
  hdfs::OutputStream other;
  CHECK(fs.Create(name, other).code == KYTESTORE_ALREADY_EXISTS);
  auto moved = std::move(output);
  CHECK(output.Write("bad").code == KYTESTORE_CLOSED);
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
  CHECK(status.path == "/adapters-hdfs/x" && !status.directory && status.length == 5 &&
        status.modification_time_ms == 57 && native_info.modification_time_ms == 57 && status.access_time_ms == -1 &&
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
    CHECK(!entry.directory && entry.path.starts_with("/adapters-hdfs/sub/"));
    ++count;
    return Status{};
  }));
  CHECK(count == 136 && delta > 0 && native.GetClientStats().peer_rpcs - start == delta);
  count = 0;
  OK(fs.ListStatus("..", [&](const auto& entry) {
    CHECK(entry.directory && entry.path == "/adapters-hdfs/sub" && !entry.block_size && !entry.replication);
    ++count;
    return Status{};
  }));
  CHECK(count == 1);
  CHECK(fs.ListStatus(".", [](const auto&) { return Status{KYTESTORE_CANCELLED, {}}; }).code == KYTESTORE_CANCELLED);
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
  for (size_t first = 0; first < entries.size();) {
    std::vector<std::string> names;
    while (first < entries.size() && names.size() < kMaxBatch) names.push_back(entries[first++].name);
    OK(native.UnlinkMany(".", names, rows));
    for (const auto& row : rows) OK(row.status);
  }
  OK(native.SetWorkingDirectory("/"));
  OK(native.Rmdir("/adapters-hdfs/sub"));
  OK(native.Rmdir("/adapters-hdfs"));
}
}  // namespace neofs::test

int main(int argc, char** argv) {
  neofs::test::Closed();
  if (argc == 2) neofs::test::Mixed(argv[1]);
}
