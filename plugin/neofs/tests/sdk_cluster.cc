// Installed-interface coverage. Run on four real owners after warming the peer routes.
#include "check.h"

namespace neofs::test {
static std::string Placed(Sdk& sdk, DirectoryRef parent, std::string prefix, uint16_t owner) {
  for (size_t i = 0;; ++i) {
    auto name = prefix + std::to_string(i);
    uint16_t shard;
    OK(sdk.ShardFor(parent, name, shard));
    if (shard == owner) return name;
  }
}

static void AsyncPaths(Sdk& sdk, DirectoryHandle images) {
  auto attempts = sdk.GetClientStats().peer_rpcs;
  auto native = sdk.GetClientStats().async_peer_rpcs;
  CHECK(sdk.ReadFileAsync("/a//b").get().status.code == KYTESTORE_INVALID_ARGUMENT);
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

static void Paths(Sdk& a, Sdk& b) {
  auto attempts = [&] { return a.GetClientStats().peer_rpcs; };
  FileInfo info;
  DirectoryHandle root, images;
  const auto initial = attempts();
  OK(a.Stat("/", info));
  CHECK(info.name == "/" && info.directory && info.IsStriped());
  OK(a.OpenDir("/", root));
  CHECK(a.Stat(DirectoryHandle{}, "file", info).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.OpenDir("//train", images).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.Stat("/invalid/../file", info).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(a.Rename("/valid/from", "/invalid//to").code == KYTESTORE_INVALID_ARGUMENT);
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

// Three destination shards hold names for files still owned by one other shard.
// Drop that owner, verify an unaffected neighbor, then reopen after all four restart.
static void Foreign(Sdk& sdk, std::string_view mode, uint16_t home) {
  const bool prepare = mode == "prepare";
  const bool offline = mode == "offline";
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
  neofs::Options options;
  options.resources = {4, 128ull << 20};
  options.coordinator_endpoints = argv[1];
  options.shard_count = 4;
  neofs::Sdk a;
  options.async_read_depth = 256;
  OK(a.Open(options));
  auto settings = a.GetClientStats().settings;
  CHECK(settings.resources.cpu_cores && settings.resources.cpu_cores <= 4 &&
        settings.resources.memory_bytes == (128ull << 20));
  CHECK(settings.max_reads_per_rpc == 128 && settings.async_read_depth == 256);
  for (unsigned i = 0; i < 4; ++i) {
    if (i == home && mode == "offline") continue;
    neofs::Stats stats;
    OK(a.GetStats(i, stats));
  }
  if (mode == "prepare") {
    std::vector<std::future<neofs::ReadResult>> pending;
    neofs::Entry file;
    OK(a.CreateFile("/drain-read", file, "data"));
    {
      neofs::Sdk b;
      OK(b.Open(options));
      neofs::test::Paths(a, b);
      for (unsigned i = 0; i < 128; ++i) pending.push_back(b.ReadFileAsync("/drain-read"));
    }
    for (auto& f : pending) {
      CHECK(f.wait_for(std::chrono::seconds(0)) == std::future_status::ready);
      CHECK(f.get().data == "data");
    }
    OK(a.Unlink("/drain-read"));
  }
  neofs::test::Foreign(a, mode, home);
}
