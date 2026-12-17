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
  OK(a.ReadFiles(images, {"a", "b"}, results));
  CHECK(attempts() == before + 12 && results[0].data == "test" && results[1].data == "bb");
  OK(a.Rename("/sdk/images/a", "/sdk/images/child/a"));
  CHECK(attempts() == before + 16);
  OK(a.Rename("/sdk/images/child/a", "/sdk/images/a"));
  OK(a.Rmdir("/sdk/images/child"));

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
  options.coordinator_endpoints = argv[1];
  options.shard_count = 4;
  neofs::Sdk a;
  OK(a.Open(options));
  for (unsigned i = 0; i < 4; ++i) {
    if (i == home && mode == "offline") continue;
    neofs::Stats stats;
    OK(a.GetStats(i, stats));
  }
  if (mode == "prepare") {
    neofs::Sdk b;
    OK(b.Open(options));
    neofs::test::Paths(a, b);
  }
  neofs::test::Foreign(a, mode, home);
}
