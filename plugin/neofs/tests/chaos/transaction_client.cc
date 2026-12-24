// Fresh SDK processes for both the mutating request and the read-only
// oracle. No mutation is retried after a lost receipt.
#include <chrono>
#include <cstdlib>
#include <string>

#include "../check.h"

namespace neofs::test {
namespace {
std::string Path(Client& client, uint16_t shard, std::string stem) {
  for (unsigned i = 0; i < 4096; ++i) {
    auto name = stem + std::to_string(i);
    uint16_t actual;
    OK(client.ShardFor("/", name, actual));
    if (actual == shard) return "/" + name;
  }
  std::abort();
}

struct Scenario {
  static std::string Content(std::string identity, char fill) {
    // Detect a wrong extent even when every source has the same size.
    identity.resize(4096, fill);
    return identity;
  }
  Client& c;                                       // Fresh instance for each mutation or observation.
  std::string op;                                  // Operation under test.
  std::string src;                                 // Original binding and stable test-case identifier.
  std::string dst;                                 // Destination or alias.
  std::string keep;                                // Surviving hard link or destination parent.
  const std::string bytes = Content(src, 'x');     // Payload retained after success.
  const std::string previous = Content(src, 'y');  // Independent victim payload.

  void Seed() {
    Entry first, old, child;
    if (op == "directory" || op == "rmdir") {
      OK(c.Mkdir(src, first, op == "rmdir" ? DirectoryLayout::kStriped : DirectoryLayout::kLocal));
      if (op == "directory") {
        Entry parent;
        OK(c.Mkdir(keep, parent, DirectoryLayout::kLocal));
        OK(c.CreateFile(src + "/child", child, bytes));
      }
    } else {
      OK(c.CreateFile(src, first, bytes));
      if (op == "replace") {
        OK(c.CreateFile(dst, old, previous));
        OK(c.Link(dst, keep));
      }
      if (op == "unlink") OK(c.Link(src, dst));
    }
    std::printf(R"({"event":"seed","inode":%lu,"victim":%lu,"child":%lu})"
                "\n",
                first.inode, old.inode, child.inode);
  }
  Status Execute() {
    if (op == "link") return c.Link(src, dst);
    if (op == "unlink") return c.Unlink(dst);
    if (op == "replace") return c.Rename(src, dst, RenameMode::kReplace);
    if (op == "rmdir") return c.Rmdir(src);
    if (op == "read") {
      std::string data;
      auto s = c.ReadFile(src, data);
      if (s.ok()) CHECK(data == bytes);
      return s;
    }
    if (op == "write") return c.WriteFile(src, previous);
    CHECK(op == "rename" || op == "directory");
    return c.Rename(src, dst);
  }
  // Check the removed name first. Once that lookup reports NOT_FOUND,
  // a later stat of the surviving alias must not expose the old count.
  void Observe() {
    FileInfo name, home;
    auto removed = c.Stat(dst, name);
    auto surviving = c.Stat(src, home);
    std::printf(R"({"event":"observed","name":"%s","home":"%s","inode":%lu,"nlink":%u})"
                "\n",
                kytestore_status_label(removed.code), kytestore_status_label(surviving.code), home.inode, home.nlink);
  }
  void Verify(bool committed, Inode inode, Inode victim, Inode child) {
    // A transient result can delay verification. A wrong name, inode,
    // value or link count fails the test immediately, even during recovery.
    auto transient = [](const Status& s) {
      if (s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_BUSY || s.code == KYTESTORE_IO_TIMEOUT) std::exit(75);
    };
    auto check = [&](const std::string& path, Inode id, unsigned links, const std::string& value) {
      FileInfo info;
      auto s = c.Stat(path, info);
      transient(s);
      if (!id) {
        CHECK(s.code == KYTESTORE_NOT_FOUND);
        return;
      }
      OK(s);
      if (info.inode != id || info.nlink != links || info.directory != (links == 0))
        std::fprintf(stderr, "mismatch %s inode=%lu expected=%lu links=%u expected=%u directory=%d\n", path.c_str(),
                     info.inode, id, info.nlink, links, info.directory);
      CHECK(info.inode == id && info.nlink == links && info.directory == (links == 0));
      if (!links) return;
      std::string data;
      s = c.ReadFile(path, data);
      transient(s);
      OK(s);
      CHECK(data == value && info.size == value.size());
    };
    if (op == "directory" || op == "rmdir") {
      check(src, committed ? 0 : inode, 0, {});
      if (op == "directory") {
        check(dst, committed ? inode : 0, 0, {});
        check((committed ? dst : src) + "/child", child, 1, bytes);
      }
    } else if (op == "link" || op == "unlink") {
      bool linked = (op == "link") == committed;
      check(src, inode, linked ? 2 : 1, bytes);
      check(dst, linked ? inode : 0, 2, bytes);
    } else if (op == "read" || op == "write") {
      check(src, inode, 1, op == "write" && committed ? previous : bytes);
    } else {
      check(src, committed ? 0 : inode, 1, bytes);
      check(dst, committed ? inode : victim, committed ? 1 : 2, committed ? bytes : previous);
      if (op == "replace") check(keep, victim, committed ? 1 : 2, previous);
    }
    std::puts(R"({"event":"verified"})");
  }
};
void Run(int argc, char** argv) {
  CHECK(argc == 7 || argc == 10);
  Options options;
  options.resources = {2, 256ull << 20};
  options.coordinator_endpoints = argv[1];
  Client c;
  OK(c.Open(options));
  std::string action = argv[2], op = argv[3], tag = argv[4];
  uint16_t a = std::stoul(argv[5]), b = std::stoul(argv[6]);
  Scenario t{c, op, Path(c, a, tag + "-src"), Path(c, b, tag + "-dst"), Path(c, b, tag + "-keep")};
  if (op == "directory") t.dst = t.keep + "/moved";
  if (action == "observe")
    t.Observe();
  else if (action == "seed")
    t.Seed();
  else if (action == "issue" || action == "ack") {
    const auto start = std::chrono::steady_clock::now();
    auto s = t.Execute();
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count();
    std::printf(R"({"event":"result","status":"%s","cause":"%s","us":%lld})"
                "\n",
                kytestore_status_label(s.code), kytestore_status_label(s.cause_code), static_cast<long long>(us));
    // Let the harness kill all owners immediately after a successful
    // response. No SDK close, destructor or retry may complete the edit.
    if (action == "ack") {
      CHECK(std::fflush(stdout) == 0);
      std::_Exit(0);
    }
  } else {
    CHECK(argc == 10 && (action == "committed" || action == "aborted"));
    t.Verify(action == "committed", std::stoull(argv[7]), std::stoull(argv[8]), std::stoull(argv[9]));
  }
}
}  // namespace
}  // namespace neofs::test
int main(int argc, char** argv) { neofs::test::Run(argc, argv); }
