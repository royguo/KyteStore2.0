#include <fcntl.h>
#include <sys/file.h>

#include <atomic>
#include <future>
#include <latch>
#include <thread>

#include "../check.h"
#include "callbacks.h"
#include "lookup_batch.h"

extern "C" void* __wrap_fuse_req_userdata(fuse_req_t req) { return req; }
static int last_reply = 0;
extern "C" int __wrap_fuse_reply_err(fuse_req_t, int error) {
  CHECK(!last_reply);
  last_reply = error;
  return 0;
}

namespace neofs::mount {
static void Locks() {
  auto ops = Mount::Operations();
  CHECK(ops.flock && ops.setlk && ops.getlk && ops.link && ops.fallocate && ops.symlink && ops.readlink &&
        ops.readdir && ops.readdirplus);
  fuse_conn_info conn{};
  conn.want = FUSE_CAP_WRITEBACK_CACHE | FUSE_CAP_AUTO_INVAL_DATA;
  conn.capable = FUSE_CAP_FLOCK_LOCKS | FUSE_CAP_POSIX_LOCKS;
  sdk::Client client;
  Mount mount(client);
  conn.capable |= FUSE_CAP_READDIRPLUS | FUSE_CAP_READDIRPLUS_AUTO;
  conn.want |= FUSE_CAP_READDIRPLUS | FUSE_CAP_READDIRPLUS_AUTO;
  ops.init(&mount, &conn);
  CHECK(!mount.MetadataTTL() && !(conn.want & (FUSE_CAP_READDIRPLUS | FUSE_CAP_READDIRPLUS_AUTO)));
  CHECK(!(conn.want & (FUSE_CAP_WRITEBACK_CACHE | FUSE_CAP_AUTO_INVAL_DATA)));
  CHECK(!(conn.want & FUSE_CAP_PARALLEL_DIROPS));
  conn.capable |= FUSE_CAP_PARALLEL_DIROPS;
  ops.init(&mount, &conn);
  CHECK((conn.want & FUSE_CAP_PARALLEL_DIROPS) && !(conn.want & FUSE_CAP_READDIRPLUS));
  Mount dataset(client, true);
  conn.want |= FUSE_CAP_READDIRPLUS | FUSE_CAP_READDIRPLUS_AUTO;
  ops.init(&dataset, &conn);
  CHECK(conn.want & FUSE_CAP_PARALLEL_DIROPS);
  CHECK(dataset.MetadataTTL() > 0 && (conn.want & FUSE_CAP_READDIRPLUS) && !(conn.want & FUSE_CAP_READDIRPLUS_AUTO));
  conn.capable = FUSE_CAP_FLOCK_LOCKS | FUSE_CAP_POSIX_LOCKS;
  CHECK((conn.want & conn.capable) == conn.capable && !(conn.want & FUSE_CAP_WRITEBACK_CACHE));
  // Old volumes cannot persist grants. Never allow a local-only fallback.
  auto req = reinterpret_cast<fuse_req_t>(&mount);
  for (auto type : {F_RDLCK, F_WRLCK, F_UNLCK}) {
    struct flock lock {};
    lock.l_type = type;
    ops.getlk(req, 1, nullptr, &lock);
    CHECK(std::exchange(last_reply, 0) == EOPNOTSUPP);
    for (int wait : {0, 1}) {
      ops.setlk(req, 1, nullptr, &lock, wait);
      CHECK(std::exchange(last_reply, 0) == EOPNOTSUPP);
    }
  }
  for (auto op : {LOCK_SH, LOCK_EX, LOCK_EX | LOCK_NB, LOCK_UN}) {
    ops.flock(req, 1, nullptr, op);
    CHECK(std::exchange(last_reply, 0) == EOPNOTSUPP);
  }
}

static void PositiveLookups() {
  using namespace std::chrono_literals;
  sdk::Client client;
  Mount mount(client), strict(client, false, false, 0), shared(client, false, true), frozen(client, true);
  CHECK(!strict.names.Enabled() && !shared.names.Enabled() && !frozen.names.Enabled());
  auto& cache = mount.names;
  CHECK(cache.Seconds() == 1.0);
  const LookupCache::Clock::time_point start{};
  auto attr = Attributes(FileInfo{"a", 65536, false, 4096, 1});
  cache.Remember(21, "a", attr, start);
  CHECK(!cache.Lookup(21, "b", start) && !cache.Lookup(22, "a", start));
  auto hit = cache.Lookup(21, "a", start + 999ms);
  CHECK(hit && LookupCache::Matches(*hit, attr));
  CHECK(!cache.Lookup(21, "a", start + 1s));  // A hit cannot extend the deadline.
  // Linux used the hint just before expiry. OPEN can still compare a
  // fresh grant, without making the name visible to another lookup.
  auto snapshot = cache.SnapshotForOpen(21, "a", attr.st_ino);
  CHECK(snapshot && LookupCache::Matches(*snapshot, attr));
  CHECK(!cache.Lookup(21, "a", start + 1s));
  CHECK(!cache.SnapshotForOpen(21, "b", attr.st_ino));
  CHECK(!cache.SnapshotForOpen(22, "a", attr.st_ino));
  CHECK(!strict.names.SnapshotForOpen(21, "a", attr.st_ino));
  for (int field = 0; field < 9; ++field) {
    auto changed = attr;
    if (field == 0) ++changed.st_ino;
    if (field == 1) ++changed.st_size;
    if (field == 2) ++changed.st_nlink;
    if (field == 3) ++changed.st_mode;
    if (field == 4) ++changed.st_uid;
    if (field == 5) ++changed.st_mtim.tv_nsec;
    if (field == 6) ++changed.st_gid;
    if (field == 7) ++changed.st_ctim.tv_nsec;
    if (field == 8) ++changed.st_atim.tv_nsec;
    CHECK(!LookupCache::Matches(*snapshot, changed));
  }
  cache.Erase(21, "a");
  CHECK(!cache.Lookup(21, "a", start));
  CHECK(!cache.SnapshotForOpen(21, "a", attr.st_ino));
  cache.Remember(21, "a", attr, start);
  cache.Clear();
  CHECK(!cache.Lookup(21, "a", start));
  CHECK(!cache.SnapshotForOpen(21, "a", attr.st_ino));

  // Replacing the name during an in-flight OPEN cannot change what
  // that request compares, or validate the old inode for the next OPEN.
  auto replacement = attr;
  ++replacement.st_ino;
  cache.Remember(21, "a", replacement, start + 2s);
  CHECK(!cache.SnapshotForOpen(21, "a", attr.st_ino));
  CHECK(!LookupCache::Matches(*snapshot, replacement));
  CHECK(LookupCache::Matches(*snapshot, attr));
  // Same slot and inode, different parent. Never validate the old name.
  cache.Remember(21 + 4096, "a", replacement, start + 2s);
  CHECK(!cache.SnapshotForOpen(21, "a", replacement.st_ino));
  CHECK(cache.SnapshotForOpen(21 + 4096, "a", replacement.st_ino).has_value());
  for (auto mode : {S_IFDIR, S_IFLNK, S_IFIFO, S_IFREG}) {
    attr.st_mode = mode;
    attr.st_nlink = mode == S_IFREG ? 2 : 1;
    cache.Remember(21, "a", attr, start);
    CHECK(!cache.Lookup(21, "a", start));
    CHECK(!cache.SnapshotForOpen(21, "a", attr.st_ino));
  }
}

static void PageCache() {
  sdk::Client client;
  Mount mount(client), dataset(client, true);
  for (int flags : {O_RDONLY, O_WRONLY, O_RDWR, O_RDWR | O_CREAT}) {
    fuse_file_info file{};
    file.flags = flags;
    file.direct_io = file.keep_cache = 1;
    mount.ConfigureFile(file);
    CHECK(!file.direct_io && !file.keep_cache && file.flags == flags);
    dataset.ConfigureFile(file);
    CHECK(!file.direct_io && file.keep_cache);
  }
  fuse_file_info file{};
  file.writepage = 1;
  auto request = reinterpret_cast<fuse_req_t>(&mount);
  Mount::Operations().write(request, 1, "x", 1, 0, &file);
  CHECK(std::exchange(last_reply, 0) == EBADF);
  mount.files.try_emplace(file.fh, client);
  Mount::Operations().write(request, 1, "x", 1, 0, &file);
  CHECK(std::exchange(last_reply, 0) == EBADF);
  CHECK(mount.files.at(file.fh).Barrier(0) == EBADF);

  CachedPages pages;
  ReaderProof a{1, 2, 3, 4}, update{1, 2, 3, 6}, restart{1, 2, 5, 6};
  CHECK(!pages.Open(1, a));
  CHECK(!pages.Open(2, a));  // The first kernel task hasn't consumed OPEN.
  pages.Read(1);
  CHECK(!pages.Open(3, a));  // The delayed read cannot validate a newer open.
  pages.Read(3);
  CHECK(pages.Open(4, a));
  CHECK(!pages.Open(5, update));
  pages.Read(5);
  CHECK(pages.Open(6, update));
  CHECK(!pages.Open(7, restart));
  pages.Read(7);
  CHECK(pages.Open(8, restart));
  CHECK(!pages.Open(9, {}));
  pages.Read(9);
  CHECK(!pages.Open(10, {}));
}

static void ReboundLookup() {
  sdk::Client client;
  Mount mount(client);
  const auto req = reinterpret_cast<fuse_req_t>(&mount);
  auto ops = Mount::Operations();
  const FileInfo old{"a", 65536, false, 4096, 1};
  for (auto parent : {1, 2}) {
    auto next = old;
    if (parent == 1) next.name = "b";
    mount.Remember(old, 1, {}, {});
    auto& node = mount.nodes.at(old.inode);
    node.binding = Node::Binding::Cached;  // A hit just handed Linux the former inode.
    auto now = LookupCache::Clock::now();
    mount.names.Remember(1, old.name, Attributes(old), now);
    mount.names.Remember(parent, next.name, Attributes(next), now);
    mount.Remember(next, parent, {}, {});
    mount.Remember(next, parent, {}, {});  // An unrelated lookup cannot clear the barrier.
    CHECK(!mount.names.Lookup(1, old.name, now) && !mount.names.Lookup(parent, next.name, now));
    for (auto flags : {O_RDONLY, O_WRONLY | O_TRUNC}) {
      fuse_file_info fi{};
      fi.flags = flags;
      ops.open(req, old.inode, &fi);
      CHECK(std::exchange(last_reply, 0) == ESTALE);
      CHECK(!fi.fh && !mount.metadata.Pending() && mount.files.empty());
    }
    CHECK(mount.CheckEdit(old.inode) == ESTALE);
    mount.Remember(next, parent, {}, {});  // Fresh resolution after ESTALE.
    CHECK(node.binding == Node::Binding::Fresh && !mount.CheckEdit(old.inode));
    mount.Forget(old.inode, 4);
    CHECK(mount.nodes.empty());
  }
}

static void DirectoryReferences() {
  sdk::Client client;
  Mount mount(client);
  Directory dir;
  FileInfo a{"x", 65536, false, 1, 2}, b = a;
  b.name = "y";
  FileInfo link{"link", 131072, false, 3, 1};
  link.symlink = true;
  CHECK(S_ISLNK(Attributes(link).st_mode));
  CHECK(S_ISREG(Entry(a, mount.MetadataTTL()).attr.st_mode) && Entry(a, mount.MetadataTTL()).entry_timeout == 0);
  mount.Remember(a, 1, {}, dir.identity);
  const ReaderProof proof{0, 1, 2, 3};
  CHECK(!mount.nodes.at(a.inode).pages.Open(11, proof));
  mount.nodes.at(a.inode).pages.Read(11);
  {
    LookupBatch rejected(mount);
    rejected.Remember(a, 1, dir);
    rejected.Remember(b, 1, dir);
    rejected.Remember(link, 1, dir);
    CHECK(mount.nodes.at(a.inode).lookups == 3);
  }
  CHECK(mount.nodes.size() == 1 && mount.nodes.at(a.inode).lookups == 1 && !mount.plus_entries);
  CHECK(mount.nodes.at(a.inode).pages.Open(12, proof));
  {
    LookupBatch sent(mount);
    sent.Remember(a, 1, dir);
    sent.Remember(b, 1, dir);
    sent.Remember(link, 1, dir);
    sent.Sent();
  }
  CHECK(mount.plus_entries == 3 && mount.nodes.at(a.inode).lookups == 3);
  mount.Forget(a.inode, 2);
  CHECK(mount.nodes.at(a.inode).lookups == 1);
  mount.Forget(a.inode, 1);
  mount.Forget(link.inode, 1);
  CHECK(mount.nodes.empty());
}

static void CloseErrors() {
  sdk::Client client;
  OpenFile first(client), second(client);
  CHECK(!first.Barrier(0));
  CHECK(first.WriteResult(ETIMEDOUT) == ETIMEDOUT);
  CHECK(!first.WriteResult(0));
  CHECK(first.Barrier(EIO) == ETIMEDOUT);
  CHECK(first.Barrier(0) == ETIMEDOUT);
  CHECK(!second.Barrier(0));
  CHECK(second.Barrier(EIO) == EIO);
  CHECK(second.Barrier(0) == EIO);
  OpenFile denied(client), dirty(client);
  CHECK(denied.WriteResult(EBUSY) == EBUSY && !denied.Barrier(0));
  CHECK(dirty.WriteResult(EBUSY, true) == EBUSY && dirty.Barrier(0) == EBUSY);
  CHECK(denied.Barrier(EBUSY) == EBUSY && denied.Barrier(0) == EBUSY);
}

static void MountedWriters() {
  sdk::Client client;
  using sdk::posix::ClassifyWrite;
  using sdk::posix::WriteKind;
  CHECK(ClassifyWrite(false, O_WRONLY | O_APPEND) == WriteKind::Append);
  CHECK(ClassifyWrite(false, O_WRONLY) == WriteKind::Positioned);
  CHECK(ClassifyWrite(true, O_RDWR | O_APPEND) == WriteKind::Writeback);
  sdk::posix::Writer denied;
  size_t grants = 0;
  auto acquire = [&](sdk::WriterMode mode, sdk::FileHandle& out) {
    if (!grants++) {
      CHECK(mode == sdk::WriterMode::kShared);
      return EBUSY;
    }
    CHECK(mode == sdk::WriterMode::kExclusive);
    out.inode = 17;
    return 0;
  };
  CHECK(denied.Prepare(client, true, acquire) == EBUSY && !denied.shared && !denied.handle.inode);
  CHECK(!denied.Prepare(client, false, acquire) && denied.handle.inode == 17 && !denied.shared);
  CHECK(!denied.Prepare(client, false, acquire) && grants == 2);
  CHECK(denied.AcquireLock(client, [] { return EAGAIN; }) == EAGAIN);
  CHECK(denied.handle.inode == 17 && !denied.shared);
  sdk::posix::Writer cooperative;
  CHECK(!cooperative.AcquireLock(client, [] { return 0; }) && cooperative.shared && !cooperative.handle.inode);
  CHECK(!cooperative.Prepare(client, false, [](sdk::WriterMode mode, sdk::FileHandle& out) {
    CHECK(mode == sdk::WriterMode::kShared);
    out.inode = 19;
    return 0;
  }));
  sdk::posix::WriterTable table(client);
  auto& original = table.Attach(1);
  auto& alias = table.Attach(1);
  CHECK(&original == &alias && alias.references == 2);
  CHECK(!alias.handle.inode && !alias.shared && !alias.pending && !table.Publish(1));
  for (Inode id = 2; id < 400; ++id) table.Attach(id);
  // A failed publication is visible to all descriptions and survives
  // rehash, partial release, and another barrier on the same inode.
  original.failure = EIO;
  CHECK(table.Publish(1) == EIO && !table.Publish(2));
  CHECK(table.Detach(1) == EIO && alias.references == 1);
  CHECK(table.Publish(1) == EIO && table.Detach(1) == EIO);
  CHECK(!table.Publish(1));
  CHECK(!table.Attach(1).failure && !table.Detach(1));
  for (Inode id = 2; id < 400; ++id) CHECK(!table.Detach(id));
}

static void PositionedWrites() {
  sdk::ClientStats stats;
  stats.max_calls = 16;
  stats.settings.async_write_depth = 4;
  stats.work_bytes = 8 * sdk::kMaxRangeBytes;
  CHECK(WriteWindow({}).Limit() == 1);
  WriteWindow window(stats);
  CHECK(window.Limit() == 2);
  window.Start(17);
  window.Start(22);
  CHECK(window.Peak() == 2);
  std::latch start(1);
  auto next = std::async(std::launch::async, [&] {
    start.count_down();
    // A completion on another inode cannot let a second writer to 17
    // pass an in-flight operation, even via another name or descriptor.
    window.Start(17);
    window.Finish(17);
  });
  start.wait();
  window.Finish(22);
  CHECK(next.wait_for(std::chrono::milliseconds(1)) == std::future_status::timeout);
  window.Finish(17);
  next.get();
  window.Start(30);
  window.Wait(17);
  std::thread completion([&] { window.Finish(30); });
  window.Drain();
  completion.join();
  sdk::Client client;
  OpenFile closed(client);
  bool called = false;
  CHECK(closed.SubmitWrite(0, "x", false, O_APPEND, [&](int) { called = true; }) == EBADF);
  CHECK(!called);
}

static void BoundedReplies() {
  sdk::ClientStats stats;
  stats.settings.async_read_depth = 10;
  stats.work_bytes = 4 * sdk::kMaxRangeBytes;
  ReadWindow window(stats);
  CHECK(window.Limit() == 2);
  stats.settings.async_read_depth = 1;
  CHECK(ReadWindow(stats).Limit() == 1);
  CHECK(ReadWindow({}).Limit() == 1);
  ReadWindow::Count first{}, second{};
  window.Start(first, 17);
  window.Start(second, 22);
  CHECK(window.Peak() == 2);
  std::latch started(1);
  auto waiter = std::async(std::launch::async, [&] {
    started.count_down();
    window.Start(first, 17);
    window.Finish(first);
    window.Wait(second);
  });
  started.wait();
  CHECK(waiter.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
  window.Finish(second);
  waiter.get();
  CHECK(first.pending == 1 && !second.pending);
  // Waiting for a released description must not wait for a different file.
  window.Wait(second);
  std::thread completion([&] { window.Finish(first); });
  window.Drain();
  completion.join();
  window.Start(first, 17);
  window.Start(second, 17);
  window.WaitInode(19);
  auto reopen = std::async(std::launch::async, [&] { window.WaitInode(17); });
  window.Finish(first);
  CHECK(reopen.wait_for(std::chrono::milliseconds(1)) == std::future_status::timeout);
  window.Finish(second);
  reopen.get();
  CHECK(!first.pending && window.Peak() == 2);
}
}  // namespace neofs::mount

int main() {
  neofs::mount::Locks();
  neofs::mount::PositiveLookups();
  neofs::mount::PageCache();
  neofs::mount::CloseErrors();
  neofs::mount::MountedWriters();
  neofs::mount::ReboundLookup();
  neofs::mount::DirectoryReferences();
  neofs::mount::PositionedWrites();
  neofs::mount::BoundedReplies();
}
