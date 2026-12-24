#include <fcntl.h>
#include <sys/file.h>

#include <atomic>
#include <future>
#include <latch>
#include <thread>

#include "../check.h"
#include "callbacks.h"
#include "lookup_batch.h"

static int last_reply = 0;
extern "C" int __wrap_fuse_reply_err(fuse_req_t, int error) {
  CHECK(!last_reply);
  last_reply = error;
  return 0;
}

namespace neofs::mount {
static void Locks() {
  auto ops = Mount::Operations();
  CHECK(ops.flock && ops.setlk && ops.getlk && ops.symlink && ops.readlink && ops.readdir && ops.readdirplus);
  fuse_conn_info conn{};
  conn.want = FUSE_CAP_WRITEBACK_CACHE;
  conn.capable = FUSE_CAP_FLOCK_LOCKS | FUSE_CAP_POSIX_LOCKS;
  sdk::Client client;
  Mount mount(client);
  conn.capable |= FUSE_CAP_READDIRPLUS | FUSE_CAP_READDIRPLUS_AUTO;
  conn.want |= FUSE_CAP_READDIRPLUS | FUSE_CAP_READDIRPLUS_AUTO;
  ops.init(&mount, &conn);
  CHECK(!mount.MetadataTTL() && !(conn.want & (FUSE_CAP_READDIRPLUS | FUSE_CAP_READDIRPLUS_AUTO)));
  Mount dataset(client, true);
  conn.want |= FUSE_CAP_READDIRPLUS | FUSE_CAP_READDIRPLUS_AUTO;
  ops.init(&dataset, &conn);
  CHECK(dataset.MetadataTTL() > 0 && (conn.want & FUSE_CAP_READDIRPLUS) && !(conn.want & FUSE_CAP_READDIRPLUS_AUTO));
  conn.capable = FUSE_CAP_FLOCK_LOCKS | FUSE_CAP_POSIX_LOCKS;
  CHECK((conn.want & conn.capable) == conn.capable && !(conn.want & FUSE_CAP_WRITEBACK_CACHE));
  for (auto type : {F_RDLCK, F_WRLCK, F_UNLCK}) {
    struct flock lock {};
    lock.l_type = type;
    ops.getlk(nullptr, 1, nullptr, &lock);
    CHECK(std::exchange(last_reply, 0) == EOPNOTSUPP);
    for (int wait : {0, 1}) {
      ops.setlk(nullptr, 1, nullptr, &lock, wait);
      CHECK(std::exchange(last_reply, 0) == EOPNOTSUPP);
    }
  }
  for (auto op : {LOCK_SH, LOCK_EX, LOCK_EX | LOCK_NB, LOCK_UN}) {
    ops.flock(nullptr, 1, nullptr, op);
    CHECK(std::exchange(last_reply, 0) == EOPNOTSUPP);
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
  {
    LookupBatch rejected(mount);
    rejected.Remember(a, 1, dir);
    rejected.Remember(b, 1, dir);
    rejected.Remember(link, 1, dir);
    CHECK(mount.nodes.at(a.inode).lookups == 3);
  }
  CHECK(mount.nodes.size() == 1 && mount.nodes.at(a.inode).lookups == 1 && !mount.plus_entries);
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

static void BoundedReplies() {
  sdk::ClientStats stats;
  stats.settings.async_read_depth = 10;
  stats.work_bytes = 4 * sdk::kMaxRangeBytes;
  ReadWindow window(stats);
  CHECK(window.Limit() == 2);
  stats.settings.async_read_depth = 1;
  CHECK(ReadWindow(stats).Limit() == 1);
  CHECK(ReadWindow({}).Limit() == 1);
  ReadWindow::Count first = 0, second = 0;
  window.Start(first);
  window.Start(second);
  CHECK(window.Peak() == 2);
  std::latch started(1);
  auto waiter = std::async(std::launch::async, [&] {
    started.count_down();
    window.Start(first);
    window.Finish(first);
    window.Wait(second);
  });
  started.wait();
  CHECK(waiter.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
  window.Finish(second);
  waiter.get();
  CHECK(first == 1 && !second);
  // Waiting for a released description must not wait for a different file.
  window.Wait(second);
  std::thread completion([&] { window.Finish(first); });
  window.Drain();
  completion.join();
  CHECK(!first && window.Peak() == 2);
}
}  // namespace neofs::mount

int main() {
  neofs::mount::Locks();
  neofs::mount::DirectoryReferences();
  neofs::mount::BoundedReplies();
}
