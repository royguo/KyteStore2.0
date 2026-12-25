#include <dirent.h>
#include <fcntl.h>
#include <linux/falloc.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <cerrno>
#include <set>
#include <thread>

#include "../check.h"
#include "neofs/posix/file.h"

namespace neofs::test {
static constexpr size_t kChildren = 544;  // Span both SDK and kernel directory buffers.
static std::string Payload() {
  std::string data((1 << 20) + 17, 0);
  for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i * 67 + i / 233);
  return data;
}
static std::string Expected() {
  auto bytes = Payload();
  bytes.replace(4093, 7, "changed");
  bytes.resize(bytes.size() + 8192);
  return bytes + "end";
}

// Verify the adapter separately from Linux so a stale lookup cannot silently
// truncate a replacement even when the kernel's caches hide the race.
static void Seed(Client& client) {
  DirectoryHandle root, dir;
  FileInfo info;
  OK(client.OpenDir("/", root));
  // The cluster fixture has two owners. A move can put the name and the
  // link inode on different owners. READLINK must validate the original ID.
  uint16_t home, next;
  OK(client.ShardFor(root, "old-link", home));
  std::string dest;
  for (unsigned i = 0; i < 128; ++i) {
    dest = "moved-" + std::to_string(i);
    OK(client.ShardFor(root, dest, next));
    if (next != home) break;
  }
  CHECK(next != home);
  OK(client.Symlink("../missing", "/old-link", info));
  const auto original = info.inode;
  OK(client.Rename(root, "old-link", root, dest));
  InodeAttributes saved;
  CHECK(client.GetAttributes(0, saved).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(client.SetAttributes(UINT16_MAX, {}).code == KYTESTORE_INVALID_ARGUMENT);
  OK(client.Stat(root, dest, info, dir, &saved));
  CHECK(info.inode == original && info.symlink);
  std::string target;
  OK(client.ReadLink("/" + dest, target));
  CHECK(target == "../missing");
  OK(client.ReadLink(root, dest, target, original));
  OK(client.Unlink(root, dest));
  OK(client.Symlink("replacement", root, dest, info));
  CHECK(client.ReadLink(root, dest, target, original).code == KYTESTORE_CLOSED && target == "../missing");
  OK(client.Unlink(root, dest));
  const std::string longest(kMaxSymlinkBytes, 'x');
  OK(client.Symlink(longest, "/long-link", info));
  uint16_t owner;
  OK(client.ShardFor(root, "long-link", owner));
  const std::string same = owner == home ? "old-link" : dest;
  OK(client.CreateFile(root, same, info, "before"));
  for (size_t n : {17u, kMaxFileBytes}) {
    const std::string replacement(n, 'b');
    std::vector<BatchResult> statuses;
    OK(client.WriteFiles(root, {{"long-link", replacement}, {same, replacement}}, statuses));
    CHECK(statuses.size() == 2 && statuses[0].status.code == KYTESTORE_UNSUPPORTED);
    OK(statuses[1].status);
    OK(client.ReadLink("/long-link", target));
    CHECK(target == longest);
    OK(client.PRead(root, same, 0, n, target));
    CHECK(target == replacement);
  }
  const std::string data(8192, 'c');
  CHECK(client.PWrite(root, "long-link", 0, data).code == KYTESTORE_UNSUPPORTED);
  OK(client.PWrite(root, same, 0, data));
  OK(client.PRead(root, same, 0, data.size(), target));
  CHECK(target == data);
  OK(client.Unlink(root, same));
  // FUSE can use hard links created by the native SDK. Make the alternate
  // name route to a different shard from the inode for close-to-open tests.
  OK(client.CreateFile(root, "old-link", info, "hard-linked"));
  OK(client.Link(root, "old-link", root, dest));
  OK(client.MkdirAll("/input"));
  OK(client.Stat(root, "input", info, dir));
  CHECK(info.directory);
  std::vector<FileInput> rows;
  for (size_t i = 0; i < kChildren; ++i) rows.push_back({"item-" + std::to_string(i), "seed"});
  std::vector<BatchResult> result;
  OK(client.IngestFiles(dir, Sources(rows), result));
  CHECK(result.size() == rows.size());
  for (const auto& item : result) OK(item.status);
  OK(client.CreateFile(dir, "source", info, "first"));
  // Alternate ordinary and attribute-bearing pages. A rewind must not
  // associate attributes from an old page with its new first name.
  DirectoryStream stream;
  OK(client.OpenDir(dir, stream, 5));
  for (bool mixed : {true, false}) {
    OK(client.RewindDir(stream));
    DirectoryHandle child;
    for (size_t i = 0; i < 14; ++i) {
      std::optional<FileInfo> entry;
      InodeAttributes fields;
      const bool want = !mixed || i % 3;
      OK(client.ReadDir(stream, entry, child, want ? &fields : nullptr));
      CHECK(entry && !entry->directory);
      if (want) {
        InodeAttributes direct;
        OK(client.GetAttributes(entry->inode, direct));
        CHECK(direct == fields);
      }
    }
  }
  OK(client.CloseDir(stream));
  const auto old = info.inode;
  posix::File retained(client);
  CHECK(retained.Open(dir, "source", old, O_RDONLY) == 0);
  OK(client.Unlink(dir, "source"));
  OK(client.CreateFile(dir, "source", info, "replacement"));
  CHECK(info.inode != old);
  posix::File file(client);
  CHECK(file.Open(dir, "source", old, O_WRONLY | O_TRUNC) == ESTALE);
  CHECK(file.Create(dir, "source", O_RDWR) == EEXIST);
  std::string bytes;
  CHECK(retained.Read(0, 32, bytes) == 0 && bytes == "first");
  CHECK(retained.Write(0, "x") == EBADF);
  // A stale open cannot set the timestamp of a replacement with the old name.
  CHECK(retained.SetModificationTime(1234) == ENOENT);
  FileInfo current;
  OK(client.Stat(dir, "source", current));
  CHECK(current.modification_time_ms == info.modification_time_ms);
  CHECK(retained.Close() == 0);
  CHECK(retained.Read(0, 1, bytes) == EBADF);
  OK(client.ReadFile(dir, "source", bytes));
  CHECK(bytes == "replacement");
  CHECK(file.Open(dir, "source", info.inode, O_RDWR) == 0);
  CHECK(file.Truncate(-1) == EINVAL);
  int64_t cursor = 42;
  CHECK(file.SeekExtent(0, SEEK_SET, cursor) == EINVAL && cursor == 42);
  CHECK(file.SeekExtent(-1, SEEK_HOLE, cursor) == EINVAL && cursor == 42);
  CHECK(file.SeekExtent(100, SEEK_DATA, cursor) == ENXIO && cursor == 42);
  CHECK(file.SetModificationTime(-1) == EINVAL);
  size_t copied = 99;
  CHECK(file.CopyRangeTo(0, file, 4, 8, copied) == EINVAL && copied == 0);
  CHECK(file.CopyRangeTo(-1, file, 32, 4, copied) == EINVAL && copied == 0);
  CHECK(file.Read(-1, 1, bytes) == EINVAL);
  CHECK(file.Read(0, kMaxRangeBytes + 1, bytes) == EFBIG);
  CHECK(file.Write(0, std::string(kMaxRangeBytes + 1, 'x')) == EFBIG);
  CHECK(file.Write(0, "") == 0);
  CHECK(file.Sync(true) == 0);
  CHECK(file.Close() == 0);
}

// Equal mtime and equal length must never authorize reuse after an overwrite.
static void Rewrite(const std::string& path) {
  int fd = open(path.c_str(), O_RDWR);
  CHECK(fd >= 0);
  struct stat attr {};
  CHECK(fstat(fd, &attr) == 0);
  const timespec times[] = {{0, UTIME_OMIT}, attr.st_mtim};
  CHECK(pwrite(fd, "UPDATE", 6, 4093) == 6);
  CHECK(futimens(fd, times) == 0 && close(fd) == 0);
}

// Exercise both an open directory and two live open inodes across name changes.
static void Namespace(const std::string& root) {
  const auto left = root + "/left", right = root + "/right", moved = right + "/moved";
  CHECK(mkdir(left.c_str(), 0700) == 0 && mkdir(right.c_str(), 0700) == 0);
  CHECK(mkdir(left.c_str(), 0700) == -1 && errno == EEXIST);
  int dir = open(left.c_str(), O_DIRECTORY | O_RDONLY);
  CHECK(dir >= 0);
  CHECK(mknodat(dir, "empty", S_IFREG | 0600, 0) == 0);
  CHECK(mknodat(dir, "empty", S_IFREG | 0600, 0) == -1 && errno == EEXIST);
  CHECK(mkfifoat(dir, "fifo", 0600) == 0);
  struct stat pipe {};
  CHECK(fstatat(dir, "fifo", &pipe, 0) == 0 && S_ISFIFO(pipe.st_mode));
  int channel = openat(dir, "fifo", O_RDWR | O_NONBLOCK);
  char signal = 0;
  CHECK(channel >= 0 && write(channel, "N", 1) == 1 && read(channel, &signal, 1) == 1 && signal == 'N');
  CHECK(close(channel) == 0 && unlinkat(dir, "fifo", 0) == 0);
  CHECK(unlinkat(dir, "empty", 0) == 0);
  int source = openat(dir, "file", O_CREAT | O_RDWR | O_EXCL, 0600);
  CHECK(source >= 0 && write(source, "new", 3) == 3);
  CHECK(rmdir(left.c_str()) == -1 && errno == ENOTEMPTY);
  CHECK(rename(left.c_str(), moved.c_str()) == 0);
  CHECK(access(left.c_str(), F_OK) == -1 && errno == ENOENT);
  CHECK(fsync(dir) == 0);
  CHECK(faccessat(dir, "file", R_OK, 0) == 0);
  struct stat parent {};
  CHECK(stat(right.c_str(), &parent) == 0);
  auto* walk = fdopendir(dup(dir));
  CHECK(walk);
  bool saw_parent = false;
  while (auto* child = readdir(walk)) {
    if (std::string_view(child->d_name) == "..") {
      CHECK(child->d_ino == parent.st_ino);
      saw_parent = true;
    }
  }
  CHECK(saw_parent && closedir(walk) == 0);
  const auto dst = right + "/saved";
  int victim = open(dst.c_str(), O_CREAT | O_RDWR | O_EXCL, 0600);
  CHECK(victim >= 0 && write(victim, "old", 3) == 3);
  CHECK(renameat2(dir, "file", AT_FDCWD, dst.c_str(), RENAME_NOREPLACE) == -1 && errno == EEXIST);
  CHECK(renameat2(dir, "file", AT_FDCWD, dst.c_str(), RENAME_EXCHANGE) == -1 && errno == EOPNOTSUPP);
  CHECK(renameat(dir, "file", AT_FDCWD, dst.c_str()) == 0);
  char text[4]{};
  CHECK(pread(victim, text, 3, 0) == 3 && std::string_view(text) == "old");
  struct stat st {};
  CHECK(fstat(victim, &st) == 0 && st.st_nlink == 0);
  CHECK(close(victim) == 0);
  CHECK(stat(dst.c_str(), &st) == 0);
  const auto inode = st.st_ino;
  CHECK(utimensat(AT_FDCWD, dst.c_str(), nullptr, 0) == 0);
  timespec times[2] = {{0, UTIME_OMIT}, {1700000000, 123456789}};
  CHECK(utimensat(AT_FDCWD, dst.c_str(), times, 0) == 0);
  CHECK(stat(dst.c_str(), &st) == 0 && st.st_mtim.tv_sec == 1700000000 && st.st_mtim.tv_nsec == 123000000);
  times[0] = {1500000000, 0};
  times[1] = {1800000000, 0};
  CHECK(utimensat(AT_FDCWD, dst.c_str(), times, 0) == 0);
  CHECK(stat(dst.c_str(), &st) == 0 && st.st_mtim.tv_sec == 1800000000 && st.st_atim.tv_sec == 1500000000);
  CHECK(unlink(dst.c_str()) == 0);
  CHECK(unlink(dst.c_str()) == -1 && errno == ENOENT);
  CHECK(pread(source, text, 3, 0) == 3 && std::string_view(text) == "new");
  CHECK(fstat(source, &st) == 0 && st.st_ino == inode && st.st_nlink == 0);
  int replacement = open(dst.c_str(), O_CREAT | O_RDWR | O_EXCL, 0600);
  CHECK(replacement >= 0 && write(replacement, "kept", 4) == 4);
  CHECK(fstat(source, &st) == 0 && st.st_ino == inode && !st.st_nlink && st.st_size == 3);
  CHECK(pwrite(source, "x", 1, 0) == 1);
  CHECK(close(source) == 0);
  CHECK(fstat(replacement, &st) == 0 && st.st_ino != inode && st.st_nlink == 1);
  CHECK(pread(replacement, text, 4, 0) == 4 && std::string_view(text, 4) == "kept");
  CHECK(close(replacement) == 0 && unlink(dst.c_str()) == 0);
  CHECK(close(dir) == 0);
  CHECK(rmdir(moved.c_str()) == 0 && rmdir(right.c_str()) == 0);
  std::puts("FUSE namespace verified rename, open descriptors, timestamps, directory sync and removal");
}

static void AllocationAndLinks(const std::string& root) {
  const auto a = root + "/punch", b = root + "/input/linked";
  int fd = open(a.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
  CHECK(fd >= 0);
  std::string bytes = Payload().substr(0, 5 * 4096 + 7), got(bytes.size(), 0);
  CHECK(write(fd, bytes.data(), bytes.size()) == ssize_t(bytes.size()));
  CHECK(link(a.c_str(), b.c_str()) == 0);
  CHECK(link(a.c_str(), b.c_str()) == -1 && errno == EEXIST);
  struct stat x {
  }, y{};
  CHECK(stat(b.c_str(), &x) == 0 && fstat(fd, &y) == 0 && x.st_ino == y.st_ino && x.st_nlink == 2);
  int pin = open(b.c_str(), O_RDONLY);
  CHECK(pin >= 0 && pread(pin, got.data(), got.size(), 0) == ssize_t(bytes.size()) && got == bytes);
  CHECK(fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, 4093, 12294) == 0);
  bytes.replace(4093, 12294, 12294, '\0');
  CHECK(pread(pin, got.data(), got.size(), 0) == ssize_t(bytes.size()) && got == bytes);
  CHECK(lseek(pin, 0, SEEK_HOLE) == 4096 && lseek(pin, 4096, SEEK_DATA) == 16384);
  CHECK(unlink(a.c_str()) == 0 && fstat(fd, &y) == 0 && y.st_nlink == 1);
  CHECK(fallocate(fd, FALLOC_FL_KEEP_SIZE, 65536, 4096) == 0);
  CHECK(fstat(fd, &y) == 0 && y.st_size == ssize_t(bytes.size()));
  CHECK(fallocate(fd, FALLOC_FL_ZERO_RANGE, 20480, 16384) == 0);
  bytes.resize(20480);
  bytes.resize(36864);
  got.resize(bytes.size());
  CHECK(pread(pin, got.data(), got.size(), 0) == ssize_t(bytes.size()) && got == bytes);
  CHECK(fallocate(fd, 0, 1048576, 1) == 0);
  CHECK(fstat(fd, &y) == 0 && y.st_size == 1048577);
  CHECK(unlink(b.c_str()) == 0 && fstat(pin, &y) == 0 && !y.st_nlink);
  CHECK(close(fd) == 0 && close(pin) == 0);
  std::puts("FUSE hard links, sparse allocation, punch hole and zero range verified");
}

static void Links(const std::string& root, bool first) {
  const auto latest = root + "/latest";
  const auto previous = root + "/alias";
  if (first) {
    CHECK(symlink("missing", previous.c_str()) == 0);
    struct stat missing {};
    CHECK(lstat(previous.c_str(), &missing) == 0 && S_ISLNK(missing.st_mode) && missing.st_size == 7);
    CHECK(stat(previous.c_str(), &missing) == -1 && errno == ENOENT);
    CHECK(symlink("input", previous.c_str()) == -1 && errno == EEXIST);
    CHECK(unlink(previous.c_str()) == 0);
    CHECK(symlink("input/source", previous.c_str()) == 0);
    CHECK(rename(previous.c_str(), latest.c_str()) == 0);
    CHECK(symlink("../latest", (root + "/input/back").c_str()) == 0);
    CHECK(symlink("cycle", (root + "/cycle").c_str()) == 0);
    CHECK(stat((root + "/cycle").c_str(), &missing) == -1 && errno == ELOOP);
    CHECK(unlink((root + "/cycle").c_str()) == 0);
  }
  char buf[64]{};
  struct stat link {
  }, regular{};
  CHECK(lstat(latest.c_str(), &link) == 0 && S_ISLNK(link.st_mode));
  CHECK(readlink(latest.c_str(), buf, sizeof(buf)) == 12 && std::string_view(buf, 12) == "input/source");
  CHECK(readlink(latest.c_str(), buf, 3) == 3 && std::string_view(buf, 3) == "inp");
  CHECK(stat(latest.c_str(), &regular) == 0 && S_ISREG(regular.st_mode) && regular.st_ino != link.st_ino);
  auto via = root + "/input/back";
  int fd = open(via.c_str(), O_RDONLY);
  CHECK(fd >= 0 && read(fd, buf, sizeof(buf)) == 11 && std::string_view(buf, 11) == "replacement");
  CHECK(close(fd) == 0);
  CHECK(open(via.c_str(), O_RDONLY | O_NOFOLLOW) == -1 && errno == ELOOP);
  if (!first) {
    CHECK(unlink(via.c_str()) == 0);
    CHECK(unlink(latest.c_str()) == 0);
    CHECK(stat((root + "/input/source").c_str(), &regular) == 0 && S_ISREG(regular.st_mode));
  }
  std::puts("FUSE symlinks verified");
}

// This side only uses Linux syscalls, including an independent open after remount.
static void Mounted(const std::string& directory, bool first) {
  struct statvfs volume {};
  CHECK(statvfs(directory.c_str(), &volume) == 0);
  CHECK(volume.f_namemax == 255 && volume.f_blocks * volume.f_frsize == (64u << 20));
  CHECK(volume.f_bavail == volume.f_bfree && volume.f_bfree <= volume.f_blocks);
  std::printf("FUSE statfs verified %llu blocks of %lu bytes\n", (unsigned long long)volume.f_blocks, volume.f_frsize);
  if (first) Namespace(directory);
  if (first) AllocationAndLinks(directory);
  Links(directory, first);
  struct stat absent {};
  CHECK(stat((directory + "/right").c_str(), &absent) == -1 && errno == ENOENT);
  auto input = directory + "/input/";
  auto file = input + "result";
  auto fd = open((input + "source").c_str(), O_RDONLY);
  char text[32]{};
  CHECK(fd >= 0 && read(fd, text, sizeof(text)) == 11 && std::string_view(text) == "replacement");
  CHECK(close(fd) == 0);
  if (first) {
    fd = open(file.c_str(), O_RDWR | O_CREAT | O_EXCL, 0600);
    CHECK(fd >= 0);
    CHECK(open(file.c_str(), O_RDWR | O_CREAT | O_EXCL, 0600) < 0 && errno == EEXIST);
    CHECK(write(fd, "old", 3) == 3 && close(fd) == 0);
    fd = open(file.c_str(), O_RDWR | O_TRUNC);
    CHECK(fd >= 0 && read(fd, text, 1) == 0);
    auto bytes = Payload();
    CHECK(write(fd, bytes.data(), bytes.size()) == static_cast<ssize_t>(bytes.size()));
    CHECK(pwrite(fd, "changed", 7, 4093) == 7);
    CHECK(ftruncate(fd, bytes.size() + 8192) == 0);
    int clone = dup(fd);
    CHECK(clone >= 0 && close(fd) == 0);
    CHECK(pread(clone, text, 7, 4093) == 7 && std::string_view(text, 7) == "changed");
    CHECK(fdatasync(clone) == 0 && close(clone) == 0);
    fd = open(file.c_str(), O_WRONLY | O_APPEND);
    CHECK(fd >= 0 && write(fd, "end", 3) == 3);
    CHECK(fsync(fd) == 0 && close(fd) == 0);
  }
  auto expected = Expected();
  std::string got(expected.size(), 0);
  fd = open(file.c_str(), O_RDONLY);
  CHECK(fd >= 0 && read(fd, got.data(), got.size()) == static_cast<ssize_t>(got.size()));
  CHECK(read(fd, text, 1) == 0 && got == expected);
  const off_t hole = (1 << 20) + 17, end = expected.size();
  CHECK(lseek(fd, 0, SEEK_HOLE) == hole);
  // The unaligned append materializes the prefix of its 4 KiB block.
  // The bytes before "end" in this allocated block are zero, not a hole.
  const off_t resumed = (end - 3) / kMaxFileBytes * kMaxFileBytes;
  CHECK(lseek(fd, hole, SEEK_DATA) == resumed);
  CHECK(lseek(fd, resumed, SEEK_HOLE) == end);
  CHECK(lseek(fd, end, SEEK_DATA) == -1 && errno == ENXIO);
  CHECK(lseek(fd, end, SEEK_HOLE) == -1 && errno == ENXIO);
  const auto copy = directory + "/range";
  int output = open(copy.c_str(), O_RDWR | O_CREAT | O_EXCL, 0600);
  CHECK(output >= 0);
  // BSD and process-associated ranges use separate conflict domains.
  for (int i = 0; i < 2; ++i) {
    CHECK(flock(output, LOCK_EX | LOCK_NB) == 0);
    CHECK(flock(output, LOCK_SH | LOCK_NB) == 0);
    struct flock lk {};
    lk.l_type = F_WRLCK;
    lk.l_whence = SEEK_SET;
    lk.l_start = 8;
    lk.l_len = 1024;
    CHECK(fcntl(output, F_GETLK, &lk) == 0 && lk.l_type == F_UNLCK);
    lk.l_type = F_WRLCK;
    CHECK(fcntl(output, F_SETLK, &lk) == 0);
    lk.l_type = F_UNLCK;
    CHECK(fcntl(output, F_SETLKW, &lk) == 0 && flock(output, LOCK_UN) == 0);
  }
  CHECK(fcntl(output, F_GETFL) >= 0);
  off_t from = 13, to = 4;
  while (from < end) {
    auto count = copy_file_range(fd, &from, output, &to, end - from, 0);
    CHECK(count > 0 && count <= kMaxRangeBytes);
  }
  CHECK(copy_file_range(fd, &from, output, &to, 8, 0) == 0);
  CHECK(to == end - 9);
  CHECK(read(output, got.data(), got.size()) == to);
  CHECK(std::string_view(got).substr(0, to) == std::string(4, 0) + expected.substr(13));
  CHECK(close(output) == 0 && unlink(copy.c_str()) == 0);
  CHECK(close(fd) == 0);
  auto* dir = opendir(input.c_str());
  CHECK(dir);
  std::set<std::string> names;
  while (auto* item = readdir(dir)) CHECK(names.insert(item->d_name).second);
  CHECK(names.size() == kChildren + 4 + first && names.contains("result") && names.contains("source"));
  rewinddir(dir);
  CHECK(readdir(dir) != nullptr && closedir(dir) == 0);
  std::printf("FUSE %s verified %zu bytes, %zu names\n", first ? "write" : "remount", got.size(), names.size());
}

static void Immutable(const std::string& root) {
  CHECK(open((root + "/forbidden").c_str(), O_CREAT | O_WRONLY, 0600) < 0 && errno == EROFS);
  auto* dir = opendir((root + "/input").c_str());
  CHECK(dir);
  std::set<std::string> names;
  long checkpoint = -1;
  std::string resume;
  while (const auto* item = readdir(dir)) {
    if (names.size() == 258) resume = item->d_name;
    CHECK(names.insert(item->d_name).second);
    if (names.size() == 258) checkpoint = telldir(dir);
    struct stat st {};
    CHECK(fstatat(dirfd(dir), item->d_name, &st, AT_SYMLINK_NOFOLLOW) == 0);
    CHECK(st.st_ino == item->d_ino);
    if (std::string_view(item->d_name).starts_with("item-")) CHECK(st.st_size == 4 && S_ISREG(st.st_mode));
  }
  CHECK(names.size() == kChildren + 4 && checkpoint >= 0);
  seekdir(dir, checkpoint);
  const auto* item = readdir(dir);
  CHECK(item && item->d_name == resume);
  rewinddir(dir);
  CHECK(readdir(dir) != nullptr && closedir(dir) == 0);

  const auto expected = Expected();
  int fd = open((root + "/input/result").c_str(), O_RDONLY);
  CHECK(fd >= 0);
  std::vector<std::thread> workers;
  for (unsigned i = 0; i < 8; ++i) {
    workers.emplace_back([&, i] {
      for (unsigned j = 0; j < 16; ++j) {
        std::string got(j % 4 ? 4096 : 65536, 0);
        const size_t pos = (i * 99713 + j * 137179) % expected.size();
        const auto n = pread(fd, got.data(), got.size(), pos);
        CHECK(n >= 0 && std::string_view(got).substr(0, n) == std::string_view(expected).substr(pos, got.size()));
        CHECK(static_cast<size_t>(n) == std::min(expected.size() - pos, got.size()));
      }
    });
  }
  for (auto& worker : workers) worker.join();
  CHECK(close(fd) == 0);
  std::puts("FUSE immutable dataset verified pagination, seek, attributes and concurrent reads");
}
}  // namespace neofs::test

int main(int argc, char** argv) {
  using namespace neofs::test;
  CHECK(argc == 3);
  std::string_view action(argv[1]);
  if (action == "rewrite") {
    Rewrite(argv[2]);
    return 0;
  }
  if (action == "immutable") {
    Immutable(argv[2]);
    return 0;
  }
  if (action == "write" || action == "remount") {
    Mounted(argv[2], action == "write");
    return 0;
  }
  Client client;
  Options options;
  options.coordinator_endpoints = argv[2];
  options.resources = {2, 256ull << 20};
  OK(client.Open(options));
  if (action == "seed") {
    Seed(client);
  } else {
    CHECK(action == "verify");
    std::string link;
    OK(client.ReadLink("/long-link", link));
    CHECK(link == std::string(kMaxSymlinkBytes, 'x'));
    FileHandle handle;
    OK(client.OpenFile("/input/result", handle, {.access = FileAccess::kReadOnly}));
    std::string got;
    auto expected = Expected();
    OK(client.PReadStream(handle, 0, expected.size() + 1, got));
    CHECK(got == expected);
    uint64_t position = 0;
    OK(client.Seek(handle, 0, SeekWhence::kHole, position));
    CHECK(position == Payload().size());
    OK(client.Seek(handle, position, SeekWhence::kData, position));
    CHECK(position == (expected.size() - 3) / kMaxFileBytes * kMaxFileBytes);
    std::vector<std::promise<ReadResult>> results(32);
    for (size_t i = 0; i < results.size(); ++i) {
      OK(client.PReadAsync(handle, i * 40000, 4096, [&, i](ReadResult r) { results[i].set_value(std::move(r)); }));
    }
    for (size_t i = 0; i < results.size(); ++i) {
      auto r = results[i].get_future().get();
      OK(r.status);
      CHECK(r.data == expected.substr(std::min(i * 40000, expected.size()), 4096));
    }
    OK(client.CloseFile(handle));
    std::printf("Native reader verified %zu bytes\n", got.size());
  }
}
