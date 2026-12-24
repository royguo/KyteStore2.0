#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <cerrno>
#include <set>

#include "../check.h"
#include "neofs/posix/file.h"

namespace neofs::test {
static constexpr size_t kChildren = 160;  // Span both SDK and kernel directory buffers.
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

// Exercise both an open directory and two live open inodes across name changes.
static void Namespace(const std::string& root) {
  const auto left = root + "/left", right = root + "/right", moved = right + "/moved";
  CHECK(mkdir(left.c_str(), 0700) == 0 && mkdir(right.c_str(), 0700) == 0);
  CHECK(mkdir(left.c_str(), 0700) == -1 && errno == EEXIST);
  int dir = open(left.c_str(), O_DIRECTORY | O_RDONLY);
  CHECK(dir >= 0);
  CHECK(mknodat(dir, "empty", S_IFREG | 0600, 0) == 0);
  CHECK(mknodat(dir, "empty", S_IFREG | 0600, 0) == -1 && errno == EEXIST);
  CHECK(mkfifoat(dir, "fifo", 0600) == -1 && errno == EOPNOTSUPP);
  CHECK(unlinkat(dir, "empty", 0) == 0);
  int source = openat(dir, "file", O_CREAT | O_RDWR | O_EXCL, 0600);
  CHECK(source >= 0 && write(source, "new", 3) == 3);
  CHECK(rmdir(left.c_str()) == -1 && errno == ENOTEMPTY);
  CHECK(rename(left.c_str(), moved.c_str()) == 0);
  CHECK(access(left.c_str(), F_OK) == -1 && errno == ENOENT);
  CHECK(fsync(dir) == 0 && faccessat(dir, "file", R_OK, 0) == 0);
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
  CHECK(utimensat(AT_FDCWD, dst.c_str(), times, 0) == -1 && errno == EOPNOTSUPP);
  CHECK(stat(dst.c_str(), &st) == 0 && st.st_mtim.tv_sec == 1700000000);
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

// This side only uses Linux syscalls, including an independent open after remount.
static void Mounted(const std::string& directory, bool first) {
  struct statvfs volume {};
  CHECK(statvfs(directory.c_str(), &volume) == 0);
  CHECK(volume.f_namemax == 255 && volume.f_blocks * volume.f_frsize == (64u << 20));
  CHECK(volume.f_bavail == volume.f_bfree && volume.f_bfree <= volume.f_blocks);
  std::printf("FUSE statfs verified %llu blocks of %lu bytes\n", (unsigned long long)volume.f_blocks, volume.f_frsize);
  if (first) Namespace(directory);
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
  CHECK(names.size() == kChildren + 4 && names.contains("result") && names.contains("source"));
  rewinddir(dir);
  CHECK(readdir(dir) != nullptr && closedir(dir) == 0);
  std::printf("FUSE %s verified %zu bytes, %zu names\n", first ? "write" : "remount", got.size(), names.size());
}
}  // namespace neofs::test

int main(int argc, char** argv) {
  using namespace neofs::test;
  CHECK(argc == 3);
  std::string_view action(argv[1]);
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
    OK(client.CloseFile(handle));
    std::printf("Native reader verified %zu bytes\n", got.size());
  }
}
