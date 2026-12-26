#include "neofs/posix/file.h"

#include <fcntl.h>

#include <cerrno>
#include <map>

#include "../check.h"
#include "adapters/posix/attributes.h"

namespace neofs::test {
struct OpenDescription {
  FileInfo entry;  // Metadata of the pinned inode, including its remaining link count.
  Inode Id() const { return entry.inode; }
  int Stat(FileInfo& out) const {
    out = entry;
    return 0;
  }
};

static void AttributesAfterUnlink() {
  std::map<int, OpenDescription> files;
  files[3].entry = {"", 12, false, 4, 1};
  files[4].entry = {"", 10, false, 3, 0};
  FileInfo info;
  CHECK(posix::ResolveAttributes(10, ENOENT, info, files) == 0 && info.inode == 10 && !info.nlink);
  info = files.at(3).entry;
  CHECK(posix::ResolveAttributes(10, 0, info, files) == 0 && info.inode == 10 && info.size == 3);
  CHECK(posix::ResolveAttributes(10, EIO, info, files) == EIO);
  files.erase(4);
  CHECK(posix::ResolveAttributes(10, ENOENT, info, files) == ENOENT);
  info = files.at(3).entry;
  CHECK(posix::ResolveAttributes(10, 0, info, files) == ESTALE);
  CHECK(posix::ResolveAttributes(12, 0, info, files) == 0);
}

static void ReplacedBeforePin() {
  auto lookup = [](FileInfo& info) {
    info.inode = 200;
    return 0;
  };
  for (int error : {EINVAL, EISDIR, EOPNOTSUPP}) {
    CHECK(posix::ResolvePinFailure(100, error, lookup) == ESTALE);
    CHECK(posix::ResolvePinFailure(200, error, lookup) == error);
    CHECK(posix::ResolvePinFailure(100, error, [](FileInfo&) { return ENOENT; }) == ESTALE);
    CHECK(posix::ResolvePinFailure(100, error, [](FileInfo&) { return EIO; }) == EIO);
  }
  int calls = 0;
  for (int error : {EBUSY, EIO, ETIMEDOUT, EACCES, ENOSPC}) {
    CHECK(posix::ResolvePinFailure(100, error, [&](FileInfo&) { return ++calls; }) == error);
  }
  CHECK(!calls);
}

static void Capacity() {
  auto fs = posix::Volume({});
  CHECK(fs.f_frsize == 4096 && fs.f_blocks == 0 && fs.f_bfree == 0);
  fs = posix::Volume({{}, 8193, 4095});
  CHECK(fs.f_blocks == 3 && fs.f_bavail == 0);
  fs = posix::Volume({{}, UINT64_MAX, UINT64_MAX});
  CHECK(fs.f_blocks == (1ull << 52) && fs.f_bavail == fs.f_blocks - 1);
}
}  // namespace neofs::test

int main() {
  neofs::test::AttributesAfterUnlink();
  neofs::test::Capacity();
  neofs::test::ReplacedBeforePin();
  using namespace neofs::sdk;
  CHECK(posix::Errno({}) == 0);
  CHECK(posix::Errno({KYTESTORE_NOT_FOUND, {}}) == ENOENT);
  CHECK(posix::Errno({KYTESTORE_ALREADY_EXISTS, {}}) == EEXIST);
  CHECK(posix::Errno({KYTESTORE_CLOSED, {}}) == ESTALE);
  CHECK(posix::Errno({KYTESTORE_NO_SPACE, {}}) == ENOSPC);
  CHECK(posix::Errno({KYTESTORE_UNSUPPORTED, {}}) == EOPNOTSUPP);
  CHECK(posix::Errno({KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_UNAVAILABLE}) == EIO);
  CHECK(posix::Errno({KYTESTORE_CRC_FAILED, {}}) == EIO);

  Client client;
  DirectoryHandle parent;
  posix::File file(client);
  CHECK(file.Open(parent, "x", 0, O_RDWR) == EINVAL);
  CHECK(file.Open(parent, "x", 3, O_RDONLY | O_TRUNC) == EACCES);
  CHECK(file.Open(parent, "x", 3, O_ACCMODE) == EINVAL);
  std::string data;
  CHECK(file.Read(0, 10, data) == EBADF);
  int replies = 0;
  auto count = [&](ReadResult) { ++replies; };
  CHECK(file.ReadAsync(0, 10, count) == EBADF);
  CHECK(client.PReadAsync(FileHandle{}, 0, 1, {}).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(client.PReadAsync(FileHandle{}, UINT64_MAX, 1, count).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(client.PReadAsync(FileHandle{}, 0, kMaxRangeBytes + 1, count).code == KYTESTORE_REQUEST_TOO_LARGE);
  CHECK(!client.PReadAsync(FileHandle{}, 0, 1, count).ok() && !replies);
  CHECK(file.Write(0, "data") == EBADF);
  CHECK(file.Writeback(0, "data") == EBADF);
  size_t copied = 99;
  CHECK(file.CopyRangeTo(0, file, 10, 3, copied) == EBADF && copied == 0);
  CHECK(file.Flush() == EBADF);
  CHECK(file.Sync(true) == EBADF);
  CHECK(file.Truncate(0) == EBADF);
  int64_t pos = 13;
  CHECK(file.SeekExtent(0, SEEK_DATA, pos) == EBADF && pos == 13);
  CHECK(file.SetModificationTime(0) == EBADF);
  CHECK(client.SetModificationTime({}, -1).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(file.Close() == EBADF);
}
