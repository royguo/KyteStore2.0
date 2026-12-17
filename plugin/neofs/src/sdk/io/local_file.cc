#include "sdk/io/local_file.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>

#include "protocol.h"

namespace neofs::sdk::internal {
Status InspectLocal(const std::vector<std::string>& paths, std::vector<LocalFile>& files) {
  files.reserve(paths.size());
  for (const auto& path : paths) {
    const auto slash = path.rfind('/');
    auto name = std::string_view(path).substr(slash == path.npos ? 0 : slash + 1);
    if (path.find('\0') != path.npos || !ValidName(name)) return Error(KYTESTORE_INVALID_ARGUMENT);
    LocalFile file{path.c_str(), name};
    if (lstat(file.path, &file.original) != 0) return Error(errno == ENOENT ? KYTESTORE_NOT_FOUND : KYTESTORE_IO_ERROR);
    if (!S_ISREG(file.original.st_mode) || file.original.st_size < 0) return Error(KYTESTORE_INVALID_ARGUMENT);
    files.push_back(file);
  }
  return {};
}

static bool Unchanged(const struct stat& before, int fd) {
  struct stat now {};
  if (fstat(fd, &now) || !S_ISREG(now.st_mode)) return false;
  return before.st_dev == now.st_dev && before.st_ino == now.st_ino && before.st_size == now.st_size &&
         before.st_mtim.tv_sec == now.st_mtim.tv_sec && before.st_mtim.tv_nsec == now.st_mtim.tv_nsec &&
         before.st_ctim.tv_sec == now.st_ctim.tv_sec && before.st_ctim.tv_nsec == now.st_ctim.tv_nsec;
}

Status AppendRange(const LocalFile& file, uint64_t offset, uint32_t count, std::string& frame, std::string&) {
  // Each lane keeps at most one descriptor, even on failed callbacks or failed sends.
  // Never wait on a FIFO substituted for a file after preflight.
  int fd;
  do {
    fd = open(file.path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
  } while (fd < 0 && errno == EINTR);
  if (fd < 0) return Error(KYTESTORE_IO_ERROR);
  struct Close {
    int handle;  // Owned by this range, including all failure paths.
    ~Close() { close(handle); }
  } guard{fd};
  if (!Unchanged(file.original, fd)) return Error(KYTESTORE_IO_ERROR);
  size_t start = frame.size();
  frame.resize(start + count);
  for (uint32_t done = 0; done < count;) {
    auto n = pread(fd, frame.data() + start + done, count - done, offset + done);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return Error(KYTESTORE_IO_ERROR);
    done += n;
  }
  if (count && !Unchanged(file.original, fd)) return Error(KYTESTORE_IO_ERROR);
  return {};
}
}  // namespace neofs::sdk::internal
