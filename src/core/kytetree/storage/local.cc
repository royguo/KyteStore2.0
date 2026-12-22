#include <dirent.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <tuple>

#include "kytestore/tree/storage.h"

namespace kytestore::tree {
namespace local {
static Status Error(std::string_view op) {
  const int saved = errno;
  return {KYTESTORE_IO_ERROR, std::string(op) + " " + std::strerror(saved)};
}
struct File {
  int fd = -1;  // Exclusive POSIX descriptor or -1.
  File() = default;
  File(const File&) = delete;
  ~File() { Reset(); }
  void Reset(int value = -1) {
    if (fd != -1) ::close(fd);
    fd = value;
  }
};
static Status Write(int fd, std::string_view bytes, bool sync) {
  while (!bytes.empty()) {
    auto n = ::write(fd, bytes.data(), bytes.size());
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return Error("write");
    bytes.remove_prefix(n);
  }
  return sync && ::fdatasync(fd) ? Error("fdatasync") : Status{};
}
static Status ReadExact(int fd, uint64_t offset, size_t size, std::string& dest) {
  dest.resize(size);
  size_t pos = 0;
  while (pos < size) {
    auto n = ::pread(fd, dest.data() + pos, size - pos, offset + pos);
    if (n < 0 && errno == EINTR) continue;
    if (n < 0) return Error("pread");
    if (n == 0) return {KYTESTORE_CORRUPTION, "short read"};
    pos += n;
  }
  return {};
}
static constexpr std::string_view kPrefix = "kyte-pages-";
static std::string Name(uint64_t segment) { return std::string(kPrefix) + std::to_string(segment); }

class Files final : public Storage {
 public:
  explicit Files(DiskDispatch dispatch) : run_(std::move(dispatch)) {}
  Status Open(const std::string& path) {
    return run_([&]() -> Status {
      dir_.Reset(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW));
      if (dir_.fd < 0) return Error("open tree directory");
      if (::flock(dir_.fd, LOCK_EX | LOCK_NB))
        return errno == EWOULDBLOCK ? Status{KYTESTORE_BUSY, "directory locked"} : Error("flock");
      // Initialize only an empty directory. A missing WAL or checkpoint on a
      // previously initialized volume must never silently create a new tree.
      std::vector<uint64_t> ids;
      bool empty;
      if (auto s = List(ids, empty); !s.ok()) return s;
      if (empty) {
        if (auto s = Replace("kyte-wal", {}); !s.ok()) return s;
        if (auto s = Replace("kyte-head", "KBT-empty-v1"); !s.ok()) return s;
      }
      return OpenWal();
    });
  }
  Status Load(std::string& manifest, std::string& wal, std::vector<uint64_t>& ids) override {
    return run_([&]() -> Status {
      scratch_.Reset();
      File file;
      file.Reset(OpenFile("kyte-head", O_RDONLY));
      if (file.fd < 0) return Error("missing kyte-head");
      if (auto s = Tail(file.fd, 0, manifest); !s.ok()) return s;
      if (manifest.empty()) return {KYTESTORE_CORRUPTION, "empty manifest"};
      if (manifest == "KBT-empty-v1") manifest.clear();
      if (auto s = OpenWal(); !s.ok()) return s;
      if (auto s = Tail(wal_.fd, 0, wal); !s.ok()) return s;
      bool empty;
      return List(ids, empty);
    });
  }
  Status Read(std::span<Range> ranges) override {
    return run_([&]() -> Status {
      // Keep result order while reading each segment in offset order. Adjacent
      // fragments from the same flush share a syscall without reading holes.
      std::vector<Range*> order;
      order.reserve(ranges.size());
      for (auto& r : ranges) order.push_back(&r);
      std::sort(order.begin(), order.end(),
                [](auto a, auto b) { return std::tie(a->segment, a->offset) < std::tie(b->segment, b->offset); });
      File file;
      uint64_t previous = 0;
      std::string scratch;
      for (size_t i = 0; i < order.size();) {
        auto& r = *order[i];
        if (r.segment != previous) {
          previous = r.segment;
          file.Reset(OpenFile(Name(previous).c_str(), O_RDONLY));
          if (file.fd < 0) return Error("open metadata segment");
        }
        size_t j = i + 1, bytes = r.length;
        while (j < order.size() && order[j]->segment == previous && order[j]->offset == r.offset + bytes &&
               bytes + order[j]->length <= (1u << 20))
          bytes += order[j++]->length;
        if (auto s = ReadExact(file.fd, r.offset, bytes, j == i + 1 ? r.data : scratch); !s.ok()) return s;
        if (j != i + 1)
          for (auto k = i; k < j; ++k) order[k]->data.assign(scratch, order[k]->offset - r.offset, order[k]->length);
        i = j;
      }
      return {};
    });
  }
  Status Commit(std::string_view frame) override {
    return run_([&] { return Write(wal_.fd, frame, true); });
  }
  Status Append(uint64_t id, std::string_view bytes, bool last) override {
    return run_([&]() -> Status {
      if (scratch_.fd < 0 || building_ != id) {
        scratch_.Reset(OpenFile(Name(id).c_str(), O_CREAT | O_EXCL | O_WRONLY));
        if (scratch_.fd < 0) return Error("create segment");
        building_ = id;
      }
      auto s = Write(scratch_.fd, bytes, last);
      if (!s.ok() || last) scratch_.Reset();
      if (s.ok() && last && ::fsync(dir_.fd)) return Error("sync segment name");
      return s;
    });
  }
  Status Publish(std::string_view manifest, uint64_t discard) override {
    return run_([&]() -> Status {
      std::string suffix;
      if (auto s = Tail(wal_.fd, discard, suffix); !s.ok()) return s;
      if (auto s = Replace("kyte-head", manifest); !s.ok()) return s;
      if (auto s = Replace("kyte-wal", suffix); !s.ok()) return s;
      return OpenWal();
    });
  }
  Status TrimTail(uint64_t valid) override {
    return run_([&]() -> Status {
      if (::ftruncate(wal_.fd, valid) || ::fdatasync(wal_.fd)) return Error("truncate incomplete WAL frame");
      return {};
    });
  }
  Status Remove(uint64_t id) override {
    return run_([&]() -> Status {
      if (::unlinkat(dir_.fd, Name(id).c_str(), 0) && errno != ENOENT) return Error("remove unreachable segment");
      return {};
    });
  }

 private:
  int OpenFile(const char* name, int flags) const {
    return ::openat(dir_.fd, name, flags | O_CLOEXEC | O_NOFOLLOW, 0600);
  }
  Status OpenWal() {
    wal_.Reset(OpenFile("kyte-wal", O_RDWR | O_APPEND));
    return wal_.fd < 0 ? Error("open WAL") : Status{};
  }
  Status List(std::vector<uint64_t>& ids, bool& empty) {
    auto fd = OpenFile(".", O_DIRECTORY | O_RDONLY);
    if (fd < 0) return Error("open directory");
    auto* dir = ::fdopendir(fd);
    if (!dir) {
      ::close(fd);
      return Error("fdopendir");
    }
    empty = true;
    ids.clear();
    errno = 0;
    while (auto* file = ::readdir(dir)) {
      std::string_view name = file->d_name;
      if (name == "." || name == "..") continue;
      empty = false;
      if (!name.starts_with(kPrefix)) continue;
      name.remove_prefix(kPrefix.size());
      uint64_t n = 0;
      auto [p, e] = std::from_chars(name.data(), name.data() + name.size(), n);
      if (e == std::errc{} && p == name.data() + name.size() && n && name == std::to_string(n)) ids.push_back(n);
    }
    auto s = errno ? Error("list tree") : Status{};
    ::closedir(dir);
    return s;
  }
  static Status Tail(int fd, uint64_t begin, std::string& out) {
    struct stat st {};
    if (::fstat(fd, &st)) return Error("stat file");
    if (begin > static_cast<uint64_t>(st.st_size)) return {KYTESTORE_CORRUPTION, "missing WAL prefix"};
    return ReadExact(fd, begin, st.st_size - begin, out);
  }
  Status Replace(const char* name, std::string_view bytes) {
    const auto tmp = std::string(name) + ".tmp";
    if (::unlinkat(dir_.fd, tmp.c_str(), 0) && errno != ENOENT) return Error("remove incomplete file");
    File file;
    file.Reset(OpenFile(tmp.c_str(), O_CREAT | O_WRONLY | O_EXCL));
    if (file.fd < 0) return Error("create temporary file");
    if (auto s = Write(file.fd, bytes, true); !s.ok()) return s;
    if (::renameat(dir_.fd, tmp.c_str(), dir_.fd, name) || ::fsync(dir_.fd)) return Error("publish tree file");
    return {};
  }
  DiskDispatch run_;          // Synchronous-to-caller, parks only the submitting coroutine.
  File dir_, wal_, scratch_;  // Directory lock, active WAL and private segment under construction.
  uint64_t building_ = 0;     // Valid while scratch_ is open.
};
}  // namespace local
Status OpenLocalStorage(const std::string& directory, DiskDispatch dispatch, std::shared_ptr<Storage>& out) {
  if (!dispatch || directory.empty() || out) return {KYTESTORE_INVALID_ARGUMENT, {}};
  auto files = std::make_shared<local::Files>(std::move(dispatch));
  if (auto s = files->Open(directory); !s.ok()) return s;
  out = std::move(files);
  return {};
}
}  // namespace kytestore::tree
