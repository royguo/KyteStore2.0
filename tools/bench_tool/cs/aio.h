#pragma once

#include <fcntl.h>
#include <sys/stat.h>

#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <stdexcept>

namespace kytestore::bench::cs {
namespace fs = std::filesystem;

// Keep the caller's directory out of the cleanup set, including after a failed mount.
class Scratch {
 public:
  explicit Scratch(const std::string& parent) {
    if (!fs::is_directory(parent) || !fs::is_empty(parent))
      throw std::invalid_argument("SPDK AIO requires an existing empty --directory");
    auto name = (fs::canonical(parent) / "cs-bench-XXXXXX").string();
    if (!mkdtemp(name.data())) throw std::system_error(errno, std::generic_category(), "create private run directory");
    path = name;
  }
  Scratch(const Scratch&) = delete;
  Scratch& operator=(const Scratch&) = delete;
  ~Scratch() {
    std::error_code error;
    fs::remove_all(path, error);
    if (error) std::cerr << "cleanup failed for " << path << " " << error.message() << '\n';
  }
  fs::path path;  // Private root owned by this invocation only.
};

inline void VerifyAioDirect(const std::string& image) {
  struct stat target {};
  if (::stat(image.c_str(), &target))
    throw std::system_error(errno, std::generic_category(), "stat benchmark AIO image");
  // SPDK can fall back to a buffered open. Verify its live descriptor, rather
  // than treating the backend name or our own O_DIRECT probe as evidence.
  bool direct = false;
  for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
    const int fd = std::stoi(entry.path().filename().string());
    struct stat opened {};
    if (::fstat(fd, &opened) || opened.st_dev != target.st_dev || opened.st_ino != target.st_ino) continue;
    const int flags = ::fcntl(fd, F_GETFL);
    if (flags >= 0 && (flags & O_DIRECT)) direct = true;
  }
  if (!direct) throw std::runtime_error("SPDK AIO image was not opened with O_DIRECT");
  std::cerr << "aio_image=" << image << " size=" << target.st_size << " allocated=" << target.st_blocks * 512
            << " direct_io=1\n";
}
// Allow for the disk write watermark, per-image metadata and cluster rounding.
inline uint64_t ImageBytes(uint64_t allocated, unsigned partitions) {
  return allocated + (allocated + 3) / 4 + (uint64_t(partitions) << 24);
}
}  // namespace kytestore::bench::cs
