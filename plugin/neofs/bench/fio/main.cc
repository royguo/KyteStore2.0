#include <fcntl.h>
#include <linux/magic.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/vfs.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <latch>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>

#include "../budget.h"
#include "neofs/sdk.h"
#include "registration.h"
#include "workload.h"

namespace neofs::fio {
namespace cfg = kytestore::config;
using Clock = std::chrono::steady_clock;
using sdk::Client;
using sdk::FileHandle;
using sdk::WriterMode;
static void Require(bool ok, const std::string& why) {
  if (!ok) throw std::runtime_error(why);
}
static void Check(const sdk::Status& s, const char* op) {
  if (!s.ok()) throw std::runtime_error(std::string(op) + " " + kytestore_status_label(s.code) + " " + s.message);
}
static void System(bool ok, const char* op) {
  if (!ok) throw std::system_error(errno, std::generic_category(), op);
}
static double Micros(Clock::time_point begin) {
  return std::chrono::duration<double, std::micro>(Clock::now() - begin).count();
}

class File {
 public:
  File(Client& c, const Workload& w, uint32_t index, const std::string& dir)
      : client_(c), w_(w), index_(index), path_(dir + "/f" + std::to_string(index)), plan_(w, index) {}
  File(const File&) = delete;
  ~File() {
    if (map_) munmap(map_, w_.Bytes());
    if (fd_ >= 0) close(fd_);
    if (handle_.inode) client_.CloseFile(handle_);
  }
  void Prepare() {
    // Restore the original image before each mode while keeping the same
    // inodes and shard placement. Exclude preparation from timed counters.
    const bool create = !inode_;
    Check(client_.OpenFile(path_, handle_,
                           {.create = create, .exclusive = create, .writer_mode = WriterMode::kExclusive}),
          "open for seeding");
    Require(create || handle_.inode == inode_, "replaced benchmark inode before reseed");
    inode_ = handle_.inode;
    std::string chunk(sdk::kMaxRangeBytes, 0);
    for (uint64_t at = 0; at < w_.Bytes(); at += chunk.size()) {
      for (uint32_t i = 0; i < chunk.size(); i += w_.bs) Fill(chunk.data() + i, w_.bs, index_, (at + i) / w_.bs, 0);
      Check(client_.PWrite(handle_, at, chunk), "seed");
    }
    Check(client_.FSync(handle_), "seed sync");
    Close();
  }
  void Open(std::string_view engine, WriterMode mode) {
    if (engine == "sdk") {
      Check(client_.OpenFile(
                path_, handle_,
                {.access = w_.Write() ? sdk::FileAccess::kReadWrite : sdk::FileAccess::kReadOnly, .writer_mode = mode}),
            "open");
      Require(handle_.inode == inode_, "replaced benchmark inode");
      sdk::FileFlags flags;
      Check(client_.GetFileFlags(handle_, flags), "get file flags");
      Require(flags.writer_mode == mode, "unexpected benchmark writer mode");
      return;
    }
    fd_ = open((w_.mount + path_).c_str(), (w_.Write() ? O_RDWR : O_RDONLY) | O_CLOEXEC | O_NOFOLLOW);
    System(fd_ >= 0, "open mounted file");
    struct stat st {};
    System(!fstat(fd_, &st), "fstat");
    Require(st.st_ino == inode_ && uint64_t(st.st_size) == w_.Bytes(),
            "mount and SDK must reference the same filesystem");
    if (engine == "mmap") {
      auto p = mmap(nullptr, w_.Bytes(), PROT_READ | (w_.Write() ? PROT_WRITE : 0), MAP_SHARED, fd_, 0);
      System(p != MAP_FAILED, "mmap");
      map_ = static_cast<char*>(p);
      System(!madvise(map_, w_.Bytes(),
                      w_.advice == "random"       ? MADV_RANDOM
                      : w_.advice == "sequential" ? MADV_SEQUENTIAL
                                                  : MADV_NORMAL),
             "madvise");
    } else {
      int e = posix_fadvise(fd_, 0, 0,
                            w_.advice == "random"       ? POSIX_FADV_RANDOM
                            : w_.advice == "sequential" ? POSIX_FADV_SEQUENTIAL
                                                        : POSIX_FADV_NORMAL);
      if (e) throw std::system_error(e, std::generic_category(), "posix_fadvise");
    }
  }
  void Run(uint32_t lane, uint32_t pass, std::vector<double>& samples) const {
    std::string expected(w_.bs, 0), buffer(w_.bs, 0);
    for (uint32_t n = lane; n < w_.Count(); n += w_.jobs / w_.files) {
      const auto block = plan_.order[n];
      const auto at = uint64_t(block) * w_.bs;
      Fill(expected.data(), w_.bs, index_, block, w_.Write() ? pass : 0);
      auto begin = Clock::now();
      if (w_.Write()) {
        if (map_)
          std::memcpy(map_ + at, expected.data(), w_.bs);
        else if (fd_ >= 0) {
          auto count = pwrite(fd_, expected.data(), w_.bs, at);
          System(count >= 0, "pwrite");
          Require(count == w_.bs, "short write");
        } else
          Check(client_.PWrite(handle_, at, expected), "PWrite");
      } else {
        if (fd_ < 0)
          Check(client_.PRead(handle_, at, w_.bs, buffer), "PRead");
        else if (!map_) {
          auto count = pread(fd_, buffer.data(), w_.bs, at);
          System(count >= 0, "pread");
          Require(count == w_.bs, "short read");
        }
        if (map_ ? std::memcmp(map_ + at, expected.data(), w_.bs) != 0 : buffer != expected)
          throw std::runtime_error("read mismatch");
      }
      samples.push_back(Micros(begin));
    }
  }
  void Sync() {
    if (map_) System(!msync(map_, w_.Bytes(), MS_SYNC), "msync");
    if (fd_ >= 0)
      System(!fsync(fd_), "fsync");
    else
      Check(client_.FSync(handle_), "FSync");
  }
  void Close() {
    if (map_) {
      System(!munmap(map_, w_.Bytes()), "munmap");
      map_ = nullptr;
    }
    if (fd_ >= 0) System(!close(std::exchange(fd_, -1)), "close");
    if (handle_.inode) {
      Check(client_.CloseFile(handle_), "CloseFile");
      handle_ = {};
    }
  }
  void Verify(uint32_t pass) {
    Check(client_.OpenFile(path_, handle_, {.access = sdk::FileAccess::kReadOnly}), "verify open");
    Require(handle_.inode == inode_, "inode changed during write");
    std::string actual, expected(sdk::kMaxRangeBytes, 0);
    for (uint64_t at = 0; at < w_.Bytes(); at += expected.size()) {
      Check(client_.PRead(handle_, at, expected.size(), actual), "verify read");
      for (uint32_t j = 0; j < expected.size(); j += w_.bs) {
        auto block = (at + j) / w_.bs;
        Fill(expected.data() + j, w_.bs, index_, block, plan_.changed[block] ? pass : 0);
      }
      Require(actual == expected, "write verification failed in " + path_ + " near byte " + std::to_string(at));
    }
    Close();
  }
  void Remove() { Check(client_.Remove(path_), "remove scratch file"); }

 private:
  Client& client_;       // Owns handles for the whole run.
  const Workload& w_;    // Frozen plan shared by all files.
  uint32_t index_;       // Zero-based file within this test.
  std::string path_;     // Only generated names below the newly created directory.
  Schedule plan_;        // Same issue order for all engines and repeat passes.
  sdk::Inode inode_{};   // Identity recorded on exclusive creation.
  FileHandle handle_{};  // Native open, empty while using Linux.
  int fd_ = -1;          // Mounted file descriptor or -1.
  char* map_ = nullptr;  // Shared mapping spanning this file, if used.
};

using Files = std::vector<std::unique_ptr<File>>;
static std::string Measure(const Workload& w, Files& files, Client& client, const std::string& engine, WriterMode mode,
                           uint32_t pass) {
  std::vector<std::vector<double>> samples(w.jobs);
  std::vector<std::exception_ptr> errors(w.jobs);
  std::latch start(1), ready(w.jobs);
  std::vector<std::thread> workers;
  auto before = client.GetClientStats();
  try {
    for (uint32_t i = 0; i < w.jobs; i++) {
      samples[i].reserve(w.Count() / (w.jobs / w.files) + 1);
      workers.emplace_back([&, i] {
        ready.count_down();
        start.wait();
        try {
          files[i % w.files]->Run(i / w.files, pass, samples[i]);
        } catch (...) {
          errors[i] = std::current_exception();
        }
      });
    }
  } catch (...) {
    start.count_down();
    for (auto& worker : workers) worker.join();
    throw;
  }
  ready.wait();
  auto begin = Clock::now();
  start.count_down();
  for (auto& worker : workers) worker.join();
  for (const auto& e : errors)
    if (e) std::rethrow_exception(e);
  double issued = Micros(begin);
  // Exclusive PWrite may return before publication. Include the final
  // barrier on every inode in IOPS and in the SDK statistics snapshot.
  if (w.Write())
    for (auto& file : files) file->Sync();
  auto elapsed = Micros(begin);
  auto stats = client.GetClientStats();
  std::vector<double> all;
  all.reserve(w.Count() * w.files);
  for (auto& row : samples) all.insert(all.end(), row.begin(), row.end());
  Require(all.size() == w.files * w.Count(), "incomplete workload");
  std::sort(all.begin(), all.end());
  auto pct = [&](size_t p) { return all[(all.size() * p - 1) / 100]; };
  const char* writer = "null";
  if (engine == "sdk" && w.Write()) writer = mode == WriterMode::kExclusive ? R"("exclusive")" : R"("shared")";
  char line[1024];
  int len = std::snprintf(
      line, sizeof(line),
      R"({"engine":"%s","writer_mode":%s,"rw":"%s","bs":%u,"jobs":%u,"files":%u,"file_mib":%u,)"
      R"("advice":"%s","seed":%u,"pass":%u,"ops":%zu,"iops":%.2f,"mib_s":%.2f,)"
      R"("p50_us":%.2f,"p95_us":%.2f,"p99_us":%.2f,"submit_ms":%.3f,"sync_ms":%.3f,)"
      R"("sdk_read_rpcs":%llu,"sdk_extent_hits":%llu,"sdk_appends":%llu,"sdk_syncs":%llu,"sdk_publishes":%llu,)"
      R"("sdk_append_us":%llu,"sdk_sync_us":%llu,"sdk_publish_us":%llu})",
      engine.c_str(), writer, w.rw.c_str(), w.bs, w.jobs, w.files, w.file_mib, w.advice.c_str(), w.seed, pass,
      all.size(), 1e6 * all.size() / elapsed, 1e6 * all.size() * w.bs / elapsed / kMiB, pct(50), pct(95), pct(99),
      issued / 1000, (elapsed - issued) / 1000, (unsigned long long)(stats.read_rpcs - before.read_rpcs),
      (unsigned long long)(stats.extent_cache_hits - before.extent_cache_hits),
      (unsigned long long)(stats.direct_appends - before.direct_appends),
      (unsigned long long)(stats.direct_syncs - before.direct_syncs),
      (unsigned long long)(stats.direct_publishes - before.direct_publishes),
      (unsigned long long)(stats.direct_append_us - before.direct_append_us),
      (unsigned long long)(stats.direct_sync_us - before.direct_sync_us),
      (unsigned long long)(stats.direct_publish_us - before.direct_publish_us));
  Require(len > 0 && size_t(len) < sizeof(line), "could not encode result");
  return line;
}

static void Run(const Workload& w, sdk::Options options) {
  if (w.engine != "sdk") {
    struct statfs fs {};
    System(!statfs(w.mount.c_str(), &fs), "mount target");
    Require(fs.f_type == FUSE_SUPER_MAGIC, "mount target is not a FUSE filesystem");
  }
  Client client;
  Check(client.Open(options), "open client");
  // Each engine uses fresh inodes. An earlier mounted run must not
  // populate the kernel page cache for the next engine.
  for (const std::string engine : {"sdk", "fuse", "mmap"}) {
    if (w.engine != "all" && w.engine != engine) continue;
    std::string dir =
        "/neofs-fio-" + std::to_string(getpid()) + "-" + std::to_string(Clock::now().time_since_epoch().count());
    sdk::Entry scratch;
    Check(client.Mkdir(dir, scratch), "create private run directory");
    std::fprintf(stderr, "Temporary NeoFS directory %s\n", dir.c_str());
    Files files;
    for (uint32_t i = 0; i < w.files; i++) files.push_back(std::make_unique<File>(client, w, i, dir));
    std::vector<std::string> results;
    for (auto mode : w.WriterModes()) {
      for (auto& f : files) f->Prepare();
      for (auto& f : files) f->Open(engine, mode);
      for (uint32_t pass = 1; pass <= w.passes; pass++)
        results.push_back(Measure(w, files, client, engine, mode, pass));
      for (auto& f : files) f->Close();
      if (w.Write())
        for (auto& f : files) f->Verify(w.passes);
    }
    // Report a pair only after both modes have passed the complete readback.
    for (const auto& line : results) std::puts(line.c_str());

    for (auto& f : files) f->Remove();
    Check(client.Remove(dir), "remove private directory");
  }
}
static int Main(std::vector<std::string_view> args) {
  sdk::Options options;
  Resources resources{};
  Workload w;
  cfg::Registry r;
  registration::Common(r, options, resources);
  r.Bind("engine", w.engine, "workload", "sdk, fuse, mmap or all. Each engine uses fresh files.");
  r.Bind("writer-mode", w.writer_mode, "workload",
         "Writer lease for SDK write and randwrite. Use shared, exclusive or both on the same files.");
  r.Bind("mount-target", w.mount, "workload", "Absolute path to the mounted root. Required for fuse, mmap and all.");
  r.Bind("rw", w.rw, "workload", "read, randread, write or randwrite. Writes overwrite prefilled files.");
  r.Bind("bs", w.bs, "workload", "Aligned IO size, 4096 or 65536 bytes.").Unit("bytes");
  r.Bind("jobs", w.jobs, "workload", "Concurrent application threads. Use a multiple of files.").Range(1, 128);
  r.Bind("files", w.files, "workload", "Number of test files per engine.").Range(1, 128);
  r.Bind("file-mib", w.file_mib, "workload", "Size of each test file. Limit total logical data to 16 GiB.").Unit("MiB");
  r.Bind("operations", w.operations, "workload", "Operations per file per pass. Zero traverses the entire file.");
  r.Bind("passes", w.passes, "workload", "Repeat the same offsets on the same open descriptors.").Range(1, 32);
  r.Bind("seed", w.seed, "workload", "Seed for random permutations.");
  r.Bind("advice", w.advice, "workload", "Linux readahead hint. Use normal, random or sequential.");
  r.Bind("cache-extents", options.cache_extents, "sdk",
         "Enable native SDK extent caching. Mount settings are independent.");
  auto action = cfg::Action::Run;
  if (!cfg::Actions(args, action)) return 2;
  if (action != cfg::Action::Help && action != cfg::Action::Generate) {
    cfg::Values flags;
    for (auto arg : args) {
      auto eq = arg.find('=');
      Require(arg.starts_with("--") && eq != arg.npos && eq > 2 && eq + 1 < arg.size() &&
                  flags.emplace(arg.substr(2, eq - 2), arg.substr(eq + 1)).second,
              "expected unique --name=value options");
    }
    if (auto err = r.Resolve({}, std::move(flags)); !err.empty()) throw std::invalid_argument(err);
    if (auto err = w.Validate(); !err.empty()) throw std::invalid_argument(err);
    Check(SizeResources(options, AvailableResources(), false, resources), "resource plan");
    if (w.engine == "sdk" || w.engine == "all") sdk::bench::WarnSdkConcurrency("jobs", w.jobs, resources.max_calls);
  }
  if (action != cfg::Action::Run) {
    std::fputs(cfg::Report(action, r.Rows()).c_str(), stdout);
    return 0;
  }
  std::fputs(cfg::Text(r.Rows()).c_str(), stderr);
  Run(w, options);
  return 0;
}
}  // namespace neofs::fio
int main(int argc, char** argv) {
  try {
    return neofs::fio::Main({argv + 1, argv + argc});
  } catch (const std::exception& e) {
    std::fprintf(stderr, "neofs_fio failed: %s\n", e.what());
    return 1;
  }
}
