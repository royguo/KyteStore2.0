#include "chunkserver/file_chunk_fs.h"

#include <photon/io/aio-wrapper.h>
#include <sys/statvfs.h>

#include "chunkserver/chunk_recovery.h"
#include "chunkserver/io_util.h"
#include "common/fault_injection.h"
#include "common/log.h"
#include "common/thread_placement.h"
#include "protocol/chunk_header.h"
#include "protocol/metadata_format.h"
#ifdef KYTE_IO_ENGINE_EXPERIMENTS
#include <photon/io/iouring-wrapper.h>
#endif
#include <dirent.h>
#include <fcntl.h>
#include <linux/falloc.h>
#include <photon/thread/thread.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <limits>
#include <map>
#include <mutex>
#include <thread>

#include "service/chunkserver_config.h"
#include "service/store_identity.h"

namespace kyte::v2::local {
class FileIo {
 public:
  static constexpr std::string_view kSuffix = ".chunk", kRepairInfix = ".repair.";
  static std::string Name(ChunkObjectKey key) {
    std::string name = std::to_string(key.id);
    if (key.generation) {
      name += kRepairInfix;
      name += std::to_string(key.generation);
    }
    name += kSuffix;
    return name;
  }
  static bool ParseName(std::string_view name, ChunkObjectKey& key) {
    if (!name.ends_with(kSuffix)) return false;
    name.remove_suffix(kSuffix.size());
    const auto split = name.find(kRepairInfix);
    key = {};
    if (!kytestore::SystemUtil::ParseCanonicalUnsigned(name.substr(0, split), key.id)) return false;
    return split == name.npos ||
           (kytestore::SystemUtil::ParseCanonicalUnsigned(name.substr(split + kRepairInfix.size()), key.generation) &&
            key.generation);
  }
  static Result RecoveryReadError(const char* operation, bool& retryable) {
    retryable = errno == EIO || errno == ETIMEDOUT;
    return IoUtil::Error(operation);
  }
  static bool FullHole(int fd, uint64_t offset) {
    const auto hole = ::lseek(fd, static_cast<off_t>(offset), SEEK_HOLE);
    if (hole < 0 || uint64_t(hole) != offset) return false;
    const auto data = ::lseek(fd, static_cast<off_t>(offset), SEEK_DATA);
    if (data >= 0) return uint64_t(data) >= offset + kPageBytes;
    if (errno != ENXIO) return false;
    struct stat st {};
    return ::fstat(fd, &st) == 0 && st.st_size >= 0 && uint64_t(st.st_size) >= offset + kPageBytes;
  }
  static bool ProbeDiscard(int directory_fd) {
    // Anonymous scratch inode: no persistent application metadata or sidecar.
    int fd = ::openat(directory_fd, ".", O_TMPFILE | O_RDWR | O_DIRECT | O_CLOEXEC, 0600);
    if (fd < 0) return false;
    alignas(kPageBytes) std::array<char, 3 * kPageBytes> data;
    data.fill('x');
    const bool supported = IoUtil::WriteDirect(fd, data.data(), data.size(), 0, "write discard probe").ok() &&
                           ::fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, kPageBytes, kPageBytes) == 0 &&
                           FullHole(fd, kPageBytes) && !FullHole(fd, 0) && !FullHole(fd, 2 * kPageBytes);
    ::close(fd);
    return supported;
  }
  // Blocking metadata and durability syscalls run on a short-lived helper.
  // ExecuteLifecycle serializes these operations per store. Data IO stays on the owner.
  struct DurableTask {
    enum class Action { SyncCreated, SyncFile, Unlink, Trim, Reserve, RecoverTail, ReserveWriteSequence };
    Action action;                            // File operation for the worker.
    int fd;                                   // File descriptor for the requested operation.
    int directory_fd;                         // Parent directory descriptor for namespace changes.
    std::string filename;                     // Relative file name for the operation.
    Result result;                            // Final I/O status published to the submitter.
    std::atomic<bool> done{false};            // Worker has finished accessing the task.
    std::span<const DiscardedPages> pages{};  // Borrowed until Execute joins the lifecycle worker.
    uint64_t length = 0;                      // Size of the requested extent in bytes.
    bool retryable_sync = false;              // Sync failure is eligible for another attempt.
    std::string_view disk_id{};               // Stable disk identity used by identity operations.
    std::string_view node_id{};               // Expected owning node identity.
    uint64_t write_seq_upper = 0;             // Reserved upper bound of the page write sequence.
    static Result SyncFile(int fd) {
      KYTE_FAULT_RETURN("file.sync_data");
      int rc;
      do {
        rc = ::fdatasync(fd);
      } while (rc < 0 && errno == EINTR);
      return rc < 0 ? IoUtil::Error("sync chunk data") : Result{};
    }
    Result PunchHoles() const {
      bool changed = false;
      for (const auto [first, count] : pages) {
        if (::fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, (first + 1) * kPageBytes, count * kPageBytes) !=
            0) {
          const int error = errno;
          auto failure = IoUtil::Error("discard chunk range");
          if (changed || (error != EINVAL && error != EOPNOTSUPP && error != ENOSYS))
            return UnknownMutation(std::move(failure));
          return failure;
        }
        changed = true;
      }
      auto synced = SyncFile(fd);
      return synced.ok() ? synced : UnknownMutation(std::move(synced));
    }
    static void Run(DurableTask* task) {
      try {
        const int placement = kytestore::ThreadPlacement::BindHelper("kyte-lifecycle");
        if (placement)
          task->result = {kytestore::client::IoCode(placement), "bind lifecycle worker"};
        else if (task->action == Action::ReserveWriteSequence) {
          task->result =
              DiskMetadataDirectory::Publish(task->directory_fd, task->disk_id, task->node_id, task->write_seq_upper);
        } else if (task->action == Action::Reserve) {
          if (::fallocate(task->fd, FALLOC_FL_KEEP_SIZE, 0, task->length) != 0)
            task->result = IoUtil::Error("reserve chunk storage");
        } else if (task->action == Action::Trim) {
          task->result = task->PunchHoles();
        } else if (task->action == Action::Unlink) {
          if (::unlinkat(task->directory_fd, task->filename.c_str(), 0) != 0 && errno != ENOENT)
            task->result = IoUtil::Error("unlink chunk");
        } else if (task->action == Action::RecoverTail) {
          if (::ftruncate(task->fd, task->length) != 0 || ::fdatasync(task->fd) != 0)
            task->result = IoUtil::Error("persist recovered tail");
        } else {
          task->result = SyncFile(task->fd);
          task->retryable_sync = ChunkFS::IsDeviceIoError(task->result.code) || task->result.code == Code::kNoSpace;
        }
        if (task->result.ok() && (task->action == Action::SyncCreated || task->action == Action::Unlink) &&
            ::fsync(task->directory_fd) != 0)
          task->result = IoUtil::Error("sync chunk directory");
      } catch (const std::bad_alloc&) {
        task->result = {Code::kOutOfMemory, {}};
      } catch (...) {
        task->result = {Code::kInternal, {}};
      }
      task->done.store(true, std::memory_order_release);
    }
    Result Execute() {
      try {
        std::thread worker(&DurableTask::Run, this);
        while (!done.load(std::memory_order_acquire)) photon::thread_usleep(1000);
        worker.join();
      } catch (const std::system_error& error) {
        return {Code::kIoError, error.what()};
      }
      return std::move(result);
    }
  };
};

struct PhotonFileChunkFS::Impl {
  DiskMetadataDirectory private_metadata;  // Fallback local metadata directory owned by this backend.
  DiskMetadataDirectory& metadata;         // Selected per-disk metadata directory.
  IoUtil::Fd data_directory;               // Owned descriptor for the data directory.
  bool use_uring = false;                  // Use the io_uring path for file operations.
  size_t batch_pages = 1;                  // Maximum number of pages in a data batch.
  photon::semaphore io_slots{SpdkChunkOptions::kMaxIoDepth};  // Semaphore bounding concurrent data I/Os.
  int directory_fd = -1;                                      // Directory descriptor used for relative operations.
  Result ready;                                               // Backend initialization status.
  HandleCache<int, -1, ChunkObjectKey> files;                 // Cache of open files indexed by physical object.
  using FilePin = HandleCache<int, -1, ChunkObjectKey>::Pin;
  photon::mutex handle_mutex;                      // Protects handle-cache mutations.
  RtcEventRecorder events;                         // RTC thread observations for diagnostics.
  kytestore::metrics::QueueTracker data_pending;   // Queue awaiting data I/O completion.
  long owner = kytestore::SystemUtil::ThreadId();  // Thread owning the Photon file backend.
  RecoveryInspections inspections;                 // Startup inspections still in flight.
  bool recovering = false;                         // A startup scan is active.
  bool recovered = false;                          // Initial recovery has completed.
  bool lifecycle_busy = false;                     // An exclusive lifecycle operation is active.
  bool discard_supported = false;                  // Backend supports physical range discard.
  Impl(const std::string& path, HandleCacheOptions options, std::string_view expected_node)
      : metadata(private_metadata), files(options.max_open_handles) {
    if (!options.max_open_handles || options.max_open_handles > HandleCacheOptions::kMaxFileHandles) {
      ready = {Code::kInvalidArgument, "invalid open handle limit"};
      return;
    }
    try {
      ready = metadata.Open(path, expected_node, true);
      directory_fd = metadata.fd();
      if (ready.ok()) discard_supported = FileIo::ProbeDiscard(directory_fd);
    } catch (const std::bad_alloc&) {
      ready = {Code::kOutOfMemory, {}};
    } catch (...) {
      ready = {Code::kInternal, {}};
    }
  }
  Impl(DiskMetadataDirectory& identity, const ChunkServerConfig& config)
      : metadata(identity),
        use_uring(true),
        batch_pages(config.spdk.batch_pages),
        io_slots(config.spdk.max_inflight_io),
        files(config.handles.max_open_handles) {
#ifndef KYTE_IO_ENGINE_EXPERIMENTS
    ready = {Code::kUnsupported, "direct-file io_uring needs an experimental build"};
    return;
#endif
    // Bind the separate data directory to this disk for the lifetime of the mount.
    ready = private_metadata.Open(config.disk_data_dir, identity.node_id(), config.spdk.format, identity.disk_id());
    if (!ready.ok()) return;
    if (config.spdk.format) {
      if (::mkdirat(private_metadata.fd(), ChunkServerConfig::kFileChunkDirectory, 0700) != 0 ||
          ::fsync(private_metadata.fd()) != 0) {
        ready = IoUtil::Error("create durable chunk directory");
        return;
      }
    }
    data_directory.value = ::openat(private_metadata.fd(), ChunkServerConfig::kFileChunkDirectory,
                                    O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    directory_fd = data_directory.value;
    if (directory_fd < 0)
      ready = IoUtil::Error("open chunk directory");
    else
      discard_supported = FileIo::ProbeDiscard(directory_fd);
  }
  ssize_t Submit(int fd, void* data, size_t size, off_t offset, bool write) const {
#ifdef KYTE_IO_ENGINE_EXPERIMENTS
    if (use_uring) {
      iovec entry{data, size};
      return write ? photon::iouring_pwritev(fd, &entry, 1, offset) : photon::iouring_preadv(fd, &entry, 1, offset);
    }
#endif
    return write ? photon::libaio_pwrite(fd, data, size, offset) : photon::libaio_pread(fd, data, size, offset);
  }
  ~Impl() {
    if (!files.CloseAll(CloseFile).ok()) std::terminate();
  }
  Result Check() const {
    if (kytestore::SystemUtil::ThreadId() != owner) return {Code::kInvalidArgument, "wrong owner thread"};
    return ready;
  }
  Result ExecuteLifecycle(FileIo::DurableTask& task) {
    // Bound lifecycle worker concurrency per disk. Waiting occurs in Photon,
    // never through an OS mutex and never gates ordinary ReadPage/WritePage.
    while (lifecycle_busy) photon::thread_usleep(1000);
    lifecycle_busy = true;
    struct Guard {
      bool& busy;  // Busy flag released on scope exit.
      ~Guard() { busy = false; }
    } guard{lifecycle_busy};
    return task.Execute();
  }
  Result ReadRecoveryPages(int fd, uint64_t index, std::span<Page> pages, bool footer, bool& retryable_io) {
    events.Record(footer ? "recovery_footer_submit" : "recovery_tail_submit");
#ifdef KYTE_ENABLE_FAULT_INJECTION
    Code injected;
    if (kytestore::fault::Inject("file.recovery_read", injected)) {
      retryable_io = ChunkFS::IsDeviceIoError(injected);
      return {injected, "file recovery page read"};
    }
#endif
    const auto n = Submit(fd, pages.data(), pages.size_bytes(), index * kPageBytes, false);
    if (n < 0)
      return FileIo::RecoveryReadError(footer ? "read footer during recovery" : "read tail during recovery",
                                       retryable_io);
    events.Record(footer ? "recovery_footer_complete" : "recovery_tail_complete");
    if (size_t(n) != pages.size_bytes()) {
      retryable_io = true;
      return {Code::kIoError, "short direct read during chunk recovery"};
    }
    return {};
  }
  static Result CloseFile(ChunkObjectKey, int fd) {
    ::close(fd);
    return {};
  }
  Result Open(ChunkObjectKey id, FilePin& pin, IoDeadline deadline = {}) {
    auto result = OpenHandle(id, pin, deadline);
    // Resource/handle acquisition is not evidence of damaged target data.
    // A missing file or malformed extent still requires the normal fence.
    if (!result.ok() && result.code != Code::kNotFound && result.code != Code::kCorruption)
      result.data_io_not_started = true;
    return result;
  }
  Result OpenHandle(ChunkObjectKey id, FilePin& pin, IoDeadline deadline) {
    auto result = Check();
    if (!result.ok()) return result;
    if (files.TryPin(id, pin)) {
      files.Hit();
      return {};
    }
    files.Miss();
    if (handle_mutex.lock(deadline.Remaining()) != 0) return IoDeadline::Rejected();
    std::unique_lock<photon::mutex> lock(handle_mutex, std::adopt_lock);
    if (deadline.Expired()) return IoDeadline::Rejected();
    if (files.TryPin(id, pin)) return {};
    result = files.Reserve(id, pin, CloseFile);
    if (!result.ok()) return result;
    const int fd =
        ::openat(directory_fd, FileIo::Name(id).c_str(), O_RDWR | O_DIRECT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) return errno == ENOENT ? Result{Code::kNotFound, "chunk file missing"} : IoUtil::Error("open chunk");
    IoUtil::Fd opened{fd};
    struct stat st {};
    if (::fstat(fd, &st)) return IoUtil::Error("stat opened chunk");
    if (!S_ISREG(st.st_mode)) return {Code::kCorruption, "chunk is not a regular file"};
    pin.Set(fd);
    opened.value = -1;
    return {};
  }
  Result Transfer(ChunkObjectKey id, uint64_t index, Page* pages, size_t count, bool write, IoTrace* trace,
                  IoDeadline deadline) {
    if (!count) return {};
    constexpr auto max_pages = uint64_t(std::numeric_limits<off_t>::max()) / kPageBytes;
    if (index >= max_pages || count > max_pages - index - 1) return {Code::kOutOfRange, "physical offset overflow"};
    FilePin pin;
    auto result = Open(id, pin, deadline);
    if (!result.ok()) return result;
    if (deadline.Expired() || io_slots.wait(1, deadline.Remaining()) != 0) return IoDeadline::Rejected();
    struct Slot {
      photon::semaphore& slots;  // Admission semaphore whose slot is returned at scope exit.
      ~Slot() { slots.signal(1); }
    } slot{io_slots};
    const size_t bytes = count * kPageBytes;
    PageBuffer bounce;
    Page* data = pages;
    // RPC buffers already meet O_DIRECT alignment. Single-page maintenance callers may use the stack.
    if (reinterpret_cast<uintptr_t>(pages) % kPageBytes) {
      try {
        data = static_cast<Page*>(kytestore::memory::Allocate(bytes, kPageBytes));
      } catch (const std::bad_alloc&) {
        return {Code::kOutOfMemory, {}};
      }
      bounce =
          PageBuffer(data, count, nullptr, [](void*, Page* ptr) noexcept { kytestore::memory::Free(ptr, kPageBytes); });
      if (write) std::memcpy(data, pages, bytes);
      IoTrace::Add(trace, IoCounter::StagingCopyBytes, bytes);
    }
    if (write) {
      KYTE_FAULT_BEFORE_IO("file.write");
    } else {
      KYTE_FAULT_RETURN("file.read");
    }
    events.Record(write ? "disk_write_submit" : "disk_read_submit");
    IoStageScope backend(trace, IoStage::BackendIo);
    IoTrace::Submit(trace, write, bytes);
    kytestore::metrics::QueueTracker::Ticket pending;
    pending.Enter(data_pending, bytes);
    const ssize_t n = Submit(pin.get(), data, bytes, (1 + index) * kPageBytes, write);
    const int io_errno = errno;
    pending.Reset();
    backend.Stop();
    events.Record(write ? "disk_write_complete" : "disk_read_complete");
    if (n != ssize_t(bytes)) {
      IoTrace::Add(trace, IoCounter::IoErrors);
      if (n < 0) {
        errno = io_errno;
        return IoUtil::Error("direct file IO");
      }
      return {Code::kIoError, "short direct file IO"};
    }
    if (write) {
      KYTE_FAULT_RETURN("file.write_complete");
    } else if (data != pages)
      std::memcpy(pages, data, bytes);
    return {};
  }
  Result TransferRange(ChunkObjectKey id, uint64_t index, Page* data, size_t count, bool write, IoTrace* trace,
                       IoDeadline deadline) {
    for (size_t i = 0; i < count;) {
      const auto batch = std::min(batch_pages, count - i);
      auto result = Transfer(id, index + i, data + i, batch, write, trace, write && i ? IoDeadline{} : deadline);
      if (!result.ok()) {
        if (write && i) result.data_io_not_started = false;
        return result;
      }
      i += batch;
    }
    return {};
  }
};
PhotonFileChunkFS::PhotonFileChunkFS(const std::string& directory, HandleCacheOptions options, std::string_view node_id)
    : impl_(std::make_unique<Impl>(directory, options, node_id)) {
  if (!impl_->ready.ok()) return;
  impl_->ready = StartWriteSequence(impl_->metadata.write_seq_limit());
}
PhotonFileChunkFS::PhotonFileChunkFS(DiskMetadataDirectory& identity, const ChunkServerConfig& config)
    : impl_(std::make_unique<Impl>(identity, config)) {
  if (impl_->ready.ok()) impl_->ready = StartWriteSequence(identity.write_seq_limit());
}
size_t PhotonFileChunkFS::BatchPages() const { return impl_->batch_pages; }
bool PhotonFileChunkFS::DeviceFailure(Code code) const { return impl_->use_uring && IsDeviceIoError(code); }
Result PhotonFileChunkFS::PersistWriteSeqLimit(uint64_t upper) {
  if (!photon::CURRENT)
    return DiskMetadataDirectory::Publish(impl_->metadata.fd(), impl_->metadata.disk_id(), impl_->metadata.node_id(),
                                          upper);
  FileIo::DurableTask task{FileIo::DurableTask::Action::ReserveWriteSequence, -1, impl_->metadata.fd(), {}, {}};
  task.disk_id = impl_->metadata.disk_id();
  task.node_id = impl_->metadata.node_id();
  task.write_seq_upper = upper;
  return impl_->ExecuteLifecycle(task);
}
PhotonFileChunkFS::~PhotonFileChunkFS() { impl_->inspections.Drain(); }
Result PhotonFileChunkFS::Ready() const { return impl_->Check(); }
const std::string& PhotonFileChunkFS::disk_id() const { return impl_->metadata.disk_id(); }
const std::string& PhotonFileChunkFS::node_id() const { return impl_->metadata.node_id(); }
Result PhotonFileChunkFS::Create(ChunkObjectKey id, ChunkCreateProfile options, uint64_t unique_id) {
  kytestore::tracing::StageTimer device(IoStage::StorageMeta);
  KYTE_FAULT_RETURN("file.create");
  auto result = impl_->Check();
  if (!result.ok()) return result;
  if (impl_->recovering) return {Code::kConflict, "recovery in progress"};
  photon::scoped_lock lock(impl_->handle_mutex);
  Impl::FilePin pin;
  if (impl_->files.TryPin(id, pin)) return {Code::kAlreadyExists, "file already opened"};
  result = impl_->files.Reserve(id, pin, Impl::CloseFile);
  if (!result.ok()) return result;
  if (options == ChunkCreateProfile{}) options = DefaultCreateOptions(ChunkStoreOptions{}.max_chunk_bytes);
  ChunkHeader header;
  result = header.Initialize(id.id, unique_id, options);
  if (!result.ok()) return result;
  const auto name = FileIo::Name(id);
  int fd =
      ::openat(impl_->directory_fd, name.c_str(), O_CREAT | O_EXCL | O_RDWR | O_DIRECT | O_CLOEXEC | O_NOFOLLOW, 0600);
  if (fd < 0) {
    if (errno == EEXIST) return {Code::kAlreadyExists, "file exists"};
    return IoUtil::Error("create chunk");
  }
  pin.Set(fd);
  lock.unlock();
  if (options.preallocate) {
    FileIo::DurableTask task{FileIo::DurableTask::Action::Reserve, fd, impl_->directory_fd, {}, {}};
    task.length = ChunkFormat::StorageBytes(options.capacity);
    result = impl_->ExecuteLifecycle(task);
  }
  if (result.ok()) {
    alignas(kPageBytes) Page header_page;
    header.Encode(header_page);
    const auto n = impl_->Submit(fd, header_page.data(), header_page.size(), 0, true);
    if (n < 0)
      result = IoUtil::Error("write chunk header");
    else if (n != kPageBytes)
      result = {Code::kIoError, "short chunk header write"};
  }
  if (!result.ok()) {
    photon::scoped_lock cleanup(impl_->handle_mutex);
    pin.Reset();
    impl_->files.Erase(id, Impl::CloseFile);
    if (::unlinkat(impl_->directory_fd, name.c_str(), 0) != 0) return IoUtil::Error("unlink incomplete chunk");
    return result;
  }
  return {};
}
Result PhotonFileChunkFS::SyncData(ChunkObjectKey id) {
  KYTE_FAULT_RETURN("chunk.sync_data");
  Impl::FilePin pin;
  auto result = impl_->Open(id, pin);
  if (!result.ok()) return result;
  FileIo::DurableTask task{FileIo::DurableTask::Action::SyncFile, pin.get(), impl_->directory_fd, {}, {}};
  return impl_->ExecuteLifecycle(task);
}
Result PhotonFileChunkFS::SyncCreated(ChunkObjectKey id) {
  KYTE_FAULT_RETURN("file.sync_created");
  Impl::FilePin pin;
  auto result = impl_->Open(id, pin);
  if (!result.ok()) return result;
  const int fd = pin.get();
  FileIo::DurableTask task{FileIo::DurableTask::Action::SyncCreated, fd, impl_->directory_fd, {}, {}};
  return impl_->ExecuteLifecycle(task);
}
Result PhotonFileChunkFS::Seal(ChunkObjectKey id, uint64_t length, uint64_t seal_time, uint64_t unique_id) {
  kytestore::tracing::StageTimer device(IoStage::StorageMeta);
  KYTE_FAULT_RETURN("file.seal");
  Impl::FilePin pin;
  auto result = impl_->Open(id, pin);
  if (!result.ok()) return result;
  const int fd = pin.get();
  const uint64_t pages = ChunkFormat::DataPages(length);
  if (pages > uint64_t(std::numeric_limits<off_t>::max()) / kPageBytes - 2)
    return {Code::kOutOfRange, "sealed file size overflow"};
  struct stat st {};
  if (::fstat(fd, &st) != 0) {
    result = IoUtil::Error("stat chunk before seal");
    result.data_io_not_started = true;
    return result;
  }
  if (st.st_size < 0 || uint64_t(st.st_size) < (1 + pages) * kPageBytes)
    return {Code::kCorruption, "seal data extent shorter than EOF"};
  if (uint64_t(st.st_size) > (1 + pages) * kPageBytes) {
    // A zero slot may have shortened the logical EOF during recovery.
    FileIo::DurableTask trim{FileIo::DurableTask::Action::RecoverTail, fd, impl_->directory_fd, {}, {}};
    trim.length = (1 + pages) * kPageBytes;
    result = impl_->ExecuteLifecycle(trim);
    if (!result.ok()) return result;
  }
  Page footer = ChunkFormat::MakeFooter(id.id, unique_id, length, seal_time);
  result = WritePage(id, pages, footer);
  if (!result.ok()) return result;
  FileIo::DurableTask task{FileIo::DurableTask::Action::SyncFile, fd, impl_->directory_fd, {}, {}};
  return impl_->ExecuteLifecycle(task);
}
Result PhotonFileChunkFS::Delete(ChunkObjectKey id) {
  kytestore::tracing::StageTimer device(IoStage::StorageMeta);
  KYTE_FAULT_RETURN("file.delete");
  auto result = impl_->Check();
  if (!result.ok()) return result;
  {
    photon::scoped_lock lock(impl_->handle_mutex);
    result = impl_->files.Erase(id, Impl::CloseFile);
    if (!result.ok()) return result;
  }
  // Caller first durably records Deleted and drains in-flight readers.
  FileIo::DurableTask task{FileIo::DurableTask::Action::Unlink, -1, impl_->directory_fd, FileIo::Name(id), {}};
  result = impl_->ExecuteLifecycle(task);
  return result;
}
Result PhotonFileChunkFS::Trim(ChunkObjectKey id, uint64_t offset, uint64_t length) {
  if (!length || offset % kPageBytes || length % kPageBytes)
    return {Code::kInvalidArgument, "invalid physical discard range"};
  const DiscardedPages range{offset / kPageBytes, length / kPageBytes};
  return PunchHoles(id, {&range, 1}, false);
}
Result PhotonFileChunkFS::TrimClusters(ChunkObjectKey id, std::span<const DiscardedPages> pages) {
  return PunchHoles(id, pages, true);
}
Result PhotonFileChunkFS::PunchHoles(ChunkObjectKey id, std::span<const DiscardedPages> pages, bool clusters) {
  kytestore::tracing::StageTimer device(IoStage::StorageMeta);
  KYTE_FAULT_RETURN("file.trim");
  Impl::FilePin pin;
  auto result = impl_->Open(id, pin);
  if (!result.ok()) return result;
  const int fd = pin.get();
  if (!impl_->discard_supported) return {Code::kInvalidArgument, "filesystem discard/hole detection unsupported"};
  struct stat st {};
  if (::fstat(fd, &st) != 0) return IoUtil::Error("stat before discard");
  if (st.st_size < static_cast<off_t>(2 * kPageBytes))
    return {Code::kOutOfRange, "discard must preserve final physical page"};
  const auto physical_pages = static_cast<uint64_t>(st.st_size) / kPageBytes;
  result = ValidateTrimPages(pages, physical_pages - 1, physical_pages - 2, clusters);
  if (!result.ok()) return result;
  FileIo::DurableTask task{FileIo::DurableTask::Action::Trim, fd, impl_->directory_fd, {}, {}};
  task.pages = pages;
  return impl_->ExecuteLifecycle(task);
}
Result PhotonFileChunkFS::Recover(MemoryLocalKV& kv, RecoveryStats& stats) {
  stats = {};
  auto result = impl_->Check();
  if (!result.ok()) return result;
  if (!impl_->files.empty() || impl_->recovering || impl_->recovered)
    return {Code::kConflict, "recovery requires startup before serving"};
  struct RecoveryGuard {
    bool& flag;  // Recovery-in-progress flag reset on scope exit.
    explicit RecoveryGuard(bool& value) : flag(value) { flag = true; }
    ~RecoveryGuard() { flag = false; }
  } guard(impl_->recovering);
  impl_->recovered = true;
  IoUtil::Fd scan{::openat(impl_->directory_fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC)};
  if (scan.value < 0) return IoUtil::Error("open repair inventory");
  IoUtil::Directory entries{::fdopendir(scan.value)};
  if (!entries.value) return IoUtil::Error("scan repair inventory");
  scan.value = -1;  // fdopendir transferred ownership to entries.
  for (;;) {
    errno = 0;
    const auto* entry = ::readdir(entries.value);
    if (!entry) {
      if (errno) return IoUtil::Error("read repair inventory");
      break;
    }
    ChunkObjectKey key;
    if (!FileIo::ParseName(entry->d_name, key)) continue;
    result = DiscoverRepairObject(kv, key);
    if (!result.ok()) return result;
  }
  return ChunkRecovery::Scan(*this, kv, stats, std::min<size_t>(ChunkRecovery::kFileConcurrency, impl_->files.limit()));
}
Result PhotonFileChunkFS::VerifyGarbage(ChunkObjectKey key, bool empty_create) {
  IoUtil::Fd fd{::openat(impl_->directory_fd, FileIo::Name(key).c_str(),
                         O_RDONLY | O_DIRECT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
  if (fd.value < 0) return errno == ENOENT ? Result{} : IoUtil::Error("open candidate create orphan");
  struct stat st {};
  if (::fstat(fd.value, &st) < 0) return IoUtil::Error("stat candidate create orphan");
  if (!S_ISREG(st.st_mode) || st.st_size < off_t(kPageBytes) || (empty_create && st.st_size != kPageBytes))
    return {Code::kConflict, "unreferenced file differs from expected geometry"};
  alignas(kPageBytes) Page page;
  bool retry = false;
  auto result = impl_->ReadRecoveryPages(fd.value, 0, {&page, 1}, false, retry);
  if (!result.ok()) return result;
  ChunkHeader header;
  if (!ChunkHeader::Decode(page, header) || header.id != key.id ||
      (key.generation && key.generation != header.unique_id))
    return {Code::kConflict, "unreferenced file identity mismatch"};
  return {};
}
Result PhotonFileChunkFS::InspectForRecovery(uint64_t id, ChunkState& state, RecoveryStats& stats, bool& retryable,
                                             ChunkInspection mode) {
  return impl_->inspections.Run(*this, id, state, stats, retryable, mode, recovery_io_timeout_us_,
                                std::min<size_t>(ChunkRecovery::kFileConcurrency, impl_->files.limit()));
}
Result PhotonFileChunkFS::InspectChunk(uint64_t id, ChunkState& state, RecoveryStats& stats, bool& retryable_io,
                                       ChunkInspection mode) {
  retryable_io = false;
  if (state.NeedsReclaim()) return {};
  int fd = ::openat(impl_->directory_fd, FileIo::Name(state.Object(id)).c_str(),
                    O_RDWR | O_DIRECT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
  // Failure to inspect a chunk is not evidence that its data is damaged.
  // In particular EMFILE/ENFILE/ENOMEM must not create durable Broken state.
  if (fd < 0 && errno != ENOENT) return FileIo::RecoveryReadError("open chunk during recovery", retryable_io);
  IoUtil::Fd opened{fd};
  bool valid = fd >= 0;
  if (fd < 0 && errno == ENOENT) ++stats.missing_files;
  struct stat st {};
  if (valid && ::fstat(fd, &st) != 0) return FileIo::RecoveryReadError("stat chunk during recovery", retryable_io);
  if (valid && (!S_ISREG(st.st_mode) || st.st_size < 0)) valid = false;
  const uint64_t bytes = valid ? uint64_t(st.st_size) : 0;
  valid = valid && bytes >= kPageBytes;
  if (valid) {
    if (!stats.BeginIo("header")) return {Code::kIoTimeout, "inspection detached"};
    alignas(kPageBytes) Page header;
    auto result = impl_->ReadRecoveryPages(fd, 0, {&header, 1}, false, retryable_io);
    ++stats.pages;
    if (!result.ok()) return result;
    valid = ChunkRecovery::VerifyHeader(header, id, state, stats);
  }
  const uint64_t count = bytes >= kPageBytes ? bytes / kPageBytes - 1 : 0;
  const bool fixed_extent = state.WasSealed() || state.status.phase == ChunkPhase::Frozen;
  const bool trusted_extent = valid && (!fixed_extent || count >= ChunkFormat::DataPages(state.length));
  if (valid && state.status == ChunkStatus::Sealed) {
    const uint64_t expected = ChunkFormat::DataPages(state.length) + 1;
    valid = bytes % kPageBytes == 0 && count == expected;
    if (valid) {
      alignas(4096) Page page{};
      ++stats.pages;
      if (!stats.BeginIo("sealed_footer")) return {Code::kIoTimeout, "inspection detached"};
      auto result = impl_->ReadRecoveryPages(fd, count, {&page, 1}, true, retryable_io);
      if (!result.ok()) return result;
      valid = valid && ChunkFormat::FooterValid(page, id, state);
    }
  } else if (valid && state.status == ChunkStatus::Writable && mode == ChunkInspection::Recover) {
    PageBuffer buffer;
    bool damaged_footer = false;
    if (valid && count) {
      auto result = AcquirePages(std::min<uint64_t>(count, ChunkRecovery::kFileBatchPages), buffer);
      if (!result.ok()) return result;
      if (!stats.BeginIo("writable_footer")) return {Code::kIoTimeout, "inspection detached"};
      result = impl_->ReadRecoveryPages(fd, count, buffer.pages().first(1), true, retryable_io);
      ++stats.pages;
      if (!result.ok()) return result;
      if (bytes % kPageBytes == 0 && ChunkFormat::HasFooterMagic(*buffer.data)) {
        valid = ChunkFormat::RecoverSeal(*buffer.data, id, count - 1, count - 1, state);
        if (valid) {
          if (impl_->recovering) {
            if (!stats.BeginIo("footer_sync")) return {Code::kIoTimeout, "inspection detached"};
            FileIo::DurableTask sync{FileIo::DurableTask::Action::SyncFile, fd, impl_->directory_fd, {}, {}};
            result = impl_->ExecuteLifecycle(sync);
            if (!result.ok()) {
              retryable_io = sync.retryable_sync;
              return result;
            }
          }
          ++stats.recovered_seals;
        } else {
          damaged_footer = true;
          valid = true;
        }
      }
    }
    if (valid && state.status == ChunkStatus::Writable) {
      auto result =
          ChunkRecovery::FindWritableEnd(id, count - uint64_t(damaged_footer), state, stats, buffer, valid,
                                         [&](uint64_t first, std::span<Page> batch) {
                                           return impl_->ReadRecoveryPages(fd, first + 1, batch, false, retryable_io);
                                         });
      if (!result.ok()) return result;
      if (damaged_footer || (valid && bytes % kPageBytes && state.length == count * kPayloadBytes)) valid = false;
    }
  } else
    valid =
        trusted_extent && (state.status.phase == ChunkPhase::Frozen || state.status == ChunkStatus::BrokenReadOnly ||
                           (mode == ChunkInspection::Scrub && state.status == ChunkStatus::Writable));
  ChunkRecovery::FinishInspection(id, state, stats, valid, trusted_extent);
  return {};
}
Result PhotonFileChunkFS::ReadPage(ChunkObjectKey id, uint64_t index, Page& page, IoTrace* trace) {
  return impl_->Transfer(id, index, &page, 1, false, trace, {});
}
Result PhotonFileChunkFS::ReadPages(ChunkObjectKey id, uint64_t index, std::span<Page> pages, IoTrace* trace,
                                    IoDeadline deadline) {
  return impl_->TransferRange(id, index, pages.data(), pages.size(), false, trace, deadline);
}
Result PhotonFileChunkFS::WritePage(ChunkObjectKey id, uint64_t index, const Page& page, IoTrace* trace) {
  return impl_->Transfer(id, index, const_cast<Page*>(&page), 1, true, trace, {});
}
Result PhotonFileChunkFS::WritePages(ChunkObjectKey id, uint64_t index, std::span<const Page> pages, IoTrace* trace,
                                     IoDeadline deadline) {
  return impl_->TransferRange(id, index, const_cast<Page*>(pages.data()), pages.size(), true, trace, deadline);
}
Result PhotonFileChunkFS::GetDiskAllocation(DiskAllocationSpace& space) const {
  struct statvfs volume {};
  if (::fstatvfs(impl_->directory_fd, &volume) != 0) return IoUtil::Error("read chunk filesystem capacity");
  // Filesystem-reserved free blocks are unavailable to this writer.
  space = {volume.f_blocks - volume.f_bfree + volume.f_bavail, volume.f_bavail, volume.f_frsize};
  return {};
}
std::optional<uint64_t> PhotonFileChunkFS::PhysicalUsedBytes() const {
  // A shared mount cannot attribute its occupied blocks to this store.
  if (impl_->use_uring) return std::nullopt;
  DiskAllocationSpace space;
  if (!GetDiskAllocation(space).ok()) return {};
  return (space.total_units - space.free_units) * space.unit_bytes;
}
IoResourceMetrics PhotonFileChunkFS::GetIoResources() const {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  IoResourceMetrics result;
  result.queue_coverage = IoResourceMetrics::QueueCoverage::DataOnly;
  result.handles = impl_->files.metrics();
  result.io_pending = impl_->data_pending.Snapshot();
  return result;
}
const std::vector<RtcEvent>& PhotonFileChunkFS::CaptureRtcEvents() { return impl_->events.Start(); }
}  // namespace kyte::v2::local
