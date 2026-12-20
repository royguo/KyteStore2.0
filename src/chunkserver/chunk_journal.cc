#include "chunkserver/chunk_journal.h"

#include <dirent.h>
#include <fcntl.h>
#include <photon/common/utility.h>
#include <photon/io/aio-wrapper.h>
#include <photon/thread/thread.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <deque>
#include <thread>

#include "chunkserver/chunk_journal_reader.h"
#include "chunkserver/io_util.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "common/fault_injection.h"
#include "common/log.h"
#include "common/memory_budget.h"
#include "common/thread_placement.h"
#include "protocol/metadata_format.h"

namespace kyte::v2::local {
class JournalIo {
 public:
  static Result WriteBlock(int fd, const std::string& disk, const JournalRecord& record, uint64_t index) {
    alignas(JournalFormat::kBlockBytes) JournalFormat::Block block;
    JournalFormat::Encode(block, disk, record);
    return IoUtil::WriteDirect(fd, block.data(), block.size(), off_t(index * JournalFormat::kBlockBytes),
                               "journal direct pwrite");
  }
};

struct PhotonChunkJournal::Impl {
  enum Command : unsigned { Idle, Append, Stop, Rotate };
  const std::string directory;                           // Directory containing local journal segments.
  const std::string disk_id;                             // Disk identity embedded in durable records.
  JournalOptions options;                                // Rotation and retention configuration.
  const bool create_if_missing;                          // Permit initialization when no journal exists.
  const long owner = kytestore::SystemUtil::ThreadId();  // Thread ID owning the foreground journal interface.
  photon::mutex mutex{0};                                // Serializes commands crossing the owner/worker boundary.
  std::atomic<unsigned> command{Idle};                   // Mailbox state for the current journal operation.
  std::atomic<bool> initialized{false};                  // Worker startup has reported its result.
  std::atomic<bool> exited{false};                       // Worker has exited its command loop.
  std::atomic<uint64_t> durable_chunk_journal_sn{0};     // Highest journal sequence known to be durable.
  Result init_result;                                    // Initial open or recovery status.
  Result result;                                         // Result for the outstanding command.
  JournalRecord request;                                 // Record handed off for append.
  JournalRecord last_record;                             // Most recently recorded lifecycle change.
  JournalSegment current;                                // Sequence boundaries of the active segment.
  ChunkMetaCheckpointHead head;                          // Current and fallback checkpoint references.
  ChunkMetaCheckpointRef selected;                       // Checkpoint selected as replay base.
  std::deque<uint64_t> snapshots;                        // Snapshot generations tracked for retention.
  std::deque<uint64_t> archives;                         // Archived segment identifiers tracked for retention.
  JournalMaintenanceStats maintenance;                   // Checkpoint and rotation counters.
  std::function<void()> segment_full;                    // Notification when a segment reaches its cap.
  std::function<void()> checkpoint_published;            // Notification after a checkpoint is published.
  bool pruning = false;                                  // A retention sweep is in progress.
  bool chunk_meta_checkpoint_active = false;             // A checkpoint is collecting its snapshot.
  bool failed = false;                                   // A journal failure has fenced further changes.
  uint64_t last_generation = 0;                          // Latest checkpoint generation seen.
  uint64_t sweep_after = 0;  // Checkpoint generation after which obsolete snapshots may be swept.
  int fd = -1;               // Descriptor for direct journal appends.
  int dirfd = -1;            // Directory descriptor for durable namespace operations.
  int read_fd = -1;          // Descriptor used for replay reads.
  PhotonChunkMetaCheckpoint* chunk_meta_checkpoint = nullptr;  // Optional checkpoint worker attached to this journal.
  MemoryLocalKV* kv = nullptr;                                 // Metadata catalog attached to the checkpoint process.
  kytestore::tracing::Context submission_context;              // Trace context transferred with the submitted command.
  std::thread worker;                                          // Thread performing durable file operations.
  Impl(std::string dir, std::string id, JournalOptions settings, bool create)
      : directory(std::move(dir)), disk_id(std::move(id)), options(settings), create_if_missing(create) {
    if (options.owner_io)
      Open();
    else
      worker = std::thread(&Impl::Run, this);
  }
  ~Impl() {
    if (kytestore::SystemUtil::ThreadId() != owner) std::terminate();
    while (!initialized.load(std::memory_order_acquire)) photon::thread_usleep(1000);
    if (options.owner_io) {
      Close();
      return;
    }
    command.store(Stop, std::memory_order_release);
    command.notify_one();
    while (!exited.load(std::memory_order_acquire)) photon::thread_usleep(1000);
    worker.join();
  }
  Result Pin(ChunkJournalReader& reader) const {
    reader.active.value = ::fcntl(read_fd, F_DUPFD_CLOEXEC, 0);
    if (reader.active.value < 0) return IoUtil::Error("pin journal segment");
    reader.segment = current;
    reader.directory_fd = dirfd;
    return {};
  }
  Result Initialize() {
    if (!options.owner_io)
      if (const int error = kytestore::ThreadPlacement::BindHelper("kyte-journal"))
        return {kytestore::client::IoCode(error), "bind journal worker"};
    if (!MetadataEncoding::ValidStorageId(disk_id) || !options.max_segment_records ||
        options.max_segment_records > JournalOptions::kMaxRecords)
      return {Code::kInvalidArgument, "invalid journal identity/segment capacity"};
    dirfd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dirfd < 0) return IoUtil::Error("journal directory");
    struct stat st {};
    if (::fstatat(dirfd, "chunk_op_journal", &st, AT_SYMLINK_NOFOLLOW) < 0) {
      if (errno != ENOENT) return IoUtil::Error("journal existence check");
      if (!create_if_missing)
        return IoUtil::Corrupt("journal missing from initialized store; restore lifecycle metadata");
      int scan = ::openat(dirfd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
      if (scan < 0) return IoUtil::Error("journal fresh-directory open");
      DIR* entries = ::fdopendir(scan);
      if (!entries) {
        ::close(scan);
        return IoUtil::Error("journal fresh-directory scan");
      }
      bool fresh = true;
      errno = 0;
      while (auto* entry = ::readdir(entries)) {
        const std::string_view name(entry->d_name);
        if (name != "." && name != ".." && name != DiskIdentityFormat::kName && name != ".kyte.lock") {
          fresh = false;
          break;
        }
      }
      const int error = errno;
      ::closedir(entries);
      if (!fresh) return IoUtil::Corrupt("missing journal on nonempty disk; repair required");
      if (error) {
        errno = error;
        return IoUtil::Error("journal directory read");
      }
    }
    bool created = false;
    if (create_if_missing) {
      fd = ::openat(dirfd, "chunk_op_journal",
                    O_RDWR | O_DIRECT | (options.owner_io ? O_DSYNC : 0) | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC,
                    0600);
      if (fd >= 0)
        created = true;
      else if (errno != EEXIST)
        return IoUtil::Error("journal create");
    }
    if (!created)
      fd = ::openat(dirfd, "chunk_op_journal",
                    O_RDWR | O_DIRECT | (options.owner_io ? O_DSYNC : 0) | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) return IoUtil::Error("journal open");
    if (::flock(fd, LOCK_EX | LOCK_NB) < 0) return IoUtil::Error("journal exclusive lock");
    read_fd = ::openat(dirfd, "chunk_op_journal", O_RDONLY | O_DIRECT | O_NOFOLLOW | O_CLOEXEC);
    if (read_fd < 0) return IoUtil::Error("open journal prefix reader");
    if (created) {
      KYTE_FAULT_RETURN("journal.write");
      auto status = JournalIo::WriteBlock(fd, disk_id, {}, 0);
      if (!status.ok()) return status;
      KYTE_FAULT_RETURN("journal.sync");
      status = IoUtil::Sync(fd);
      if (!status.ok()) return status;
      return IoUtil::Sync(dirfd, true);
    }
    auto status = ChunkJournalReader::Header(fd, disk_id, current);
    if (!status.ok()) return status;
    ChunkJournalReader reader;
    status = Pin(reader);
    if (!status.ok()) return status;
    status = reader.Visit(disk_id, current.base_chunk_journal_sn, current.last_chunk_journal_sn,
                          [&](const JournalRecord& r) {
                            last_record = r;
                            return Result{};
                          });
    if (!status.ok()) return status;
    durable_chunk_journal_sn.store(current.last_chunk_journal_sn, std::memory_order_release);
    status = reader.ReadCheckpointHead(disk_id, head);
    if (!status.ok()) return status;
    selected = head.current;
    last_generation = head.current.generation;
    maintenance.generation = last_generation;
    maintenance.base_chunk_journal_sn = selected.cutoff;
    maintenance.retention_pending = bool(last_generation);
    // An interrupted publish may leave a snapshot newer than the durable head.
    DIR* entries = ::opendir(directory.c_str());
    if (!entries) return IoUtil::Error("scan chunk_meta_checkpoint generations");
    IoUtil::Directory guard{entries};
    for (;;) {
      errno = 0;
      auto* entry = ::readdir(entries);
      if (!entry) {
        if (errno) return IoUtil::Error("read chunk_meta_checkpoint generations");
        break;
      }
      const std::string_view name(entry->d_name);
      uint64_t generation = 0;
      if (ChunkMetaCheckpointFormat::ParseFileName(name, generation)) {
        snapshots.push_back(generation);
        last_generation = std::max(last_generation, generation);
      } else if (name.starts_with("chunk_op_journal.") &&
                 kytestore::SystemUtil::ParseCanonicalUnsigned(name.substr(17), generation)) {
        if (generation <= current.base_chunk_journal_sn)
          archives.push_back(generation);
        else {
          // A crash between archive link and active rename left an alias of the live inode.
          struct stat alias {
          }, live{};
          if (::fstatat(dirfd, entry->d_name, &alias, AT_SYMLINK_NOFOLLOW) < 0 || ::fstat(fd, &live) < 0)
            return IoUtil::Error("stat unpublished journal archive");
          if (alias.st_ino == live.st_ino && alias.st_dev == live.st_dev) {
            if (::unlinkat(dirfd, entry->d_name, 0) < 0) return IoUtil::Error("unlink unpublished journal archive");
            status = IoUtil::Sync(dirfd, true);
            if (!status.ok()) return status;
          } else
            return IoUtil::Corrupt("journal archive beyond active segment");
        }
      }
    }
    std::sort(snapshots.begin(), snapshots.end());
    std::sort(archives.begin(), archives.end());
    return {};
  }
  Result Write() {
    KYTE_FAULT_RETURN("journal.write");
    const auto index = request.chunk_journal_sn - current.base_chunk_journal_sn;
    Result status;
    if (options.owner_io) {
      // O_DSYNC gives the same durable lifecycle ACK as pwrite+fdatasync.
      // Keep the aligned record on the yielding fiber until AIO completes.
      alignas(JournalFormat::kBlockBytes) JournalFormat::Block block;
      JournalFormat::Encode(block, disk_id, request);
      auto n = photon::libaio_pwrite(fd, block.data(), block.size(), off_t(index * block.size()));
      if (n < 0)
        status = IoUtil::Error("journal aio write");
      else if (size_t(n) != block.size())
        status = {Code::kIoError, "short journal aio write"};
    } else
      status = JournalIo::WriteBlock(fd, disk_id, request, index);
    if (status.ok()) {
#ifdef KYTE_ENABLE_FAULT_INJECTION
      Code injected;
      if (kytestore::fault::Inject("journal.sync", injected))
        status = {injected, "journal sync after record write"};
      else
#endif
          if (!options.owner_io)
        status = IoUtil::Sync(fd);
    }
    return status.ok() ? status : kytestore::client::UnknownMutation(std::move(status));
  }
  void CheckPublished(MemoryLocalKV& directory) {
    if (!last_record.chunk_journal_sn) return;
    ChunkState state;
    const auto status = directory.Get(last_record.id, state);
    if (last_record.logical_delete_sn) {
      if (status.ok() && state.chunk_journal_sn <= last_record.chunk_journal_sn) directory.InvalidateSnapshot();
      return;  // An absent ID or a new unpublished reservation is expected.
    }
    state = state.JournaledState();
    if (!status.ok() || state.chunk_journal_sn < last_record.chunk_journal_sn ||
        (state.chunk_journal_sn == last_record.chunk_journal_sn &&
         (state.unique_id != last_record.unique_id || state.status != last_record.status ||
          state.seal_time != last_record.seal_time || state.options != last_record.options ||
          state.recheck_pending != last_record.recheck_pending ||
          ((last_record.install || last_record.replaces_unique_id) && !state.replacement) ||
          !(static_cast<const ReplicaControl&>(state) == last_record.control) ||
          state.read_limit != last_record.read_limit || (state.WasSealed() && state.length != last_record.length))))
      directory.InvalidateSnapshot();
  }
  Result RemoveGeneration(const char* name, uint64_t number, bool journal, uint64_t& files, uint64_t& bytes) const {
    IoUtil::Fd candidate{::openat(dirfd, name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
    if (candidate.value < 0) {
      if (errno == ENOENT) return {};
      return IoUtil::Error("open obsolete generation");
    }
    struct stat st {};
    if (::fstat(candidate.value, &st) < 0) return IoUtil::Error("stat obsolete generation");
    if (!S_ISREG(st.st_mode)) return {};
    Result result;
    if (journal) {
      JournalSegment check;
      result = ChunkJournalReader::Header(candidate.value, disk_id, check);
      if (result.ok() && check.last_chunk_journal_sn != number) return {};
    } else {
      ChunkMetaCheckpointFormat::Header header{};
      result = IoUtil::ReadAll(candidate.value, header.data(), header.size());
      if (result.ok() && (!ChunkMetaCheckpointFormat::ValidHeader(header, disk_id) ||
                          MetadataEncoding::Get(header.data() + 8) != number))
        return {};
    }
    if (result.code == Code::kCorruption) return {};  // Keep foreign/unidentifiable evidence.
    if (!result.ok()) return result;
    if (::unlinkat(dirfd, name, 0) < 0) {
      if (errno == ENOENT) return {};
      return IoUtil::Error("unlink obsolete generation");
    }
    ++files;
    bytes += st.st_size;
    return {};
  }
  Result Prune(ChunkMetaCheckpointRef keep, const std::vector<uint64_t>& logs, const std::vector<uint64_t>& generations,
               bool sweep, const std::atomic<bool>& stopping, uint64_t& files, uint64_t& bytes) const {
    KYTE_FAULT_DELAY("journal.retention.delay", ::usleep);
    KYTE_FAULT_RETURN("journal.retention.prune");
    for (auto end : logs) {
      if (stopping.load()) return {Code::kBusy, "retention stopped"};
      auto status = RemoveGeneration(ChunkJournalReader::ArchiveName(end).c_str(), end, true, files, bytes);
      if (!status.ok()) return status;
    }
    for (auto gen : generations) {
      if (stopping.load()) return {Code::kBusy, "retention stopped"};
      auto status = RemoveGeneration(ChunkMetaCheckpointFormat::FileName(gen).c_str(), gen, false, files, bytes);
      if (!status.ok()) return status;
    }
    if (sweep) {
      IoUtil::Directory entries{::opendir(directory.c_str())};
      if (!entries.value) return IoUtil::Error("scan unused checkpoint generations");
      for (;;) {
        if (stopping.load()) return {Code::kBusy, "retention stopped"};
        errno = 0;
        auto* e = ::readdir(entries.value);
        if (!e) {
          if (errno) return IoUtil::Error("read checkpoint generations");
          break;
        }
        uint64_t gen = 0;
        if (ChunkMetaCheckpointFormat::ParseFileName(e->d_name, gen) && gen < keep.generation) {
          auto status = RemoveGeneration(e->d_name, gen, false, files, bytes);
          if (!status.ok()) return status;
        }
      }
    }
    return logs.empty() && generations.empty() && !sweep ? Result{} : IoUtil::Sync(dirfd, true);
  }
  Result RotateLog() {
    const auto cutoff = current.last_chunk_journal_sn;
    const auto archive = ChunkJournalReader::ArchiveName(cutoff);
    // A crashed unpublished temporary is not authoritative. The active log is
    // validated and exclusively locked before this reserved name is reused.
    if (::unlinkat(dirfd, "chunk_op_journal.next", 0) < 0 && errno != ENOENT)
      return IoUtil::Error("remove journal temporary");
    IoUtil::Fd next{::openat(
        dirfd, "chunk_op_journal.next",
        O_RDWR | O_DIRECT | (options.owner_io ? O_DSYNC : 0) | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600)};
    if (next.value < 0) return IoUtil::Error("create journal temporary");
    if (::flock(next.value, LOCK_EX | LOCK_NB) < 0) return IoUtil::Error("lock journal temporary");
    IoUtil::Fd next_read{::openat(dirfd, "chunk_op_journal.next", O_RDONLY | O_DIRECT | O_CLOEXEC | O_NOFOLLOW)};
    if (next_read.value < 0) return IoUtil::Error("open next journal reader");
    auto status = JournalIo::WriteBlock(next.value, disk_id, {cutoff, 0, 0, 0, ChunkStatus::Writable}, 0);
    if (!status.ok()) return status;
    status = IoUtil::Sync(next.value);
    if (!status.ok()) return status;
    KYTE_FAULT_RETURN("journal.rotate.before_archive");
    if (::linkat(dirfd, "chunk_op_journal", dirfd, archive.c_str(), 0) < 0) {
      if (errno != EEXIST) return IoUtil::Error("retain previous journal");
      struct stat a {
      }, b{};
      if (::fstat(fd, &a) < 0 || ::fstatat(dirfd, archive.c_str(), &b, AT_SYMLINK_NOFOLLOW) < 0)
        return IoUtil::Error("stat previous journal");
      if (a.st_dev != b.st_dev || a.st_ino != b.st_ino) return IoUtil::Corrupt("previous journal name collision");
    }
    status = IoUtil::Sync(dirfd, true);
    if (!status.ok()) return status;
    KYTE_FAULT_RETURN("journal.rotate.before_publish");
    if (::renameat(dirfd, "chunk_op_journal.next", dirfd, "chunk_op_journal") < 0)
      return IoUtil::Error("publish journal generation");
    ::close(fd);
    fd = std::exchange(next.value, -1);
    ::close(read_fd);
    read_fd = std::exchange(next_read.value, -1);
    current = {cutoff, cutoff};
    KYTE_FAULT_RETURN("journal.rotate.after_publish");
    status = IoUtil::Sync(dirfd, true);
    if (!status.ok()) return status;
    return {};
  }
  void Open() {
    try {
      init_result = Initialize();
    } catch (const std::bad_alloc&) {
      init_result = {Code::kOutOfMemory, {}};
    } catch (...) {
      init_result = {Code::kInternal, {}};
    }
    initialized.store(true, std::memory_order_release);
  }
  void Execute(unsigned cmd) {
    try {
      if (!init_result.ok())
        result = init_result;
      else if (failed)
        result = {Code::kJournalUnavailable, {}};
      else if (cmd == Append) {
        // Even allocation failure while reporting a write error must not let
        // another request overwrite an uncertain lifecycle chunk_journal_sn.
        failed = true;
        result = Write();
        if (result.ok()) {
          current.last_chunk_journal_sn = request.chunk_journal_sn;
          last_record = request;
          durable_chunk_journal_sn.store(request.chunk_journal_sn, std::memory_order_release);
          failed = false;
        }
      } else if (cmd == Rotate) {
        failed = true;
        result = RotateLog();
        if (result.ok()) failed = false;
      }
    } catch (const std::bad_alloc&) {
      result = {Code::kOutOfMemory, {}};
    } catch (...) {
      result = {Code::kInternal, {}};
    }
  }
  void Run() {
    Open();
    for (;;) {
      command.wait(Idle, std::memory_order_acquire);
      const auto cmd = command.load(std::memory_order_acquire);
      if (cmd == Stop) break;
      auto* previous = kytestore::tracing::Context::SetNative(&submission_context);
      Execute(cmd);
      kytestore::tracing::Context::SetNative(previous);
      command.store(Idle, std::memory_order_release);
    }
    Close();
  }
  void Close() {
    if (read_fd >= 0) ::close(read_fd);
    if (fd >= 0) ::close(fd);
    if (dirfd >= 0) ::close(dirfd);
    exited.store(true, std::memory_order_release);
  }
  Result Ready() const {
    if (kytestore::SystemUtil::ThreadId() != owner) return {Code::kInvalidArgument, "wrong journal owner"};
    while (!initialized.load(std::memory_order_acquire)) photon::thread_usleep(1000);
    return init_result;
  }
  Result Submit(Command cmd) {
    kytestore::tracing::StageTimer io(IoStage::JournalIo);
    const auto* source = kytestore::tracing::Context::Current();
    submission_context = source ? *source : kytestore::tracing::Context{};
    submission_context.timings = nullptr;
    if (cmd == Append && !submission_context.unique_id) submission_context.unique_id = request.unique_id;
    if (options.owner_io) {
      Execute(cmd);
      return std::move(result);
    }
    command.store(cmd, std::memory_order_release);
    command.notify_one();
    while (command.load(std::memory_order_acquire) != Idle) photon::thread_usleep(1000);
    return std::move(result);
  }
};

PhotonChunkJournal::PhotonChunkJournal(std::string directory, std::string disk, JournalOptions options,
                                       bool create_if_missing)
    : impl_(std::make_unique<Impl>(std::move(directory), std::move(disk), options, create_if_missing)) {}
PhotonChunkJournal::~PhotonChunkJournal() = default;
Result PhotonChunkJournal::Ready() const { return impl_->Ready(); }
void PhotonChunkJournal::BindChunkMetaCheckpoint(MemoryLocalKV* kv, PhotonChunkMetaCheckpoint* chunk_meta_checkpoint) {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner || bool(kv) != bool(chunk_meta_checkpoint)) std::terminate();
  impl_->kv = kv;
  impl_->chunk_meta_checkpoint = chunk_meta_checkpoint;
}
Result PhotonChunkJournal::Append(JournalRecord& record) try {
  auto status = Ready();
  if (!status.ok()) return status;
  if (!record.ValidReplacement() ||
      (record.logical_delete_sn && (record.status != ChunkStatus::LogicalDeleted || record.length || record.seal_time ||
                                    record.options != ChunkCreateProfile{})) ||
      !ChunkState::ValidRecheck(record.status, record.recheck_pending))
    return {Code::kInvalidArgument, "invalid lifecycle state or recovery target"};
  kytestore::tracing::StageTimer wait(IoStage::JournalWait);
  photon::scoped_lock guard(impl_->mutex);
  wait.Stop();
  if (impl_->chunk_meta_checkpoint_active) ++impl_->maintenance.overlapping_appends;
  if (impl_->failed) return {Code::kJournalUnavailable, {}};
  if (impl_->kv) impl_->CheckPublished(*impl_->kv);
  if (!record.options.ValidProfile() || bool(record.unique_id) == bool(record.logical_delete_sn))
    return {Code::kInvalidArgument, "invalid chunk identity or replica profile"};
  if (record.logical_delete_sn > impl_->current.last_chunk_journal_sn)
    return {Code::kInvalidArgument, "invalid released delete chunk_journal_sn"};
  if (impl_->current.last_chunk_journal_sn == UINT64_MAX)
    return {Code::kOutOfRange, "journal chunk_journal_sn exhausted"};
  if (impl_->current.last_chunk_journal_sn - impl_->current.base_chunk_journal_sn >=
      impl_->options.max_segment_records) {
    if (!impl_->chunk_meta_checkpoint)
      return {Code::kNoSpace, "journal segment full; bind chunk_meta_checkpoint rotation"};
    const auto start = kytestore::SystemUtil::MonotonicMicros();
    impl_->archives.push_back(impl_->current.last_chunk_journal_sn);
    status = impl_->Submit(Impl::Rotate);
    if (!status.ok()) return status;
    ++impl_->maintenance.rotations;
    impl_->maintenance.rotate_us = kytestore::SystemUtil::MonotonicMicros() - start;
    if (impl_->segment_full) impl_->segment_full();
  }
  impl_->request = record;
  impl_->request.chunk_journal_sn = impl_->current.last_chunk_journal_sn + 1;
  status = impl_->Submit(Impl::Append);
  if (status.ok())
    record = impl_->request;
  else
    LOG(ERROR, kytestore::logging::Fields{impl_->submission_context.unique_id},
        "journal_append_failed chunk=%llu chunk_journal_sn=%llu state=%u code=%s reason=%s",
        (unsigned long long)record.id, (unsigned long long)impl_->request.chunk_journal_sn,
        unsigned(record.status.Summary()), kytestore::client::CodeName(status.code), status.message.c_str());
  return status;
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
Result PhotonChunkJournal::PhysicalDelete(uint64_t id, uint64_t delete_chunk_journal_sn) {
  if (!delete_chunk_journal_sn) return {Code::kInvalidArgument, "missing delete chunk_journal_sn"};
  JournalRecord record;
  record.id = id;
  record.status = ChunkStatus::LogicalDeleted;
  record.logical_delete_sn = delete_chunk_journal_sn;
  return Append(record);
}
void PhotonChunkJournal::OnMaintenance(std::function<void()> full, std::function<void()> published) {
  impl_->segment_full = std::move(full);
  impl_->checkpoint_published = std::move(published);
}
void PhotonChunkJournal::SetSegmentRecords(uint64_t records) { impl_->options.max_segment_records = records; }
bool PhotonChunkJournal::NeedsCheckpoint() const {
  return LastChunkJournalSn() - impl_->selected.cutoff >= impl_->options.max_segment_records;
}
Result PhotonChunkJournal::AdmitChange() const {
  if (LastChunkJournalSn() - impl_->selected.cutoff >=
          JournalOptions::kBacklogSegments * impl_->options.max_segment_records ||
      (impl_->archives.size() >= JournalOptions::kBacklogSegments &&
       impl_->archives[JournalOptions::kBacklogSegments - 1] <= impl_->head.previous.cutoff)) {
    if (impl_->segment_full) impl_->segment_full();
    if (impl_->checkpoint_published) impl_->checkpoint_published();
    return {Code::kBusy, "checkpoint backlog; retry lifecycle operation"};
  }
  return {};
}
const JournalMaintenanceStats& PhotonChunkJournal::Maintenance() const { return impl_->maintenance; }
Result PhotonChunkJournal::PruneObsolete(const std::atomic<bool>& stopping) {
  auto ready = Ready();
  if (!ready.ok()) return ready;
  auto& stats = impl_->maintenance;
  if (!stats.retention_pending || stopping.load()) return {};
  if (impl_->pruning) return {Code::kBusy, "retention in progress"};
  const auto keep = impl_->head.previous;
  const auto pending = stats.retention_pending;
  const auto sweep_after = impl_->sweep_after;
  const bool sweep = sweep_after && keep.generation >= sweep_after;
  std::vector<uint64_t> logs(impl_->archives.begin(),
                             std::upper_bound(impl_->archives.begin(), impl_->archives.end(), keep.cutoff));
  std::vector<uint64_t> generations(
      impl_->snapshots.begin(), std::lower_bound(impl_->snapshots.begin(), impl_->snapshots.end(), keep.generation));
  Result result;
  uint64_t files = 0, bytes = 0;
  kytestore::memory::Reservation stack;
  if (!stack.Acquire(RuntimeDefaults::kRetentionStackBytes, kytestore::memory::MemoryKind::Stack)) {
    ++stats.retention_failures;
    return {Code::kOutOfMemory, {}};
  }
  std::atomic<bool> done = false;
  impl_->pruning = true;
  struct Guard {
    bool& busy;  // Busy flag cleared when this operation leaves scope.
    ~Guard() { busy = false; }
  } guard{impl_->pruning};
  auto run = [&] {
    try {
      const int error = kytestore::ThreadPlacement::BindHelper("kyte-retention");
      if (error)
        result = {kytestore::client::IoCode(error), "bind retention helper"};
      else
        result = impl_->Prune(keep, logs, generations, sweep, stopping, files, bytes);
    } catch (const std::bad_alloc&) {
      result = {Code::kOutOfMemory, {}};
    } catch (...) {
      result = {Code::kInternal, {}};
    }
    done.store(true, std::memory_order_release);
  };
  pthread_t worker;
  const int error = kytestore::ThreadPlacement::StartWithStack(
      worker, RuntimeDefaults::kRetentionStackBytes,
      [](void* fn) -> void* {
        (*static_cast<decltype(run)*>(fn))();
        return nullptr;
      },
      &run);
  if (error) {
    errno = error;
    result = IoUtil::Error("start retention helper");
  } else {
    while (!done.load(std::memory_order_acquire)) photon::thread_usleep(1000);
    ::pthread_join(worker, nullptr);
  }
  stats.removed_files += files;
  stats.removed_bytes += bytes;
  if (!result.ok())
    ++stats.retention_failures;
  else {
    stats.retention_pending -= pending;
    for (size_t i = 0; i < logs.size(); ++i) impl_->archives.pop_front();
    for (size_t i = 0; i < generations.size(); ++i) impl_->snapshots.pop_front();
    if (sweep && sweep_after == impl_->sweep_after) impl_->sweep_after = 0;
  }
  return result;
}
Result PhotonChunkJournal::Persist(uint64_t id, ChunkState& state) { return PublishInstance(id, state, 0, false); }
Result PhotonChunkJournal::Install(uint64_t id, ChunkState& state) { return PublishInstance(id, state, 0, true); }
Result PhotonChunkJournal::Replace(uint64_t id, uint64_t old_uid, ChunkState& state) {
  return PublishInstance(id, state, old_uid, false);
}
Result PhotonChunkJournal::PublishInstance(uint64_t id, ChunkState& state, uint64_t old_uid, bool install) {
  JournalRecord record{0, id, state.length, state.seal_time, state.status, state.options, state.recheck_pending};
  record.control = state;
  record.read_limit = state.read_limit;
  record.install = install;
  record.replaces_unique_id = old_uid;
  record.unique_id = state.unique_id;
  auto status = Append(record);
  if (status.ok()) state.chunk_journal_sn = record.chunk_journal_sn;
  return status;
}
Result PhotonChunkJournal::Replay(uint64_t after, std::vector<JournalRecord>& records) try {
  auto status = Ready();
  if (!status.ok()) return status;
  ChunkJournalReader reader;
  {
    photon::scoped_lock guard(impl_->mutex);
    status = impl_->Pin(reader);
  }
  if (!status.ok()) return status;
  std::vector<JournalRecord> result;
  status = reader.Visit(impl_->disk_id, after, reader.segment.last_chunk_journal_sn, [&](const auto& r) {
    result.push_back(r);
    return Result{};
  });
  if (status.ok()) records.swap(result);
  return status;
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
}
JournalAnchor PhotonChunkJournal::Anchor() const {
  return {impl_->selected.cutoff, impl_->selected.generation, LastChunkJournalSn()};
}
Result PhotonChunkJournal::RecoverDirectory(MemoryLocalKV& kv, uint64_t& generation) {
  auto status = Ready();
  if (!status.ok()) return status;
  ChunkJournalReader reader;
  {
    photon::scoped_lock guard(impl_->mutex);
    status = impl_->Pin(reader);
  }
  if (!status.ok()) return status;
  auto load = [&](ChunkMetaCheckpointRef ref) -> Result {
    if (!ref.generation) return {};
    ChunkMetaCheckpointInfo info;
    JournalAnchor expected{ref.cutoff, ref.generation, reader.segment.last_chunk_journal_sn};
    return PhotonChunkMetaCheckpoint::Load(impl_->directory + "/" + ChunkMetaCheckpointFormat::FileName(ref.generation),
                                           impl_->disk_id, kv, info, &expected);
  };
  auto ref = impl_->head.current;
  status = load(ref);
  if (!status.ok() && (status.code == Code::kCorruption || status.code == Code::kNotFound)) {
    ref = impl_->head.previous;
    status = load(ref);
  }
  if (!status.ok()) return status;
  status = reader.ReplayDirectory(impl_->disk_id, ref.cutoff, kv);
  if (!status.ok()) return status;
  impl_->selected = ref;
  impl_->maintenance.base_chunk_journal_sn = ref.cutoff;
  impl_->maintenance.generation = ref.generation;
  generation = impl_->last_generation;
  return {};
}
Result PhotonChunkJournal::PublishChunkMetaCheckpoint(MemoryLocalKV& kv, PhotonChunkMetaCheckpoint& snapshot,
                                                      uint64_t generation, size_t batch) try {
  auto status = Ready();
  if (!status.ok()) return status;
  ChunkJournalReader reader;
  auto& stats = impl_->maintenance;
  ChunkMetaCheckpointHead next;
  const auto start = kytestore::SystemUtil::MonotonicMicros();
  bool forced = false, catchup = false;
  {
    photon::scoped_lock guard(impl_->mutex);
    const auto locked = kytestore::SystemUtil::MonotonicMicros();
    if (impl_->chunk_meta_checkpoint_active) return {Code::kBusy, "checkpoint running"};
    if (impl_->failed) return {Code::kJournalUnavailable, {}};
    impl_->CheckPublished(kv);
    if (!kv.SnapshotValid()) return {Code::kJournalUnavailable, "incomplete directory; retain journal"};
    next.previous = impl_->selected;
    const auto tail = impl_->current.last_chunk_journal_sn;
    if (tail == next.previous.cutoff) {
      ++stats.noops;
      return {};
    }
    if (impl_->last_generation == UINT64_MAX) return {Code::kOutOfRange, "checkpoint generation exhausted"};
    const auto bytes = std::min<uint64_t>(ChunkMetaCheckpointOptions::kDeltaBytes, kv.Budget().options().max_bytes);
    const auto count = std::min<uint64_t>(tail - next.previous.cutoff, bytes / sizeof(JournalRecord));
    if (!count) return {Code::kMetadataLimitExceeded, "checkpoint delta budget"};
    next.current = {next.previous.cutoff + count, std::max(generation, impl_->last_generation + 1)};
    forced = impl_->current.base_chunk_journal_sn > next.previous.cutoff;
    catchup = next.current.cutoff < tail;
    status = impl_->Pin(reader);
    if (!status.ok()) return status;
    if (next.current.generation > impl_->last_generation + 1) impl_->sweep_after = next.current.generation;
    impl_->snapshots.push_back(next.current.generation);
    impl_->last_generation = next.current.generation;
    stats.barrier_wait_us = locked - start;
    impl_->chunk_meta_checkpoint_active = true;
    stats.barrier_hold_us = kytestore::SystemUtil::MonotonicMicros() - locked;
  }
  DEFER(impl_->chunk_meta_checkpoint_active = false);
  const auto begin = kytestore::SystemUtil::MonotonicMicros();
  uint64_t records = 0;
  status = snapshot.Build(kv, reader, next, batch, records);
  stats.snapshot_us = kytestore::SystemUtil::MonotonicMicros() - begin;
  if (!status.ok()) {
    // Only published generations enter regular retention. A later sweep also
    // removes any file left between durable snapshot and durable head.
    impl_->snapshots.pop_back();
    impl_->sweep_after = next.current.generation;
    return status;
  }
  impl_->head = next;
  impl_->selected = next.current;
  stats.base_chunk_journal_sn = next.current.cutoff;
  stats.generation = next.current.generation;
  stats.chunk_meta_checkpoint_records = records;
  stats.chunk_meta_checkpoint_bytes =
      ChunkMetaCheckpointFormat::kHeaderSize + (1 + records) * ChunkMetaCheckpointFormat::kRecordSize;
  if (forced)
    ++stats.forced;
  else
    ++stats.periodic;
  ++stats.retention_pending;
  if (impl_->checkpoint_published) impl_->checkpoint_published();
  if (catchup && impl_->segment_full) impl_->segment_full();
  return {};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
} catch (...) {
  return {Code::kInternal, {}};
}
uint64_t PhotonChunkJournal::LastChunkJournalSn() const {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  return impl_->durable_chunk_journal_sn.load(std::memory_order_acquire);
}
}  // namespace kyte::v2::local
