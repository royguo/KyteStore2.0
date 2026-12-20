#include "chunkserver/photon_chunk_meta_checkpoint.h"

#include <dirent.h>
#include <fcntl.h>
#include <photon/io/fd-events.h>
#include <photon/thread/thread.h>
#include <sys/eventfd.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <limits>
#include <thread>

#include "chunkserver/chunk_journal.h"
#include "chunkserver/chunk_journal_reader.h"
#include "chunkserver/io_util.h"
#include "common/fault_injection.h"
#include "common/log.h"
#include "common/thread_placement.h"
#include "protocol/metadata_format.h"

namespace kyte::v2::local {
struct PhotonChunkMetaCheckpoint::Impl {
  enum class Command { Begin, Batch, Finish, Build, Abort };
  const std::string directory;                           // Directory containing checkpoint files.
  const std::string disk_id;                             // Stable disk identity encoded in the snapshot.
  const long owner = kytestore::SystemUtil::ThreadId();  // RTC thread owning checkpoint submission.
  // 0 = idle/completed, 1 = command published, 2 = stop. Release/acquire
  // transfers ownership of command, batch and result. One owner producer.
  std::atomic<unsigned> mailbox{0};  // Cross-thread command state.
  std::atomic<bool> exited{false};   // Checkpoint worker has finished.
  Command command = Command::Abort;  // Operation requested by the owner.
  // Allocate maintenance workspace before starting the worker or serving RPCs.
  std::vector<KVRecord> batch = std::vector<KVRecord>(
      ChunkMetaCheckpointOptions::kMaxBatchRecords);        // Bounded staging array of metadata records.
  alignas(kPageBytes) std::array<char, 64 * 1024> encoded;  // Page-aligned output buffer for direct writes.
  static_assert(kPageBytes % ChunkMetaCheckpointFormat::kRecordSize == 0 &&
                ChunkMetaCheckpointFormat::kHeaderSize == ChunkMetaCheckpointFormat::kRecordSize);
  size_t buffered = 0;                                        // Encoded bytes awaiting a write.
  off_t file_offset = 0;                                      // Absolute output file offset in bytes.
  Result result;                                              // Result of the active checkpoint command.
  std::uint64_t generation = 0;                               // Generation being serialized.
  std::uint64_t count = 0;                                    // Number of serialized records.
  std::uint32_t crc = ~0U;                                    // Running checksum of snapshot contents.
  LogicalSpaceTotals logical_space;                           // Aggregate logical accounting at the snapshot cut.
  std::optional<uint64_t> physical_used_bytes;                // Backend physical usage at the cut, when available.
  bool dumping = false;                                       // A snapshot file is being produced.
  int directory_fd = -1;                                      // Parent directory used for durable publication.
  int output_fd = -1;                                         // Descriptor of the in-progress snapshot.
  std::string temporary;                                      // Temporary snapshot name.
  std::string final_name;                                     // Published generation name.
  std::atomic<bool> need_lengths{false};                      // Worker requests up-to-date logical lengths.
  IoUtil::Fd wake{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};  // Event descriptor used to wake the worker or owner.
  const ChunkJournalReader* input = nullptr;                  // Reader supplying the checkpoint's stable journal view.
  ChunkMetaCheckpointHead head;                               // Selected current and previous checkpoints.
  size_t batch_limit = 0;                                     // Maximum rows staged per batch.
  size_t record_limit = 0;                                    // Maximum catalog records admitted for this snapshot.
  PhotonChunkJournal* journal = nullptr;                      // Journal used for publication and rotation.
  MemoryLocalKV* bound_kv = nullptr;                          // Source catalog for logical lengths and mappings.
  uint64_t lifecycle_chunk_journal_sn = 0;                    // Last lifecycle sequence included in this snapshot.
  bool retain_two = true;                                     // Keep the previous checkpoint as fallback.
  std::thread worker;                                         // Worker performing checkpoint file I/O.
  Impl(std::string dir, std::string id) : directory(std::move(dir)), disk_id(std::move(id)) {}
  ~Impl() { StopWorker(); }
  void StopWorker() {
    if (!worker.joinable()) return;
    // Destruction is owner-only after all callers return. Poll cooperatively,
    // then join an already-exited OS thread, never join a live worker on owner.
    mailbox.store(2, std::memory_order_release);
    mailbox.notify_one();
    while (!exited.load(std::memory_order_acquire)) photon::thread_usleep(1000);
    worker.join();
  }
  void Cleanup() {
    if (output_fd >= 0) {
      ::close(output_fd);
      output_fd = -1;
    }
    if (directory_fd >= 0) {
      if (!temporary.empty()) ::unlinkat(directory_fd, temporary.c_str(), 0);
      ::close(directory_fd);
      directory_fd = -1;
    }
    temporary.clear();
  }
  Result Begin() {
    KYTE_FAULT_RETURN("chunk_meta_checkpoint.begin");
    Cleanup();
    directory_fd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (directory_fd < 0) return IoUtil::Error("open chunk_meta_checkpoint directory");
    final_name = ChunkMetaCheckpointFormat::FileName(generation);
    // A bound worker owns the journal's exclusive writer lease. Reuse one
    // staging name across crashes, including a crash between link and unlink.
    std::string candidate = retain_two ? final_name + ".tmp" : "chunk_meta_checkpoint.build.tmp";
    // Refuse overwriting any previous generation, including a competing writer.
    struct stat st {};
    if (::fstatat(directory_fd, final_name.c_str(), &st, AT_SYMLINK_NOFOLLOW) == 0)
      return {Code::kAlreadyExists, "chunk_meta_checkpoint generation exists"};
    if (errno != ENOENT) return IoUtil::Error("stat chunk_meta_checkpoint generation");
    if (!retain_two && ::unlinkat(directory_fd, candidate.c_str(), 0) < 0 && errno != ENOENT)
      return IoUtil::Error("remove interrupted checkpoint build");
    output_fd = ::openat(directory_fd, candidate.c_str(),
                         O_WRONLY | O_DIRECT | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (output_fd < 0) return IoUtil::Error("create direct chunk_meta_checkpoint temporary");
    temporary = std::move(candidate);
    auto header = ChunkMetaCheckpointFormat::MakeHeader(disk_id, generation);
    crc = MetadataEncoding::UpdateCrc(~0U, header.data(), header.size());
    count = 0;
    std::memcpy(encoded.data(), header.data(), header.size());
    buffered = header.size();
    file_offset = 0;
    logical_space = {};
    return {};
  }
  Result Batch() {
    size_t first = 0;
    while (first < batch.size()) {
      const size_t records =
          std::min(batch.size() - first, (encoded.size() - buffered) / ChunkMetaCheckpointFormat::kRecordSize);
      char* dest = encoded.data() + buffered;
      for (const auto& record : std::span(batch).subspan(first, records)) {
        if (!record.state.unique_id) return IoUtil::Corrupt("chunk meta checkpoint record missing unique_id");
        if (lifecycle_chunk_journal_sn &&
            (!record.state.chunk_journal_sn || record.state.chunk_journal_sn > lifecycle_chunk_journal_sn))
          return IoUtil::Corrupt("snapshot record outside lifecycle barrier");
        const auto state = record.state.JournaledState();
        logical_space.Add(state);
        ChunkMetaCheckpointFormat::EncodeRecord(dest, record.id, state);
        dest += ChunkMetaCheckpointFormat::kRecordSize;
      }
      const size_t bytes = records * ChunkMetaCheckpointFormat::kRecordSize;
      crc = MetadataEncoding::UpdateCrc(crc, encoded.data() + buffered, bytes);
      buffered += bytes;
      first += records;
      if (buffered == encoded.size()) {
        auto status = IoUtil::WriteDirect(output_fd, encoded.data(), buffered, file_offset,
                                          "write chunk_meta_checkpoint records");
        if (!status.ok()) return status;
        file_offset += buffered;
        buffered = 0;
      }
    }
    count += batch.size();
    return {};
  }
  Result RetainTwo() {
    DIR* entries = ::opendir(directory.c_str());
    if (!entries) return IoUtil::Error("scan chunk_meta_checkpoint retention");
    IoUtil::Directory scope{entries};
    std::vector<std::uint64_t> candidates;
    errno = 0;
    while (auto* entry = ::readdir(entries)) {
      const std::string_view name(entry->d_name);
      std::uint64_t value = 0;
      if (ChunkMetaCheckpointFormat::ParseFileName(name, value)) candidates.push_back(value);
    }
    const int error = errno;
    ::closedir(entries);
    scope.value = nullptr;
    if (error) {
      errno = error;
      return IoUtil::Error("read chunk_meta_checkpoint retention");
    }
    std::sort(candidates.begin(), candidates.end(), std::greater<std::uint64_t>());
    std::size_t valid = 0;
    for (const auto candidate : candidates) {
      ChunkMetaCheckpointInfo info;
      const auto name = ChunkMetaCheckpointFormat::FileName(candidate);
      const auto checked = PhotonChunkMetaCheckpoint::Inspect(directory + "/" + name, disk_id, info);
      // Never remove unknown, corrupt, foreign-disk or misnamed files.
      if (!checked.ok() && checked.code != Code::kCorruption && checked.code != Code::kNotFound) return checked;
      if (!checked.ok() || info.generation != candidate) continue;
      if (++valid > 2 && ::unlinkat(directory_fd, name.c_str(), 0) != 0)
        return IoUtil::Error("remove old chunk_meta_checkpoint");
    }
    if (valid > 2 && ::fsync(directory_fd) != 0) return IoUtil::Error("sync chunk_meta_checkpoint retention");
    return {};
  }
  Result Finish() {
    KYTE_FAULT_RETURN("chunk_meta_checkpoint.finish");
    KYTE_FAULT_DELAY("chunk_meta_checkpoint.finish_delay",
                     [](uint64_t us) { std::this_thread::sleep_for(std::chrono::microseconds(us)); });
    auto footer = ChunkMetaCheckpointFormat::MakeFooter(count, generation, crc, lifecycle_chunk_journal_sn,
                                                        logical_space.Usage(physical_used_bytes));
    std::memcpy(encoded.data() + buffered, footer.data(), footer.size());
    auto status = IoUtil::WriteDirectTail(output_fd, encoded, buffered + footer.size(), file_offset,
                                          "write chunk_meta_checkpoint tail");
    if (!status.ok()) return status;
    if (::fsync(output_fd) != 0) return IoUtil::Error("sync chunk_meta_checkpoint");
    const int fd = output_fd;
    output_fd = -1;
    if (::close(fd) != 0) return IoUtil::Error("close chunk_meta_checkpoint");
    // Atomic no-replace publication, unlike rename() which can clobber a rival.
    if (::linkat(directory_fd, temporary.c_str(), directory_fd, final_name.c_str(), 0) != 0)
      return IoUtil::Error("publish chunk_meta_checkpoint");
    if (::unlinkat(directory_fd, temporary.c_str(), 0) != 0)
      return IoUtil::Error("unlink chunk_meta_checkpoint temporary");
    temporary.clear();
    if (::fsync(directory_fd) != 0) return IoUtil::Error("sync chunk_meta_checkpoint directory");
    return retain_two ? RetainTwo() : Result{};
  }
  Result PublishHead() {
    alignas(kPageBytes) ChunkMetaCheckpointHeadFormat::Block block;
    ChunkMetaCheckpointHeadFormat::Encode(block, disk_id, head);
    const char* temporary_head = ChunkMetaCheckpointHeadFormat::kTemporary;
    if (::unlinkat(directory_fd, temporary_head, 0) < 0 && errno != ENOENT)
      return IoUtil::Error("remove temporary checkpoint head");
    IoUtil::Fd fd{
        ::openat(directory_fd, temporary_head, O_WRONLY | O_CREAT | O_EXCL | O_DIRECT | O_CLOEXEC | O_NOFOLLOW, 0600)};
    if (fd.value < 0) return IoUtil::Error("create temporary checkpoint head");
    auto status = IoUtil::WriteDirect(fd.value, block.data(), block.size(), 0, "write checkpoint head");
    if (!status.ok()) return status;
    status = IoUtil::Sync(fd.value);
    if (!status.ok()) return status;
    KYTE_FAULT_DELAY("chunk_meta_checkpoint.before_head_delay", ::usleep);
    KYTE_FAULT_RETURN("chunk_meta_checkpoint.before_head");
    if (::renameat(directory_fd, temporary_head, directory_fd, ChunkMetaCheckpointHeadFormat::kName) < 0)
      return IoUtil::Error("publish checkpoint head");
    KYTE_FAULT_DELAY("chunk_meta_checkpoint.after_head_delay", ::usleep);
    KYTE_FAULT_RETURN("chunk_meta_checkpoint.after_head");
    return IoUtil::Sync(directory_fd, true);
  }
  Result FlushRecords() {
    if (batch.empty()) return {};
    if (std::any_of(batch.begin(), batch.end(),
                    [](const auto& r) { return r.state.status == ChunkStatus::Writable; })) {
      need_lengths.store(true, std::memory_order_release);
      WakeOwner();
      need_lengths.wait(true, std::memory_order_acquire);
    }
    auto status = Batch();
    batch.clear();
    return status;
  }
  Result Emit(uint64_t id, const std::optional<ChunkState>& state) {
    if (!state) return {};
    if (count + batch.size() >= record_limit) return {Code::kMetadataLimitExceeded, "checkpoint record limit"};
    batch.push_back({id, *state, 1});
    return batch.size() >= batch_limit ? FlushRecords() : Result{};
  }
  Result BuildPrefix() {
    const auto base = head.previous;
    std::vector<JournalRecord> delta;
    delta.reserve(head.current.cutoff - base.cutoff);
    auto status = input->Visit(disk_id, base.cutoff, head.current.cutoff, [&](const JournalRecord& r) {
      delta.push_back(r);
      return Result{};
    });
    if (!status.ok()) return status;
    std::sort(delta.begin(), delta.end(), [](const auto& a, const auto& b) {
      return a.id == b.id ? a.chunk_journal_sn < b.chunk_journal_sn : a.id < b.id;
    });
    batch.clear();
    size_t next = 0;
    auto apply = [&](uint64_t id, std::optional<ChunkState> state) -> Result {
      while (next < delta.size() && delta[next].id == id) {
        auto result = ChunkJournalReader::Apply(state, delta[next++]);
        if (!result.ok()) return result;
      }
      return Emit(id, state);
    };
    status = Begin();
    if (!status.ok()) return status;
    if (base.generation) {
      ChunkMetaCheckpointInfo info;
      JournalAnchor expected{base.cutoff, base.generation, 0};
      status = PhotonChunkMetaCheckpoint::Read(directory + "/" + ChunkMetaCheckpointFormat::FileName(base.generation),
                                               disk_id, info, record_limit, nullptr, &expected,
                                               [&](const KVRecord& record) -> Result {
                                                 while (next < delta.size() && delta[next].id < record.id) {
                                                   auto result = apply(delta[next].id, std::nullopt);
                                                   if (!result.ok()) return result;
                                                 }
                                                 return apply(record.id, record.state);
                                               });
      if (!status.ok()) return status;
    }
    while (next < delta.size()) {
      status = apply(delta[next].id, std::nullopt);
      if (!status.ok()) return status;
    }
    status = FlushRecords();
    if (!status.ok()) return status;
    status = Finish();
    if (!status.ok()) return status;
    return PublishHead();
  }
  void WakeOwner() const {
    if (wake.value < 0) return;
    int rc;
    do {
      rc = ::eventfd_write(wake.value, 1);
    } while (rc < 0 && errno == EINTR);
  }
  void WaitForWorker() const {
    if (wake.value < 0 || photon::wait_for_fd_readable(wake.value) < 0) {
      photon::thread_usleep(1000);
      return;
    }
    eventfd_t signals;
    while (::eventfd_read(wake.value, &signals) < 0 && errno == EINTR) {
    }
  }
  void Run() {
    const int placement = kytestore::ThreadPlacement::BindHelper("chunk-meta-ckpt");
    for (;;) {
      unsigned state = mailbox.load(std::memory_order_acquire);
      if (state == 0) {
        mailbox.wait(0, std::memory_order_acquire);
        continue;
      }
      if (state == 2) break;
      try {
        if (placement && command != Command::Abort)
          result = {kytestore::client::IoCode(placement), "bind chunk_meta_checkpoint worker"};
        else if (command == Command::Build)
          result = BuildPrefix();
        else if (command == Command::Begin)
          result = Begin();
        else if (command == Command::Batch)
          result = Batch();
        else if (command == Command::Finish)
          result = Finish();
        else {
          Cleanup();
          result = {};
        }
      } catch (const std::bad_alloc&) {
        result = {Code::kOutOfMemory, {}};
      } catch (...) {
        result = {Code::kInternal, {}};
      }
      mailbox.store(0, std::memory_order_release);
      WakeOwner();
    }
    Cleanup();
    exited.store(true, std::memory_order_release);
  }
  Result Submit(Command next) {
    // Journal rotation needs a continuously bound checkpoint object. Only
    // allocate a helper during a dump, not for every idle partition.
    if (!worker.joinable()) {
      if (next == Command::Abort) return {};
      mailbox.store(0, std::memory_order_relaxed);
      exited.store(false, std::memory_order_relaxed);
      try {
        worker = std::thread(&Impl::Run, this);
      } catch (...) {
        return {Code::kOutOfMemory, "checkpoint worker unavailable"};
      }
    }
    command = next;
    mailbox.store(1, std::memory_order_release);
    mailbox.notify_one();
    while (mailbox.load(std::memory_order_acquire) != 0) {
      if (next == Command::Build && need_lengths.load(std::memory_order_acquire)) {
        auto remaining = std::span(batch);
        while (!remaining.empty()) {
          const size_t n = std::min<size_t>(remaining.size(), 256);
          bound_kv->ObserveWritableLengths(remaining.first(n));
          remaining = remaining.subspan(n);
          if (!remaining.empty()) photon::thread_yield();
        }
        need_lengths.store(false, std::memory_order_release);
        need_lengths.notify_one();
      }
      WaitForWorker();
    }
    if (next == Command::Abort) StopWorker();
    return std::move(result);
  }
};

PhotonChunkMetaCheckpoint::PhotonChunkMetaCheckpoint(std::string directory, std::string disk_id)
    : impl_(std::make_unique<Impl>(std::move(directory), std::move(disk_id))) {}
PhotonChunkMetaCheckpoint::~PhotonChunkMetaCheckpoint() {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner) std::terminate();
  if (impl_->dumping) std::terminate();
  if (impl_->journal) impl_->journal->BindChunkMetaCheckpoint(nullptr, nullptr);
}
Result PhotonChunkMetaCheckpoint::Dump(MemoryLocalKV& kv, std::uint64_t generation, std::size_t batch_records) {
  if (impl_->journal) {
    if (&kv != impl_->bound_kv)
      return {Code::kInvalidArgument, "chunk_meta_checkpoint directory differs from bound journal"};
    return impl_->journal->PublishChunkMetaCheckpoint(kv, *this, generation, batch_records);
  }
  return WriteSnapshot(kv, generation, batch_records, 0, true);
}
void PhotonChunkMetaCheckpoint::BindJournal(PhotonChunkJournal& journal, MemoryLocalKV& kv) {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner || impl_->dumping || impl_->journal) std::terminate();
  impl_->journal = &journal;
  impl_->bound_kv = &kv;
  journal.BindChunkMetaCheckpoint(&kv, this);
}
Result PhotonChunkMetaCheckpoint::Build(MemoryLocalKV& kv, const ChunkJournalReader& reader,
                                        ChunkMetaCheckpointHead head, size_t batch, uint64_t& records) {
  if (impl_->dumping || impl_->bound_kv != &kv) return {Code::kConflict, "checkpoint busy or unbound"};
  if (!batch || batch > ChunkMetaCheckpointOptions::kMaxBatchRecords)
    return {Code::kInvalidArgument, "checkpoint batch size"};
  impl_->dumping = true;
  impl_->input = &reader;
  impl_->head = head;
  impl_->generation = head.current.generation;
  impl_->lifecycle_chunk_journal_sn = head.current.cutoff;
  impl_->retain_two = false;
  impl_->batch_limit = batch;
  impl_->physical_used_bytes = kv.Metadata().physical_used_bytes;
  impl_->record_limit = std::min(kv.Budget().options().max_records, MetadataOptions::kMaxRecords);
  auto status = impl_->Submit(Impl::Command::Build);
  if (status.ok()) records = impl_->count;
  impl_->Submit(Impl::Command::Abort);
  impl_->input = nullptr;
  impl_->dumping = false;
  return status;
}
Result PhotonChunkMetaCheckpoint::WriteSnapshot(MemoryLocalKV& kv, std::uint64_t generation, std::size_t batch_records,
                                                uint64_t lifecycle_chunk_journal_sn, bool retain_two,
                                                uint64_t* published_records) {
  if (kytestore::SystemUtil::ThreadId() != impl_->owner)
    return {Code::kInvalidArgument, "wrong chunk_meta_checkpoint owner"};
  if (!kv.SnapshotValid()) return {Code::kJournalUnavailable, "directory publication failed; preserve journal"};
  if (!MetadataEncoding::ValidStorageId(impl_->disk_id) || batch_records == 0 ||
      batch_records > ChunkMetaCheckpointOptions::kMaxBatchRecords)
    return {Code::kInvalidArgument, "invalid disk identity or chunk_meta_checkpoint batch size"};
  if (impl_->dumping) return {Code::kConflict, "chunk_meta_checkpoint already running"};
  if (!kv.Budget().AllowRecords(kv.Metadata().records)) return {Code::kMetadataLimitExceeded, {}};
  impl_->dumping = true;
  Result status;
  try {
    impl_->physical_used_bytes = kv.Metadata().physical_used_bytes;
    impl_->generation = generation;
    impl_->lifecycle_chunk_journal_sn = lifecycle_chunk_journal_sn;
    impl_->retain_two = retain_two;
    const auto limit = kv.SnapshotLimit();
    std::size_t cursor = 0;
    status = impl_->Submit(Impl::Command::Begin);
    while (status.ok() && cursor < limit) {
      status = kv.CopyBatch(cursor, limit, batch_records, impl_->batch);
      if (!status.ok()) break;
      status = impl_->Submit(Impl::Command::Batch);
      photon::thread_yield();
    }
    if (status.ok()) status = impl_->Submit(Impl::Command::Finish);
  } catch (const std::bad_alloc&) {
    status = {Code::kOutOfMemory, {}};
  } catch (...) {
    status = {Code::kInternal, {}};
  }
  if (status.ok() && published_records) *published_records = impl_->count;
  impl_->Submit(Impl::Command::Abort);
  impl_->dumping = false;
  return status;
}

Result PhotonChunkMetaCheckpoint::InspectLatest(const std::string& directory, const std::string& disk_id,
                                                ChunkMetaCheckpointInfo& info, size_t max_records) try {
  DIR* entries = ::opendir(directory.c_str());
  if (!entries) return IoUtil::Error("scan chunk_meta_checkpoint directory");
  IoUtil::Directory scope{entries};
  std::vector<uint64_t> candidates;
  for (;;) {
    errno = 0;
    auto* entry = ::readdir(entries);
    if (!entry) {
      if (errno) return IoUtil::Error("read chunk_meta_checkpoint directory");
      break;
    }
    const std::string_view name(entry->d_name);
    uint64_t value = 0;
    if (ChunkMetaCheckpointFormat::ParseFileName(name, value)) candidates.push_back(value);
  }
  std::sort(candidates.begin(), candidates.end(), std::greater<uint64_t>());
  Result last{Code::kNotFound, "no chunk_meta_checkpoint found"};
  for (auto candidate : candidates) {
    ChunkMetaCheckpointInfo decoded;
    last = Inspect(directory + "/" + ChunkMetaCheckpointFormat::FileName(candidate), disk_id, decoded, max_records);
    if (last.ok() && decoded.generation == candidate) {
      info = decoded;
      return {};
    }
    if (last.ok()) last = IoUtil::Corrupt("chunk_meta_checkpoint filename generation mismatch");
    if (last.code != Code::kCorruption && last.code != Code::kNotFound) return last;
  }
  return last;
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
}
Result PhotonChunkMetaCheckpoint::Inspect(const std::string& path, const std::string& disk_id,
                                          ChunkMetaCheckpointInfo& info, size_t max_records) {
  return Read(path, disk_id, info, max_records, nullptr, nullptr);
}
Result PhotonChunkMetaCheckpoint::Load(const std::string& path, const std::string& disk_id, MemoryLocalKV& output,
                                       ChunkMetaCheckpointInfo& info, const JournalAnchor* expected) try {
  MemoryLocalKV candidate(0, &output.Budget());
  ChunkMetaCheckpointInfo decoded;
  auto result = Read(path, disk_id, decoded, output.Budget().options().max_records, &candidate, expected);
  if (!result.ok()) return result;
  output.Adopt(candidate);
  info = decoded;
  return {};
} catch (const MetadataBudget::Limit&) {
  return {Code::kMetadataLimitExceeded, {}};
} catch (const std::bad_alloc&) {
  return {Code::kOutOfMemory, {}};
}
Result PhotonChunkMetaCheckpoint::Read(const std::string& path, const std::string& disk_id,
                                       ChunkMetaCheckpointInfo& info, size_t max_records, MemoryLocalKV* output,
                                       const JournalAnchor* expected,
                                       const std::function<Result(const KVRecord&)>& visitor) {
  if (!MetadataEncoding::ValidStorageId(disk_id)) return {Code::kInvalidArgument, "invalid disk identity"};
  IoUtil::Fd fd{::open(path.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC | O_NOFOLLOW)};
  if (fd.value < 0) return errno == ENOENT ? Result{Code::kNotFound, {}} : IoUtil::Error("open chunk_meta_checkpoint");
  struct stat st {};
  if (::fstat(fd.value, &st)) return IoUtil::Error("stat chunk_meta_checkpoint");
  if (!S_ISREG(st.st_mode) ||
      st.st_size < off_t(ChunkMetaCheckpointFormat::kHeaderSize + ChunkMetaCheckpointFormat::kRecordSize) ||
      (st.st_size - ChunkMetaCheckpointFormat::kHeaderSize) % ChunkMetaCheckpointFormat::kRecordSize)
    return IoUtil::Corrupt("invalid chunk_meta_checkpoint size");
  const uint64_t count =
      (st.st_size - ChunkMetaCheckpointFormat::kHeaderSize) / ChunkMetaCheckpointFormat::kRecordSize - 1;
  if (count > std::min(max_records, MetadataOptions::kMaxRecords))
    return {Code::kMetadataLimitExceeded, "chunk_meta_checkpoint record limit"};
  ChunkMetaCheckpointFormat::Header header{};
  auto result = IoUtil::ReadAll(fd.value, header.data(), header.size());
  if (!result.ok()) return result;
  if (!ChunkMetaCheckpointFormat::ValidHeader(header, disk_id))
    return IoUtil::Corrupt("invalid chunk_meta_checkpoint header or disk identity");
  const auto generation = MetadataEncoding::Get(header.data() + 8);
  if (expected && generation != expected->chunk_meta_checkpoint_generation)
    return IoUtil::Corrupt("chunk_meta_checkpoint generation differs from journal anchor");
  uint32_t crc = MetadataEncoding::UpdateCrc(~0U, header.data(), header.size());
  std::array<ChunkMetaCheckpointFormat::Record, 16384 / ChunkMetaCheckpointFormat::kRecordSize> batch;
  std::optional<uint64_t> last_id;
  LogicalSpaceTotals totals;
  for (uint64_t cursor = 0; cursor < count;) {
    const auto n = std::min<uint64_t>(batch.size(), count - cursor), bytes = n * ChunkMetaCheckpointFormat::kRecordSize;
    result = IoUtil::ReadAll(fd.value, reinterpret_cast<char*>(batch.data()), bytes);
    if (!result.ok()) return result;
    for (size_t i = 0; i < n; ++i) {
      KVRecord record;
      if (!ChunkMetaCheckpointFormat::DecodeRecord(batch[i], record) || !record.version ||
          (expected &&
           (!record.state.chunk_journal_sn || record.state.chunk_journal_sn > expected->base_chunk_journal_sn)))
        return IoUtil::Corrupt("invalid chunk_meta_checkpoint record or lifecycle chunk_journal_sn");
      if (expected && last_id && record.id <= *last_id) return IoUtil::Corrupt("unordered checkpoint IDs");
      last_id = record.id;
      totals.Add(record.state);
      if (visitor) {
        result = visitor(record);
        if (!result.ok()) return result;
      }
      if (output) {
        result = output->PrepareCreate(record.id);
        if (result.code == Code::kAlreadyExists) return IoUtil::Corrupt("duplicate chunk_meta_checkpoint chunk ID");
        if (!result.ok()) return result;
        result = output->Put(record.id, record.state);
        if (!result.ok()) return result;
      }
    }
    crc = MetadataEncoding::UpdateCrc(crc, reinterpret_cast<char*>(batch.data()), bytes);
    cursor += n;
  }
  ChunkMetaCheckpointFormat::Record footer{};
  result = IoUtil::ReadAll(fd.value, footer.data(), footer.size());
  if (!result.ok()) return result;
  if (!ChunkMetaCheckpointFormat::ValidFooter(footer, count, generation, crc))
    return IoUtil::Corrupt("invalid chunk_meta_checkpoint footer or file checksum");
  const auto cutoff = MetadataEncoding::Get(footer.data() + 40);
  if (expected && cutoff != expected->base_chunk_journal_sn)
    return IoUtil::Corrupt("chunk_meta_checkpoint cutoff differs from journal anchor");
  char extra;
  ssize_t n;
  do {
    n = ::read(fd.value, &extra, 1);
  } while (n < 0 && errno == EINTR);
  if (n < 0) return IoUtil::Error("chunk_meta_checkpoint EOF read");
  if (n) return IoUtil::Corrupt("chunk_meta_checkpoint changed while reading");
  const auto space = ChunkMetaCheckpointFormat::FooterSpace(footer);
  const auto logical = totals.Usage();
  if (space.logical_used_bytes != logical.logical_used_bytes ||
      space.logical_capacity_bytes != logical.logical_capacity_bytes)
    return IoUtil::Corrupt("chunk_meta_checkpoint disk totals differ from its records");
  info = {generation, cutoff, count, space};
  return {};
}
}  // namespace kyte::v2::local
