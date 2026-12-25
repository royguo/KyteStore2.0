#pragma once
#include <folly/container/F14Set.h>

#include <functional>

#include "components/lease_clock.h"
#include "gc/cleaner.h"
#include "index/directory.h"
#include "index/directory_transaction/intents.h"
#include "lease/readers.h"

namespace neofs {
namespace inspection {
struct Page;
}
// Directory is the underlying ordered name index. Only the filesystem layer
// joins names to files and publishes the two streams. All calls run on the
// owner's FIFO, including maintenance and transaction participants.
class FileSystem final : public Directory {
 public:
  FileSystem(const Config& c, Backend& b, std::function<uint64_t()> clock = {})
      : FileSystem(c, b, components::Fanout{}, std::move(clock)) {}
  FileSystem(const Config& c, Backend& b, components::Fanout helpers, std::function<uint64_t()> clock = {})
      : Directory(c, b, std::move(helpers)), clock_(std::move(clock)), data_(config_, b, journal_) {}
  // Keep time with the service when its volatile directory is replaced.
  FileSystem(const Config& c, Backend& b, components::Fanout helpers, components::LeaseClock& time)
      : FileSystem(c, b, std::move(helpers)) {
    time_ = &time;
  }
  Status Open(PublishedPrefix expected = {});
  void DrainPreviousMappings() {
    if (journal_.Counters().replay_bytes) readers_.DrainMappings();
  }
  const auto& PendingAtOpen() const { return recovery_; }
  // Only the FIFO leader may check this. A transaction needs its own
  // prepare/apply/release commands to keep making progress.
  Status Inspect(inspection::Page&);
  bool BlockedByGlobalEdit(Op op) const { return intents_.Global() && op != Op::Transaction && op != Op::Stats; }
  Status Apply(const Request&, Reply&, ChangedInodes* published = nullptr);
  Status ReadGroup(std::span<const Request* const>, Reply&);
  // A successful call with staged=false leaves the original FIFO untouched.
  Status TryWriteRanges(std::span<const Request* const>, std::span<uint64_t> offsets, bool& staged);
  Status Commit(uint32_t mutations);
  // Deferred publishes reference only MS-confirmed SDK data. No NM
  // DataLog buffer can be added between Prepare and Complete.
  using Frame = metadata::Index::Frame;
  Status PreparePublication(Frame& frame, uint32_t mutations);
  Status WritePublication(Frame frame) { return journal_.Rows().Write(std::move(frame)); }
  void CompletePublication(uint32_t mutations) { journal_.Rows().Complete(mutations); }

 private:
  Status DataRequest(const Request&, Reply&, ChangedInodes*);
  Status PublishAligned(const Request&, ChangedInodes*);
  Status InstallAligned(SegmentId, uint64_t begin, std::span<const BackPointer>, bool replay);
  Status RetireStream(SegmentId);
  Status RecoverStreams(bool& changed);
  bool DrainWriter(uint64_t peer);
  Status Ingest(const Request&, Reply&);
  Status Single(const Request&, Reply&);
  Status TouchLinks(Tables&, Inode);
  Status StatNode(const Request&, Reply&);
  Status AttributeHeader(Tables&, Inode, bool directory, std::string&);
  Status ListAttributes(Reply&);
  Status Attributes(const Request&, Reply&);
  Status InitialAttributes(Tables& t, Inode id, std::string_view bytes);
  Status RangeBatch(std::span<const Request* const>, Reply&);
  Status ReadNames(std::span<const Request* const>, Reply&);
  Status ReadRanges(std::span<const Request* const>, Reply&);
  Status Describe(Reply&, Op, bool direct = false, bool locate = false);
  Status Batch(const Request&, Reply&);
  Status EditDirectory(const Request&, Reply&);
  Status Rename(const Request&, Reply&);
  Status LocalMove(const Request&, Tables&, bool defer = false);
  Status Link(const Request&);
  Status AddLink(Tables&, Inode);
  Status DropLink(Tables&, Inode, uint64_t transaction = 0);
  Status TryRetire(Tables&, Inode, File&, bool orphan = false);
  Status ReapFile(bool& changed);
  Status Maintain(bool force, Reply& out, ChangedInodes* published);
  uint64_t Now() const;
  // Advisory locks are owned by the current shard FIFO. Only the set of
  // inodes with grants is resident. Intervals live in bounded tree rows.
  folly::F14ValueSet<Inode> locks_;
  Status LockFile(const Request&, Reply&);
  Status ReleaseLocks(Tables&, Inode, uint64_t token);
  Status RecoverLocks();
  Status RecoverWriters();
  Status CheckWriters(Tables&, Inode, std::optional<uint32_t> opening = std::nullopt);
  // Negative lookup for path writes. Only single-writer inodes need a slot.
  // The lease rows own expiry and recovery, including pending FIFO edits.
  folly::F14ValueSet<Inode> single_writers_;
  lease::Readers readers_;                     // Volatile pins are discarded on every owner reconstruction.
  uint64_t reader_next_ = 0, reader_end_ = 0;  // Unissued suffix of the current reserved token range.
  Status InspectWriters(Tables&, Inode, const Request&, Reply&);
  Status ReleaseLease(Tables&, Inode, uint64_t token);
  Status CheckOpen(Tables&, Inode, uint64_t token, uint64_t sender = 0);
  Status Close(Tables&, Inode, uint64_t token);
  Status Expire(bool& changed);
  Status CreateAndOpen(Tables&, const Request&, Reply&);
  Status Grant(Tables&, Inode, uint64_t sequence, uint32_t flags, Reply&, uint64_t peer,
               std::optional<uint64_t> eof = std::nullopt);
  Status RenewBatch(const Request&, Reply&);
  Status UpdateLease(Tables&, Inode, uint64_t token, uint64_t peer);
  std::function<uint64_t()> clock_;              // Test clock in Unix milliseconds. Empty selects system time.
  mutable components::LeaseClock local_time_;    // Standalone and deterministic test clocks.
  components::LeaseClock* time_ = &local_time_;  // Service clock outlives journal replacements.
  Position expiration_cursor_;                   // Next open-file leaf to visit. Recovery may safely reset it.
  Status Participate(const Request&, Reply&);
  Status BuildNamespaceEdit(Tables&, const NamespaceEdit&, bool preview, uint64_t admission);
  Status PublishNamespaceEdit(const NamespaceEdit&);
  // One source binding per unresolved decision at service startup. No completed history.
  transaction::Pending recovery_{};                       // Bootstrap hints from shard zero's decision rows.
  transaction::Participant participant_;                  // All protocol state expires with this FIFO.
  directory_transaction::Intents intents_{participant_};  // FIFO-owned, restored before accepting peer traffic.
  unsigned release_turns_ = 0;                            // Consecutive expiry and unlink edits since data GC last ran.
  gc::Progress gc_;  // Disposable scan hints and the commit boundary of this owner.
  DataLog data_;     // Immutable file ranges referenced by the metadata head.
};
}  // namespace neofs
