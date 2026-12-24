#pragma once

#include <algorithm>
#include <functional>
#include <optional>
#include <utility>

#include "check.h"
#include "index/filesystem.h"

namespace neofs::test {
inline Reply Run(FileSystem& d, const Request& r, int code = KYTESTORE_OK) {
  Reply out;
  auto s = d.Apply(r, out);
  if (s.code != code)
    std::fprintf(stderr, "op=%u name=%s status=%d expected=%d\n", unsigned(r.op), r.name.c_str(), int(s.code), code);
  CHECK(s.code == code);
  if (s.ok() && Mutates(r.op)) OK(d.Commit(1));
  return out;
}

struct Faults {
  using Ranges = std::vector<kytestore::BlobRange>;
  std::function<Status(SegmentId, const Ranges&)> discard;  // Optional MS response, including ambiguous success.
  std::map<SegmentId, Ranges> holes;  // Reads into physically absent records must fail even after reopening.
  SegmentId busy_data{};              // An older SDK still holds the MS append lease on this Blob.
  std::function<Status(SegmentId, bool)> start_data;  // Defer accepted data writes to FinishWrite when installed.
  std::function<Status(SegmentId, uint64_t)> before_append;  // Fail a specific handle and offset.
  unsigned unavailable_stats = 0;                            // Reject this many attempts to read the published head.
  Status create_data_error;              // Reject one Data Blob allocation, including a rollover during a group.
  Status append_error;                   // Fail exactly one append before accepting its bytes.
  std::function<Status()> after_sync;    // Inject a late reply after the bytes become visible.
  std::function<void()> before_replay;   // Pause recovery while other requests compete for admission.
  uint64_t reads = 0;                    // Individual storage ranges requested, including the replay scan.
  uint64_t read_bytes = 0;               // Total bytes requested, including headers and page reads.
  uint32_t read_timeouts = 0;            // Number of pending read timeouts.
  const std::string* damaged = nullptr;  // Blob reports a failed checksum on reads overlapping bad_offset.
  uint64_t bad_offset = 0;               // Affected byte in the durable image.
  bool missing = false;                  // Simulate an unlinked backing object.
  bool writers_busy = false;             // Prevent Data Blob tail recovery while checking only the durable WAL.
  bool reject_one_sync = false;          // Discard the volatile append, then allow the recovery checkpoint.
  bool fail_sync = false;                // Reject the next requested durability barrier.
  bool lose_sync = false;                // Sync is durable, but the simulated owner never receives its result.
  bool fail_publish = false;             // Reject a replacement without switching the head.
  bool lose_reply = false;               // Switch successfully, then report an ambiguous outcome.
};
class MemorySegment final : public Segment {
 public:
  MemorySegment(SegmentId id, std::shared_ptr<std::string> head, Faults& faults, SegmentId& frozen)
      : image(std::move(head)), id_(id), frozen_(frozen), faults_(faults) {}
  SegmentId Id() const override { return id_; }
  uint64_t Size() const override { return image->size() + buffer_.size(); }
  Status ReadOnce(uint64_t offset, size_t length, std::string& out) override {
    ++faults_.reads;
    faults_.read_bytes += length;
    if (faults_.read_timeouts) {
      --faults_.read_timeouts;
      return Error(KYTESTORE_IO_TIMEOUT);
    }
    if (faults_.damaged == image.get() && faults_.bad_offset >= offset && faults_.bad_offset - offset < length)
      return Error(KYTESTORE_CRC_FAILED);
    if (faults_.missing) return Error(KYTESTORE_NOT_FOUND);
    CHECK(offset + length <= image->size());
    if (auto it = faults_.holes.find(id_); it != faults_.holes.end())
      for (auto r : it->second)
        if (offset < r.offset + r.length && r.offset < offset + length) return Error(KYTESTORE_RANGE_DISCARDED);
    out = image->substr(offset, length);
    return {};
  }
  Status Append(std::string_view bytes) override {
    CHECK(frozen_ != id_);
    if (faults_.before_append) {
      auto s = faults_.before_append(id_, Size());
      if (!s.ok()) return s;
    }
    if (!faults_.append_error.ok()) return std::exchange(faults_.append_error, {});
    buffer_.append(bytes);
    return {};
  }
  Status Sync() override {
    if (faults_.fail_sync || std::exchange(faults_.reject_one_sync, false)) return Error(KYTESTORE_IO_ERROR);
    *image += buffer_;
    buffer_.clear();
    if (faults_.after_sync) return faults_.after_sync();
    return faults_.lose_sync ? Error(KYTESTORE_OUTCOME_UNKNOWN) : Status{};
  }
  Status StartWrite(std::string_view bytes, bool terminal) override {
    if (!faults_.start_data) return Segment::StartWrite(bytes, terminal);
    CHECK(!pending_);
    auto s = faults_.start_data(id_, terminal);
    if (s.ok()) pending_ = bytes;
    return s;
  }
  Status FinishWrite() noexcept override {
    if (!pending_) return {};
    auto bytes = *pending_;
    pending_.reset();
    return Segment::StartWrite(bytes, false);
  }
  void Freeze() override {
    CHECK(buffer_.empty());
    frozen_ = id_;
  }
  std::shared_ptr<std::string> image;  // Bytes visible to the next lease owner.
 private:
  SegmentId id_;                             // Stable identity of an in-memory segment.
  SegmentId& frozen_;                        // Last local segment released by the sequencer.
  Faults& faults_;                           // Controlled by the test.
  std::optional<std::string_view> pending_;  // Borrowed DataLog bytes in deferred completion tests.
  std::string buffer_;                       // Accepted appends, lost on close without Sync.
};
class Memory final : public LeasedBackend {
 public:
  bool live = true;  // Simulates loss of ownership even when the storage call itself succeeds.
  Status Acquire(uint64_t) override { return live ? Status{} : Error(KYTESTORE_UNAVAILABLE); }
  bool Live() const override { return live; }
  Status Previous(std::unique_ptr<Segment>& out) override {
    if (faults.before_replay) faults.before_replay();
    if (faults.unavailable_stats) {
      --faults.unavailable_stats;
      return Error(KYTESTORE_UNAVAILABLE);
    }
    if (!live) return Error(KYTESTORE_UNAVAILABLE);
    if (head) out = std::make_unique<MemorySegment>(active, head, faults, frozen);
    return {};
  }
  Status RecoverData(SegmentId id, std::unique_ptr<Segment>& out) override {
    return faults.writers_busy || id == faults.busy_data ? Error(KYTESTORE_BUSY) : Open(id, out);
  }
  Status Open(SegmentId id, std::unique_ptr<Segment>& out) override {
    if (!objects.contains(id)) return Error(KYTESTORE_NOT_FOUND);
    if (id == watched) ++opens;
    out = std::make_unique<MemorySegment>(id, objects.at(id), faults, frozen);
    return {};
  }
  Status Create(std::unique_ptr<Segment>& out) override {
    SegmentId id{1, ++next};
    // A checkpoint can allocate page Blobs *before* the lease head. Like a
    // real CreateBlob, those identities remain openable across a restart.
    objects[id] = std::make_shared<std::string>();
    out = std::make_unique<MemorySegment>(id, objects[id], faults, frozen);
    return {};
  }
  bool SupportsDiscard() const override { return bool(faults.discard); }
  Status DiscardData(SegmentId id, const Faults::Ranges& ranges) override {
    CHECK(HeadConfirmed() && live && id != active && objects.contains(id) && !ranges.empty());
    CHECK(std::find(data_ids.begin(), data_ids.end(), id) != data_ids.end());
    for (auto r : ranges) CHECK(r.length && r.offset + r.length <= objects.at(id)->size());
    return faults.discard(id, ranges);
  }
  Status CreateData(std::unique_ptr<Segment>& out) override {
    if (!faults.create_data_error.ok()) return std::exchange(faults.create_data_error, {});
    auto s = Create(out);
    if (s.ok()) {
      data_ids.push_back(out->Id());
      objects[out->Id()] = static_cast<MemorySegment&>(*out).image;
    }
    return s;
  }
  Status PublishHead(Segment& segment, const std::set<SegmentId>& keep) override {
    // Unlinking an active writer would make MS fence it synchronously during the sweep.
    if (head) CHECK(frozen == active);
    if (faults.fail_publish) return Error(KYTESTORE_CONFLICT);
    auto& candidate = static_cast<MemorySegment&>(segment);
    CHECK(candidate.Size() == candidate.image->size());
    head = candidate.image;
    active = candidate.Id();
    objects[active] = head;
    if (!faults.lose_reply)
      std::erase_if(objects, [&](const auto& pair) { return pair.first != active && !keep.contains(pair.first); });
    return faults.lose_reply ? Error(KYTESTORE_OUTCOME_UNKNOWN) : Status{};
  }
  SegmentId watched{};                // Optional single-object open count for handle cache checks.
  unsigned opens = 0;                 // Successful opens for the watched object.
  std::shared_ptr<std::string> head;  // Durable lease head.
  SegmentId frozen;                   // Release must precede publication, whether the previous Blob survives or not.
  SegmentId active;                   // Identity at the lease head.
  uint64_t next = 0;                  // Last allocated object number.
  std::map<SegmentId, std::shared_ptr<std::string>> objects;  // Published images retained until a successful sweep.
  std::vector<SegmentId> data_ids;  // Includes retired IDs for independent reachability checks.
  Faults faults;                    // Explicit crash points.
};

}  // namespace neofs::test
