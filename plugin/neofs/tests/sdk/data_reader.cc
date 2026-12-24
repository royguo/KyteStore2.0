#include "sdk/io/data_reader.h"

#include <cstring>

#include "../owner.h"
#include "runtime.h"
#include "sdk/io/batch.h"
#include "sdk/io/blob_io.h"
#include "server/request_group.h"

namespace neofs::test {
using sdk::internal::DataReader;
using sdk::internal::Dispatcher;
static constexpr uint64_t kNamespace = 3ULL << KYTESTORE_BLOB_SEQUENCE_BITS;

// Use the production filesystem and both codecs. The simulated Data Blob
// backend lets a writer or GC run after the owner has released its FIFO.
struct Mapped {
  Owner owner;                            // Only the test driver mutates the owner.
  Dispatcher dispatcher{3, OneWorker()};  // Real bounded worker pool.
  DataReader reader{4};                   // No persistent mapping across calls.
  FilesystemInfo info{.cluster_id = 1,
                      .filesystem_id = kNamespace + 1,
                      .namespace_id = 3,
                      .shard_count = 1,
                      .segment_bytes = 1ULL << 32};  // Identity checked by the SDK.
  Mapped() { owner.disk.next = kNamespace + 1; }

  Reply Query(const Request& r) {
    Request request;
    CHECK(DecodePeerRequest(EncodeRequest(r, true), request));
    CHECK(request.locate && request.handle_ranges == r.handle_ranges);
    Reply out, decoded;
    owner.fs->Attach(request);
    OK(owner.fs->Apply(request, out));
    OK(DecodeReply(EncodeReply(out, KYTESTORE_OK), decoded, BatchLimit(r.op), r.op == Op::ReadRanges, true));
    return decoded;
  }
  Status Fetch(kytestore::BlobId id, std::span<kytestore::BlobReadRange> ranges) const {
    const auto& blobs = owner.disk.objects;
    auto it = blobs.find({id.high, id.low});
    if (it == blobs.end()) return Error(KYTESTORE_NOT_FOUND);
    const auto& data = *it->second;
    CHECK(ranges.size() <= KYTESTORE_BLOB_MAX_READ_RANGES);
    for (auto& r : ranges) {
      CHECK(r.offset + r.length <= data.size());
      std::memcpy(r.buffer, data.data() + r.offset, r.length);
      r.bytes_read = r.length;
    }
    return {};
  }
  void Read(const Request& r, Reply& out, bool retry = false) {
    unsigned replays = 0;
    OK(reader.Complete(
        info, 0, r, out, dispatcher, [&](auto id, auto ranges) { return Fetch(id, ranges); },
        [&](Reply& fresh) {
          ++replays;
          CHECK(fresh.data.empty() && fresh.results.empty() && fresh.extents.empty());
          fresh = owner.Call(r);
          return Status{};
        }));
    CHECK(replays == unsigned(retry));
  }
};

static void CommittedView() {
  Mapped m;
  auto& o = m.owner;
  const std::string before(4096, 'A'), after(4096, 'B');
  o.Call({Op::Create, kRoot, "data", 0, before});
  o.Call({Op::PWrite, kRoot, "data", 8192, after});
  o.Call({Op::Create, kRoot, "inline", 0, "tiny"});
  const auto old = before + std::string(4096, 0) + after;
  Request r{Op::ReadRanges};
  r.batch = {{"data", RangeSpec(4093, 8400)}, {"absent", RangeSpec(0, 1)},     {"data", RangeSpec(0, 4096)},
             {"inline", RangeSpec(1, 2)},     {"data", RangeSpec(4096, 4096)}, {"data", RangeSpec(old.size(), 5)},
             {"data", RangeSpec(0, 4096)}};
  const auto count = o.fs->Counters().content_ranges;
  auto reply = m.Query(r);
  CHECK(o.fs->Counters().content_ranges == count && reply.extents.size() == 4);
  CHECK(reply.results[0].data.empty() && reply.results[3].data == "in");
  o.Call({Op::PWrite, kRoot, "data", 0, std::string(old.size(), 'Z')});
  // A newer mapping exists. All old sources remain readable for this in-flight call.
  m.Read(r, reply);
  CHECK(reply.results[0].data == old.substr(4093) && reply.results[1].status.code == KYTESTORE_NOT_FOUND);
  CHECK(reply.results[2].data == before && reply.results[4].data == std::string(4096, 0));
  CHECK(reply.results[5].data.empty() && reply.results[6].data == before);
  auto fresh = m.Query(r);
  m.Read(r, fresh);
  CHECK(fresh.results[0].data == std::string(old.size() - 4093, 'Z'));
  CHECK(fresh.results[4].data == std::string(4096, 'Z'));
  // Adjacent records are fetched together. Their reverse pointers must not escape.
  Request scan{Op::PRead, kRoot, "data", 7, {}, 12288};
  auto contiguous = m.Query(scan);
  unsigned calls = 0;
  OK(m.reader.Complete(m.info, 0, scan, contiguous, m.dispatcher,
                       [&](auto id, auto ranges) {
                         ++calls;
                         CHECK(ranges.size() == 1 && ranges.front().length == old.size() - 7 + 2 * kDataHeader);
                         return m.Fetch(id, ranges);
                       },
                       {}));
  CHECK(calls == 1 && contiguous.data == std::string(old.size() - 7, 'Z'));
}

static void AdjacentRows() {
  Mapped m;
  const std::string a(4096, 'a'), b(4096, 'b');
  m.owner.Call({Op::Create, kRoot, "packed", 0, a});
  m.owner.Call({Op::PWrite, kRoot, "packed", 4096, b});
  Request r{Op::ReadRanges};
  r.batch = {{"packed", RangeSpec(0, 4096)}, {"packed", RangeSpec(4096, 4096)}};
  auto complete = m.Query(r);
  CHECK(complete.extents.size() == 2);
  CHECK(complete.extents[1].offset == complete.extents[0].offset + 4096 + kDataHeader);
  auto sparse = complete, failed = complete, separate = complete;
  m.Read(r, complete);
  CHECK(complete.results[0].data == a && complete.results[1].data == b);

  // Physical adjacency does not imply logical coverage. These two rows
  // share one record with a trailing hole, then a leading hole.
  sparse.extents[0].length = sparse.extents[1].length = 2048;
  sparse.extents[1].offset = sparse.extents[0].offset + 2048;
  sparse.extents[1].target = 2048;
  m.Read(r, sparse);
  CHECK(sparse.results[0].data == a.substr(0, 2048) + std::string(2048, 0));
  CHECK(sparse.results[1].data == std::string(2048, 0) + a.substr(2048));

  auto status = m.reader.Complete(m.info, 0, r, failed, m.dispatcher,
                                  [&](auto id, auto ranges) {
                                    CHECK(ranges.size() == 1 && ranges.front().length == 8192 + kDataHeader);
                                    OK(m.Fetch(id, ranges));
                                    ranges.front().status.code = KYTESTORE_CRC_FAILED;
                                    return Status{};
                                  },
                                  {});
  CHECK(status.code == KYTESTORE_CRC_FAILED && failed.results.empty());

  // Independent physical ranges share a single Blob RPC. Invalidate only
  // the failed range before replaying the entire logical batch.
  ++separate.extents[1].offset;
  unsigned rejected = 0;
  OK(m.reader.Complete(
      m.info, 0, r, separate, m.dispatcher,
      [](auto, auto ranges) {
        CHECK(ranges.size() == 2);
        ranges[0].bytes_read = ranges[0].length;
        ranges[1].status.code = KYTESTORE_CHUNK_DELETED;
        return Status{};
      },
      [&](Reply&) {
        CHECK(rejected == 1);
        return Status{};
      },
      {},
      [&](auto parts) {
        CHECK(parts.size() == 1 && parts.front().row == 1);
        ++rejected;
      }));
  CHECK(rejected == 1);
}

static void Relocation() {
  Mapped m;
  auto& o = m.owner;
  for (auto name : {"live", "garbage"}) o.Call({Op::Create, kRoot, name, 0, std::string(4096, 'x')});
  OpenToken h;
  CHECK(DecodeHandle(o.Call({Op::OpenFile, kRoot, "live"}).data, h));
  Request r{Op::ReadRanges};
  r.direct = r.handle_ranges = true;
  r.batch = {{EncodeHandle(h), RangeSpec(0, 4096)}, {EncodeHandle(h), RangeSpec(4093, 8)}};
  auto old = m.Query(r);
  CHECK(old.extents.size() == 2);
  const auto previous = old.extents.front().blob;
  o.Call({Op::Unlink, kRoot, "garbage"});
  o.Call({Op::Maintain});
  CHECK(o.fs->Counters().data_gc_retired);
  CHECK(m.Query(r).extents.front().blob != previous);
  o.Call({Op::Unlink, kRoot, "live"});
  o.Call({Op::Create, kRoot, "live", 0, "different inode"});
  // Complete the physical sweep before the SDK opens the retired Blob.
  o.disk.objects.erase({1, previous});
  m.Read(r, old, true);
  CHECK(old.results[0].data == std::string(4096, 'x') && old.results[1].data == "xxx");
  // An already open handle can see a retired chunk through a per-range status.
  // Only one owner replay is allowed, including when that replay itself fails.
  for (auto missing : {KYTESTORE_CHUNK_DELETED, KYTESTORE_RANGE_DISCARDED}) {
    auto retired = m.Query(r);
    const auto source = retired.extents.front().blob;
    unsigned replays = 0, invalidated = 0;
    auto result = m.reader.Complete(
        m.info, 0, r, retired, m.dispatcher,
        [missing](auto, auto ranges) {
          ranges.front().status.code = missing;
          return Status{};
        },
        [&](Reply& fresh) {
          CHECK(fresh.results.empty() && fresh.extents.empty());
          CHECK(invalidated == 2);
          ++replays;
          return Error(KYTESTORE_CHUNK_DELETED);
        },
        {},
        [&](auto failed) {
          for (const auto& x : failed) {
            CHECK(x.blob == source);
            ++invalidated;
          }
        });
    CHECK(replays == 1 && result.code == KYTESTORE_CHUNK_DELETED && retired.results.empty());
  }
  auto expired = m.Query(r);
  o.now += kFileLeaseMs;
  OK(m.reader.Complete(
      m.info, 0, r, expired, m.dispatcher, [](auto, auto) { return Error(KYTESTORE_NOT_FOUND); },
      [&](Reply& fresh) {
        fresh = o.Call(r);
        return Status{};
      }));
  CHECK(expired.results[0].status.code == KYTESTORE_CLOSED && expired.results[0].data.empty());
  CHECK(expired.results[1].status.code == KYTESTORE_CLOSED);
}

static void MixedRows() {
  Mapped m;
  auto& o = m.owner;
  o.Call({Op::Create, kRoot, "record", 0, std::string(4096, 'a')});
  o.Call({Op::Create, kRoot, "inline", 0, "abc"});
  o.Call({Op::Create, kRoot, "sparse"});
  o.Call({Op::PWrite, kRoot, "sparse", 3500, std::string(100, 'b')});
  Request r{Op::Read};
  r.batch = {{"inline"}, {"record"}, {"missing"}, {"sparse"}};
  auto map = m.Query(r);
  CHECK(map.extents.size() == 2 && map.extents[0].row == 1 && map.extents[1].row == 3);
  auto bad = map;
  bad.results[1].entry.size = bad.extents[0].size = kMaxFileBytes + 1;
  Reply decoded;
  CHECK(DecodeReply(EncodeReply(bad, KYTESTORE_OK), decoded, kMaxReadRpcItems, false, true).code ==
        KYTESTORE_PROTOCOL_ERROR);
  m.Read(r, map);
  CHECK(map.results[0].data == "abc" && map.results[1].data == std::string(4096, 'a'));
  CHECK(map.results[2].status.code == KYTESTORE_NOT_FOUND);
  CHECK(map.results[3].data == std::string(3500, 0) + std::string(100, 'b'));
}

static void AsyncRanges() {
  using kytestore::BlobCompletion;
  using kytestore::BlobReadRange;
  using sdk::internal::ReadRangesAsync;
  struct Handle {
    kytestore::BlobSdkRuntime runtime = OneWorker();
    bool refused = false;
    Status PReadAsync(uint64_t off, void* buf, size_t length, size_t& got, BlobCompletion& done) {
      CHECK(off == 32 && length == 1);
      if (refused) return Error(KYTESTORE_BUSY);
      *static_cast<char*>(buf) = 'x';
      got = 1;
      done.Done({});
      return {};
    }
    Status MultiPReadAsync(BlobReadRange* ranges, size_t count, BlobCompletion& done) {
      CHECK(count == 2);
      return runtime.Post([ranges, &done](auto code) noexcept {
        CHECK(!code);
        ranges[1].status.code = KYTESTORE_CRC_FAILED;
        done.Done({});
      });
    }
  } handle;
  char out[2]{};
  BlobReadRange rr[] = {{32, out, 1, 0, {}}, {64, out + 1, 1, 0, {}}};
  CHECK(ReadRangesAsync(handle, {}).code == KYTESTORE_INVALID_ARGUMENT);
  OK(ReadRangesAsync(handle, {rr, 1}));
  CHECK(rr[0].bytes_read == 1 && out[0] == 'x');
  OK(ReadRangesAsync(handle, rr));
  CHECK(rr[1].status.code == KYTESTORE_CRC_FAILED);
  handle.refused = true;
  CHECK(ReadRangesAsync(handle, {rr, 1}).code == KYTESTORE_BUSY);
}

static void GatherLimits() {
  Mapped m;
  Request r{Op::ReadRanges};
  m.owner.Call({Op::Create, kRoot, "data", 0, std::string(4096, 'a')});
  // Distinct one-byte ranges cannot be merged. Reverse order forces scattering.
  for (unsigned n = KYTESTORE_BLOB_MAX_READ_RANGES + 1; n; --n) r.batch.emplace_back("data", RangeSpec(n * 2, 1));
  auto map = m.Query(r);
  auto mixed = map;
  std::atomic<unsigned> calls = 0;
  kytestore::BlobSdkEvent both;
  OK(m.reader.Complete(
      m.info, 0, r, map, m.dispatcher,
      [&](auto id, auto ranges) {
        CHECK(ranges.size() ==
              (ranges.front().offset == mixed.extents.front().offset ? 1 : KYTESTORE_BLOB_MAX_READ_RANGES));
        if (++calls == 2) both.Signal();
        OK(both.WaitFor(std::chrono::seconds(3)));
        return m.Fetch(id, ranges);
      },
      {}));
  CHECK(calls == 2);
  for (auto& row : map.results) CHECK(row.data == "a");
  // Mix direct destinations with several overlapping unions. The scatter
  // table is sparse and can grow while the Blob ranges point into it.
  Request pieces{Op::ReadRanges};
  std::string bytes(4096, ' ');
  for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = static_cast<char>(i);
  m.owner.Call({Op::Create, kRoot, "mixed", 0, bytes});
  for (unsigned i = 0; i < 20; ++i) {
    for (auto start : {64u, 1u, 5u, 120u}) pieces.batch.emplace_back("mixed", RangeSpec(i * 160 + start, 8));
  }
  auto unions = m.Query(pieces);
  m.Read(pieces, unions);
  for (unsigned i = 0; i < pieces.batch.size(); ++i) {
    uint64_t offset;
    uint32_t length;
    CHECK(DecodeRangeSpec(pieces.batch[i].data, offset, length));
    CHECK(unions.results[i].data == bytes.substr(offset, length));
  }
  std::atomic<unsigned> attempts = 0;
  auto status = m.reader.Complete(
      m.info, 0, r, mixed, m.dispatcher,
      [&](auto, auto ranges) {
        ++attempts;
        ranges.front().status.code = KYTESTORE_NOT_FOUND;
        if (ranges.size() > 1) {
          ranges[1].status.code = KYTESTORE_IO_TIMEOUT;
          ranges.back().status.code = KYTESTORE_CRC_FAILED;
        }
        return Error(KYTESTORE_NOT_FOUND);
      },
      [&](Reply&) {
        CHECK(false);
        return Status{};
      });
  CHECK(status.code == KYTESTORE_CRC_FAILED && attempts == 2 && mixed.results.empty());
}

static void SplitReplies() {
  Mapped m;
  m.owner.Call({Op::Create, kRoot, "file", 0, std::string(4096, 'f')});
  Job one, two, legacy;
  one.request = {Op::PRead, kRoot, "file", 2, {}, 16};
  two.request = {Op::PRead, kRoot, "file", 4090, {}, 42};
  legacy.request = one.request;
  one.request.locate = two.request.locate = true;
  std::array<Job*, 3> jobs{&one, &two, &legacy};
  CHECK(CompatiblePrefix(jobs) == 2 && GroupPolicy(0).Count({&one, &two, &legacy}) == 2);
  uint32_t edits = 0;
  OK(ApplyGroup(*m.owner.fs, std::span(jobs).first(2), edits));
  for (auto job : {&one, &two}) {
    CHECK(job->reply.extents.size() == 1 && job->reply.extents.front().row == 0);
    m.Read(job->request, job->reply);
  }
  CHECK(one.reply.data == std::string(16, 'f') && two.reply.data == std::string(6, 'f'));
  CHECK(m.owner.Call(legacy.request).data == one.reply.data);
}

// Regression for concurrent large reads exhausting the first three replica
// attempts on a loaded host. Retry the identical physical address, not the name.
static void TransientFailures() {
  Mapped m;
  Request r{Op::PRead, kRoot, "slow", 0, {}, 4096};
  for (auto code : {KYTESTORE_BUSY, KYTESTORE_IO_TIMEOUT, KYTESTORE_DEADLINE_EXCEEDED, KYTESTORE_UNAVAILABLE,
                    KYTESTORE_CRC_FAILED}) {
    for (bool recover : {false, true}) {
      Reply map;
      map.extents = {{0, 4096, 0, 1, kNamespace + 4, kDataHeader, 4096}};
      unsigned calls = 0;
      auto s = m.reader.Complete(
          m.info, 0, r, map, m.dispatcher,
          [&](auto id, auto ranges) {
            auto& item = ranges.front();
            CHECK(id.low == kNamespace + 4 && item.offset == kDataHeader && !item.bytes_read && !item.status.code);
            ++calls;
            std::memset(item.buffer, calls == 3 ? 'z' : 'a', item.length);
            item.bytes_read = item.length;
            if (calls < 3 || !recover) {
              if (calls == 1) return Error(code);
              item.status.code = code;
            }
            return Status{};
          },
          {});
      CHECK(calls == (code == KYTESTORE_CRC_FAILED ? 1 : 3));
      if (recover && calls == 3) {
        OK(s);
        CHECK(map.data == std::string(4096, 'z'));
      } else {
        CHECK(s.code == code && map.data.empty());
      }
    }
  }
}

static void BusyWithCause() {
  Mapped m;
  Request r{Op::PRead, kRoot, "busy", 0, {}, 4096};
  for (auto cause : {KYTESTORE_CONFLICT, KYTESTORE_CRC_FAILED}) {
    Reply map;
    map.extents = {{0, 4096, 0, 1, kNamespace + 4, kDataHeader, 4096}};
    unsigned calls = 0;
    auto s = m.reader.Complete(m.info, 0, r, map, m.dispatcher,
                               [&](auto, auto) {
                                 ++calls;
                                 return Status{KYTESTORE_BUSY, {}, cause};
                               },
                               {});
    CHECK(calls == 1 && map.data.empty());
    CHECK(s.code == (cause == KYTESTORE_CRC_FAILED ? KYTESTORE_CRC_FAILED : KYTESTORE_BUSY));
  }
}

static void FaultsAndValidation() {
  Mapped m;
  Request r{Op::PRead, kRoot, "x", 0, {}, 8192};
  Request bad;
  CHECK(!DecodeRequest(EncodeRequest({Op::Unlink, kRoot, "x"}, true), bad));
  Reply map;
  map.extents = {{0, 8192, 0, 1, kNamespace + 2, kDataHeader, 4096},
                 {0, 8192, 4096, 1, kNamespace + 3, kDataHeader, 4096}};
  auto wire = EncodeReply(map, KYTESTORE_OK);
  Reply decoded;
  CHECK(DecodeReply(wire, decoded).code == KYTESTORE_PROTOCOL_ERROR);
  for (size_t i = 0; i < wire.size(); ++i) {
    Reply candidate;
    CHECK(DecodeReply(wire.substr(0, i), candidate, 0, false, true).code == KYTESTORE_PROTOCOL_ERROR);
  }
  for (int i = 0; i < 5; ++i) {
    auto wrong = map;
    auto& x = wrong.extents[1];
    if (i == 0) x.row++;
    if (i == 1) x.target--;
    if (i == 2) x.length = 0;
    if (i == 3) x.size++;
    if (i == 4) x.target = UINT32_MAX;
    Reply candidate;
    CHECK(DecodeReply(EncodeReply(wrong, KYTESTORE_OK), candidate, 0, false, true).code == KYTESTORE_PROTOCOL_ERROR);
  }
  for (int i = 0; i < 6; ++i) {
    auto wrong = map;
    auto& x = wrong.extents[1];
    if (i == 0) x.offset = UINT64_MAX;
    if (i == 1) x.offset = kDataHeader - 1;
    if (i == 2) x.cluster++;
    if (i == 3) x.blob = m.info.filesystem_id;
    if (i == 4) x.blob = 100;
    auto spec = r;
    if (i == 5) spec.limit--;
    CHECK(m.reader.Complete(m.info, 0, spec, wrong, m.dispatcher, {}, {}).code == KYTESTORE_PROTOCOL_ERROR);
  }

  for (auto code : {KYTESTORE_NOT_FOUND, KYTESTORE_CHUNK_DELETED, KYTESTORE_RANGE_DISCARDED, KYTESTORE_READ_PAST_END,
                    KYTESTORE_CRC_FAILED, KYTESTORE_IO_TIMEOUT}) {
    auto pending = map;
    unsigned retries = 0;
    auto s = m.reader.Complete(
        m.info, 0, r, pending, m.dispatcher,
        [&](auto id, auto ranges) {
          auto& region = ranges[0];
          if (id.low == kNamespace + 2) {
            std::memset(region.buffer, 'A', region.length);
            region.bytes_read = region.length;
            return Status{};
          }
          // A successful short read is also an invalid location.
          return code == KYTESTORE_READ_PAST_END ? Status{} : Error(code);
        },
        [&](Reply& fresh) {
          CHECK(fresh.data.empty() && fresh.extents.empty());
          ++retries;
          fresh.data = "new";
          return Status{};
        });
    if (code == KYTESTORE_CRC_FAILED || code == KYTESTORE_IO_TIMEOUT) {
      CHECK(s.code == code && retries == 0 && pending.data.empty());
    } else {
      OK(s);
      CHECK(retries == 1 && pending.data == "new");
    }
  }
}
}  // namespace neofs::test

int main() {
  neofs::test::CommittedView();
  neofs::test::AdjacentRows();
  neofs::test::Relocation();
  neofs::test::MixedRows();
  neofs::test::AsyncRanges();
  neofs::test::GatherLimits();
  neofs::test::SplitReplies();
  neofs::test::TransientFailures();
  neofs::test::BusyWithCause();
  neofs::test::FaultsAndValidation();
}
