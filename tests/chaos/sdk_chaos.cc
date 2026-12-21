#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <numeric>

#include "../ut/common/blob_disk_contract.h"
#include "../ut/common/blob_namespace_contract.h"
#include "blob_chaos.h"

namespace kytestore::chaos {
using tests::blob_peer::DiskContract;
using tests::blob_peer::Fault;
// Bind each replay label to the actual injection. UT-only faults can be added in any enum position.
struct FaultSite {
  const char* name;  // Stable spelling in the replay log and coverage report.
  Fault fault;       // Scenario selected by the scripted peers.
};
constexpr std::array kSites{
    FaultSite{"drop_discovery", Fault::Discovery},
    FaultSite{"drop_create_ack", Fault::CreateReply},
    FaultSite{"drop_read_map", Fault::MapReply},
    FaultSite{"bad_replica_crc", Fault::ReadCrc},
    FaultSite{"all_replica_crc", Fault::AllReadCrc},
    FaultSite{"handle_budget", Fault::HandleBudget},
    FaultSite{"drop_append_ack", Fault::AppendReply},
    FaultSite{"crc_and_busy", Fault::CrcAndBusy},
    FaultSite{"slow_disk_isolation", Fault::SlowDisk},
    FaultSite{"pending_removal", Fault::PendingRemoval},
    FaultSite{"invalid_name_page", Fault::NamePage},
    FaultSite{"drop_sync_ack", Fault::SyncReply},
    FaultSite{"drop_async_close_ack", Fault::CloseReply},
    FaultSite{"multipread_range_crc", Fault::MultiReadCrc},
    FaultSite{"multipread_new_map", Fault::MultiReadNewMap},
    FaultSite{"late_write_receipt", Fault::LateWriteReceipt},
    FaultSite{"partial_write_receipt", Fault::PartialWriteReceipt},
    FaultSite{"definite_write_rejection", Fault::RejectedWrite},
    FaultSite{"single_disk_retry_storm", Fault::DiskRetryStorm},
    FaultSite{"corrupt_write_receipt", Fault::CorruptWriteReceipt},
    FaultSite{"partial_write_rejection", Fault::MixedWriteRejection},
    FaultSite{"drop_resize_ack", Fault::ResizeReplyLost},
    FaultSite{"multipread_replica_failover", Fault::SparseTwoStalls},
};

class Peers final : public DiskContract {
 public:
  Peers(Fault fault, uint64_t seed) : DiskContract(fault, Payload(seed, 8192)) {}

  void Trial(uint64_t seed) {
    Sdk sdk;
    auto addr = "127.0.0.1:" + std::to_string(coordinator_.port());
    if (fault_ == Fault::SlowDisk) {
      SlowDiskTrial(addr, 4, 2);
      SlowDiskTrial(addr, 2);
      SlowDiskTrial(addr, 1);
      return;
    }
    SdkOptions options{addr, 700, 150, 100};
    if (fault_ == Fault::HandleBudget) {
      options.max_memory_bytes = 256U << 10;
    } else {
      options.cpu_budget = 1 + seed % 4;  // Replay inline control, single-loop and concurrent schedules.
    }
    if (fault_ == Fault::MultiReadCrc) {
      // A corrupt merged run requires a reconnect and individual retries. Keep the
      // 150 ms slow-source fault out of this integrity and range-isolation trial.
      options.read_source_timeout_ms = 1000;
      options.read_timeout_ms = 3000;
    }
    if (fault_ == Fault::PendingRemoval) options.request_timeout_ms = 250;
    if (fault_ == Fault::DiskRetryStorm) options.read_source_cooldown_ms = kStormCooldownMs;
    Check(sdk.Initialize(options), "initialize");
    BlobId id{};
    auto status = sdk.CreateBlob({65536, ReplicaType::Replica, "seeded", {}, 2}, id);
    if (fault_ == Fault::Discovery || fault_ == Fault::CreateReply) {
      if (fault_ == Fault::CreateReply) {
        Require(status.ok() && id.high == kId.high && id.low == kId.low && ReceiptQueries() && CreateAttempts() == 1,
                "lost Create acknowledgement was not resolved from the receipt");
      } else {
        Require(
            (status.code == KYTESTORE_UNAVAILABLE || status.code == KYTESTORE_DEADLINE_EXCEEDED) && !id.high && !id.low,
            "discovery outage exposed a created ID");
      }
      enabled_ = false;
      // A fresh caller can distinguish a discovery failure from a lost creation receipt.
      Sdk fresh;
      Check(fresh.Initialize({addr}), "fresh SDK");
      if (fault_ == Fault::Discovery)
        Check(fresh.CreateBlob({65536, ReplicaType::Replica, "seeded", {}, 2}, id), "create after recovery");
      Check(fresh.LookupBlobId("seeded", id), "lookup after acknowledgement loss");
      Require(id.high == kId.high && id.low == kId.low && !operation_changed_, "create replay changed identity");
    } else {
      Check(status, "create");
      Require(id.high == kId.high && id.low == kId.low, "wrong blob ID");
      if (fault_ == Fault::AppendReply)
        WriteWithoutReceipt(sdk, id);
      else if (fault_ == Fault::DiskRetryStorm)
        DiskRetryStorm(sdk);
      else if (fault_ == Fault::LateWriteReceipt || fault_ == Fault::PartialWriteReceipt ||
               fault_ == Fault::RejectedWrite || fault_ == Fault::CorruptWriteReceipt ||
               fault_ == Fault::MixedWriteRejection)
        WriteReceiptTrial(sdk, id);
      else if (fault_ == Fault::SyncReply) {
        BlobHandle writer;
        Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open barrier writer");
        uint64_t end = 17;
        Completion first, replay;
        Check(writer.SyncBlobMetaAsync(end, first), "submit publication");
        Require(first.Wait().code == KYTESTORE_OUTCOME_UNKNOWN && !end, "missing MS receipt published a barrier");
        enabled_ = false;
        Check(writer.SyncBlobMetaAsync(end, replay), "resubmit publication");
        Check(replay.Wait(), "replay barrier");
        Require(!end && !operation_changed_, "Sync replay changed the publication");
        BlobAppendResult appended{};
        Check(writer.Append(data_, appended), "append on published writer");
        Completion closed;
        Check(writer.CloseAsync(closed), "submit Close with silent Seal targets");
        Check(closed.Wait(), "finish Close with silent Seal targets");
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (notified_ != 3 && std::chrono::steady_clock::now() < until) std::this_thread::yield();
        Require(notified_ == 3 && !operation_changed_, "SDK did not send the committed decision once to both disks");
      } else if (fault_ == Fault::CloseReply) {
        BlobHandle writer;
        Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open writer for close replay");
        BlobAppendResult range{};
        Completion append, publish, close, late, retry;
        uint64_t end = UINT64_MAX;
        Check(writer.AppendAsync(data_, range, append), "queue payload");
        Check(writer.SyncBlobMetaAsync(end, publish), "queue metadata");
        Check(writer.CloseAsync(close), "queue final publication");
        Require(close.Wait().code == KYTESTORE_OUTCOME_UNKNOWN && hits_ > disks_.size(),
                "missing close decision reported success");
        Check(append.Wait(), "append before close");
        Check(publish.Wait(), "publish before close");
        Require(end == data_.size() && !range.offset && range.length == end, "wrong prefix before close");
        Require(writer.AppendAsync("late", range, late).code == KYTESTORE_CLOSED, "uncertain close accepted data");
        enabled_ = false;
        Check(writer.CloseAsync(retry), "retry close after recovery");
        Check(retry.Wait(), "resolve close after recovery");
        Check(writer.Close(), "repeat confirmed close");
        Require(!operation_changed_ && append_calls_[0] == 1 && append_calls_[1] == 1,
                "close replay changed identity, evidence or payload");
      } else if (fault_ == Fault::ResizeReplyLost) {
        BlobHandle writer;
        Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open resize writer");
        BlobAppendResult result{};
        Check(writer.Append(data_, result), "append before resize");
        Require(sdk.TruncateBlob(id, 5).code == KYTESTORE_OUTCOME_UNKNOWN, "lost cut reply reported certainty");
        Require(!writer.Append("stale", result).ok() && !result.length, "ambiguous cut accepted a write");
        Require(sdk.TruncateBlob(id, 4).code == KYTESTORE_BUSY, "different cut superseded an ambiguous one");
        Require(writer.Close().code == KYTESTORE_OUTCOME_UNKNOWN, "Close acknowledged a missing resize decision");
        enabled_ = false;
        Check(writer.Close(), "resolve original resize on Close");
        Require(!operation_changed_, "receipt replay changed identity, extent or arguments");
      } else if (fault_ == Fault::PendingRemoval) {
        tests::blob_peer::PendingNamespaceDecisions(sdk, *this, id);
      } else if (fault_ == Fault::NamePage) {
        tests::blob_peer::ExclusiveNameCursor(sdk, id);
      } else
        ReaderTrial(sdk, id, addr, seed);
    }
    Require(hits_ > 0, "selected fault did not fire");
  }

 private:
  void WriteWithoutReceipt(Sdk& sdk, BlobId id) {
    BlobHandle writer;
    Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open writer");
    BlobAppendResult out{};
    Completion done;
    Check(writer.AppendAsync(data_, out, done), "queue Append with a lost receipt");
    Require(done.Wait().code == KYTESTORE_OUTCOME_UNKNOWN && !out.length, "lost Append ACK reported a definite range");
    constexpr unsigned retries = 256;
    for (unsigned i = 0; i < retries; ++i)
      Require(writer.Append("next", out).code == KYTESTORE_OUTCOME_UNKNOWN && out.offset == UINT64_MAX,
              "uncertain writer accepted another append");
    std::cerr << "retry_experiment attempts=" << retries << " ms_stat=" << map_reads_
              << " disk_appends=" << append_calls_[0] + append_calls_[1] << '\n';
    Require(map_reads_ == 1, "retries on a terminal writer repeatedly refreshed MS");
    uint64_t end = 21;
    Completion publish;
    Check(writer.SyncBlobMetaAsync(end, publish), "submit after an unresolved Append");
    Require(publish.Wait().code == KYTESTORE_OUTCOME_UNKNOWN && !end, "publication certified an unresolved Append");
    for (const auto& count : append_calls_) Require(count.load() == 1, "missing or replayed unit Append");
    Require(hits_ == disks_.size(), "a disk observed unexpected append bytes, offset or UID");

    BlobHandle second;
    Check(sdk.OpenBlob({id.high, id.low + 1}, BlobOpenMode::Append, second), "open a second writer");
    reject_stat_ = true;
    for (unsigned i = 0; i <= retries; ++i)
      Require(second.Append(data_, out).code == KYTESTORE_OUTCOME_UNKNOWN && out.offset == UINT64_MAX,
              "a failed MS refresh hid an unresolved data write");
    Require(map_reads_ == 2, "failed MS refresh was replayed on every application retry");
    reject_stat_ = false;
    std::this_thread::sleep_for(std::chrono::milliseconds(1020));
    for (unsigned i = 0; i < 2; ++i)
      Require(second.Append(data_, out).code == KYTESTORE_OUTCOME_UNKNOWN, "control recovery unfenced a writer");
    Require(map_reads_ == 3 && append_calls_[0] == 2 && append_calls_[1] == 2,
            "control recovery did not refresh once or replayed a payload");
  }

  void WriteReceiptTrial(Sdk& sdk, BlobId id) {
    BlobHandle writer;
    Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open writer for receipt decision");
    BlobAppendResult first{}, second{};
    if (fault_ == Fault::RejectedWrite) {
      for (unsigned i = 0; i < 4; ++i) {
        auto rejected = writer.Append(data_, first, 150);
        Require(rejected.code == KYTESTORE_BUSY && first.offset == UINT64_MAX && map_reads_ == 1 && !check_hints_,
                "explicit overload poisoned the writer or repeatedly refreshed MS");
      }
      enabled_ = false;
      Check(writer.Append(data_, second, 150), "explicit application retry");
      Require(second.offset == 0 && second.length == data_.size(), "retry changed offset");
      for (auto& count : append_calls_) Require(count == 5, "unexpected internal retry");
      return;
    }
    Completion a, b;
    Check(writer.AppendAsync(data_, first, a, 150), "submit timed Append");
    if (fault_ == Fault::PartialWriteReceipt)
      Check(writer.AppendAsync("dependent", second, b, 500), "queue dependent Append");
    auto status = a.Wait();
    if (fault_ == Fault::LateWriteReceipt) {
      Require(status.ok() && first.offset == 0 && first.length == data_.size(), "lost a verified late receipt");
    } else if (fault_ == Fault::PartialWriteReceipt) {
      Require(status.code == KYTESTORE_OUTCOME_UNKNOWN && first.offset == UINT64_MAX,
              "a partial set of valid receipts cannot authorize success");
      auto cancelled = b.Wait();
      Require(cancelled.code == KYTESTORE_CANCELLED && cancelled.cause_code == KYTESTORE_OUTCOME_UNKNOWN &&
                  second.offset == UINT64_MAX,
              "dependent append transmitted after a partial write");
      // A FIFO barrier observes completion of the asynchronous read-only refresh.
      uint64_t end = 0;
      Require(writer.SyncBlobMeta(end).code == KYTESTORE_OUTCOME_UNKNOWN && map_reads_ == 1,
              "unresolved writer not refreshed");
    } else {
      const auto cause = fault_ == Fault::CorruptWriteReceipt ? KYTESTORE_CRC_FAILED : KYTESTORE_BUSY;
      Require(status.code == KYTESTORE_OUTCOME_UNKNOWN && status.cause_code == cause && first.offset == UINT64_MAX,
              "lost integrity or mixed results produced a definite outcome");
      auto retry = writer.Append(data_, second);
      Require(retry.code == status.code && retry.cause_code == cause && second.offset == UINT64_MAX &&
                  map_reads_ == 1 && !check_hints_,
              "caller retry lost the cause or reported a disk outage");
    }
    for (auto& count : append_calls_) Require(count == 1, "issued an extra unit write");
  }

  void ReaderTrial(Sdk& sdk, BlobId id, const std::string& addr, uint64_t seed) {
    BlobHandle h;
    auto status = sdk.OpenBlob(id, BlobOpenMode::ReadOnly, h);
    if (fault_ == Fault::MapReply) {
      Require(!status.ok(), "incomplete map published a handle");
      enabled_ = false;
      Sdk fresh;
      Check(fresh.Initialize({addr}), "reopen SDK");
      Check(fresh.OpenBlob(id, BlobOpenMode::ReadOnly, h), "reopen after map loss");
    } else {
      Check(status, "open reader");
    }
    if (fault_ == Fault::SparseTwoStalls) {
      // The first two distinct replicas reject the entire RPC. Keep each batch intact through both switches.
      const auto before = ReadMapRequests();
      std::mt19937_64 random(seed);
      const size_t count = 2 + random() % 63;
      std::array<std::array<char, 32>, 64> buffers{};
      std::array<BlobReadRange, 64> ranges{};
      for (size_t i = 0; i < count; ++i) ranges[i] = {i * 128 + random() % 64, buffers[i].data(), 1 + random() % 32};
      std::shuffle(ranges.begin(), ranges.begin() + count, random);
      Completion done;
      Check(h.MultiPReadAsync(ranges.data(), count, done), "submit sparse failover");
      Check(done.Wait(), "recover from two unavailable copies");
      Require(SparseReads() == 3 && DiskReads() == 3 && SparseRanges() == 3 * count && ReadSlots() == 7 &&
                  ReadMapRequests() == before,
              "sparse failover revisited a source, split the frame or refreshed metadata");
      for (const auto& r : std::span(ranges).first(count))
        Require(!r.status.code && r.bytes_read == r.length &&
                    std::string_view(static_cast<char*>(r.buffer), r.length) ==
                        std::string_view(data_).substr(r.offset, r.length),
                "failover published a wrong read range");
    } else if (fault_ == Fault::HandleBudget) {
      const auto before = map_reads_.load();
      char byte{};
      size_t got = 1;
      Require(h.PRead(0, &byte, 1, got).code == KYTESTORE_OUT_OF_MEMORY && !got && map_reads_ == before,
              "local connection admission refreshed metadata");
      char second{};
      BlobReadRange ranges[] = {{7, &byte, 1}, {8, &second, 1}};
      auto sparse = h.MultiPRead(ranges, std::size(ranges));
      Require(sparse.code == KYTESTORE_OUT_OF_MEMORY && map_reads_ == before,
              "batch memory admission refreshed metadata");
      for (const auto& r : ranges)
        Require(r.status.code == KYTESTORE_OUT_OF_MEMORY && !r.bytes_read, "batch memory rejection exposed bytes");
      std::vector<BlobHandle> readers;
      for (size_t i = 0; i < 256; ++i) {
        BlobHandle next;
        auto opened = sdk.OpenBlob(id, BlobOpenMode::ReadOnly, next);
        if (!opened.ok()) {
          Require(opened.code == KYTESTORE_OUT_OF_MEMORY && !readers.empty(), "unexpected handle admission failure");
          ++hits_;
          break;
        }
        readers.push_back(std::move(next));
      }
      Require(hits_ != 0, "handle budget did not reject a new handle");
      readers.clear();
      BlobHandle recovered;
      Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, recovered), "released handle budget");
    } else {
      size_t at = seed % 2048, length = 1 + seed % 4096;
      auto expected = std::string_view(data_).substr(at, length);
      const auto before = map_reads_.load();
      if (fault_ == Fault::MultiReadCrc || fault_ == Fault::MultiReadNewMap) {
        const uint64_t first = fault_ == Fault::MultiReadNewMap ? KYTESTORE_BLOB_MAX_CAPACITY_BYTES : 0;
        if (first) ReadExactly(h, first + 9, std::string_view(data_).substr(9, 16), false);
        // Include a disjoint interval alongside the corrupt or stale run so this exercises the
        // MultiReadChunk reply and the original contiguous range localization in the same trial.
        std::array<std::array<char, 16>, 4> buffers{};
        BlobReadRange ranges[] = {{first + 4112, buffers[0].data(), 16},
                                  {first + 4096, buffers[1].data(), 16},
                                  {first + (fault_ == Fault::MultiReadCrc ? 4080U : 9U), buffers[2].data(), 16},
                                  {first + 2017, buffers[3].data(), 16}};
        Completion done;
        Check(h.MultiPReadAsync(ranges, std::size(ranges), done), "submit multi-range read");
        const auto result = done.Wait();
        Require(SparseReads() > 0, "disjoint reads never reached MultiReadChunk");
        Require(map_reads_ == before + 1, "batch did not share one metadata refresh");
        if (fault_ == Fault::MultiReadCrc) {
          Require(result.code == KYTESTORE_CRC_FAILED && ranges[1].status.code == result.code &&
                      !ranges[1].bytes_read && merged_crc_ == 1,
                  std::string("merged CRC failure was not localized to its bad range, batch=") +
                      kytestore_status_label(result.code) + " range=" + kytestore_status_label(ranges[1].status.code) +
                      " bytes=" + std::to_string(ranges[1].bytes_read) +
                      " merged=" + std::to_string(merged_crc_.load()));
        } else {
          Check(result, "replacement read map");
        }
        for (size_t i = 0; i < std::size(ranges); ++i) {
          if (fault_ == Fault::MultiReadCrc && i == 1) continue;
          auto expected = data_.substr(ranges[i].offset - first, ranges[i].length);
          if (fault_ == Fault::MultiReadNewMap)
            for (auto& byte : expected) byte ^= 0x55;
          Require(!ranges[i].status.code && ranges[i].bytes_read == expected.size() &&
                      std::string_view(buffers[i].data(), buffers[i].size()) == expected,
                  "healthy range returned unverified bytes or bytes from the previous map");
        }
        if (fault_ == Fault::MultiReadCrc) {
          BlobReadRange mixed[] = {{data_.size() + 1, nullptr, 0}, {4096, buffers[0].data(), 1}};
          for (const auto first : {KYTESTORE_OUT_OF_RANGE, KYTESTORE_CRC_FAILED}) {
            const auto s = h.MultiPRead(mixed, std::size(mixed));
            Require(s.code == first && mixed[0].status.code == first && mixed[1].status.code != first &&
                        !mixed[0].bytes_read && !mixed[1].bytes_read,
                    "batch error ordering changed between EOF validation and physical completion");
            std::swap(mixed[0], mixed[1]);
          }
          Require(map_reads_ == before + 3, "combined EOF and source faults spent multiple refreshes per batch");
        }
      } else if (fault_ == Fault::AllReadCrc) {
        Completion done;
        std::string out(length, '?');
        size_t got = 123;
        Check(h.PReadAsync(at, out.data(), length, got, done), "submit failed-source read");
        auto s = done.Wait();
        Require(s.code == KYTESTORE_CRC_FAILED && got == 0 && map_reads_ == before + 1,
                "exhausted sources lost the CRC error or the single refresh bound");
        publish_last_byte_ = true;
        s = h.PRead(data_.size() - 1, out.data(), 1, got);
        Require(s.code == KYTESTORE_CRC_FAILED && !got && map_reads_ == before + 2,
                "EOF discovery and exhausted sources each spent a refresh on the same PRead");
        enabled_ = false;
        // A fresh SDK has no negative source cache.
        Sdk fresh;
        Check(fresh.Initialize({addr}), "new read SDK");
        BlobHandle clean;
        Check(fresh.OpenBlob(id, BlobOpenMode::ReadOnly, clean), "reopen healthy source");
        ReadExactly(clean, at, expected, false);
        // The catalog publishes this byte. A physical short read must identify its unit, even if a sibling serves it.
        short_end_ = at + 1;
        short_disk_ = -1;
        ReadExactly(clean, at, expected.substr(0, 1), false);
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!check_hints_ && std::chrono::steady_clock::now() < until) std::this_thread::yield();
        Require(check_hints_ == 1 && !operation_changed_, "short published unit was not reported with its identity");
        ReadExactly(clean, at, expected.substr(0, 1), false);
        Require(clean.PRead(data_.size() + 1, out.data(), 1, got).code == KYTESTORE_OUT_OF_RANGE && !got &&
                    check_hints_ == 1,
                "caller overflow or a cooled source produced another inspection");
        short_all_ = true;
        auto exhausted = clean.PRead(at, out.data(), 1, got);
        const bool short_source =
            exhausted.code == KYTESTORE_READ_PAST_END ||
            (exhausted.code == KYTESTORE_UNAVAILABLE && exhausted.cause_code == KYTESTORE_READ_PAST_END);
        Require(short_source && !got, "missing published byte: " + std::string(kytestore_status_label(exhausted.code)) +
                                          " cause=" + kytestore_status_label(exhausted.cause_code) +
                                          " bytes=" + std::to_string(got));
        const auto until_all = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (short_reports_ != 3 && std::chrono::steady_clock::now() < until_all) std::this_thread::yield();
        Require(short_reports_ == 3 && !operation_changed_, "missing replica did not get its own inspection");
      } else if (fault_ == Fault::CrcAndBusy) {
        std::string out(length, '?');
        size_t got = 123;
        auto s = h.PRead(at, out.data(), length, got);
        Require(s.code == KYTESTORE_UNAVAILABLE && s.cause_code == KYTESTORE_BUSY && !got && hits_ >= 2 &&
                    map_reads_ == before,
                "mixed CRC and admission failures must remain retryable without a map lookup");
      } else {
        ReadExactly(h, at, expected, true);
        ReadExactly(h, at + 1, expected.substr(1), false);
        Require(map_reads_ == before, "readable cached route triggered a map lookup");
      }
    }
    Check(h.Close(), "close");
  }
};

int Run(uint64_t seed, unsigned trials) {
  std::mt19937_64 random(seed);
  std::array<unsigned, kSites.size()> order{}, hits{};
  std::iota(order.begin(), order.end(), 0);
  for (unsigned i = 0; i < trials; ++i) {
    if (i % order.size() == 0) std::shuffle(order.begin(), order.end(), random);
    auto index = order[i % order.size()];
    auto trial_seed = random();
    std::cerr << "trial=" << i << " seed=" << trial_seed << " fault=" << kSites[index].name << '\n';
    Peers peers(kSites[index].fault, trial_seed);
    peers.Trial(trial_seed);
    hits[index] += peers.Hits();
  }
  std::cout << "{\"trials\":" << trials << ",\"sites\":{";
  for (size_t i = 0; i < hits.size(); ++i)
    std::cout << (i ? "," : "") << '"' << kSites[i].name << "\":{\"hits\":" << hits[i] << '}';
  std::cout << "}}\n";
  return 0;
}
}  // namespace kytestore::chaos

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  try {
    return kytestore::chaos::Run(std::stoull(argv[1]), std::stoul(argv[2]));
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
