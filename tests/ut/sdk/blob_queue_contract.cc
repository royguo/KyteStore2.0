#include <cassert>

#include "ut/common/blob_assertions.h"

namespace kytestore::tests::blob_queue_contract {
using namespace std::chrono_literals;
using blob_assertions::Completion;
class Gate final : public BlobCompletion {
 public:
  void Done(Status result) noexcept override {
    assert(result.ok());
    entered_.set_value();
    assert(release_.get_future().wait_for(10s) == std::future_status::ready);
  }
  void Wait() { assert(entered_.get_future().wait_for(5s) == std::future_status::ready); }
  void Release() { release_.set_value(); }

 private:
  std::promise<void> entered_, release_;
};
class CloseInCallback final : public BlobCompletion {
 public:
  explicit CloseInCallback(BlobHandle& handle) : handle_(handle) {}
  void Done(Status status) noexcept override {
    assert(status.code == KYTESTORE_INVALID_ARGUMENT);
    assert(handle_.Close().code == KYTESTORE_BUSY);
    assert(handle_.CloseAsync(closed_).ok());
  }
  void Wait() { assert(closed_.Wait().ok()); }

 private:
  BlobHandle& handle_;  // Reader used to submit Close from its failed metadata publication callback.
  Completion closed_;   // Final decision, delivered after Done returns.
};

static void DrainFullReader(Sdk& sdk, BlobId id) {
  BlobHandle reader;
  assert(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader).ok());
  Gate gate;
  size_t zero = 1;
  assert(reader.PReadAsync(0, nullptr, 0, zero, gate).ok());
  gate.Wait();
  std::array<Completion, 255> reads;
  std::array<size_t, 255> sizes{};
  for (size_t i = 0; i < reads.size(); ++i) assert(reader.PReadAsync(0, nullptr, 0, sizes[i], reads[i]).ok());
  Completion closed, rejected;
  uint64_t end = 43;
  assert(reader.SyncBlobMetaAsync(end, rejected).code == KYTESTORE_BUSY && !end);
  assert(reader.CloseAsync(closed).ok());
  assert(reader.CloseAsync(rejected).code == KYTESTORE_BUSY);
  assert(reader.PReadAsync(0, nullptr, 0, zero, rejected).code == KYTESTORE_CLOSED);
  // The terminal operation must own the slot after the wrapper goes away.
  reader = {};
  gate.Release();
  assert(closed.Wait().ok());
  for (auto& read : reads) assert(read.Wait().ok());
}

static void TimeoutBehindCallback(std::string_view address, BlobId id) {
  Sdk sdk;
  SdkOptions options{address};
  options.request_timeout_ms = 500;
  assert(sdk.Initialize(options).ok());
  BlobHandle reader;
  assert(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader).ok());
  Gate gate;
  size_t zero = 1;
  assert(reader.PReadAsync(0, nullptr, 0, zero, gate).ok());
  gate.Wait();
  Completion publish, close, retry;
  uint64_t end = 73;
  assert(reader.SyncBlobMetaAsync(end, publish).ok());
  assert(reader.CloseAsync(close).ok());
  // The waiting Close starts last. Its timeout proves that both earlier deadlines elapsed without sleeping
  // or holding a queue lock in the test. Neither queued operation may race the blocked callback.
  assert(reader.Close().code == KYTESTORE_DEADLINE_EXCEEDED);
  gate.Release();
  assert(publish.Wait().code == KYTESTORE_DEADLINE_EXCEEDED && !end);
  assert(close.Wait().code == KYTESTORE_DEADLINE_EXCEEDED);
  assert(reader.PRead(0, nullptr, 0, zero).code == KYTESTORE_CLOSED);
  assert(reader.CloseAsync(retry).ok() && retry.Wait().ok());
}

static uint64_t Batched(Sdk& sdk, std::string op) {
  std::string metrics;
  assert(sdk.GetMetricsText(metrics).ok());
  const auto key = "kytestore_sdk_blob_batched_requests_total{operation=\"" + op + "\"} ";
  auto i = metrics.find(key);
  assert(i != metrics.npos);
  return std::stoull(metrics.substr(i + key.size()));
}
void Run(Sdk& sdk, std::string_view address) {
  const auto base_write = Batched(sdk, "append"), base_read = Batched(sdk, "pread");
  BlobId id{};
  assert(sdk.CreateBlob({128, ReplicaType::Replica, "batch-boundaries", {}, 2}, id).ok());
  BlobHandle writer;
  assert(sdk.OpenBlob(id, BlobOpenMode::Append, writer).ok());
  BlobAppendResult marker{}, expired{}, dependent{};
  Gate block;
  assert(writer.AppendAsync({}, marker, block).ok());
  block.Wait();
  Completion timeout, cancel;
  assert(writer.AppendAsync("x", expired, timeout, 2).ok());
  assert(writer.AppendAsync("y", dependent, cancel, 3000).ok());
  // Keep the owner occupied until the first queued deadline has expired.
  std::this_thread::sleep_for(12ms);
  block.Release();
  assert(timeout.Wait().code == KYTESTORE_DEADLINE_EXCEEDED);
  auto downstream = cancel.Wait();
  assert(downstream.code == KYTESTORE_CANCELLED && downstream.cause_code == KYTESTORE_DEADLINE_EXCEEDED);
  assert(expired.offset == UINT64_MAX && dependent.offset == UINT64_MAX);
  BlobAppendResult first{};
  assert(writer.Append(":", first).ok() && first.offset == 0);
  constexpr std::string_view data = "01234567";
  std::array<Completion, data.size()> writes;
  std::array<BlobAppendResult, data.size()> ranges{};
  Gate write_gate;
  assert(writer.AppendAsync({}, marker, write_gate).ok());
  write_gate.Wait();
  Completion published, closed, late;
  uint64_t end = 99, denied = 11;
  for (size_t i = 0; i < data.size(); ++i) {
    // Separate the queued writes into two batches. The first publication must not include the second half.
    if (i == data.size() / 2) assert(writer.SyncBlobMetaAsync(end, published).ok());
    assert(writer.AppendAsync(data.substr(i, 1), ranges[i], writes[i]).ok());
  }
  assert(writer.CloseAsync(closed).ok());
  BlobAppendResult after{};
  assert(writer.AppendAsync("late", after, late).code == KYTESTORE_CLOSED && after.offset == UINT64_MAX);
  assert(writer.SyncBlobMetaAsync(denied, late).code == KYTESTORE_CLOSED && !denied);
  assert(!end);
  write_gate.Release();
  assert(closed.Wait().ok());
  assert(published.Wait().ok() && end == 1 + data.size() / 2);
  BlobStat stat{};
  assert(sdk.StatBlob(id, stat).ok() && stat.used_size_bytes == 1 + data.size());
  for (size_t i = 0; i < data.size(); ++i) {
    assert(writes[i].Wait().ok() && ranges[i].offset == i + 1 && ranges[i].length == 1);
  }
  assert(writer.Close().ok() && Batched(sdk, "append") >= base_write + data.size());
  BlobHandle reader;
  assert(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader).ok());
  Gate read_gate;
  size_t zero = 99;
  assert(reader.PReadAsync(0, nullptr, 0, zero, read_gate).ok());
  read_gate.Wait();
  std::array<Completion, data.size()> reads;
  std::array<char, data.size() + 1> bytes{};
  std::array<size_t, data.size()> got{};
  Completion rejected;
  size_t bad_count = 87;
  bytes.back() = '#';
  for (size_t i = 0; i < data.size(); ++i) assert(reader.PReadAsync(i + 1, &bytes[i], 1, got[i], reads[i]).ok());
  assert(reader.PReadAsync(99, &bytes.back(), 1, bad_count, rejected).ok());
  read_gate.Release();
  for (size_t i = 0; i < data.size(); ++i) assert(reads[i].Wait().ok() && got[i] == 1 && bytes[i] == data[i]);
  assert(!zero && rejected.Wait().code == KYTESTORE_OUT_OF_RANGE && !bad_count && bytes.back() == '#');
  assert(Batched(sdk, "pread") >= base_read + data.size());
  CloseInCallback close(reader);
  assert(reader.SyncBlobMetaAsync(end, close).ok());
  close.Wait();
  assert(!end && reader.Close().ok());
  DrainFullReader(sdk, id);
  TimeoutBehindCallback(address, id);
  assert(sdk.DeleteBlob(id).ok());
}
}  // namespace kytestore::tests::blob_queue_contract
