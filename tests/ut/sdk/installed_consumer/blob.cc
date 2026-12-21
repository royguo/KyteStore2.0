#include <kytestore/cpp/sdk.h>

#include <cassert>

#if __has_include(<kytestore/chunk_sdk.h>) || __has_include(<kytestore/c/client.h>)
#error "The Blob SDK target exposes internal Chunk Client headers"
#endif
#if __has_include(<sdk/core/blob_handle.h>) || __has_include(<metaserver/service.h>)
#error "The Blob SDK target exposes private implementation headers"
#endif

struct Completion final : kytestore::BlobCompletion {
  void Done(kytestore::Status) noexcept override { ++calls; }
  unsigned calls = 0;  // Number of callback invocations observed.
};

int main() {
  kytestore::SdkOptions options;
  assert(options.transport_protocol == kytestore::TransportProtocol::kTCP);
  options.transport_protocol = kytestore::TransportProtocol::kRDMA;
  options.coordinator_endpoints = "127.0.0.1:1";
  kytestore::Sdk sdk;
  kytestore::BlobId id{};
  std::string text;
  assert(kytestore::FormatBlobId({1, 42}, text).ok());
  assert(kytestore::ParseBlobId(text, id).ok() && id.low == 42);
  kytestore::BlobSdkRuntime::Plan preview{};
  assert(kytestore::Sdk::PlanRuntime(options, preview).ok());
  assert(sdk.Initialize(options).ok());
  kytestore::BlobSdkRuntime runtime;
  assert(sdk.GetRuntime(runtime).ok());
  kytestore::BlobSdkRuntime::Stats snapshot{};
  assert(runtime.GetStats(snapshot).ok() && snapshot.plan.io_threads == preview.io_threads);
  assert(runtime.Post([](auto) noexcept { assert(false); }, preview.io_threads).code == KYTESTORE_INVALID_ARGUMENT);
  assert(runtime.PostAfter(std::chrono::seconds(-1), {}, [](auto) noexcept { assert(false); }).code ==
         KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.CreateBlob({4096, kytestore::ReplicaType::Replica, "logs/current"}, id).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.LookupBlobId("logs/current", id).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.RenameBlob({1, 2}, "logs/current", "logs/old").code == KYTESTORE_UNAVAILABLE);
  assert(sdk.RenameBlob({1, 2}, "logs/current", "MANIFEST", kytestore::RenameMode::ReplaceExisting).code ==
         KYTESTORE_UNAVAILABLE);
  assert(sdk.TruncateBlob({1, 2}, 17).code == KYTESTORE_UNAVAILABLE);
  uint64_t offset = 150;
  assert(sdk.FTruncateBlob({1, 2}, offset, offset).code == KYTESTORE_UNAVAILABLE && !offset);
  assert(sdk.HardLinkBlob({1, 2}, "other").code == KYTESTORE_UNAVAILABLE);
  kytestore::BlobNamePage page;
  assert(sdk.ListBlobNames({1, 2}, {}, 1, page).code == KYTESTORE_UNAVAILABLE);
  assert(sdk.UnlinkBlob({1, 2}, "other").code == KYTESTORE_UNAVAILABLE);
  kytestore::BlobHandle handle;
  assert(handle.SyncBlobMeta(offset).code == KYTESTORE_CLOSED && !offset);
  kytestore::BlobAppendResult result{};
  Completion done;
  char buffer{};
  std::size_t received = 1;
  assert(handle.Append("data", result).code == KYTESTORE_CLOSED);
  assert(handle.AppendAsync("data", result, done, 55).code == KYTESTORE_CLOSED);
  assert(handle.PReadAsync(0, &buffer, 1, received, done, 67).code == KYTESTORE_CLOSED);
  kytestore::BlobReadRange ranges[] = {{0, &buffer, 1, 0, {}}};
  assert(handle.MultiPRead(ranges, 1).code == KYTESTORE_CLOSED);
  assert(handle.MultiPReadAsync(ranges, 1, done, 79).code == KYTESTORE_CLOSED);
  offset = 93;
  assert(handle.SyncBlobMetaAsync(offset, done).code == KYTESTORE_CLOSED && !offset);
  assert(done.calls == 0 && received == 0 && handle.Close().ok());
  assert(handle.CloseAsync(done).ok() && done.calls == 1);
}
