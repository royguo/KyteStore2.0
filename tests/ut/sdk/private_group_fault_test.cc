#include <cassert>

#include "ut/common/blob_peer_fixture.h"

namespace kytestore::tests::private_group_fault {
using namespace kyte::meta;
using blob_peer::BlobPeers;
using Op = kyte::protocol::MetaIoWire::Op;
constexpr size_t kGroupSize = 5;
static ChunkKey Key(uint64_t ordinal) { return {ordinal, ordinal - 1, 1}; }

static void Exercise(bool stale) {
  const std::string data = "abcdeFGHIJklmno";
  std::atomic<unsigned> refills{0}, publications{0}, confirmations{0}, closes{0};
  std::atomic<bool> stale_grant{stale};
  OperationId refill_id{};
  BlobPeers::PrivateGroups script{
      kGroupSize, [&](const BlobPeers& peers, const BlobPeers::Header& h, RowReader& input, RowWriter& output) {
        const auto blob = BlobPeers::kId;
        auto candidate = [&](uint64_t ordinal) {
          auto plan = peers.WritePlan(blob, Key(ordinal), false);
          if (stale_grant && ordinal == 1) plan.writer_epoch = 2;
          return PreparedChunkGroup{std::move(plan), ordinal > 1 ? std::optional{Key(ordinal - 1)} : std::nullopt,
                                    100 + ordinal};
        };
        if (h.op == Op::OpenWrite) {
          BlobId requested;
          uint64_t session = 0;
          input(requested, session);
          assert(requested.high == blob.high && requested.low == blob.low && session == 1);
          WriteView view;
          view.owner = {blob, session, 1};
          view.view.state.blob = blob;
          view.view.state.capacity_bytes = 65536;
          view.view.state.map_version = 1;
          view.view.state.replica_count = 2;
          view.grant = GroupGrant{{candidate(1), candidate(2)}};
          output(Decision<WriteView>{view});
        } else if (h.op == Op::RefillGroups) {
          WriterProgress w;
          std::optional<ChunkKey> last;
          input(w, last);
          assert(last == Key(2) && !w.tail && w.HasConfirmedPrivatePrefix() && w.unpublished->completed.size() == 2);
          for (size_t i = 0; i < 2; ++i) {
            const auto& group = w.unpublished->completed[i];
            assert(group.key == Key(i + 1) && group.confirmed_length == kGroupSize && group.receipts.size() == 2);
          }
          if (++refills == 1) {
            refill_id = h.id;
            assert(refill_id != OperationId{});
            output(GroupGrant{});
          } else {
            assert(h.id == refill_id);
            output(GroupGrant{{candidate(3)}});
          }
        } else if (h.op == Op::Sync) {
          WriterProgress w;
          uint64_t end = 0;
          input(w, end);
          assert(w.HasConfirmedPrivatePrefix() && w.unpublished->started == 1 && w.unpublished->completed.empty());
          assert(w.tail && w.tail->key == Key(3) && w.tail->confirmed_length == kGroupSize &&
                 w.tail->receipts.size() == 2);
          assert(end == data.size() && w.position.owner.epoch == 1 && h.id != OperationId{});
          ++publications;
          output(Decision<PublishedEnd>{PublishedEnd{end, 2}});
        } else if (h.op == Op::ConfirmSync) {
          WriterPosition writer;
          std::optional<ChunkKey> tail;
          uint64_t end = 0;
          input(writer, tail, end);
          assert(writer.sealed_prefix_end == 2 * kGroupSize && writer.map_version == 2 && tail == Key(3));
          assert(end == data.size() && h.id == OperationId{});
          ++confirmations;
          output(PublishedEnd{end, 2});
        } else if (h.op == Op::CloseHandle) {
          WriterProgress w;
          input(w);
          assert(w.position.owner.epoch == 1);
          const uint64_t end = w.tail ? data.size() : 0;
          ++closes;
          output(WriterCloseReply{AdoptedEnd{end, 3}, {}});
        } else {
          assert(h.op != Op::CommitChunkGroup);
          return false;
        }
        return true;
      }};
  BlobPeers peers(blob_peer::Fault::Healthy, data, {}, {}, std::move(script));
  Sdk sdk;
  const auto endpoint = peers.CoordinatorAddress();
  SdkOptions options{endpoint};
  options.request_timeout_ms = options.write_timeout_ms = 3000;
  assert(sdk.Initialize(options).ok());
  BlobHandle writer;
  assert(sdk.OpenBlob(BlobPeers::kId, BlobOpenMode::Append, writer).ok());
  BlobAppendResult range{};
  if (stale) {
    // An unrelated writing epoch cannot create or append even one unit. A new grant can use the same logical offset.
    const auto status = writer.Append("abcde", range);
    assert(status.code == KYTESTORE_PROTOCOL_ERROR && range.offset == UINT64_MAX && !range.length);
    assert(peers.CreateCalls() == 0 && peers.AppendCalls(0) == 0 && peers.AppendCalls(1) == 0);
    assert(writer.Close().ok());
    writer = BlobHandle{};
    stale_grant = false;
    assert(sdk.OpenBlob(BlobPeers::kId, BlobOpenMode::Append, writer).ok());
  }
  const auto bytes = std::string_view(data);
  assert(writer.Append(bytes.substr(0, 10), range).ok() && range.offset == 0 && range.length == 10);
  assert(writer.Append(bytes.substr(10), range).code == KYTESTORE_PROTOCOL_ERROR);
  assert(range.offset == UINT64_MAX && !range.length && peers.CreateCalls() == 4 && refills == 1);
  assert(writer.Append(bytes.substr(10), range).ok() && range.offset == 10 && range.length == kGroupSize);
  std::string result(11, '\0');
  size_t read = 0;
  assert(writer.PRead(2, result.data(), result.size(), read).ok() && read == result.size() &&
         result == data.substr(2, 11));
  uint64_t published = 0;
  assert(writer.SyncBlobMeta(published).ok() && published == data.size());
  assert(writer.SyncBlobMeta(published).ok() && published == data.size());
  assert(writer.Close().ok() && closes == unsigned(stale) + 1);
  assert(refills == 2 && publications == 1 && confirmations == 1 && peers.CreateCalls() == 6);
  assert(peers.AppendCalls(0) == 3 && peers.AppendCalls(1) == 3);
}
int Entry(int, char**) {
  Exercise(true);
  Exercise(false);
  return 0;
}
}  // namespace kytestore::tests::private_group_fault
