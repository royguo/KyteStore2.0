#include "sdk/rpc/inode_client.h"

#include <array>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <numeric>
#include <optional>
#include <random>
#include <type_traits>

#include "codec.h"
#include "components/admission.h"
#include "components/batch_index.h"
#include "components/overlap.h"
#include "components/peer_call.h"
#include "components/runtime_call.h"
#include "components/runtime_mutex.h"
#include "format/advisory_lock.h"
#include "format/attributes.h"
#include "format/bootstrap.h"
#include "peer_bootstrap.h"
#include "protocol.h"
#include "resources.h"
#include "sdk/io/batch.h"
#include "sdk/io/data_reader.h"
#include "sdk/io/data_writer.h"
#include "sdk/io/exact_ranges.h"
#include "sdk/io/lookup.h"
#include "sdk/io/ranges.h"
#include "sdk/io/rename.h"
#include "sdk/io/stream.h"
#include "sdk/lease/client_tokens.h"
#include "sdk/rpc/dispatch.h"
#include "sdk/rpc/space_query.h"
#include "sdk/rpc/stat_window.h"

namespace neofs::sdk::internal {
class InodeClient::Impl : public ReadTransport {
 public:
  ~Impl() { writer.reset(); }  // Background RPCs can still invalidate extent tickets.
  Impl(const Resources& r, kytestore::BlobSdkRuntime pool)
      : resources(r),
        admission(r.max_calls, r.work_bytes),
        runtime(std::move(pool)),
        data(std::min<uint64_t>(256, r.work_bytes / kMiB)),
        batches(r.parallelism, runtime, this) {}
  const Resources resources;                // Immutable queue and concurrency limits.
  mutable components::Admission admission;  // One charge per inode operation, including all its redirects.
  mutable std::atomic<uint64_t> read_rpcs{0}, create_rpcs{0}, duplicates{0}, rejected{0};  // Local counters only.
  mutable std::atomic<uint64_t> peer_rpcs{0};     // All foreground transport attempts.
  mutable std::atomic<uint64_t> asynchronous{0};  // Accepted native asynchronous read and lookup RPCs.
  Options options;                                // Copied once before registration.
  std::atomic<uint64_t> space_queries{0}, space_hits{0}, space_failures{0},
      space_incomplete{0};                          // Diagnostic counters.
  components::RuntimeMutex space_mutex;             // Collapse simultaneous refreshes without locking file operations.
  SpaceUsage cached_space;                          // Only complete reports are eligible for reuse.
  uint64_t space_epoch = 0;                         // Invalidate immediately when the local CO snapshot changes.
  std::chrono::steady_clock::time_point sampled{};  // Local monotonic receipt time.
  FilesystemInfo filesystem;                        // Verified before opening the peer transport.
  std::unique_ptr<kytestore::Sdk> blob;             // Outlives the peer transport.
  kytestore::BlobSdkRuntime runtime;                // Same worker pool and reservations as the direct data handles.
  kytestore::PeerConnection peer;                   // Read-only membership excludes SDKs from the writer index.
  ShardRoutes routes{peer};                         // Same placement policy as the NM, including temporary owners.
  mutable DataReader data;                          // Releases cached readers before the Blob SDK.

  std::unique_ptr<DataWriter> writer;            // Drained before peer and Blob shutdown.
  mutable components::Overlap<64> stat_readers;  // Only overlapping StatNode queries need scheduling.
  mutable StatWindow stat_window;                // Unsent projections, never handles or mutations.
  mutable internal::Dispatcher batches;          // Drains before peer teardown.

  std::unique_ptr<ClientTokens> tokens;         // Stop renewal before draining the shared dispatcher.
  static constexpr uint64_t kCallBytes = kMiB;  // Wire buffers and bookkeeping for one active caller.
  Status Reject() const {
    ++rejected;
    return Error(KYTESTORE_BUSY);
  }

  Status EditName(const Request& r, Inode expected = 0) const {
    if (!ValidDirectory(r.parent, options.shard_count) || !ValidName(r.name) ||
        (HasTargetName(r.op) && (!ValidDirectory(r.destination, options.shard_count) || !ValidName(r.data))))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    Reply out;
    const bool directory_only = r.op == Op::Rmdir || r.op == Op::FreezeDirectory;
    return Send(0, Op::Coordinate, false, EncodeForShard(0, {Op::Coordinate, kRoot, "", expected, EncodeRequest(r)}),
                out, nullptr, nullptr, {.directory_only = directory_only});
  }
  size_t RpcItems(Op op) const {
    if (op == Op::Lookup) return resources.client.max_lookups_per_rpc;
    if (op == Op::Read || op == Op::ReadRanges) return resources.client.max_reads_per_rpc;
    return kMaxBatch;
  }
  // Local to one synchronous API call. A name redirect or a dispatch retry
  // overwrites the ticket so only the final inode owner can grant a map.
  struct OpenAttempt {
    uint16_t shard = 0;       // Name owner, or the inode owner after a redirect.
    Inode expected = 0;       // A direct Open must pin the exact redirected inode.
    uint32_t fallback = 0;    // Legacy flags, zero for an explicitly required metadata projection.
    uint32_t flags = 0;       // Flags negotiated with the actual serving owner.
    uint64_t epoch = 0;       // Grant carried by that RPC.
    uint64_t generation = 0;  // Cache fence at dispatch, before any response can arrive.
  };
  Status Resolve(uint16_t shard, const Request& req, Reply& result, OpenAttempt* opening = nullptr) const {
    // Moved files and hard links can refer to a foreign inode. A listing may have
    // many foreign files, so gather by inode home and preserve caller slots.
    if (req.op == Op::OpenFile && (req.limit & kOpenReplace) && !result.entries.empty())
      return Error(KYTESTORE_OUTCOME_UNKNOWN);
    // Redirect only a single unambiguous name. A reply containing a
    // grant may have acquired a pin already, so never issue another Open.
    if (opening && !result.entries.empty() &&
        (result.entries.size() != 1 || !result.data.empty() || !result.results.empty() || result.more ||
         result.entries.front().name != req.name || result.entries.front().directory))
      return Error(KYTESTORE_OUTCOME_UNKNOWN);
    std::map<uint16_t, std::vector<size_t>> remote;
    bool batch = !req.batch.empty();
    if (batch && result.results.size() != req.batch.size()) return Error(KYTESTORE_PROTOCOL_ERROR);
    const auto n = batch ? result.results.size() : result.entries.size();
    auto entry = [&](size_t i) -> Entry& { return batch ? result.results[i].entry : result.entries[i]; };
    for (size_t i = 0; i < n; i++) {
      auto& e = entry(i);
      if (!e.inode) continue;
      if (!ValidDirectory(e.inode, options.shard_count) || !Sequence(e.inode) || (!e.directory && IsStriped(e.inode)))
        return Error(KYTESTORE_PROTOCOL_ERROR);
      // Collect the second hop across the entire read window. A failed inode owner
      // must leave unrelated local results from the same name RPC intact.
      if (batch && (req.op == Op::Lookup || req.op == Op::Read || req.op == Op::ReadRanges)) continue;
      if (req.op == Op::Lookup && req.limit == kLookupIdentity) continue;
      auto home = static_cast<uint16_t>(e.inode);
      if (home != shard && (!e.directory || req.op == Op::Lookup || req.op == Op::StatNode || req.op == Op::List ||
                            req.op == Op::SetTimes))
        remote[home].push_back(i);
    }
    for (auto& [home, slots] : remote) {
      if (req.op == Op::List) {
        const size_t limit = RpcItems(Op::Lookup);
        for (size_t begin = 0; begin < slots.size(); begin += limit) {
          auto chunk = std::span(slots).subspan(begin, std::min(limit, slots.size() - begin));
          Reply resolved;
          auto s = FetchInodes(
              Op::Lookup, chunk, entry, [](size_t) { return std::string{}; },
              [&](const Request& direct, Reply& out) { return Call(home, direct, out); }, resolved);
          if (!s.ok()) return s;
          for (size_t i = 0; i < chunk.size(); ++i) {
            auto& x = resolved.results[i];
            auto j = chunk[i];
            if (!x.status.ok()) return x.status;
            entry(j).CopyAttributes(x.entry);
          }
        }
      } else
        for (auto i : slots) {
          if (!Addressable(req.op)) return Error(KYTESTORE_PROTOCOL_ERROR);
          Request direct{req.op,
                         entry(i).inode,
                         batch ? req.batch[i].name : req.name,
                         req.destination,
                         batch ? req.batch[i].data : req.data,
                         req.limit};
          direct.direct = true;
          if (entry(i).directory) direct.limit = kLookupDirectory;
          if (!batch) direct.frame = req.frame;
          // The name already exists. Keep the lease mode and size options
          // when forwarding to the inode owner. Creation belongs to the name.
          if (req.op == Op::OpenFile)
            direct.limit &= kOpenTruncate | kOpenAtEnd | kOpenLeaseMask | kOpenRevision | kOpenProjection;
          Reply reply;
          auto s = Call(home, direct, reply, false, false, opening);
          if (!batch) {
            if (s.ok() && (req.op == Op::Lookup || req.op == Op::StatNode) &&
                (reply.entries.size() != 1 || reply.entries[0].inode != direct.parent))
              return Error(KYTESTORE_PROTOCOL_ERROR);
            result = std::move(reply);
            return s;
          }
          result.results[i] = {s, {}, {}};
        }
    }
    return {};
  }
  // A path write pins its inode before issuing any data IO. Follow hard
  // links and cross-shard moves through normal OpenFile resolution. Reuse
  // the caller's admission slot for open and close, including on failure.
  Status WriteByName(uint16_t shard, const Request& req, Reply& result) const {
    Reply opened;
    auto s = Call(shard, {Op::OpenFile, req.parent, req.name}, opened);
    if (!s.ok()) return s;
    OpenToken h;
    if (!DecodeOpenReply(opened.data, options.shard_count, 0, h)) return Error(KYTESTORE_OUTCOME_UNKNOWN);
    auto home = static_cast<uint16_t>(h.inode);
    Request pinned{req.op, h.inode, "_", req.destination};
    pinned.direct = true;
    pinned.token = h.token;
    pinned.frame = req.Bytes();
    s = writer->Write(home, pinned, result);
    Request close{Op::CloseFile, h.inode, "_"};
    close.direct = true;
    close.token = h.token;
    Reply ignored;
    auto released = Call(home, close, ignored);
    // A lost close cannot undo a published append. Its pin expires normally.
    if (!released.ok())
      std::fprintf(stderr, "NeoFS temporary writer close shard=%u inode=%lu status=%d\n", home, h.inode, released.code);
    return s;
  }
  // Whole-file name batches have no open handle. Resolve the inode for
  // each reverse pointer once. At publication the owner checks every local
  // binding and writer exclusion again in the same journal edit.
  Status WriteMany(uint16_t shard, const Request& req, Reply& out) const {
    Request lookup{Op::Lookup, req.parent};
    for (const auto& item : req.batch) lookup.batch.emplace_back(item.name);
    Reply bindings;
    auto s = Call(shard, lookup, bindings);
    if (!s.ok()) return s;
    if (bindings.results.size() != req.batch.size()) return Error(KYTESTORE_PROTOCOL_ERROR);
    out.results.resize(req.batch.size());
    Request local{Op::Write, req.parent};
    std::vector<Inode> inodes;
    std::map<Inode, size_t> index;
    std::vector<std::pair<size_t, size_t>> positions;
    std::vector<size_t> foreign;
    for (size_t i = 0; i < req.batch.size(); ++i) {
      const auto& binding = bindings.results[i];
      const auto& item = req.batch[i];
      auto& result = out.results[i];
      result.status = binding.status;
      if (!binding.status.ok()) continue;
      const auto id = binding.entry.inode;
      if (binding.entry.symlink) {
        result.status = Error(KYTESTORE_UNSUPPORTED);
        continue;
      }
      if (binding.entry.directory) {
        result.status = Error(IsStriped(id) ? KYTESTORE_UNSUPPORTED : KYTESTORE_INVALID_ARGUMENT);
        continue;
      }
      if (!Sequence(id) || IsStriped(id)) return Error(KYTESTORE_PROTOCOL_ERROR);
      if (static_cast<uint16_t>(id) != shard) {
        foreign.push_back(i);
        continue;
      }
      auto [pos, added] = index.emplace(id, inodes.size());
      if (added) {
        local.batch.emplace_back();
        inodes.push_back(id);
      }
      // Equal names and aliases use their last value, like Files::Assign.
      local.batch[pos->second] = BatchItem::Borrow(item.name, item.Bytes());
      positions.emplace_back(i, pos->second);
    }
    if (!inodes.empty()) {
      Reply published;
      if (DataWriter::External(local))
        s = writer->Write(shard, local, published, inodes);
      else
        s = Send(shard, Op::Write, true, EncodeForShard(shard, local), published);
      if (!s.ok()) return s;
      if (published.results.size() != inodes.size()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
      for (auto [i, j] : positions) out.results[i].status = published.results[j].status;
    }
    // A moved file belongs to another atomic domain. Open it normally.
    for (auto i : foreign) {
      Reply ignored;
      auto& item = req.batch[i];
      out.results[i].status = Call(shard, {Op::Write, req.parent, item.name, 0, std::string(item.Bytes())}, ignored);
    }
    return {};
  }
  Status Call(uint16_t shard, const Request& req, Reply& result, bool grouped = false, bool more = false,
              OpenAttempt* opening = nullptr) const {
    auto s = Validate(req, shard, options.shard_count);
    if (s.ok() && !DataWriter::External(req) && req.op != Op::RenewFile &&
        ((req.token & kSingleWriterToken) || req.handle_ranges)) {
      s = writer->Flush(shard, req);
      if (!s.ok()) return s;
    }
    if (s.ok() && DataWriter::External(req)) {
      if (req.op == Op::Write && !req.batch.empty()) return WriteMany(shard, req, result);
      if (req.op == Op::Create && !req.batch.empty()) ++create_rpcs;
      if (!req.direct && req.op != Op::Create && req.op != Op::Ingest) return WriteByName(shard, req, result);
      const bool defer = req.op == Op::PWrite && (!req.WriteBatch() || grouped) && (req.token & kSingleWriterToken) &&
                         tokens->Live({req.parent, req.token});
      s = writer->Write(shard, req, result, {}, defer, more);
      // Several shared appenders can repeatedly plan the same partial tail.
      // Only a definitive rejection leaves this record unpublished. Serialize
      // one small append at its inode owner after the direct retries run out.
      // Never replay an ambiguous result or send a large payload through NM.
      if (s.code == KYTESTORE_CONFLICT && req.op == Op::Append && req.direct && req.token &&
          !(req.token & kSingleWriterToken) && req.Bytes().size() <= kMaxFileBytes) {
        result = {};
        return Send(shard, req.op, false, EncodeForShard(shard, req), result, nullptr, nullptr,
                    {.files = {&req.parent, 1}});
      }
      // Fence replies issued before local acknowledgement. The publisher
      // repeats the invalidation after the NM installs the whole batch.
      if (defer) tokens->Edited(shard, req.op, {.files = {&req.parent, 1}}, s.ok());
    } else if (s.ok()) {
      const bool read = CanLocate(req.op);
      ClientTokens::Edit edit{.flags = req.limit};
      if (EditsOneFile(req)) edit.files = {&req.parent, 1};
      s = Send(shard, req.op, !req.batch.empty(), read ? std::string{} : EncodeForShard(shard, req), result, &req,
               nullptr, edit, false, 0, opening);
    }
    if (s.ok() && WriterLeaseOp(req.op) && !ValidLeaseReply(shard, options.shard_count, req, result))
      return Error(Mutates(req.op) ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_PROTOCOL_ERROR);
    if (req.direct) return s;
    const bool move = HasTargetName(req.op) || req.op == Op::Unlink || req.op == Op::Rmdir;
    if (!s.ok()) return s.code == KYTESTORE_UNSUPPORTED && move && req.batch.empty() ? EditName(req) : s;
    if (move && result.results.size() == req.batch.size()) {
      for (size_t i = 0; i < result.results.size(); i++) {
        auto& x = result.results[i];
        if (x.status.code == KYTESTORE_UNSUPPORTED)
          x.status = EditName({req.op, req.parent, req.batch[i].name, req.destination, req.batch[i].data});
      }
    }
    if (req.op == Op::Create || req.op == Op::MakeNode || req.op == Op::Symlink || req.op == Op::Mkdir ||
        req.op == Op::MkdirStriped)
      return {};
    return Resolve(shard, req, result, opening);
  }
  // GETATTR on a path component can precede every open. When the inode
  // is known, fetch permissions and stripe hints in one fanout. A named
  // lookup already includes the owner image. The owner is mandatory even
  // if its shard is outside the stripe set. Only a remote hint may be stale.
  enum class AttributeSource { kFetchOwner, kFromLookup };
  Status CollectAttributes(Inode id, sdk::InodeAttributes& a, AttributeSource source) const {
    const auto home = id == kRoot ? uint16_t(0) : uint16_t(id);
    auto owner = [&]() -> Status {
      if (source == AttributeSource::kFromLookup) return {};
      Request r{Op::GetAttributes, id, "_"};
      r.direct = true;
      Reply reply;
      auto s = Call(home, r, reply);
      if (!s.ok()) return s;
      return attributes::DecodeReply(reply.data, a) ? Status{} : Error(KYTESTORE_PROTOCOL_ERROR);
    };
    if (!IsStriped(id)) return owner();
    const auto stripes = Placement(id, options.shard_count);
    if (stripes.Size() == 1 && stripes.Contains(home)) return owner();
    struct Activity {
      int64_t time = sdk::kTimeUnavailable;  // Newest name edit on one stripe, in Unix milliseconds.
      uint64_t children = 0;                 // Subdirectory count on that stripe.
    };
    std::vector<Activity> stamps(stripes.Size());
    const bool extra = source == AttributeSource::kFetchOwner && !stripes.Contains(home);
    auto status = batches.Parallel(stamps.size() + extra, [&](size_t i) -> Status {
      // The owner reply already includes its own activity. Exactly one
      // task fills a, and all other tasks have private slots until join.
      if (i == stamps.size() || stripes.At(i) == home) return owner();
      const auto shard = stripes.At(i);
      Request r{Op::DirectoryActivity, id, "_"};
      r.direct = true;
      Reply reply;
      auto s = Call(shard, r, reply);
      if (!s.ok()) {
        if (s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_BUSY || s.code == KYTESTORE_DEADLINE_EXCEEDED ||
            s.code == KYTESTORE_IO_TIMEOUT || s.code == KYTESTORE_CLOSED)
          return {};
        return s;
      }
      Decoder d(reply.data);
      stamps[i].time = d.U64();
      stamps[i].children = d.U64();
      return d.Done() && attributes::ValidTime(stamps[i].time) ? Status{} : Error(KYTESTORE_PROTOCOL_ERROR);
    });
    if (status.ok())
      for (auto stamp : stamps) {
        if (stamp.children > UINT64_MAX - a.subdirectories) return Error(KYTESTORE_PROTOCOL_ERROR);
        attributes::Observe(a, stamp.time);
        a.subdirectories += stamp.children;
      }
    return status;
  }

  void Count(Op op, bool batch) const {
    if (op == Op::PRead || (batch && (op == Op::Read || op == Op::Lookup || op == Op::ReadRanges))) ++read_rpcs;
    if ((batch && op == Op::Create) || op == Op::Ingest) ++create_rpcs;
    peer_rpcs.fetch_add(1, std::memory_order_relaxed);
  }
  struct Mapping {
    bool reusable = false;  // Owner supports repeat reads under a short-lived proof.
    bool changes = false;   // A miss can also cover intervening publications.
    std::string Encode(uint16_t shard, const Request& req, bool locate, ExtentTicket ticket) const {
      return EncodeForShard(shard, req, locate, reusable, changes ? ticket.base : 0);
    }
  };
  Status Owner(uint16_t shard, uint64_t& owner, uint64_t& epoch, const Request& req, bool& locate, Mapping& mapping,
               ReadRpc* read) const {
    mapping = {};
    locate = false;
    if (!CanLocate(req.op)) return routes.Owner(shard, owner, &epoch);
    kytestore::TopologyMember member{};
    auto s = routes.Member(shard, member, &epoch);
    if (!s.ok()) return s;
    if (!member.sdk_id) return Error(KYTESTORE_NOT_FOUND);
    locate = member.capabilities & kReadExtentsV1;
    mapping.reusable = locate && resources.client.extent_cache_capacity_bytes &&
                       (member.capabilities & kReaderTokensV1) && (req.op == Op::PRead || req.op == Op::ReadRanges);
    mapping.changes = mapping.reusable && (member.capabilities & kReaderChangesV1);
    if (req.handle_ranges) {
      if (read) return read->HandleOwner(member, owner);
      if (!(member.capabilities & kHandleRangesV1)) return Error(KYTESTORE_UNSUPPORTED);
    }
    owner = member.sdk_id;
    return {};
  }
  Status ReadData(uint16_t shard, const Request& req, Reply& result, ExtentTicket ticket, bool refresh = false,
                  std::span<const uint16_t> fetched = {}) const {
    if (result.extents.empty()) return tokens->Opens().CheckRead(req, result);
    // The SDK queue waits for Blob IO after the Peer completion callback returns.
    // A retired address gets exactly one fresh location lookup and direct CS read.
    auto s = components::RuntimeCall(runtime, [&] {
      return data.Read(
          *blob, filesystem, shard, req, result, batches,
          [&](Reply& fresh) {
            if (refresh) return Error(KYTESTORE_UNAVAILABLE);
            return Send(shard, req.op, !req.batch.empty(), {}, fresh, &req, nullptr, {}, true);
          },
          [&](const Reply& checked) { tokens->Learn(shard, ticket, req, checked, filesystem.segment_bytes, fetched); },
          [&](std::span<const ReadExtent> failed) { tokens->FailedRead(shard, req, failed); });
    });
    // An invalid frame can never identify the affected handles reliably.
    if (s.code == KYTESTORE_PROTOCOL_ERROR) tokens->Forget(shard);
    return s.ok() ? tokens->Opens().CheckRead(req, result) : s;
  }
  Status Prepare(ReadRpc& rpc, uint64_t& owner) const {
    const auto& req = rpc.request;
    if (auto s = rpc.Begin([&] { return writer->Flush(rpc.shard, req); }); !s.ok()) return s;
    if (req.op != Op::Read && req.op != Op::Lookup && req.op != Op::PRead && req.op != Op::ReadRanges)
      return Error(KYTESTORE_INVALID_ARGUMENT);
    if (auto s = Validate(req, rpc.shard, options.shard_count); !s.ok()) return s;
    Mapping mapping;
    auto s = Owner(rpc.shard, owner, rpc.epoch, req, rpc.locate, mapping, &rpc);
    rpc.prepared = s.code != KYTESTORE_NOT_FOUND;
    if (!s.ok()) {
      tokens->Forget(rpc.shard);
      return rpc.prepared ? s : Error(KYTESTORE_UNAVAILABLE);
    }
    if (mapping.reusable) {
      rpc.ticket = tokens->Probe(rpc.shard, rpc.epoch, req, rpc.mapped, &rpc.missing);
      if (rpc.ticket.hit) return {};
    }
    if (!rpc.missing.rows.empty())
      rpc.wire = mapping.Encode(rpc.shard, rpc.missing.Select(req), rpc.locate, rpc.ticket);
    else
      rpc.wire = mapping.Encode(rpc.shard, req, rpc.locate, rpc.ticket);
    BindGrant(rpc.wire, rpc.epoch);
    return {};
  }
  Status Issue(ReadRpc& rpc, uint64_t owner) const {
    Count(rpc.request.op, !rpc.request.batch.empty());
    auto status = peer.CallAsync(owner, rpc.wire, rpc);
    if (status.ok()) asynchronous.fetch_add(1, std::memory_order_relaxed);
    return status;
  }
  Status Start(ReadRpc& rpc) const override {
    uint64_t owner = 0;
    auto s = Prepare(rpc, owner);
    if (!s.ok()) return s;
    if (!rpc.ticket.hit) return Issue(rpc, owner);
    rpc.Done({}, {});
    return {};
  }
  Status Finish(ReadRpc& rpc, Reply& result) const override {
    const auto& req = rpc.request;
    auto s = std::move(rpc.status);
    if (!rpc.prepared) return s;
    if (s.ok() && !routes.Matches(rpc.shard, rpc.epoch)) {
      rpc.response = {};
      tokens->Forget(rpc.shard);
      // The RPC already completed on a retired grant. Only a failure
      // before dispatch qualifies for the short transport retry below.
      return Error(KYTESTORE_UNAVAILABLE);
    }
    if (s.code == KYTESTORE_UNAVAILABLE)
      s = Send(rpc.shard, req.op, !req.batch.empty(), {}, result, &req, &rpc);
    else if (s.ok()) {
      if (rpc.ticket.hit)
        result = std::move(rpc.mapped);
      else
        s = DecodeReply(rpc.response.View(), result, req.batch.empty() ? 0 : BatchLimit(req.op),
                        req.op == Op::ReadRanges, rpc.locate);
      rpc.response = {};
      if (s.ok() && !rpc.missing.rows.empty()) {
        s = rpc.missing.Join(rpc.mapped, result);
        if (s.code == KYTESTORE_CONFLICT) {
          // The smaller reply cannot authorize earlier hits across a change.
          // Never replay the compact request as the original caller batch.
          result = {};
          return Send(rpc.shard, req.op, true, {}, result, &req, &rpc, {}, true);
        }
      }
      // Join restores original row numbers before associating a rejection with its token.
      if (!rpc.ticket.hit) tokens->Opens().ObserveReply(req, s.code, result);
      if (s.ok()) s = ReadData(rpc.shard, req, result, rpc.ticket, false, rpc.missing.rows);
      if (s.ok() && !routes.Matches(rpc.shard, rpc.epoch)) {
        tokens->Forget(rpc.shard);
        return Error(KYTESTORE_UNAVAILABLE);
      }
    }
    return s.ok() && !req.direct ? Resolve(rpc.shard, req, result) : s;
  }
  Status Send(uint16_t shard, Op op, bool batch, std::string&& wire, Reply& result, const Request* request = nullptr,
              ReadRpc* retry = nullptr, ClientTokens::Edit edit = {}, bool refresh = false, uint64_t required = 0,
              OpenAttempt* opening = nullptr) const {
    if (opening) {
      opening->shard = shard;
      opening->expected = request->direct ? request->parent : 0;
      opening->flags = request->limit;
    }
    const auto* read = CanLocate(op) ? request : nullptr;
    uint64_t epoch = 0;
    kytestore::PeerResponse response;
    bool locate = false;
    Mapping mapping;
    ExtentTicket ticket;
    auto s = internal::Dispatch(
        [&](uint64_t& owner) {
          if (read) return Owner(shard, owner, epoch, *read, locate, mapping, retry);
          if (opening) {
            kytestore::TopologyMember member{};
            auto status = routes.Member(shard, member, &epoch);
            if (!status.ok()) return status;
            if (!member.sdk_id) return Error(KYTESTORE_UNAVAILABLE);
            auto flags = request->limit;
            if (!(member.capabilities & kOpenInfoV1)) {
              if (!opening->fallback) return Error(KYTESTORE_UNSUPPORTED);
              flags = opening->fallback;
            } else if (!(member.capabilities & kReadExtentsV1) || !(member.capabilities & kReaderTokensV1)) {
              flags &= ~kOpenLayout;
            }
            // Negotiate before sending. Never retry a successful lease
            // acquisition simply because the layout could not be kept.
            if (flags != opening->flags) {
              Request negotiated = *request;
              negotiated.limit = flags;
              wire = EncodeForShard(shard, negotiated);
            }
            opening->flags = flags;
            opening->epoch = epoch;
            opening->generation = flags & kOpenLayout ? tokens->BeginOpen(shard, epoch) : 0;
            owner = member.sdk_id;
            return Status{};
          }
          if (op != Op::Ingest || wire.size() <= kLegacyUploadBytes) return routes.Owner(shard, owner, &epoch);
          kytestore::TopologyMember member{};
          auto status = routes.Member(shard, member, &epoch);
          return status.ok() ? UploadOwner(member, wire, owner) : status;
        },
        [&](uint64_t owner) {
          // Never redirect a delayed publication or a prefetched stream into
          // the next owner's session. Recovery owns the old data tail.
          if (required && epoch != required) return Error(KYTESTORE_OUTCOME_UNKNOWN);
          if (read) {
            ticket = mapping.reusable && !refresh ? tokens->Probe(shard, epoch, *read, result) : ExtentTicket{};
            if (ticket.hit) return Status{};
          }
          Count(op, batch);
          if (read) wire = mapping.Encode(shard, *read, locate, ticket);
          const auto size = wire.size();
          BindGrant(wire, epoch);
          auto status = components::PeerCall(peer, owner, wire, response);
          wire.resize(size);
          return status;
        },
        [](auto delay) { kytestore::BlobSdkEvent{}.WaitFor(delay); }, retry != nullptr);
    if (!s.ok()) {
      if (read)
        tokens->Forget(shard);
      else
        tokens->Edited(shard, op, edit, false);
      return s;
    }
    if (!routes.Matches(shard, epoch)) {
      if (!read) tokens->Edited(shard, op, edit, false);
      tokens->Forget(shard);
      return Error(Mutates(op) ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_UNAVAILABLE);
    }
    if (!ticket.hit)
      s = DecodeReply(response.View(), result,
                      op == Op::PublishData ? kCreateItems
                      : batch               ? BatchLimit(op)
                                            : 0,
                      op == Op::ReadRanges, locate, 0, op == Op::StatNode);
    if (request && !ticket.hit) tokens->Opens().ObserveReply(*request, s.code, result);
    if (!read) tokens->Edited(shard, op, edit, s.ok());
    response = {};
    if (s.ok() && read) {
      s = ReadData(shard, *read, result, ticket, refresh);
      if (s.ok() && !routes.Matches(shard, epoch)) {
        tokens->Forget(shard);
        return Error(KYTESTORE_UNAVAILABLE);
      }
    }
    if (s.code == KYTESTORE_PROTOCOL_ERROR && Mutates(op)) return Error(KYTESTORE_OUTCOME_UNKNOWN);
    return s;
  }

  Status Handle(OpenToken h, Request request, std::string* data = nullptr, Entry* stat = nullptr, bool grouped = false,
                bool more = false) const {
    if (!ValidHandle(h, options.shard_count)) return Error(KYTESTORE_INVALID_ARGUMENT);
    auto ticket = admission.Try(kCallBytes);
    if (!ticket) return Reject();
    request.direct = true;
    request.token = h.token;
    request.parent = h.inode;
    request.name = "_";
    Reply reply;
    auto s = Call(static_cast<uint16_t>(h.inode), request, reply, grouped, more);
    if (s.ok() && request.op == Op::OpenFile && (!reply.entries.empty() || !reply.results.empty() || reply.more))
      return Error(KYTESTORE_OUTCOME_UNKNOWN);
    if (s.ok() && request.op == Op::SeekExtent && (!reply.entries.empty() || !reply.results.empty() || reply.more))
      return Error(KYTESTORE_PROTOCOL_ERROR);
    if (s.ok() && request.WriteBatch() &&
        (!reply.entries.empty() || !reply.results.empty() || !reply.data.empty() || reply.more))
      return Error(KYTESTORE_OUTCOME_UNKNOWN);
    if (s.ok() && request.op == Op::PRead && !ValidHandleRead(request, reply)) return Error(KYTESTORE_PROTOCOL_ERROR);
    if (s.ok() && stat) {
      if (reply.entries.size() != 1 || reply.entries.front().inode != h.inode || reply.entries.front().directory ||
          reply.more || (request.op != Op::StatNode && !reply.data.empty()) || !reply.results.empty())
        return Error(KYTESTORE_PROTOCOL_ERROR);
      // A file may have been renamed, replaced or unlinked since open.
      *stat = reply.entries.front();
      stat->name.clear();
    }
    if (s.ok() && data) *data = std::move(reply.data);
    return s;
  }

  template <typename Input>
  Status Ingest(Inode parent, const std::vector<Input>& files, std::vector<BatchResult>& out,
                IngestOptions tuning) const {
    if (files.empty() || files.size() > kMaxIngestBatch || !ValidDirectory(parent, options.shard_count) ||
        !internal::ValidIngestOptions(tuning))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!tuning.rpc_buffer_bytes) tuning.rpc_buffer_bytes = resources.client.ingest_rpc_bytes;
    if (!tuning.max_files_per_rpc) tuning.max_files_per_rpc = resources.client.ingest_rpc_files;
    const auto stride = filesystem.segment_bytes < kLegacyUploadBytes ? kMaxRangeBytes
                        : filesystem.segment_bytes < kUploadBytes     ? kLegacyUploadBytes
                                                                      : kUploadBytes;
    constexpr size_t item_bytes =
        internal::kIngestItemBytes + (std::is_same_v<Input, std::string> ? sizeof(internal::LocalFile) : 0);
    auto ticket = admission.Try(item_bytes * files.size());
    if (!ticket) return Reject();
    bool caller_reserved = false;
    auto reserve_lane = [&](uint64_t payload) {
      // One callback scratch, reply and frame headers fit in kCallBytes.
      if (!ticket.TryGrow(kCallBytes + payload)) {
        if (!caller_reserved) ++rejected;
        return false;
      }
      caller_reserved = true;
      return true;
    };
    auto submit = [&](const auto& sources) {
      return batches.Ingest(
          parent, options.shard_count, sources, out,
          [&](uint16_t shard, Op op, std::string& wire, Reply& reply) {
            AddressRequest(shard, wire);
            Request request;
            if (!DecodePeerRequest(wire, request) || request.op != op) return Error(KYTESTORE_PROTOCOL_ERROR);
            if (DataWriter::External(request)) {
              ++create_rpcs;
              return writer->Write(shard, request, reply);
            }
            return Send(shard, op, op == Op::Create, std::move(wire), reply);
          },
          tuning, filesystem.rpc_merge_filesize_upper_limit, stride, reserve_lane,
          [&](uint16_t shard) {
            kytestore::TopologyMember member{};
            return routes.Member(shard, member).ok() && (member.capabilities & kLargeUpload);
          });
    };
    if constexpr (std::is_same_v<Input, std::string>) {
      std::vector<internal::LocalFile> local;
      auto s = internal::InspectLocal(files, local);
      return s.ok() ? submit(local) : s;
    } else {
      return submit(files);
    }
  }

  template <typename Input>
  Status Batch(Op op, Inode parent, const std::vector<Input>& items, std::vector<BatchResult>& out,
               ReadOrder order = ReadOrder::kInput) const {
    const bool read = op == Op::Read || op == Op::Lookup;
    if (items.empty() || items.size() > (read ? kMaxReadBatch : kMaxBatch) ||
        !ValidDirectory(parent, options.shard_count))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    // Build and validate the entire request before any shard can observe a mutation.
    // Bound the complete window, including replies for duplicates. The caller owns the final
    // vector after return. Shared helpers have separate headroom in the runtime budget.
    const size_t per_item = 1024 + (op == Op::Read ? kMaxFileBytes : 0);
    auto ticket = admission.Try(kCallBytes + per_item * items.size());
    if (!ticket) return Reject();
    internal::Plan plan;
    components::BatchIndex unique(read ? items.size() : 0);
    std::vector<std::pair<size_t, size_t>> copies;
    // A single wire slice is already gathered by physical offset on the owner.
    // For larger windows reorder only unique positions, never the caller's data.
    const size_t limit = RpcItems(op);
    std::vector<uint64_t> ranks;
    if (order == ReadOrder::kDirectoryHash && items.size() > limit) ranks.resize(items.size());
    for (size_t i = 0; i < items.size(); ++i) {
      std::string_view name;
      if constexpr (std::is_same_v<Input, FileInput>) {
        name = items[i].name;
        if (items[i].data.size() > kMaxFileBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
      } else
        name = items[i];
      if (!ValidName(name)) return Error(KYTESTORE_INVALID_ARGUMENT);
      if constexpr (std::is_same_v<Input, std::string>) {
        if (read) {
          auto row = unique.First(std::hash<std::string_view>{}(name), [&](size_t j) { return items[j] == name; });
          if (row != i) {
            copies.emplace_back(i, row);
            continue;
          }
        }
      }
      if (!ranks.empty()) {
        ranks[i] = DirectoryHash(name);
        plan.Add(RouteRank(parent, ranks[i], options.shard_count), i);
      } else {
        plan.Add(Route(parent, name, options.shard_count), i);
      }
    }
    if constexpr (std::is_same_v<Input, std::string>) {
      if (!ranks.empty())
        plan.SortSplitGroups(limit, internal::ByHash(ranks, [&](size_t i) -> std::string_view { return items[i]; }));
    }
    const auto groups = plan.Split(limit);
    duplicates += copies.size();
    std::vector<BatchResult> ordered(items.size());
    auto build = [&](const auto& part) {
      const auto& indices = part.indices;
      Request req{op, parent};
      req.batch.reserve(indices.size());
      for (auto i : indices) {
        if constexpr (std::is_same_v<Input, FileInput>)
          req.batch.push_back(items[i]);
        else
          req.batch.push_back({items[i]});
      }
      return req;
    };
    auto call = [&](uint16_t shard, const Request& req, Reply& out) { return Call(shard, req, out); };
    auto apply = [&](const auto& part, Request& req, Status s, Reply& reply) {
      return internal::Scatter(op, part, std::move(s), reply, ordered,
                               [&](size_t j) -> BatchItem&& { return std::move(req.batch[j]); });
    };
    auto status = read ? batches.Read(groups, build, call, apply) : batches.Run(groups, [&](const auto& part) {
      auto req = build(part);
      Reply reply;
      auto s = call(part.key, req, reply);
      return apply(part, req, std::move(s), reply);
    });
    if (read && options.shard_count > 1) {
      auto done = CompleteReads(op, batches, groups, limit, ordered,
                                [&](uint16_t home, const Request& req, Reply& out) { return Call(home, req, out); });
      if (status.ok()) status = std::move(done);
    }
    for (auto [to, from] : copies) ordered[to] = ordered[from];
    out = std::move(ordered);
    return status;
  }
  Status Walk(Inode dir, std::optional<uint16_t> requested, std::string_view cursor, uint32_t limit, Listing& out,
              std::vector<std::optional<sdk::InodeAttributes>>* headers = nullptr) const;
  Status Stat(uint16_t shard, const Request& point, Reply& reply) const {
    const auto limit = std::min(RpcItems(Op::Lookup), BatchLimit(Op::StatNode));
    if (limit <= 1) return Call(shard, point, reply);
    const auto worker = runtime.CurrentWorker();
    // Mix the worker into the low bits used by Overlap. A native thread
    // cannot share a frame with a coroutine. Keep isolated calls off the
    // scheduler so they do not reserve a second job stack just to send.
    auto active = stat_readers.Track(uint64_t{worker} * 65537 + shard);
    if (active.Shared()) {
      auto slot =
          stat_window.Start(shard, point, limit, runtime, worker, [this](uint16_t owner, const Request& r, Reply& out) {
            return Send(owner, Op::StatNode, !r.batch.empty(), EncodeForShard(owner, r), out, &r);
          });
      if (auto status = slot.Finish(reply)) {
        // Each caller follows its own foreign binding. A slow, failed or
        // redirected inode owner cannot delay unrelated successful rows.
        return status->ok() ? Resolve(shard, point, reply) : std::move(*status);
      }
    }
    return Call(shard, point, reply);
  }

  struct ComponentArgs {
    Op op;                      // Operation for a single directory component.
    Inode parent;               // Source directory.
    std::string_view name;      // Borrowed until the validated request is admitted.
    Inode destination = 0;      // Target directory for renames.
    std::string_view input{};   // File contents or rename target.
    uint16_t stripe_count = 0;  // Only present on a fixed-width directory creation.
    uint32_t length = 0;        // Bounded read length or validated OpenFile flags.
  };
  Status Component(const ComponentArgs& args, Entry* entry = nullptr, std::string* data = nullptr,
                   OpenAttempt* opening = nullptr) const {
    const auto& [op, parent, name, dest, input, width, length] = args;
    if (!ValidName(name) || (HasTargetName(op) && !ValidName(input))) return Error(KYTESTORE_INVALID_ARGUMENT);
    auto ticket = admission.Try(kCallBytes);
    if (!ticket) return Reject();
    Request r{op, parent, std::string(name), dest};
    // This synchronous call, including an inode redirect, finishes before
    // the source buffer is released. Pack range writes directly into the wire.
    if (op == Op::PWrite || op == Op::Append)
      r.frame = input;
    else
      r.data = input;
    r.stripe_count = width;
    r.limit = length;
    Reply reply;
    const auto shard = Route(r.parent, r.name, options.shard_count);
    auto s = op == Op::StatNode ? Stat(shard, r, reply) : Call(shard, r, reply, false, false, opening);
    if (!s.ok()) return s;
    if (opening && (!reply.entries.empty() || reply.more || !reply.results.empty()))
      return Error(KYTESTORE_OUTCOME_UNKNOWN);
    if (entry) {
      if (reply.entries.size() != 1 || reply.entries[0].name != r.name) return Error(KYTESTORE_PROTOCOL_ERROR);
      const auto& created = reply.entries.front();
      // A successful redirected lookup preserves the original inode owner
      // after a move. Only new inodes must live with the name.
      if ((op != Op::Lookup && op != Op::StatNode && static_cast<uint16_t>(created.inode) != shard) ||
          (op == Op::MkdirStriped &&
           (!created.directory || !IsStriped(created.inode) ||
            Placement(created.inode, options.shard_count).Size() != (width ? width : options.shard_count)))) {
        return Error(Mutates(op) ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_PROTOCOL_ERROR);
      }
      *entry = std::move(reply.entries[0]);
    }
    if (data) *data = std::move(reply.data);
    return {};
  }
};
InodeClient::InodeClient() = default;
InodeClient::~InodeClient() = default;
Status InodeClient::Open(const Options& o) {
  if (impl_ || !o.namespace_id || !o.ipv4 || o.coordinator_endpoints.empty()) return Error(KYTESTORE_INVALID_ARGUMENT);
  Resources r;
  auto size = SizeResources(o, AvailableResources(), false, r);
  if (!size.ok()) return size;
  std::unique_ptr<kytestore::Sdk> blob;
  FilesystemInfo filesystem;
  kytestore::BlobSdkRuntime runtime;
  kytestore::SdkOptions opts;
  opts.coordinator_endpoints = o.coordinator_endpoints;
  r.ConfigureBlob(opts);
  auto s = format::Connect(opts, o.namespace_id, blob, &filesystem);
  if (!s.ok()) return s;
  if (o.shard_count && o.shard_count != filesystem.shard_count)
    return {KYTESTORE_CONFLICT, "SDK shard count differs from the NeoFS superblock"};
  s = blob->GetRuntime(runtime);
  if (!s.ok()) return s;
  auto next = std::make_unique<Impl>(r, std::move(runtime));
  next->blob = std::move(blob);
  next->filesystem = std::move(filesystem);
  next->options = o;
  next->options.shard_count = next->filesystem.shard_count;
  next->routes.SetCount(next->options.shard_count);
  s = RegisterPeer(o.namespace_id, [&] {
    return components::RuntimeCall(next->runtime, [&] {
      return next->peer.OpenOnRuntime(
          *next->blob, Scope(next->options), r.MakePeerOptions(next->options),
          [](uint64_t, std::string_view, std::string&) { return Error(KYTESTORE_UNSUPPORTED); },
          kytestore::ShardPlacement{{0}});
    });
  });
  if (s.ok()) {
    auto* impl = next.get();
    next->tokens =
        std::make_unique<ClientTokens>(next->runtime, next->peer, next->routes, r.client.extent_cache_capacity_bytes,
                                       [impl](size_t count, const auto& work) {
                                         impl->batches.Parallel(count, [&](size_t i) {
                                           work(i);
                                           return Status{};
                                         });
                                       });
    next->writer = std::make_unique<DataWriter>(
        impl->runtime, *impl->blob, impl->filesystem, impl->routes, impl->tokens->Opens(), r,
        [impl](uint16_t shard, const Request& req, Reply& reply, std::span<const Inode> files, uint64_t epoch) {
          return impl->Send(shard, req.op, false, EncodeForShard(shard, req), reply, nullptr, nullptr, {.files = files},
                            false, epoch);
        });
    if (o.auto_renew_files || r.client.extent_cache_capacity_bytes) s = next->tokens->Start();
  }
  if (s.ok()) impl_ = std::move(next);
  return s;
}
Status InodeClient::PrepareRead(ReadRpc& rpc, uint64_t bytes, uint64_t& owner) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  rpc.charge.emplace(impl_->admission.Try(Impl::kCallBytes + bytes));
  if (!*rpc.charge) return impl_->Reject();
  return impl_->Prepare(rpc, owner);
}
Status InodeClient::StartRead(ReadRpc& rpc, uint64_t owner) const { return impl_->Issue(rpc, owner); }
Status InodeClient::FinishRead(ReadRpc& rpc, Reply& reply, std::span<const RangeInput> ranges) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  Reply checked;
  auto s = impl_->Finish(rpc, checked);
  auto& req = rpc.request;
  if (!s.ok()) return s;
  if (req.handle_ranges) {
    // The inode owner is final. Check every slot before publishing any bytes.
    if (auto status = CheckHandleRanges(req, checked); !status.ok()) return status;
    reply = std::move(checked);
    return {};
  }
  if (req.batch.empty()) {
    if (req.token && !ValidHandleRead(req, checked)) return Error(KYTESTORE_PROTOCOL_ERROR);
    reply = std::move(checked);
    return {};
  }
  if (checked.results.size() != req.batch.size() || (req.op == Op::ReadRanges && ranges.size() != req.batch.size()))
    return Error(KYTESTORE_PROTOCOL_ERROR);
  bool foreign = false;
  for (size_t i = 0; i < checked.results.size(); ++i) {
    auto& row = checked.results[i];
    if (!row.status.ok()) continue;
    if (req.op == Op::ReadRanges ? !ValidRangeReply(row, ranges[i].offset, ranges[i].length)
                                 : !row.entry.inode || row.entry.directory || row.entry.size != row.data.size())
      return Error(KYTESTORE_PROTOCOL_ERROR);
    row.entry.name = std::move(req.batch[i].name);
    foreign |= static_cast<uint16_t>(row.entry.inode) != rpc.shard;
  }
  reply = std::move(checked);
  if (!foreign) return {};
  std::vector<size_t> indices(reply.results.size());
  std::iota(indices.begin(), indices.end(), 0);
  Plan::Part first{rpc.shard, indices};
  return CompleteReads(
      req.op, impl_->batches, {&first, 1}, impl_->RpcItems(req.op), reply.results,
      [&](uint16_t home, const Request& direct, Reply& out) { return impl_->Call(home, direct, out); }, ranges);
}
Status InodeClient::GetFilesystemInfo(FilesystemInfo& out) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  out = impl_->filesystem;
  return {};
}
Status InodeClient::GetSpaceUsage(SpaceUsage& out, uint32_t max_age_ms) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  using namespace std::chrono;
  std::lock_guard lock(impl_->space_mutex);
  uint64_t epoch = 0;
  const auto start = steady_clock::now();
  if (max_age_ms && impl_->routes.Matches(0, impl_->space_epoch)) {
    auto elapsed = duration_cast<milliseconds>(start - impl_->sampled).count();
    auto copy = impl_->cached_space;
    copy.oldest_report_ms = space::Add(copy.oldest_report_ms, elapsed);
    if (elapsed < max_age_ms && copy.Complete()) {
      ++impl_->space_hits;
      out = copy;
      return {};
    }
  }
  auto ticket = impl_->admission.Try(Impl::kCallBytes);
  if (!ticket) return impl_->Reject();
  const auto sequence = ++impl_->space_queries;
  uint64_t target = 0;
  SpaceUsage value;
  auto s = QuerySpace(
      impl_->filesystem, sequence, [&](auto& current) { return impl_->routes.Member(0, current, &epoch); },
      [&](uint64_t owner, const auto& request, std::string& reply) {
        ++impl_->peer_rpcs;
        return components::PeerCall(impl_->peer, owner, request, reply);
      },
      [](auto delay) { kytestore::BlobSdkEvent{}.WaitFor(delay); }, target, value);
  static const auto period = [] {
    auto* value = std::getenv("NEOFS_SPACE_TRACE_EVERY");
    return value ? std::strtoul(value, nullptr, 10) : 0ul;
  }();
  if (period && (sequence - 1) % period == 0)
    std::fprintf(stderr,
                 "NeoFS sdk_space namespace=%u peer=%lu nm=%lu sequence=%lu elapsed_us=%ld status=%d "
                 "reported=%u total=%u stale=%u oldest_ms=%lu\n",
                 impl_->filesystem.namespace_id, PeerId(), target, sequence,
                 static_cast<long>(duration_cast<microseconds>(steady_clock::now() - start).count()), s.code,
                 value.reported_shards, value.total_shards, value.stale_shards, value.oldest_report_ms);
  if (s.ok() && !impl_->routes.Matches(0, epoch)) s = Error(KYTESTORE_UNAVAILABLE);
  if (!s.ok()) {
    impl_->space_epoch = 0;
    ++impl_->space_failures;
    return s;
  }
  if (!value.Complete()) ++impl_->space_incomplete;
  impl_->cached_space = value;
  impl_->space_epoch = epoch;
  impl_->sampled = start;
  out = value;
  return {};
}
Status InodeClient::SyncDir(Inode directory) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  const auto count = impl_->options.shard_count;
  if (!ValidDirectory(directory, count)) return Error(KYTESTORE_INVALID_ARGUMENT);
  auto ticket = impl_->admission.Try(Impl::kCallBytes);
  if (!ticket) return impl_->Reject();
  // Directory mutations are durable on acknowledgement. Check each owner via
  // its normal request queue. A narrow stripe can exclude the directory inode.
  const auto range = Placement(directory, count);
  const auto home = static_cast<uint16_t>(directory);
  const size_t owners = range.Size() + (directory != kRoot && !range.Contains(home));
  std::array<Plan::Part, kMaxBatch> window{};
  for (size_t start = 0; start < owners; start += window.size()) {
    const size_t n = std::min(window.size(), owners - start);
    for (size_t j = 0; j < n; ++j) {
      const size_t slot = start + j;
      window[j].key = slot < range.Size() ? range.At(static_cast<uint16_t>(slot)) : home;
    }
    auto s = impl_->batches.Run({window.data(), n}, [&](const Plan::Part& part) {
      Reply reply;
      auto status = impl_->Call(part.key, {Op::CheckDirectory, directory}, reply);
      if (status.ok() && (reply.more || !reply.entries.empty() || !reply.results.empty() || !reply.data.empty()))
        return Error(KYTESTORE_PROTOCOL_ERROR);
      return status;
    });
    if (!s.ok()) return s;
  }
  return {};
}
Status InodeClient::GetDirectoryShards(Inode parent, std::vector<uint16_t>& out) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  const auto count = impl_->options.shard_count;
  if (!ValidDirectory(parent, count)) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto range = Placement(parent, count);
  out.resize(range.Size());
  for (uint16_t i = 0; i < range.Size(); ++i) out[i] = range.At(i);
  return {};
}
Status InodeClient::FileLock(OpenToken h, const sdk::AdvisoryLock& lock, sdk::AdvisoryLock* conflict) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!impl_->filesystem.inode_attributes || (h.token & kSingleWriterToken)) return Error(KYTESTORE_UNSUPPORTED);
  if (!locks::Valid(lock) || (conflict && lock.type == sdk::LockType::kUnlock))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  std::string reply;
  auto op = conflict ? Op::GetLock : Op::SetLock;
  auto s = impl_->Handle(h, {op, h.inode, "_", 0, locks::Encode(lock)}, &reply);
  if (s.ok() && conflict && !locks::Decode(reply, *conflict)) return Error(KYTESTORE_PROTOCOL_ERROR);
  return s;
}
Status InodeClient::GetAttributes(Inode id, sdk::InodeAttributes& out) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!ValidDirectory(id, impl_->options.shard_count)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!impl_->filesystem.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  auto ticket = impl_->admission.Try(Impl::kCallBytes);
  if (!ticket) return impl_->Reject();
  return impl_->CollectAttributes(id, out, Impl::AttributeSource::kFetchOwner);
}
Status InodeClient::SetAttributes(Inode id, const sdk::AttributeChange& change) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!ValidDirectory(id, impl_->options.shard_count)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!impl_->filesystem.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  if (!attributes::Valid(change)) return Error(KYTESTORE_INVALID_ARGUMENT);
  auto ticket = impl_->admission.Try(Impl::kCallBytes);
  if (!ticket) return impl_->Reject();
  Request r{Op::SetAttributes, id, "_", 0, attributes::Encode(change)};
  r.direct = true;
  Reply reply;
  return impl_->Call(id == kRoot ? 0 : uint16_t(id), r, reply);
}
Status InodeClient::Mkdir(Inode parent, std::string_view name, Entry& out, DirectoryOptions options) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!options.Valid(impl_->options.shard_count)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (options.stripe_count == DirectoryOptions::kAutomatic) {
    uint16_t width;
    auto s = impl_->routes.Width(width);
    if (!s.ok()) return s;
    options.stripe_count = width;
  }
  if (!options.attributes.Empty() && !impl_->filesystem.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  const auto op = options.stripe_count == 1 ? Op::Mkdir : Op::MkdirStriped;
  const uint16_t width =
      op == Op::Mkdir || options.stripe_count == DirectoryOptions::kAllShards ? 0 : options.stripe_count;
  return impl_->Component({op, parent, name, 0, attributes::Creation(options.attributes), width}, &out);
}
Status InodeClient::Mkdir(Inode parent, std::string_view name, Entry& out, DirectoryLayout layout) const {
  if (layout != DirectoryLayout::kLocal && layout != DirectoryLayout::kStriped)
    return Error(KYTESTORE_INVALID_ARGUMENT);
  auto op = layout == DirectoryLayout::kStriped ? Op::MkdirStriped : Op::Mkdir;
  return impl_ ? impl_->Component({op, parent, name}, &out) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::MakeNode(Inode parent, std::string_view name, sdk::SpecialNode node, sdk::CreationAttributes owner,
                             Entry& out) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!impl_->filesystem.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  if (!node.Valid() || !owner.Complete()) return Error(KYTESTORE_INVALID_ARGUMENT);
  auto s = impl_->Component(
      {Op::MakeNode, parent, name, node.device, attributes::Creation(owner), 0, static_cast<uint32_t>(node.kind)},
      &out);
  if (s.ok() && out.special != node) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  return s;
}
Status InodeClient::Symlink(Inode parent, std::string_view name, std::string_view target, Entry& out,
                            sdk::CreationAttributes owner) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!ValidLinkTarget(target)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!impl_->filesystem.symbolic_links) return Error(KYTESTORE_UNSUPPORTED);
  Entry created;
  if (!owner.Empty() && (!owner.Complete() || owner.mode != 0777)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!owner.Empty() && !impl_->filesystem.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  const uint64_t ids = owner.Empty() ? 0 : (uint64_t(owner.uid) << 32) | owner.gid;
  auto s = impl_->Component({Op::Symlink, parent, name, ids, target, 0, owner.Empty() ? 0u : kSymlinkOwner}, &created);
  if (!s.ok()) return s;
  if (!created.symlink || created.size != target.size()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  out = std::move(created);
  return {};
}
Status InodeClient::ReadLink(Inode parent, std::string_view name, std::string& target, Inode expected) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  std::string result;
  auto s = impl_->Component({Op::ReadLink, parent, name, expected}, nullptr, &result);
  if (!s.ok()) return s;
  if (!ValidLinkTarget(result)) return Error(KYTESTORE_PROTOCOL_ERROR);
  target = std::move(result);
  return {};
}
Status InodeClient::CreateFile(Inode parent, std::string_view name, Entry& out, std::string_view data) const {
  if (data.size() > kMaxFileBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  return impl_ ? impl_->Component({Op::Create, parent, name, 0, data}, &out) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::ShardFor(Inode parent, std::string_view name, uint16_t& shard) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!ValidDirectory(parent, impl_->options.shard_count) || !ValidName(name)) return Error(KYTESTORE_INVALID_ARGUMENT);
  shard = Route(parent, name, impl_->options.shard_count);
  return {};
}
Status InodeClient::ResolveName(Inode parent, std::string_view name, Entry& out) const {
  return impl_ ? impl_->Component({Op::Lookup, parent, name, 0, {}, 0, kLookupIdentity}, &out)
               : Error(KYTESTORE_CLOSED);
}
Status InodeClient::ResolveFile(Inode parent, std::string_view name, FileQuery query) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (query.reader) {
    if (!query.renewal || (query.attributes && !query.info)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (query.attributes && !impl_->filesystem.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
    const bool prefetch = impl_->resources.client.extent_cache_capacity_bytes && impl_->options.auto_renew_files;
    const auto plain = kOpenReader | (query.revision ? kOpenRevision : 0);
    Impl::OpenAttempt open{.fallback = query.info ? 0 : plain};
    open.flags = prefetch || query.info ? kOpenReader | kOpenRevision | kOpenInfo |
                                              (query.attributes ? kOpenAttributes : 0) | (prefetch ? kOpenLayout : 0)
                                        : plain;
    std::string bytes;
    const auto sent = std::chrono::steady_clock::now();
    auto s = impl_->Component({Op::OpenFile, parent, name, 0, {}, 0, open.flags}, nullptr, &bytes,
                              (open.flags & kOpenInfo) ? &open : nullptr);
    if (!s.ok()) return s;
    ReaderProof stamp;
    Entry resolved;
    OpenLayout hint;
    InodeAttributes header;
    if (open.flags & kOpenInfo) {
      if (!DecodeOpenInfo(bytes, impl_->options.shard_count, open.flags, *query.reader, stamp, resolved,
                          query.attributes ? &header : nullptr, open.flags & kOpenLayout ? &hint : nullptr) ||
          stamp.shard != open.shard || !hint.Fits(impl_->filesystem) || !impl_->routes.Matches(stamp.shard, open.epoch))
        return Error(KYTESTORE_OUTCOME_UNKNOWN);
      if (query.revision) *query.revision = stamp;
    } else if (!DecodeOpenReply(bytes, impl_->options.shard_count, plain, *query.reader, nullptr, query.revision))
      return Error(KYTESTORE_OUTCOME_UNKNOWN);

    if (open.expected && query.reader->inode != open.expected) return Error(KYTESTORE_OUTCOME_UNKNOWN);
    // Register first. A failed admission can only drop the hint. It must
    // never retry Open or leave an older alias able to refill kernel pages.
    *query.renewal = Track(*query.reader, sent);
    if (open.flags & kOpenLayout)
      impl_->tokens->InstallOpen(open.epoch, open.generation, *query.reader, resolved, hint, sent, query.reopen);
    else if (query.reopen)
      Reopen(query.reader->inode);
    if (query.info) {
      resolved.name = name;
      *query.info = std::move(resolved);
      // A caller can supply a name borrowed from either output object.
      if (query.attributes) *query.attributes = std::move(header);
    }
    return {};
  }
  if (!query.info || query.revision) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (!query.attributes) return impl_->Component({Op::Lookup, parent, name}, query.info);
  if (!impl_->filesystem.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  // The inode owner returns the POSIX header in the same FIFO slot.
  // Only a striped directory can need additional remote observations.
  std::string bytes;
  auto s = impl_->Component({Op::StatNode, parent, name}, query.info, &bytes);
  if (!s.ok()) return s;
  if (!attributes::DecodeReply(bytes, *query.attributes)) return Error(KYTESTORE_PROTOCOL_ERROR);
  return query.info->directory
             ? impl_->CollectAttributes(query.info->inode, *query.attributes, Impl::AttributeSource::kFromLookup)
             : Status{};
}
Status InodeClient::ReadFile(Inode parent, std::string_view name, std::string& data) const {
  return impl_ ? impl_->Component({Op::Read, parent, name}, nullptr, &data) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::WriteFile(Inode parent, std::string_view name, std::string_view data) const {
  if (data.size() > kMaxFileBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  return impl_ ? impl_->Component({Op::Write, parent, name, 0, data}) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::PRead(Inode p, std::string_view n, uint64_t start, uint32_t length, std::string& out) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  return impl_->Component({Op::PRead, p, n, start, {}, 0, length}, nullptr, &out);
}
Status InodeClient::PWrite(Inode p, std::string_view n, uint64_t start, std::string_view data) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (data.size() > kMaxRangeBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  return impl_->Component({Op::PWrite, p, n, start, data});
}
Status InodeClient::Append(Inode p, std::string_view n, std::string_view data, uint64_t& offset) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (data.size() > kMaxRangeBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  std::string result;
  auto s = impl_->Component({Op::Append, p, n, 0, data}, nullptr, &result);
  if (!s.ok()) return s;
  Decoder d(result);
  auto value = d.U64();
  if (!d.Done() || value > INT64_MAX - data.size()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  offset = value;
  return {};
}
Status InodeClient::SetTimes(Inode p, std::string_view name, uint64_t time) const {
  return impl_ ? impl_->Component({Op::SetTimes, p, name, time}) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::SetModificationTime(Inode file, uint64_t modified) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  auto ticket = impl_->admission.Try(Impl::kCallBytes);
  if (!ticket) return impl_->Reject();
  // Use the same direct RPC as a cross-shard SetTimes redirect. Resolving the
  // old name again could change the timestamp of a replacement inode.
  Request edit{Op::SetTimes, file, "_", modified};
  edit.direct = true;
  Reply reply;
  return impl_->Call(static_cast<uint16_t>(file), edit, reply);
}
Status InodeClient::Truncate(Inode p, std::string_view n, uint64_t size, bool shrink_only) const {
  return impl_ ? impl_->Component({Op::Truncate, p, n, size, {}, 0, shrink_only ? kShrinkOnly : 0})
               : Error(KYTESTORE_CLOSED);
}
Status InodeClient::GetWriterLease(Inode parent, std::string_view name, WriterLease& out) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  std::string bytes;
  auto s = impl_->Component({Op::GetWriterLease, parent, name}, nullptr, &bytes);
  if (!s.ok()) return s;
  return DecodeWriterLease(bytes, impl_->options.shard_count, out) ? Status{} : Error(KYTESTORE_PROTOCOL_ERROR);
}
Status InodeClient::RecoverLease(Inode parent, std::string_view name, Inode inode, uint64_t grant) const {
  return impl_ ? impl_->Component({Op::RecoverLease, parent, name, inode, EncodeGrant(grant)})
               : Error(KYTESTORE_CLOSED);
}
Status InodeClient::OpenFile(Inode parent, std::string_view name, OpenToken& out, OpenOptions options, bool replace,
                             uint64_t* eof, ReaderProof* revision, bool write_pin) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!ValidOpenOptions(options)) return Error(KYTESTORE_INVALID_ARGUMENT);
  std::string data;
  auto flags =
      OpenFlags(options) | (replace ? kOpenReplace : 0) | (eof ? kOpenAtEnd : 0) | (revision ? kOpenRevision : 0);
  if (write_pin) flags |= kOpenWritePin;
  if (!options.attributes.Empty() && !impl_->filesystem.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
  auto s = impl_->Component({Op::OpenFile, parent, name, 0, attributes::Creation(options.attributes), 0, flags},
                            nullptr, &data);
  if (replace && s.code == KYTESTORE_UNSUPPORTED) {
    // A moved name or hard link can point to another owner. Stage an empty
    // file with a writer grant, then publish it using the existing atomic
    // rename protocol. Never truncate the victim or copy its contents.
    Entry old;
    s = ResolveName(parent, name, old);
    if (!s.ok()) return s;
    if (old.directory || static_cast<uint16_t>(old.inode) == Route(parent, name, impl_->options.shard_count))
      return Error(KYTESTORE_CONFLICT);
    std::random_device random;
    const auto temp = ".neofs-create-" + std::to_string(random()) + "-" + std::to_string(random());
    options.exclusive = true;
    OpenToken fresh;
    s = OpenFile(parent, temp, fresh, options);
    if (!s.ok()) return s;
    // A staged name can be listed. Guard its identity at both publication
    // and cleanup. Never remove the destination after an uncertain reply.
    Request edit{Op::Replace, parent, temp, parent, std::string(name), kOpenReplace | (flags & kOpenSingleWriter)};
    s = impl_->EditName(edit, fresh.inode);
    if (!s.ok()) {
      RemoveChecked(parent, Entry{temp, fresh.inode, false, 0});
      CloseFile(fresh);
      return s;
    }
    out = fresh;
    return {};
  }
  if (!s.ok()) return s;
  if (!DecodeOpenReply(data, impl_->options.shard_count, flags, out, eof, revision))
    return Error(KYTESTORE_OUTCOME_UNKNOWN);
  return {};
}
Status InodeClient::AcquireWriter(OpenToken pin, sdk::WriterMode mode, OpenToken& out) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!IsWritePin(pin.token) || (mode != sdk::WriterMode::kShared && mode != sdk::WriterMode::kExclusive))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  Request r{Op::OpenFile};
  if (mode == sdk::WriterMode::kExclusive) r.limit = kOpenSingleWriter;
  std::string data;
  auto s = impl_->Handle(pin, r, &data);
  if (!s.ok()) return s;
  OpenToken key;
  if (!DecodeOpenReply(data, impl_->options.shard_count, r.limit, key) || key.inode != pin.inode)
    return Error(KYTESTORE_OUTCOME_UNKNOWN);
  out = key;
  return {};
}
Status InodeClient::SeekExtent(OpenToken h, uint64_t offset, SeekWhence whence, uint64_t& result) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (whence != SeekWhence::kData && whence != SeekWhence::kHole) return Error(KYTESTORE_INVALID_ARGUMENT);
  Request request{Op::SeekExtent, h.inode, "_", offset, {}, whence == SeekWhence::kData ? kSeekData : kSeekHole};
  std::string bytes;
  auto s = impl_->Handle(h, std::move(request), &bytes);
  if (!s.ok()) return s;
  return DecodeSeekResult(bytes, offset, whence, result);
}
Status InodeClient::FStat(OpenToken h, FileInfo& out, sdk::InodeAttributes* fields) const {
  if (fields) {
    if (!impl_) return Error(KYTESTORE_CLOSED);
    if (!impl_->filesystem.inode_attributes) return Error(KYTESTORE_UNSUPPORTED);
    std::string bytes;
    auto s = impl_->Handle(h, {Op::StatNode}, &bytes, &out);
    if (s.ok() && !attributes::DecodeReply(bytes, *fields)) return Error(KYTESTORE_PROTOCOL_ERROR);
    return s;
  }
  return impl_ ? impl_->Handle(h, {Op::Lookup}, nullptr, &out) : Error(KYTESTORE_CLOSED);
}
std::shared_ptr<void> InodeClient::Track(OpenToken key, std::chrono::steady_clock::time_point sent) const {
  return impl_ ? impl_->tokens->Opens().Track(key, sent, impl_->options.auto_renew_files) : nullptr;
}
bool InodeClient::ReaderClosed(OpenToken h) const { return impl_ && impl_->tokens->Opens().ReaderClosed(h); }
Status InodeClient::RenewFile(OpenToken h) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  // Explicit renewals must respect the same recovery fence as the timer.
  if (auto code = impl_->tokens->Opens().Failure(h)) return Error(code);
  return impl_->Handle(h, {Op::RenewFile});
}
Status InodeClient::Flush(OpenToken h) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  return h.token & kSingleWriterToken ? impl_->writer->Flush(static_cast<uint16_t>(h.inode), h) : Status{};
}
bool InodeClient::ReleaseReader(OpenToken h) const {
  return impl_ && ValidHandle(h, impl_->options.shard_count) && impl_->tokens->ReleaseReader(h);
}
Status InodeClient::CloseFile(OpenToken h) const {
  return impl_ ? impl_->Handle(h, {Op::CloseFile}) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::PRead(OpenToken h, uint64_t offset, uint32_t length, std::string& out) const {
  return impl_ ? impl_->Handle(h, {Op::PRead, h.inode, "", offset, "", length}, &out) : Error(KYTESTORE_CLOSED);
}
uint64_t InodeClient::ReadFence(Inode inode) const {
  uint64_t fence = 0;
  return impl_ && impl_->routes.Epoch(static_cast<uint16_t>(inode), fence).ok() ? fence : 0;
}
Status InodeClient::ReadStream(OpenToken h, uint64_t start, size_t length, std::string& out, uint32_t limit) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  auto read = [&](std::string& data) {
    return internal::ReadStream(
        h, start, length, data, limit, impl_->RpcItems(Op::ReadRanges),
        [&](uint64_t offset, uint32_t n, std::string& part) { return PRead(h, offset, n, part); },
        [&](const Request& request, size_t bytes, Reply& reply) -> std::optional<Status> {
          auto ticket = impl_->admission.Try(Impl::kCallBytes + bytes + 1024 * request.batch.size());
          if (!ticket) return std::nullopt;
          return impl_->Call(static_cast<uint16_t>(h.inode), request, reply);
        });
  };
  if (!limit || length <= std::min(limit, kMaxRangeBytes)) return read(out);
  std::string result;
  auto s = ReadUnderGrant([&] { return ReadFence(h.inode); }, [&] { return read(result); });
  if (s.ok()) out.swap(result);
  return s;
}
Status InodeClient::PWrite(OpenToken h, uint64_t offset, std::string_view bytes, bool more) const {
  if (bytes.size() > kMaxRangeBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  Request r{Op::PWrite, h.inode, "", offset};
  r.frame = bytes;
  return impl_ ? impl_->Handle(h, std::move(r), nullptr, nullptr, false, more) : Error(KYTESTORE_CLOSED);
}
std::optional<Status> InodeClient::TryAppend(std::span<const Request> rows) const {
  if (!impl_ || rows.empty()) return std::nullopt;
  const auto shard = static_cast<uint16_t>(rows.front().parent);
  auto ticket = impl_->admission.Try(Impl::kCallBytes + rows.size() * 512);
  if (!ticket) return std::nullopt;
  std::vector<Inode> files;
  files.reserve(rows.size());
  OpenToken previous{};
  for (const auto& r : rows) {
    OpenToken h{r.parent, r.token};
    if (r.op != Op::PWrite || !r.direct || !r.batch.empty() || !(h.token & kSingleWriterToken) ||
        static_cast<uint16_t>(r.parent) != shard || !Validate(r, shard, impl_->options.shard_count).ok())
      return std::nullopt;
    if (h.token == previous.token && h.inode == previous.inode) continue;
    if (!ValidHandle(h, impl_->options.shard_count) || !impl_->tokens->Live(h)) return std::nullopt;
    files.push_back(h.inode);
    previous = h;
  }
  auto result = impl_->writer->TryAppend(shard, rows);
  if (result) impl_->tokens->Edited(shard, Op::PWrite, {.files = files}, result->ok());
  return result;
}
Status InodeClient::MultiPWrite(OpenToken h, std::span<const WriteRange> ranges, bool grouped) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (ranges.empty() || ranges.size() > kMaxBatch) return Error(KYTESTORE_INVALID_ARGUMENT);
  Request request{Op::PWrite, h.inode};
  request.batch.reserve(ranges.size());
  for (const auto& range : ranges) request.batch.push_back(BatchItem::Borrow(WriteOffset(range.offset), range.data));
  return impl_->Handle(h, std::move(request), nullptr, nullptr, grouped);
}
Status InodeClient::Append(OpenToken h, std::string_view bytes, uint64_t& offset) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (bytes.size() > kMaxRangeBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  std::string data;
  Request r{Op::Append, h.inode};
  r.frame = bytes;
  auto s = impl_->Handle(h, std::move(r), &data);
  if (!s.ok()) return s;
  Decoder d(data);
  auto start = d.U64();
  if (!d.Done() || start > INT64_MAX - bytes.size()) return Error(KYTESTORE_OUTCOME_UNKNOWN);
  offset = start;
  return {};
}
Status InodeClient::Truncate(OpenToken h, uint64_t size) const {
  return impl_ ? impl_->Handle(h, {Op::Truncate, h.inode, "", size}) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::AllocateRange(OpenToken h, uint64_t offset, uint64_t length, sdk::RangeMode mode) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!ValidAllocation(offset, length, mode)) return Error(KYTESTORE_INVALID_ARGUMENT);
  Encoder e;
  e.U64(length);
  return impl_->Handle(h, {Op::AllocateRange, h.inode, "", offset, std::move(e.bytes), static_cast<uint32_t>(mode)});
}
Status InodeClient::FreezeDirectory(Inode parent, const Entry& child) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (!child.directory || !Sequence(child.inode)) return Error(KYTESTORE_INVALID_ARGUMENT);
  auto ticket = impl_->admission.Try(Impl::kCallBytes);
  if (!ticket) return impl_->Reject();
  return impl_->EditName({Op::FreezeDirectory, parent, child.name, 0, RemovalGuard(child.inode)});
}
Status InodeClient::RemoveChecked(Inode parent, const Entry& child, bool frozen) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (child.directory) {
    // An ordinary empty directory usually has a single local owner. Only a
    // distributed layout or a durable recursive freeze needs the coordinator.
    if (!frozen && !IsStriped(child.inode) &&
        Route(parent, child.name, impl_->options.shard_count) == static_cast<uint16_t>(child.inode))
      return impl_->Component({Op::Rmdir, parent, child.name, 0, RemovalGuard(child.inode)});
    auto ticket = impl_->admission.Try(Impl::kCallBytes);
    if (!ticket) return impl_->Reject();
    return impl_->EditName({Op::Rmdir, parent, child.name, 0, RemovalGuard(child.inode)});
  }
  return impl_->Component({Op::Unlink, parent, child.name, 0, RemovalGuard(child.inode)});
}
Status InodeClient::UnlinkChecked(Inode parent, std::span<const Entry> entries) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  std::vector<FileInput> files;
  for (const auto& item : entries) {
    if (!item.directory) files.push_back({item.name, RemovalGuard(item.inode)});
  }
  if (files.empty()) return {};
  std::vector<BatchResult> rows;
  auto s = impl_->Batch(Op::Unlink, parent, files, rows);
  if (!s.ok()) return s;
  for (const auto& row : rows)
    if (!row.status.ok()) return row.status;
  return {};
}
Status InodeClient::Unlink(Inode parent, std::string_view name) const {
  return impl_ ? impl_->Component({Op::Unlink, parent, name}) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::Rmdir(Inode parent, std::string_view name) const {
  return impl_ ? impl_->Component({Op::Rmdir, parent, name}) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::Link(Inode parent, std::string_view name, Inode dest, std::string_view target,
                         Inode expected) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  // The FUSE source is an inode. Validate the cached name under Prepare
  // even if both names currently route to the same owner.
  if (expected) {
    auto ticket = impl_->admission.Try(Impl::kCallBytes);
    if (!ticket) return impl_->Reject();
    return impl_->EditName({Op::Link, parent, std::string(name), dest, std::string(target)}, expected);
  }
  return impl_->Component({Op::Link, parent, name, dest, target});
}
Status InodeClient::Rename(Inode parent, std::string_view name, Inode dest, std::string_view target,
                           RenameMode mode) const {
  if (mode != RenameMode::kNoReplace && mode != RenameMode::kReplace) return Error(KYTESTORE_INVALID_ARGUMENT);
  auto op = mode == RenameMode::kReplace ? Op::Replace : Op::Rename;
  return impl_ ? impl_->Component({op, parent, name, dest, target}) : Error(KYTESTORE_CLOSED);
}

Status InodeClient::ListFiles(Inode dir, std::string_view cursor, uint32_t limit, Listing& out,
                              std::vector<std::optional<sdk::InodeAttributes>>* headers) const {
  return impl_ ? impl_->Walk(dir, {}, cursor, limit, out, headers) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::ListShard(Inode dir, uint16_t shard, std::string_view cursor, uint32_t limit, Listing& out) const {
  return impl_ ? impl_->Walk(dir, shard, cursor, limit, out) : Error(KYTESTORE_CLOSED);
}
static constexpr uint8_t kCursorVersion = 4;
static std::string EncodeCursor(const Options& o, Inode dir, uint16_t shard, bool single, std::string_view after) {
  Encoder e;
  e.U8(kCursorVersion);
  e.U8(single);
  e.U16(o.namespace_id);
  e.U16(o.shard_count);
  e.U64(dir);
  e.U16(shard);
  e.String(after);
  e.U64(DirectoryHash(after));
  return std::move(e.bytes);
}
std::string InodeClient::CursorAfter(Inode dir, std::string_view name) const {
  const auto& o = impl_->options;
  return EncodeCursor(o, dir, Route(dir, name, o.shard_count), false, name);
}
Status InodeClient::Impl::Walk(Inode dir, std::optional<uint16_t> requested, std::string_view cursor, uint32_t limit,
                               Listing& out, std::vector<std::optional<sdk::InodeAttributes>>* headers) const {
  auto ticket = admission.Try(kCallBytes);
  if (!ticket) return Reject();
  const auto& o = options;
  if (!limit || limit > kMaxList || !ValidDirectory(dir, o.shard_count)) return Error(KYTESTORE_INVALID_ARGUMENT);
  const auto range = Placement(dir, o.shard_count);
  if (requested && !range.Contains(*requested)) return Error(KYTESTORE_INVALID_ARGUMENT);
  uint16_t slot = requested ? range.Slot(*requested) : 0;
  uint16_t shard = range.At(slot);
  std::string after;
  if (!cursor.empty()) {
    if (cursor.size() < 4 || cursor.size() > kNameLimit + 32) return Error(KYTESTORE_INVALID_ARGUMENT);
    Decoder d(cursor);
    if (d.U8() != kCursorVersion || d.U8() != requested.has_value() || d.U16() != o.namespace_id ||
        d.U16() != o.shard_count || d.U64() != dir)
      return Error(KYTESTORE_INVALID_ARGUMENT);
    shard = d.U16();
    after = d.String(kNameLimit);
    slot = range.Slot(shard);
    if (d.U64() != DirectoryHash(after) ||
        (!after.empty() && (!ValidName(after) || Route(dir, after, o.shard_count) != shard)) || !d.Done() ||
        slot == range.Size() || (requested && *requested != shard))
      return Error(KYTESTORE_INVALID_ARGUMENT);
  }
  Listing result;
  std::vector<std::optional<sdk::InodeAttributes>> attributes_page;
  if (headers) attributes_page.reserve(limit);
  // Walk one shard at a time. A partial response must never advance the caller's cursor on a later shard error.
  for (;;) {
    uint32_t budget = limit - result.entries.size();
    Reply r;
    auto s = Call(shard, {Op::List, dir, after, 0, {}, budget | (headers ? kListWithAttributes : 0)}, r);
    if (!s.ok()) return s;
    if (r.entries.size() > budget || (r.more && r.entries.size() != budget)) return Error(KYTESTORE_PROTOCOL_ERROR);
    if (headers) {
      Decoder d(r.data);
      for (const auto& entry : r.entries) {
        auto image = d.String(kMaxFileBytes);
        auto& row = attributes_page.emplace_back();
        if (entry.directory || uint16_t(entry.inode) != shard) {
          if (!image.empty()) return Error(KYTESTORE_PROTOCOL_ERROR);
        } else if (!attributes::DecodeReply(image, row.emplace()) || !row->extended.empty() || row->subdirectories)
          return Error(KYTESTORE_PROTOCOL_ERROR);
      }
      if (!d.Done()) return Error(KYTESTORE_PROTOCOL_ERROR);
    }
    for (auto& e : r.entries) result.entries.emplace_back(std::move(e));
    if (!r.more) {
      if (requested || slot + 1 == range.Size()) break;
      shard = range.At(++slot);
      after.clear();
    } else
      after = result.entries.back().name;
    if (result.entries.size() == limit) {
      result.next = EncodeCursor(o, dir, shard, requested.has_value(), after);
      break;
    }
  }
  if (headers) *headers = std::move(attributes_page);
  out = std::move(result);
  return {};
}
Status InodeClient::ReadRanges(OpenToken handle, std::span<const ReadRange> ranges,
                               std::vector<std::string>& out) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  ExactReads reads;
  auto s = ExactReads::Build(ranges, reads);
  if (!s.ok()) return s;
  // Reserve the entire window and the largest possible reassembly scratch.
  // The client's normal dispatcher owns concurrency, queueing and retry.
  const auto max_part = std::min<size_t>(reads.bytes, impl_->resources.parallelism * kRangeReplyBytes);
  auto ticket = impl_->admission.Try(Impl::kCallBytes + reads.bytes + max_part + 1024 * reads.parts.size());
  if (!ticket) return impl_->Reject();
  const auto shard = static_cast<uint16_t>(handle.inode);
  Plan plan;
  for (size_t i = 0; i < reads.parts.size(); ++i) plan.Add(shard, i);
  const auto groups = plan.Split(reads.BatchLimit(impl_->RpcItems(Op::ReadRanges)), kRangeReplyBytes,
                                 [&](size_t i) { return reads.parts[i].length; });
  const auto token = EncodeHandle(handle);
  auto build = [&](const Plan::Part& group) {
    Request request{Op::ReadRanges};
    request.direct = request.handle_ranges = true;
    request.batch.reserve(group.indices.size());
    for (auto i : group.indices) {
      const auto& part = reads.parts[i];
      request.batch.emplace_back(token, RangeSpec(part.offset, part.length));
    }
    return request;
  };
  std::vector<std::string> result(ranges.size());
  for (size_t i = 0; i < ranges.size(); ++i)
    if (ranges[i].length > kMaxRangeBytes) result[i].resize(ranges[i].length);
  auto apply = [&](const Plan::Part& group, const Request& req, Status status, Reply& reply) -> Status {
    if (!status.ok()) return status;
    status = CheckHandleRanges(req, reply);
    if (!status.ok()) return status;
    for (size_t j = 0; j < group.indices.size(); ++j) {
      auto& item = reply.results[j];
      if (!item.status.ok()) return item.status;
      const auto i = group.indices[j];
      const auto& part = reads.parts[i];
      if (item.data.size() != part.length) return Error(KYTESTORE_READ_PAST_END);
      const auto& input = ranges[part.index];
      auto& data = result[part.index];
      if (input.length == part.length)
        data = std::move(item.data);
      else
        item.data.copy(data.data() + (part.offset - input.offset), part.length);
    }
    return {};
  };
  auto read = [&] {
    return impl_->batches.Read(
        groups, build, [&](uint16_t owner, const Request& req, Reply& reply) { return impl_->Call(owner, req, reply); },
        apply);
  };
  s = groups.size() < 2 ? read() : ReadUnderGrant([&] { return ReadFence(handle.inode); }, read);
  if (!s.ok()) return s;
  out.swap(result);
  return {};
}
Status InodeClient::MultiPRead(Inode parent, const std::vector<RangeInput>& ranges,
                               std::vector<BatchResult>& out) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  size_t bytes = 0;
  auto shards = impl_->options.shard_count;
  auto s = internal::RangeBudget(parent, shards, ranges, bytes);
  if (!s.ok()) return s;
  auto ticket = impl_->admission.Try(bytes + 1024 * ranges.size() + Impl::kCallBytes);
  if (!ticket) return impl_->Reject();
  return internal::ReadRanges(
      impl_->batches, parent, shards, ranges, out, impl_->duplicates, impl_->resources.client.max_reads_per_rpc,
      [&](uint16_t shard, const Request& req, Reply& reply) { return impl_->Call(shard, req, reply); });
}
Status InodeClient::LookupMany(Inode parent, const std::vector<std::string>& names, std::vector<BatchResult>& out,
                               ReadOrder order) const {
  if (order != ReadOrder::kInput && order != ReadOrder::kDirectoryHash) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_ ? impl_->Batch(Op::Lookup, parent, names, out, order) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::PRead(Inode parent, const std::vector<std::string>& names, std::vector<BatchResult>& out,
                          ReadOrder order) const {
  if (order != ReadOrder::kInput && order != ReadOrder::kDirectoryHash) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_ ? impl_->Batch(Op::Read, parent, names, out, order) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::CreateFiles(Inode parent, const std::vector<FileInput>& files,
                                std::vector<BatchResult>& out) const {
  return impl_ ? impl_->Batch(Op::Create, parent, files, out) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::IngestFiles(Inode parent, const std::vector<std::string>& paths, std::vector<BatchResult>& out,
                                IngestOptions options) const {
  return impl_ ? impl_->Ingest(parent, paths, out, options) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::IngestFiles(Inode parent, const std::vector<FileSource>& files, std::vector<BatchResult>& out,
                                IngestOptions options) const {
  return impl_ ? impl_->Ingest(parent, files, out, options) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::WriteFiles(Inode parent, const std::vector<FileInput>& files, std::vector<BatchResult>& out) const {
  return impl_ ? impl_->Batch(Op::Write, parent, files, out) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::RenameMany(Inode parent, Inode dest, const std::vector<RenameInput>& moves,
                               std::vector<BatchResult>& out, RenameMode mode) const {
  if (mode != RenameMode::kNoReplace && mode != RenameMode::kReplace) return Error(KYTESTORE_INVALID_ARGUMENT);
  auto op = mode == RenameMode::kReplace ? Op::Replace : Op::Rename;
  if (!impl_) return Error(KYTESTORE_CLOSED);
  if (moves.empty() || moves.size() > kMaxRenameBatch) return Error(KYTESTORE_INVALID_ARGUMENT);
  auto ticket = impl_->admission.Try(Impl::kCallBytes + internal::kRenameItemBytes * moves.size());
  if (!ticket) return impl_->Reject();
  return internal::RenameMany(
      impl_->batches, op, parent, dest, impl_->options.shard_count, moves, out,
      [&](uint16_t owner, const Request& req, Reply& reply) { return impl_->Call(owner, req, reply); });
}
Status InodeClient::UnlinkMany(Inode parent, const std::vector<std::string>& names,
                               std::vector<BatchResult>& out) const {
  return impl_ ? impl_->Batch(Op::Unlink, parent, names, out) : Error(KYTESTORE_CLOSED);
}
Status InodeClient::GetStats(uint16_t shard, Stats& out) const {
  if (!impl_) return Error(KYTESTORE_CLOSED);
  auto ticket = impl_->admission.Try(Impl::kCallBytes);
  if (!ticket) return impl_->Reject();
  Reply r;
  auto s = impl_->Call(shard, {Op::Stats}, r);
  if (!s.ok()) return s;
  Stats next;
  if (!DecodeStats(r.data, next)) return Error(KYTESTORE_PROTOCOL_ERROR);
  out = next;
  return {};
}
void InodeClient::Reopen(Inode id) const { impl_->tokens->Reopen(id); }
kytestore::BlobSdkRuntime InodeClient::Runtime() const { return impl_ ? impl_->runtime : kytestore::BlobSdkRuntime{}; }

uint64_t InodeClient::PeerId() const { return impl_ ? impl_->peer.Info().sdk_id : 0; }
components::Admission& InodeClient::WorkBudget() { return impl_->admission; }
ClientStats InodeClient::GetClientStats() const {
  if (!impl_) return {};
  const auto& r = impl_->resources;
  ClientStats stats{.read_rpcs = impl_->read_rpcs.load(),
                    .duplicates = impl_->duplicates.load(),
                    .rejected = impl_->rejected.load(),
                    .parallelism = r.parallelism,
                    .max_calls = r.max_calls,
                    .work_bytes = r.work_bytes,
                    .create_rpcs = impl_->create_rpcs.load(),
                    .peer_rpcs = impl_->peer_rpcs.load(),
                    .settings = r.client,
                    .async_peer_rpcs = impl_->asynchronous.load()};
  impl_->writer->Statistics(stats);
  impl_->data.Statistics(stats);
  impl_->tokens->Statistics(stats);
  stats.space_queries = impl_->space_queries.load();
  stats.space_cache_hits = impl_->space_hits.load();
  stats.space_failures = impl_->space_failures.load();
  stats.space_incomplete = impl_->space_incomplete.load();
  return stats;
}
}  // namespace neofs::sdk::internal
