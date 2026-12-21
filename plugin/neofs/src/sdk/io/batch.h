#pragma once

#include "protocol.h"
#include "sdk/io/source.h"
#include "sdk/rpc/read_rpc.h"

namespace neofs::sdk::internal {

// Input names and bytes remain caller-owned. Budget for a result (including a copied
// 255-byte name), its sort keys, index nodes, slice descriptor and error status.
// Each participating lane reserves its frame separately.
inline constexpr size_t kIngestItemBytes = 768;
inline bool ValidIngestOptions(IngestOptions o) {
  return (!o.rpc_buffer_bytes ||
          (*o.rpc_buffer_bytes >= kMaxRangeBytes && *o.rpc_buffer_bytes <= kMaxIngestRpcBytes)) &&
         (!o.max_files_per_rpc || (*o.max_files_per_rpc && *o.max_files_per_rpc <= kMaxIngestRpcFiles));
}
static_assert(sizeof(BatchResult) + kNameLimit + sizeof(Plan::Part) + sizeof(Status) + 256 <= kIngestItemBytes);

// Use the same layout when reading back an ingest window. All names remain caller-owned.
inline auto ByHash(std::span<const uint64_t> ranks, auto name) {
  return [ranks, name](size_t a, size_t b) {
    if (ranks[a] != ranks[b]) return ranks[a] < ranks[b];
    return std::string_view(name(a)) < std::string_view(name(b));
  };
}

// Plan by position and rank without reading any payload. A hash collision
// orders by the complete component, so duplicates are adjacent.
inline Status PlanIngest(Inode parent, uint16_t shards, const auto& files, Plan& plan) {
  if (!shards || files.empty() || files.size() > kMaxIngestBatch || !ValidDirectory(parent, shards))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  std::vector<uint64_t> ranks;
  ranks.reserve(files.size());
  for (size_t i = 0; i < files.size(); ++i) {
    const auto& file = files[i];
    if (!ValidName(file.name)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!Readable(file)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (Size(file) > INT64_MAX) return Error(KYTESTORE_REQUEST_TOO_LARGE);
    const auto rank = DirectoryHash(file.name);
    ranks.push_back(rank);
    plan.Add(RouteRank(parent, rank, shards), i);
  }
  if (!plan.SortUnique(ByHash(ranks, [&](size_t i) -> std::string_view { return files[i].name; })))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  return {};
}

// Validate the whole slice before exposing any of it. A malformed mutation reply
// cannot establish whether the owner committed. Keep the original slot mapping.
inline Status Scatter(Op op, const Plan::Part& part, Status status, Reply& reply, std::span<BatchResult> ordered,
                      auto input) {
  const bool attributes = op == Op::Lookup || op == Op::Read || op == Op::Create;
  if (status.ok()) {
    bool valid = reply.results.size() == part.indices.size();
    for (size_t j = 0; valid && j < reply.results.size(); ++j) {
      const auto& r = reply.results[j];
      if (!r.status.ok()) continue;
      if (bool(r.entry.inode) != attributes ||
          (op == Op::Create && r.entry.inode && static_cast<uint16_t>(r.entry.inode) != part.key))
        valid = false;
      if (op == Op::Read ? (r.entry.directory || r.data.size() != r.entry.size) : !r.data.empty()) valid = false;
      if (op == Op::Create && (r.entry.directory || r.entry.size != Size(input(j)))) valid = false;
    }
    if (!valid) status = Error(Mutates(op) ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_PROTOCOL_ERROR);
  }
  for (size_t j = 0; j < part.indices.size(); ++j) {
    auto& result = ordered[part.indices[j]];
    if (!status.ok()) {
      result.status = status;
      continue;
    }
    result = std::move(reply.results[j]);
    if (result.status.ok() && attributes) result.entry.name = input(j).name;
  }
  return status;
}

// Share the same bounded coroutines across ingest, ordered mutations and reads.
// The transport supplies one decoded reply or one failure for each submitted slice.
class Dispatcher {
 public:
  explicit Dispatcher(size_t parallelism, kytestore::BlobSdkRuntime runtime = {},
                      const ReadTransport* transport = nullptr)
      : parallelism_(parallelism),
        transport_(transport),
        fanout_(std::move(runtime)),
        window_(parallelism, transport, fanout_) {}

  Status Read(std::span<const Plan::Part> parts, auto build, auto call, auto apply) {
    // Keep isolated synchronous calls on the caller. A wider plan can overlap
    // TCP waits without borrowing helpers from mutations.
    if (transport_ && parts.size() > 1 && parallelism_ > 1) return window_.Run(parts, build, apply);
    return Run(parts, [&](const auto& part) {
      auto request = build(part);
      Reply reply;
      auto status = call(part.key, request, reply);
      return apply(part, request, std::move(status), reply);
    });
  }

  // All active lanes own disjoint output slots. Report the first failed slice in
  // plan order after draining other owners, even when one of them is unreachable.
  Status Run(std::span<const Plan::Part> groups, auto issue, const std::function<bool()>& reserve_helper = {},
             components::FanoutGroup* input = nullptr) {
    return Parallel(
        groups.size(), [&](size_t n) { return issue(groups[n]); }, reserve_helper, input);
  }

  // Blob reads share the same finite pool as metadata work. A nested call
  // can make progress on its own lane even when every helper is occupied.
  Status Parallel(size_t count, auto issue, const std::function<bool()>& reserve_helper = {},
                  components::FanoutGroup* input = nullptr) {
    if (count == 1) return issue(0);
    std::vector<Status> errors(count);
    fanout_.Run(
        count, parallelism_, [&](size_t n) { errors[n] = issue(n); }, reserve_helper, input);
    for (const auto& error : errors)
      if (!error.ok()) return error;
    return {};
  }

  template <typename Input>
  Status Ingest(Inode parent, uint16_t shards, const std::vector<Input>& files, std::vector<BatchResult>& out,
                auto send, IngestOptions options = {},
                uint32_t rpc_merge_filesize_upper_limit = kDefaultRpcMergeFileSizeUpperLimit,
                uint32_t max_stride = kUploadBytes, const std::function<bool(uint64_t)>& reserve_lane = {},
                const std::function<bool(uint16_t)>& large_upload = {}) {
    if (!ValidIngestOptions(options)) return Error(KYTESTORE_INVALID_ARGUMENT);
    Plan plan;
    auto s = PlanIngest(parent, shards, files, plan);
    if (!s.ok()) return s;
    const auto budget = options.rpc_buffer_bytes.value_or(kMaxIngestRpcBytes);
    const auto limit = std::min(budget, rpc_merge_filesize_upper_limit);
    const auto stride = std::min(max_stride, budget - budget % kMaxRangeBytes);
    auto small = [&](size_t i) { return Size(files[i]) <= limit; };
    // A large upload must not cut two adjacent runs of small files into separate RPCs.
    plan.Partition(small);
    auto groups = plan.Split(options.max_files_per_rpc.value_or(kMaxIngestRpcFiles), budget,
                             [&](size_t i) { return small(i) ? std::max<uint64_t>(Size(files[i]), 1) : budget; });
    if (groups.empty()) return Error(KYTESTORE_REQUEST_TOO_LARGE);
    // Reserve the largest actual frame for the calling thread, then only for
    // helpers this call really acquires. Concurrent callers share the same pool.
    uint64_t peak = 0;
    if (reserve_lane) {
      for (const auto& group : groups) {
        uint64_t payload = 0;
        for (auto index : group.indices)
          payload += small(index) ? Size(files[index]) : std::min<uint64_t>(stride, Size(files[index]));
        peak = std::max(peak, payload);
      }
      if (!reserve_lane(peak)) return Error(KYTESTORE_BUSY);
    }
    std::vector<BatchResult> ordered(files.size());
    components::FanoutGroup input;
    s = Run(
        groups,
        [&](const Plan::Part& part) {
          const auto i = part.indices.front();
          if (!small(i)) {
            auto frame = stride;
            if (frame > kLegacyUploadBytes && large_upload && !large_upload(part.key)) frame = kLegacyUploadBytes;
            return Transfer(parent, part.key, files[i], ordered[i], send, frame, input);
          }
          size_t bytes = 0;
          for (auto index : part.indices) bytes += 8 + files[index].name.size() + Size(files[index]);
          Encoder frame;
          const size_t count = BeginCreate(frame, parent, bytes);
          std::string scratch;
          std::vector<size_t> valid;
          valid.reserve(part.indices.size());
          input.OnCaller([&] {
            for (auto index : part.indices) {
              const auto& file = files[index];
              const auto start = frame.bytes.size();
              frame.String(file.name);
              frame.U32(Size(file));
              auto status = AppendRange(file, 0, Size(file), frame.bytes, scratch);
              if (!status.ok()) {
                // No bytes of a failed item may reach the owner, even after multiple pulls.
                frame.bytes.resize(start);
                ordered[index].status = std::move(status);
                continue;
              }
              valid.push_back(index);
            }
          });
          if (valid.empty()) return Status{};
          EndCreate(frame, count, valid.size());
          Reply reply;
          auto status = send(part.key, Op::Create, frame.bytes, reply);
          return Scatter(Op::Create, {part.key, valid}, std::move(status), reply, ordered,
                         [&](size_t j) -> const Input& { return files[valid[j]]; });
        },
        [&] { return !reserve_lane || reserve_lane(peak); }, &input);
    out = std::move(ordered);
    return s;
  }

 private:
  const size_t parallelism_;        // Maximum simultaneous lanes for one call, including the caller.
  const ReadTransport* transport_;  // Optional native peer transport for independent read slices.
  components::Fanout fanout_;       // Helpers shared by concurrent callers on one SDK.
  ReadWindow window_;               // Shared async read credits for this SDK.
};
}  // namespace neofs::sdk::internal
