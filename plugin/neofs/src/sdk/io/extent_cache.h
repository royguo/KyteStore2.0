#pragma once

#include <algorithm>
#include <compare>
#include <map>
#include <memory>
#include <mutex>
#include <string_view>
#include <variant>

#include "components/interval_index.h"
#include "components/segmented_cache.h"
#include "protocol.h"
#include "sdk/io/missing_ranges.h"
#include "sdk/lease/token_renewal.h"

namespace neofs::sdk::internal {
// A ticket is local to one SDK. Once its generation changes no in-flight
// lookup can repopulate the new index, even if the same NM comes back.
struct ExtentTicket {
  uint64_t generation = 0;  // Zero disallows admission of the returning map.
  bool hit = false;         // All requested bytes are mapped locally.
  uint64_t base = 0;        // Confirmed prefix offset for a miss on a change-aware owner.
};

class ExtentCache {
 public:
  using Clock = TokenRenewal::Clock;
  using Time = Clock::time_point;
  static constexpr auto kLifetime = kReaderMappingLifetime;
  static_assert(kLifetime == 3 * TokenRenewal::kPoll);
  explicit ExtentCache(uint64_t bytes) : files_(bytes) {}
  // The grant comes from the cached CO route. Only a successful NM
  // heartbeat may extend the local deadline, measured from the send time.
  struct Poll {
    uint64_t generation = 0;  // Proof revision when this request left the SDK.
    uint64_t handles = 0;     // Full invalidation or an owner switch cancels the request.
    uint64_t base = 0;        // Offset sent to a change-aware NM, zero for a legacy poll.
  };
  Poll Begin(uint16_t shard, uint64_t owner, std::string* previous = nullptr);
  bool Confirm(uint16_t shard, uint64_t owner, Poll poll, std::string_view proof, Time sent, Time now = Clock::now());
  // Capture the serving epoch before sending OPEN. Install only after the
  // returned token is tracked. A mutable reopen also retires older aliases.
  uint64_t BeginOpen(uint16_t shard, uint64_t epoch);
  bool InstallOpen(uint64_t epoch, uint64_t generation, OpenToken key, const Entry& info, const OpenLayout& layout,
                   const TokenRenewal& leases, Time sent, bool reopen, Time now = Clock::now());
  void Forget(uint16_t shard);
  void Release(OpenToken);
  void Edited(uint16_t shard, std::span<const Inode> files);
  void FailedRead(uint16_t shard, const Request&, std::span<const ReadExtent>);
  void ForgetAll();
  ExtentTicket Probe(uint16_t shard, uint64_t owner, const Request&, const TokenRenewal&, Reply&,
                     Time now = Clock::now(), MissingRanges* missing = nullptr);
  void Learn(uint16_t shard, ExtentTicket, const Request&, const Reply&, uint64_t segment_bytes, const TokenRenewal&,
             std::span<const uint16_t> fetched = {});
  void Statistics(ClientStats&) const;

 private:
  struct Grant {
    uint64_t owner = 0;       // MS grant for this shard, including handback to the same peer.
    uint64_t generation = 0;  // Reject heartbeats issued before an owner or proof transition.
    uint64_t handles = 0;     // Revision shared by handles across complete inode deltas.
    uint64_t edits = 0;       // Fence outstanding fills and all path keys after any local edit.
    uint64_t opens = 0;       // Fence pending opens on edits, independent of reopens of other inodes.
    uint64_t observed = 0;    // Newer offset seen on a miss. Suspend reuse until a poll covers it.
    uint64_t cluster = 0;     // Common high half of validated Blob IDs, zero until first admission.
    ReaderProof proof;        // Inline to avoid a separate string allocation per shard.
    Time until{};             // Monotonic deadline measured from request send time.
  };
  // Path and handle reads share one ordered index and one byte budget. Only
  // path entries own a name. Probes borrow the component from the request.
  struct Address {
    Inode parent = 0;       // Directory for a name, file inode for a handle.
    uint64_t token = 0;     // Zero selects a component in the parent directory.
    std::string_view name;  // Empty for every open token.
    auto operator<=>(const Address&) const = default;
  };
  struct Identity {
    explicit Identity(Address key) : parent(key.parent), token_or_size(key.token) {
      if (!key.name.empty()) {
        token_or_size = key.name.size();
        name = std::make_unique_for_overwrite<char[]>(key.name.size());
        std::copy(key.name.begin(), key.name.end(), name.get());
      }
    }
    Address View() const {
      if (name) return {parent, 0, std::string_view(name.get(), token_or_size)};
      return {parent, token_or_size, {}};
    }
    auto operator<=>(const Identity& other) const { return View() <=> other.View(); }
    auto operator<=>(const Address& other) const {
      // Most handle probes cross unrelated inodes. Compare the inode
      // before loading the optional name in every tree node on the way.
      if (parent != other.parent) return parent <=> other.parent;
      return View() <=> other;
    }

    Inode parent;                  // First sort field groups hard-link aliases by inode.
    uint64_t token_or_size;        // Open token when name is null, component byte length otherwise.
    std::unique_ptr<char[]> name;  // Exact bytes of the path component, allocated only on admission.
  };
  // SDK memory only. The physical offset fits in the low 37 bits even for
  // a 128 GiB Blob. The remaining bits count logical 4 KiB blocks.
  // A short last block from OPEN has a separate exact byte bound.
  class Run {
   public:
    Run(uint64_t begin, uint64_t end, uint64_t blob, uint64_t offset)
        : block_(begin), blob_(blob), location_(offset | ((end - begin) << kBits)) {}
    uint64_t Begin() const { return block_; }
    uint64_t End() const { return block_ + (location_ >> kBits); }
    uint64_t Blob() const { return blob_; }
    uint64_t Offset(uint64_t block) const;
    bool operator==(const Run&) const = default;
    bool Merge(const Run& other);

   private:
    static constexpr int kBits = 37;
    static_assert(KYTESTORE_BLOB_MAX_CAPACITY_BYTES <= (1ULL << kBits));
    static_assert(KYTESTORE_BLOB_MAX_CAPACITY_BYTES / kMaxFileBytes < (1ULL << (64 - kBits)));
    uint64_t block_;     // First logical block, full width for sparse files.
    uint64_t blob_;      // Low half of the immutable Data Blob ID.
    uint64_t location_;  // Payload byte offset and run length in blocks.
  };
  static_assert(sizeof(Run) == 24);

  // Only a checked range response or OPEN can authorize batch hits.
  struct Attributes {
    Inode inode;          // Resolved regular file, including an unlinked open file.
    uint64_t size;        // Logical file size in bytes at this revision.
    int64_t created;      // Creation time in Unix milliseconds, or unavailable.
    int64_t modified;     // Modification time in Unix milliseconds, or unavailable.
    uint32_t links;       // Number of names at this revision.
    uint64_t prefix = 0;  // Exact first extent length in bytes from OPEN, zero for an ordinary fill or inline data.

    explicit Attributes(const Entry& entry)
        : inode(entry.inode),
          size(entry.size),
          created(entry.creation_time_ms),
          modified(entry.modification_time_ms),
          links(entry.nlink) {}
    Entry Restore() const { return {{}, inode, false, size, links, created, modified}; }
    // A short first extent can be followed by a hole and more data.
    // Reject the gap even if another run was learned for a later block.
    bool CrossesGap(uint64_t offset, uint64_t end) const {
      return prefix % kMaxFileBytes && end > prefix && offset / kMaxFileBytes <= prefix / kMaxFileBytes;
    }
  };
  struct File {
    using Runs = components::IntervalIndex<Run>;
    std::variant<Runs, std::string> content;  // Indexed mappings or the entire inline file, including empty files.
    std::unique_ptr<Attributes> attributes;   // Shared by all runs once a batch or OPEN establishes the inode.
    uint64_t revision;  // Mount-unique grant for this mapping. Refill replaces a retired generation in place.
    File(Run run, const Entry* entry, uint64_t revision) : content(std::in_place_type<Runs>, run), revision(revision) {
      if (entry) attributes = std::make_unique<Attributes>(*entry);
    }
    File(const OpenLayout&, const Entry&, uint64_t revision);
    bool Add(Run, const Entry*);
  };
  struct Cost {
    uint64_t operator()(const Identity& key, const File& file) const {
      const auto* runs = std::get_if<File::Runs>(&file.content);
      const auto bytes = runs ? runs->StorageBytes() : components::StringBytes(std::get<std::string>(file.content));
      return key.View().name.size() + bytes + (file.attributes ? sizeof(Attributes) : 0);
    }
  };
  static bool Identify(const Request&, uint16_t row, Address&, uint64_t& offset, uint32_t& length);
  bool Lookup(const Request&, const Grant&, const TokenRenewal&, Reply&, MissingRanges*);
  void Revoke(Grant&);
  void Observe(Grant&, uint64_t end);
  bool Advance(Grant&, const ReaderProof&, std::string_view, uint64_t expected_base);
  void EraseHandles(Grant&, std::span<const Inode>);
  Grant& Route(uint16_t shard, uint64_t owner);
  mutable std::mutex mutex_;                                // No RPC, IO or callbacks under this lock.
  std::map<uint16_t, Grant> grants_;                        // One volatile authorization per touched shard.
  uint64_t sequence_ = 0;                                   // Mount-local allocation of nonzero grant identities.
  components::SegmentedCache<Identity, File, Cost> files_;  // One recency slot and byte charge per file identity.
  uint64_t hits_ = 0, misses_ = 0;                          // Logical ranges in complete hit and fallback groups.
  uint64_t invalidations_ = 0;                              // Previously granted revisions discarded.
};
}  // namespace neofs::sdk::internal
