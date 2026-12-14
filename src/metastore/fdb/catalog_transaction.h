#pragma once
#include <algorithm>
#include <atomic>
#include <chrono>
#include <climits>
#include <map>

#include "common/splitmix64.h"
#include "common/system_util.h"
#include "metaserver/row_codec.h"
#include "metaserver/service_options.h"
#include "metastore/fdb/database.h"
#include "metastore/fdb/group_parts.h"
#include "metastore/fdb/io_counters.h"
#include "metastore/fdb/receipt_layout.h"
namespace kyte::metastore::fdb {
using namespace kyte::meta;
using Future = std::unique_ptr<FDBFuture, decltype(&fdb_future_destroy)>;
using NativeTransaction = std::unique_ptr<FDBTransaction, decltype(&fdb_transaction_destroy)>;
enum class ReadyIndex { Ordered, Window, Sharded };

static constexpr unsigned kReadyBuckets = 16;
struct FdbModel {
  ReadyIndex ready = ReadyIndex::Ordered;  // Physical ready index and advisory candidate selection.
  bool prefetch = false;                   // Pipeline reads needed by an ordinary Seal confirmation.
  bool batch_create = false;               // Coalesce independent creates waiting in this MS.
  bool split_group = false;                // Persist the Group donor set and revision apart from its placement.
  bool bulk_window =
      false;  // Select a contiguous batch within the bounded oldest due candidates for cursorless claims.
  std::atomic<uint64_t> turn{0};  // Rotating advisory scan position, local to this MS only.
};

static void CheckFdb(fdb_error_t e, TransactionPhase phase = TransactionPhase::kBeforeCommit) {
  if (!e) return;
  const auto status = Database::Error(e, phase);
  if (current_stage && status.cause == Code::kConflict) ++current_stage->conflicts;
  throw StoreFailure{
      {static_cast<kytestore_status_t>(status.code), status.message, static_cast<kytestore_status_t>(status.cause)}};
}

static void Wait(FDBFuture* f, uint64_t IoCounters::*field, TransactionPhase phase = TransactionPhase::kBeforeCommit) {
  auto start = current_stage ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
  auto error = fdb_future_block_until_ready(f);
  if (current_stage)
    current_stage->*field +=
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
  CheckFdb(error, phase);
  CheckFdb(fdb_future_get_error(f), phase);
}

static const uint8_t* Bytes(std::string_view s) { return reinterpret_cast<const uint8_t*>(s.data()); }

// The returned bytes remain valid until the caller destroys the ready future.
static std::optional<std::string_view> ValueView(FDBFuture* f) {
  Wait(f, &IoCounters::point_ns);
  fdb_bool_t present;
  const uint8_t* data;
  int size;
  CheckFdb(fdb_future_get_value(f, &present, &data, &size));
  if (!present) return {};
  if (current_stage) current_stage->read_bytes += size;
  return std::string_view(reinterpret_cast<const char*>(data), size);
}

// A selector returns only a key, even when the corresponding catalog value is a multipart receipt.
static std::string_view KeyView(FDBFuture* future) {
  Wait(future, &IoCounters::range_ns);
  const uint8_t* bytes;
  int length;
  CheckFdb(fdb_future_get_key(future, &bytes, &length));
  if (current_stage) {
    ++current_stage->ranges;
    current_stage->read_bytes += length;
  }
  return {reinterpret_cast<const char*>(bytes), static_cast<size_t>(length)};
}

static std::optional<std::string> Value(FDBFuture* f) { return std::optional<std::string>(ValueView(f)); }

class FdbBatch final : public Transaction {
 public:
  FdbBatch(FDBTransaction* tx, const Call& call, const std::string& prefix, FdbModel& model,
           MetadataStore::Access access, const Database* clock)
      : tx_(tx), cluster_id_(call.cluster_id), prefix_(prefix), model_(model), access_(access), clock_(clock) {}
  uint64_t NowMicros() const override {
    if (!now_) {
      if (clock_hint_)
        now_ = Database::ClockValue(clock_hint_);
      else
        now_ = clock_ ? clock_->Now(tx_) : kytestore::SystemUtil::UnixMicros();
    }
    return now_;
  }

  Status ReserveIds(IdKind kind, uint64_t count, IdRange& out) override {
    out = {};
    if (!count || kind >= IdKind::Count) return {KYTESTORE_INVALID_ARGUMENT, "invalid ID reservation"};
    auto key = prefix_ + char(0) + static_cast<char>(kind);
    auto [it, fresh] = counters_.try_emplace(key, 0);
    if (fresh) {
      const auto value = Value(Get(key).get());
      if (value) {
        if (value->size() != 8) return {KYTESTORE_CORRUPTION, "invalid allocator value"};
        for (unsigned char b : *value) it->second = (it->second << 8) | b;
      }
    }
    out = IdRange::After(it->second, count, kind == IdKind::Blob ? kytestore::kMaxBlobSequence : UINT64_MAX);
    if (!out.remaining) return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "ID sequence exhausted"};
    if (kind == IdKind::Blob && FoundBlobOverlap(it->second + 1, out.last)) {
      out = {};
      return {KYTESTORE_CORRUPTION, "FDB Blob reservation overlaps an existing Blob or alias"};
    }
    it->second = out.last;
    return {};
  }

  const StoreRow* Find(const StoreKey& key) const override {
    if (auto it = pending_.find(key); it != pending_.end()) return it->second ? &*it->second : nullptr;
    if (!reads_.contains(key)) {
      Prefetch({&key, 1});
      if (model_.prefetch && access_ == MetadataStore::Access::WorkResult && key.table == Table::Work) {
        const auto& row = reads_.at(key);
        const auto* t = row ? std::get_if<TaskRecord>(&*row) : nullptr;
        if (t && t->Scheduled() && t->work.OrdinarySeal()) {
          // These three keys are known once the claim is decoded. Read all at the same transaction version.
          std::array inputs{StoreKey{Table::Blob, t->work.blob.low},
                            StoreKey{Table::Group, t->work.target.chunk.chunk_id},
                            StoreKey{Table::Ready, t->expires, key.owner}};
          Prefetch(inputs);
        }
      }
    }
    const auto& row = reads_.at(key);
    return row ? &*row : nullptr;
  }

  void PrefetchLeaseRows(std::span<const StoreKey> keys) const override { Prefetch(keys); }
  std::vector<bool> ExistingKeys(std::span<const StoreKey> keys) const override {
    Prefetch(keys);
    return Transaction::ExistingKeys(keys);
  }

  void HintWriterInputs(BlobId blob, uint64_t session, const std::optional<ChunkKey>& previous,
                        const std::optional<ChunkKey>& candidate) const override {
    if (blob.high != cluster_id_ || !blob.low || !session) return;
    if (clock_ && !now_ && !clock_hint_) clock_hint_ = clock_->ReadClock(tx_, true);
    Hint(Table::Blob, blob.low);
    Hint(Table::Session, session);
    if (previous) Hint(Table::Group, previous->chunk_id);
    if (candidate) Hint(Table::Group, candidate->chunk_id);
  }

  void HintReadGroup(uint64_t group) const override {
    if (Hint(Table::Group, group) && current_stage) ++current_stage->read_group_hints;
  }

  struct BlobGap {
    uint64_t first;  // First full Blob ID probed at the native read version.
    uint64_t last;   // Inclusive end before either table's next owner. Less than first on a hit.
    bool Contains(uint64_t id) const { return first <= id && id <= last; }
  };

  struct CreateBoundary {
    int64_t version;        // Exact native snapshot shared by all selectors.
    BlobGap ids;            // No Blob or alias owner within this interval at version.
    std::string last;       // Highest sequence suffix for this issuer, empty when it has no receipts.
    std::string next_name;  // First occupied name at or above the probe, empty at namespace end.
  };

  CreateBoundary ReadCreateBoundary(uint64_t issuer, const StoreKey& name, uint64_t id) const {
    const auto begin = prefix_ + char(1) + RowCodec::Key({Table::Operation, 0, issuer});
    const auto end = Database::End(begin);
    const auto names = prefix_ + char(1) + RowCodec::Key({Table::Name, name.owner});
    const auto probe = names + name.name;
    Future version(fdb_transaction_get_read_version(tx_), fdb_future_destroy);
    Future last(fdb_transaction_get_key(tx_, FDB_KEYSEL_LAST_LESS_THAN(Bytes(end), end.size()), true),
                fdb_future_destroy);
    Future next(fdb_transaction_get_key(tx_, FDB_KEYSEL_FIRST_GREATER_OR_EQUAL(Bytes(probe), probe.size()), true),
                fdb_future_destroy);
    const auto occupied = NextBlobOwner(id);
    Wait(version.get(), &IoCounters::range_ns);
    int64_t read_version;
    CheckFdb(fdb_future_get_int64(version.get(), &read_version));
    if (current_stage) ++current_stage->issuer_boundaries;
    const auto receipt = KeyView(last.get());
    const auto successor = KeyView(next.get());
    // A malformed neighboring key must never expand the cached interval or its memory bound.
    std::string upper;
    if (successor.starts_with(names)) {
      const auto suffix = successor.substr(names.size());
      upper = suffix.size() <= KYTESTORE_BLOB_NAME_MAX_BYTES ? suffix : std::string_view(name.name);
    }
    return {read_version,
            {id, occupied ? *occupied - 1 : UINT64_MAX},
            receipt.starts_with(begin) ? std::string(receipt.substr(begin.size())) : std::string{},
            std::move(upper)};
  }

  bool ReceiptKeyExists(std::string_view encoded) const {
    auto key = prefix_ + char(1);
    key.append(encoded);
    Future next(fdb_transaction_get_key(tx_, FDB_KEYSEL_FIRST_GREATER_OR_EQUAL(Bytes(key), key.size()), true),
                fdb_future_destroy);
    return KeyView(next.get()) == key;
  }

  void PrepareDecision(const StoreKey& key) override {
    // A non-snapshot point probe registers the exact read conflict. On a fresh mutation it returns no
    // bytes and overlaps the business reads. A selector would transfer the adjacent, unrelated key.
    const auto encoded = prefix_ + char(1) + RowCodec::Key(key);
    decision_probe_ = Database::Read(tx_, encoded);
    if (current_stage) {
      ++current_stage->decision_probes;
      ++current_stage->gets;
    }
  }
  bool InsertDecision(const StoreKey& key, const OperationRecord& result) override {
    if (!decision_probe_) return Transaction::InsertDecision(key, result);
    Wait(decision_probe_.get(), &IoCounters::point_ns);
    fdb_bool_t present;
    const uint8_t* bytes;
    int length;
    CheckFdb(fdb_future_get_value(decision_probe_.get(), &present, &bytes, &length));
    if (present) {
      if (current_stage) current_stage->read_bytes += length;
      return false;
    }
    reads_.try_emplace(key, std::nullopt);
    Put(key, result);
    return true;
  }
  void Protect(std::string_view encoded) const {
    std::string key = prefix_ + char(1);
    key.append(encoded);
    Database::Protect(tx_, key);
  }

  // Fence only this candidate. A different alias name for the same owner also prevents reuse.
  void ProtectBlobOwner(uint64_t id) const {
    Protect(RowCodec::Key({Table::Blob, id}));
    const auto begin = prefix_ + char(1) + RowCodec::Key({Table::Alias, id});
    const auto end = Database::End(begin);
    CheckFdb(fdb_transaction_add_conflict_range(tx_, Bytes(begin), begin.size(), Bytes(end), end.size(),
                                                FDB_CONFLICT_RANGE_TYPE_READ));
  }

  void InsertBlob(const BlobCreateRows& rows, bool certified) {
    // The receipt was absent at the pinned read version. No prior receipt parts need cleanup.
    if (certified) reads_.try_emplace(rows.operation.first, std::nullopt);
    for (auto* row : {&rows.operation, &rows.name, &rows.blob, &rows.alias}) Put(row->first, row->second);
  }

  template <class Snapshot>
  void CaptureCreateKeys(Snapshot& result) const {
    const std::string base = prefix_ + char(1);
    Future version(fdb_transaction_get_read_version(tx_), fdb_future_destroy);
    Wait(version.get(), &IoCounters::range_ns);
    int64_t pinned;
    CheckFdb(fdb_future_get_int64(version.get(), &pinned));
    // Sample every business namespace and the cluster-wide Create receipts at one native read version.
    for (Table table : {Table::Name, Table::Operation}) {
      std::string low = base + RowCodec::Key({table});
      const std::string high = table == Table::Operation ? base + RowCodec::Key({table, 1})
                                                         : Database::End(base + static_cast<char>(Table::Name));
      for (;;) {
        if (current_stage) ++current_stage->ranges;
        Future page(fdb_transaction_get_range(tx_, FDB_KEYSEL_FIRST_GREATER_OR_EQUAL(Bytes(low), low.size()),
                                              FDB_KEYSEL_FIRST_GREATER_OR_EQUAL(Bytes(high), high.size()), 512,
                                              64 * 1024, FDB_STREAMING_MODE_WANT_ALL, 0, true, false),
                    fdb_future_destroy);
        Wait(page.get(), &IoCounters::range_ns);
        const FDBKeyValue* rows;
        int n;
        fdb_bool_t more;
        CheckFdb(fdb_future_get_keyvalue_array(page.get(), &rows, &n, &more));
        if (current_stage)
          for (int i = 0; i < n; ++i) current_stage->read_bytes += rows[i].key_length + rows[i].value_length;
        for (int i = 0; i < n; ++i) {
          const std::string_view key(reinterpret_cast<const char*>(rows[i].key), rows[i].key_length);
          const size_t bytes = key.size() + rows[i].value_length;
          if (!result.Add(key.substr(base.size()), bytes)) {
            if (current_stage) ++current_stage->snapshot_capped;
            return;
          }
        }
        if (!more) break;
        if (!n) throw StoreFailure{{KYTESTORE_IO_ERROR, "incomplete FDB Create snapshot page"}};
        low.assign(reinterpret_cast<const char*>(rows[n - 1].key), rows[n - 1].key_length);
        low.push_back(0);
      }
    }
    result.Finish(pinned);
  }

  std::vector<GroupRecord> ReadGroups(std::span<const uint64_t> ids) const override {
    std::vector<StoreKey> keys;
    for (auto id : ids) keys.push_back({Table::Group, id});
    Prefetch(keys);
    return Transaction::ReadGroups(ids);
  }

  void InsertNew(StorePage rows) override {
    std::vector<StoreKey> keys;
    for (const auto& [key, row] : rows) {
      // Create retries resolve the receipt and name first. An orphan with another name would
      // escape the generic exact-key check, so validate the full owner at this fresh version.
      if (key.table == Table::Blob) {
        if (NextBlobOwner(key.owner) == key.owner)
          throw StoreFailure{{KYTESTORE_CORRUPTION, "FDB Blob ID already occupied"}, int(key.table), key.owner};
        ProtectBlobOwner(key.owner);
      }
      keys.push_back(key);
    }
    Prefetch(keys);
    Transaction::InsertNew(std::move(rows));
  }

  StorePage ReadRange(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse,
                      const std::string& row_prefix, bool snapshot) const {
    if (!limit || last < first) return {};
    std::string low = row_prefix + RowCodec::Key(first);
    std::string high = row_prefix + RowCodec::Key(last) + char(0);
    std::map<StoreKey, StoreRow> rows;
    // A staged deletion can hide an early database row. Fetch enough candidates to fill the caller's
    // page after overlaying writes. Native range replies can be shorter than the requested limit.
    const size_t needed = std::min<size_t>(limit, INT_MAX) + pending_.size();
    while (rows.size() < needed) {
      int count = static_cast<int>(std::min<size_t>(needed - rows.size(), INT_MAX));
      if (current_stage) ++current_stage->ranges;
      Future page(fdb_transaction_get_range(tx_, FDB_KEYSEL_FIRST_GREATER_OR_EQUAL(Bytes(low), low.size()),
                                            FDB_KEYSEL_FIRST_GREATER_OR_EQUAL(Bytes(high), high.size()), count, 0,
                                            FDB_STREAMING_MODE_WANT_ALL, 0, snapshot, reverse),
                  fdb_future_destroy);
      Wait(page.get(), &IoCounters::range_ns);
      const FDBKeyValue* items;
      fdb_bool_t more;
      CheckFdb(fdb_future_get_keyvalue_array(page.get(), &items, &count, &more));
      for (int i = 0; i < count; ++i) {
        if (current_stage) current_stage->read_bytes += items[i].key_length + items[i].value_length;
        auto raw = std::string_view(reinterpret_cast<const char*>(items[i].key), items[i].key_length);
        auto key = raw.substr(row_prefix.size());
        auto value = std::string_view(reinterpret_cast<const char*>(items[i].value), items[i].value_length);
        auto logical = RowCodec::ReadKey(key);
        if (SplitGroup(logical)) {
          auto evidence = Value(Get(prefix_ + char(3) + std::string(key)).get());
          if (!evidence) throw StoreFailure{{KYTESTORE_CORRUPTION, "Group evidence is missing"}};
          GroupParts parts{std::string(value), std::move(*evidence)};
          rows.emplace(logical, parts.Decode(cluster_id_, key));
          originals_.insert_or_assign(logical, std::move(parts));
        } else {
          rows.emplace(logical, DecodeRow(logical, key, value));
        }
      }
      if (!more || !count) break;
      std::string cursor(reinterpret_cast<const char*>(items[count - 1].key), items[count - 1].key_length);
      if (reverse)
        high = std::move(cursor);
      else
        low = cursor + char(0);
    }
    for (auto i = pending_.lower_bound(first); i != pending_.end() && i->first <= last; ++i) {
      if (i->second)
        rows.insert_or_assign(i->first, *i->second);
      else
        rows.erase(i->first);
    }
    StorePage result;
    while (!rows.empty() && result.size() < limit) {
      auto node = rows.extract(reverse ? std::prev(rows.end()) : rows.begin());
      result.emplace_back(std::move(node.key()), std::move(node.mapped()));
    }
    return result;
  }

  StorePage Range(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse) const override {
    return ReadRange(first, last, limit, reverse, prefix_ + char(1), false);
  }

  StorePage ReadyCandidates(const StoreKey& last, size_t limit) const override {
    const StoreKey first{Table::Ready};
    if (!limit || model_.ready == ReadyIndex::Ordered || access_ != MetadataStore::Access::ClaimWork ||
        (limit != 1 && !model_.bulk_window) || !pending_.empty())
      return Range(first, last, limit, false);
    // Only a cursorless claim may select a different due batch. Ordered recovery scans keep their
    // contract. Selected ready keys, Work records and Groups retain native point conflict protection.
    const auto turn = model_.turn.fetch_add(1, std::memory_order_relaxed);
    StorePage candidates;
    if (model_.ready == ReadyIndex::Sharded)
      candidates = ReadRange(first, last, limit, false, Shard(turn % kReadyBuckets), true);
    if (candidates.empty()) {
      const auto window = std::min<size_t>(ServiceOptions::kMaxWorkClaim, limit * kReadyBuckets);
      candidates = ReadRange(first, last, window, false, prefix_ + char(1), true);
    }
    if (candidates.empty()) return {};
    const size_t pages = (candidates.size() + limit - 1) / limit;
    const size_t offset = (turn % pages) * limit;
    StorePage selected;
    for (size_t i = offset; i < std::min(offset + limit, candidates.size()); ++i) {
      auto& row = candidates[i];
      Protect(RowCodec::Key(row.first));
      reads_.try_emplace(row.first, row.second);
      selected.push_back(std::move(row));
    }
    return selected;
  }

  std::vector<StoreKey> PrefetchWorkRows(Table, std::span<const StoreKey> keys, bool) const override {
    if (model_.prefetch) Prefetch(keys);
    return {};
  }

  void EraseReady(std::span<const StoreKey> keys) override {
    if (model_.prefetch) Prefetch(keys);
    Transaction::EraseReady(keys);
  }

  void Put(StoreKey key, StoreRow value) override { pending_.insert_or_assign(std::move(key), std::move(value)); }
  bool RemoveRow(const StoreKey& key) override {
    const bool existed = Find(key) != nullptr;
    pending_[key].reset();
    return existed;
  }
  void RollbackWrites() override {
    pending_.clear();
    counters_.clear();
  }
  void Commit() {
    // Keep tentative writes local until the service decides which receipt survives a business rejection.
    // All point and range reads used for the decision retain their native conflict ranges through commit.
    for (const auto& [k, row] : pending_) {
      const auto encoded = RowCodec::Key(k);
      const auto key = prefix_ + char(1) + encoded;
      if (SplitGroup(k)) {
        const auto evidence = prefix_ + char(3) + encoded;
        if (!row) {
          Clear(key);
          Clear(evidence);
        } else {
          auto parts = GroupParts::Encode(cluster_id_, encoded, std::get<GroupRecord>(*row));
          auto old = originals_.find(k);
          // Both keys were read at the same version. Elide only byte-identical values; native
          // read conflicts still fence concurrent changes to the shared decision revision.
          if (old == originals_.end() || parts.body != old->second.body) Set(key, parts.body);
          if (old == originals_.end() || parts.evidence != old->second.evidence) Set(evidence, parts.evidence);
        }
        continue;
      }
      const auto value = row ? std::optional(RowCodec::Encode(cluster_id_, encoded, *row)) : std::nullopt;
      if (k.table == Table::Operation) {
        WriteReceipt(k, encoded, key, value);
        continue;
      }
      const auto apply = [&](const std::string& physical) {
        if (value)
          Set(physical, *value);
        else
          Clear(physical);
      };
      apply(key);
      if (model_.ready == ReadyIndex::Sharded && k.table == Table::Ready)
        apply(Shard(kytestore::SplitMix64::Mix(k.index) % kReadyBuckets) + encoded);
    }
    for (const auto& [key, high] : counters_) {
      std::string bytes;
      for (int shift = 56; shift >= 0; shift -= 8) bytes.push_back(static_cast<char>(high >> shift));
      Set(key, bytes);
    }
    if (native_transaction_size) {
      Future size(fdb_transaction_get_approximate_size(tx_), fdb_future_destroy);
      Wait(size.get(), &IoCounters::point_ns);
      CheckFdb(fdb_future_get_int64(size.get(), native_transaction_size));
    }
    Future submitted(fdb_transaction_commit(tx_), fdb_future_destroy);
    if (current_stage) ++current_stage->commits;
    Wait(submitted.get(), &IoCounters::commit_ns, TransactionPhase::kCommitSubmitted);
  }

 private:
  // Seek both ordered keyspaces concurrently. Snapshot selectors never fence the intervening
  // keys, which may belong to other live MS grants. Create fences its exact owner at commit.
  std::optional<uint64_t> NextBlobOwner(uint64_t first) const {
    const auto root = prefix_ + char(1);
    const auto seek = [&](Table table) {
      const auto key = root + RowCodec::Key({table, first});
      return Future(fdb_transaction_get_key(tx_, FDB_KEYSEL_FIRST_GREATER_OR_EQUAL(Bytes(key), key.size()), true),
                    fdb_future_destroy);
    };
    auto blob = seek(Table::Blob);
    auto alias = seek(Table::Alias);
    std::optional<uint64_t> next;
    const auto consider = [&](Table table, const Future& result) {
      const auto key = KeyView(result.get());
      if (!key.starts_with(root + static_cast<char>(table))) return;
      const auto owner = RowCodec::ReadKey(key.substr(root.size())).owner;
      if (!next || owner < *next) next = owner;
    };
    consider(Table::Blob, blob);
    consider(Table::Alias, alias);
    return next;
  }

  // Fail early on a visible overlap. All ID kinds share one refill worker, so bound the
  // number of sequential seeks even with 65,535 populated namespaces. A miss here never
  // certifies a grant. Create must check and fence each full ID, including unvisited owners.
  bool FoundBlobOverlap(uint64_t first, uint64_t last) const {
    constexpr unsigned kProbeLimit = 8;
    constexpr auto mask = kytestore::kMaxBlobSequence;
    uint64_t ns = KYTESTORE_DEFAULT_NAMESPACE_ID;
    for (unsigned i = 0; i < kProbeLimit && ns <= UINT16_MAX; ++i) {
      const auto owner = NextBlobOwner((ns << KYTESTORE_BLOB_SEQUENCE_BITS) | first);
      if (!owner) break;
      const auto sequence = *owner & mask;
      if (sequence >= first && sequence <= last) return true;
      // A lower sequence is in a later namespace. Seek its first candidate, skipping empty
      // namespaces. A higher sequence already rules out the rest of that namespace.
      ns = (*owner >> KYTESTORE_BLOB_SEQUENCE_BITS) + (sequence > last);
    }
    return false;
  }

  StoreRow DecodeRow(const StoreKey& key, std::string_view encoded, std::string_view root) const {
    if (key.table != Table::Operation || !ReceiptLayout::IsManifest(root))
      return RowCodec::Decode(cluster_id_, encoded, root);
    const auto total = ReceiptLayout::Size(cluster_id_, encoded, root);
    const auto count = ReceiptLayout::Parts(total);
    auto part_key = ReceiptLayout::PartPrefix(prefix_, encoded);
    part_key.push_back(0);
    std::vector<Future> reads;
    reads.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      part_key.back() = static_cast<char>(i);
      reads.push_back(Get(part_key));
    }
    // Read all parts at the root's native transaction version. The existing row checksum covers the
    // assembled bytes, their order, the namespace and the operation identity before replay can expose them.
    std::string bytes;
    bytes.reserve(total);
    for (const auto& future : reads) ReceiptLayout::AppendPart(bytes, total, ValueView(future.get()));
    auto result = RowCodec::Decode(cluster_id_, encoded, bytes);
    receipt_parts_.insert_or_assign(key, count);
    return result;
  }

  void WriteReceipt(const StoreKey& logical, std::string_view encoded, std::string_view key,
                    const std::optional<std::string>& value) {
    const auto count = value ? ReceiptLayout::Parts(value->size()) : 0;
    const auto old = receipt_parts_.find(logical);
    // A blind replacement may shrink a previous manifest. Clear only the unused private suffix in the same
    // commit. A known-absent or known-inline predecessor requires no extra mutation on ordinary Create.
    size_t previous = reads_.contains(logical) ? 0 : ReceiptLayout::kMaxParts;
    if (old != receipt_parts_.end()) previous = old->second;
    std::string parts;
    if (count || previous > count) parts = ReceiptLayout::PartPrefix(prefix_, encoded);
    if (previous > count) {
      const auto first = parts + static_cast<char>(count);
      const auto end = parts + static_cast<char>(previous);
      if (current_stage) {
        ++current_stage->mutations;
        current_stage->write_bytes += first.size() + end.size();
      }
      fdb_transaction_clear_range(tx_, Bytes(first), first.size(), Bytes(end), end.size());
    }
    if (!value) return Clear(key);
    if (!count) return Set(key, *value);
    Set(key, ReceiptLayout::Manifest(cluster_id_, encoded, value->size()));
    parts.push_back(0);
    for (size_t i = 0; i < count; ++i) {
      parts.back() = static_cast<char>(i);
      Set(parts, std::string_view(*value).substr(i * ReceiptLayout::kValueBytes, ReceiptLayout::kValueBytes));
    }
  }

  bool SplitGroup(const StoreKey& k) const { return model_.split_group && k.table == Table::Group; }
  void Clear(std::string_view key) {
    if (current_stage) {
      ++current_stage->mutations;
      current_stage->write_bytes += key.size();
    }
    fdb_transaction_clear(tx_, Bytes(key), key.size());
  }
  std::string Shard(unsigned bucket) const { return prefix_ + char(2) + static_cast<char>(bucket); }
  Future Get(std::string_view key, bool snapshot = false) const {
    if (current_stage) ++current_stage->gets;
    return Database::Read(tx_, key, snapshot);
  }
  bool Hint(Table table, uint64_t id) const {
    StoreKey key{table, id};
    if (id && !reads_.contains(key) && !pending_.contains(key) && !hints_.contains(key)) {
      const auto physical = prefix_ + char(1) + RowCodec::Key(key);
      hints_.emplace(std::move(key), Get(physical, true));
      return true;
    }
    return false;
  }
  void Prefetch(std::span<const StoreKey> keys) const {
    std::vector<std::pair<StoreKey, Future>> batch;
    std::map<StoreKey, Future> evidence;
    for (const auto& key : keys) {
      if (!pending_.contains(key) && !reads_.contains(key)) {
        auto encoded = RowCodec::Key(key);
        if (current_stage && key.table == Table::Operation) ++current_stage->receipt_gets;
        auto hint = hints_.extract(key);
        if (hint.empty()) {
          batch.emplace_back(key, Get(prefix_ + char(1) + encoded));
        } else {
          // The speculative get was a snapshot read. Fence only a key the business logic actually uses.
          if (MetadataStore::Writable(access_)) Protect(encoded);
          batch.emplace_back(key, std::move(hint.mapped()));
        }
        if (SplitGroup(key)) evidence.try_emplace(key, Get(prefix_ + char(3) + encoded));
      }
    }
    for (auto& [key, future] : batch) {
      auto bytes = ValueView(future.get());
      auto& row = reads_[key];
      if (SplitGroup(key)) {
        auto companion = Value(evidence.at(key).get());
        if (bool(bytes) != bool(companion)) throw StoreFailure{{KYTESTORE_CORRUPTION, "incomplete split Group"}};
        if (bytes) {
          GroupParts parts{std::string(*bytes), std::move(*companion)};
          row = parts.Decode(cluster_id_, RowCodec::Key(key));
          originals_.insert_or_assign(key, std::move(parts));
        }
      } else if (bytes) {
        row = DecodeRow(key, RowCodec::Key(key), *bytes);
      }
    }
  }
  void Set(std::string_view key, std::string_view value) {
    if (value.size() > ReceiptLayout::kValueBytes)
      throw StoreFailure{{KYTESTORE_METADATA_LIMIT_EXCEEDED, "FDB catalog value limit"}};
    if (current_stage) {
      ++current_stage->mutations;
      current_stage->write_bytes += key.size() + value.size();
    }
    fdb_transaction_set(tx_, Bytes(key), key.size(), Bytes(value), value.size());
  }
  Future decision_probe_{nullptr, fdb_future_destroy};  // Non-snapshot receipt lookup, consumed by InsertDecision.
  FDBTransaction* tx_;                                  // Native serializable transaction owned by the caller.
  uint64_t cluster_id_;                                 // Physical cluster included in each catalog checksum.
  const std::string& prefix_;                           // Unique keyspace owned by this trial.
  FdbModel& model_;               // Physical design and advisory scan rotation owned by this MS adapter.
  MetadataStore::Access access_;  // Service transaction purpose used to limit speculative reads.
  const Database* clock_;         // Shared lease clock for live storage. Synthetic trials can supply a host clock.
  mutable std::map<StoreKey, Future> hints_;                // Snapshot reads consumed only on exact-key lookup.
  mutable Future clock_hint_{nullptr, fdb_future_destroy};  // Lease clock read at the same transaction version.
  mutable uint64_t now_ = 0;  // One clock sample per transaction, read only when a lease needs it.
  mutable std::map<StoreKey, std::optional<StoreRow>> reads_;  // Stable decoded snapshot rows, including misses.
  std::map<StoreKey, std::optional<StoreRow>> pending_;        // Tentative writes and deletions in this callback.
  std::map<std::string, uint64_t> counters_;                   // Unpublished allocator high-water marks.
  mutable std::map<StoreKey, GroupParts> originals_;  // Split Group bytes for write elision in this transaction.
  mutable std::map<StoreKey, size_t> receipt_parts_;  // Verified multipart parents and their previous part counts.
};

}  // namespace kyte::metastore::fdb
