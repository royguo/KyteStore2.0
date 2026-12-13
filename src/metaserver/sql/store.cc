#include <algorithm>
#include <map>
#include <set>

#include "catalog_tasks.h"
#include "common/io_deadline.h"
#include "common/log.h"
#include "common/system_util.h"
#include "common/text.h"
#include "metaserver/record_format.h"
#include "metaserver/row_codec.h"
#include "metaserver/sql_store.h"
#include "physical_tasks.h"
#include "postgres_create.h"
#include "protocol/openmetrics_counters.h"
#include "status.h"

namespace kyte::meta {
using metastore::SqlBytes;
using metastore::SqlRows;
using metastore::SqlSession;
using sql::CatalogTasks;
using sql::PhysicalTasks;

class SqlTransaction final : public Transaction {
 public:
  SqlTransaction(SqlSession& db, uint64_t cluster_id, MetadataStore::Access access, std::optional<uint64_t> clock = {})
      : db_(db),
        cluster_id_(cluster_id),
        access_(access),
        writable_(MetadataStore::Writable(access)),
        yield_locks_(MetadataStore::Collection(access) || access == MetadataStore::Access::CatalogMaintenance),
        clock_(clock),
        physical_(db, cluster_id, access, cache_, read_bytes_) {}
  static Status Storage(metastore::Result r) { return sql::StorageStatus(std::move(r)); }
  static void Require(metastore::Result result) {
    if (!result.ok()) throw StoreFailure{Storage(std::move(result))};
  }
  static void Authority(SqlSession& db, bool pin_schema) {
    static const metastore::SqlStatement sql([](const metastore::SqlDialect& d) {
      return "SELECT " + d.Authority() + ",(SELECT version FROM kyte_schema_versions WHERE component='metaserver')";
    });
    static const metastore::SqlStatement pinned([](const metastore::SqlDialect& d) {
      return "SELECT " + d.Authority() +
             ",(SELECT version FROM kyte_schema_versions WHERE component='metaserver' FOR SHARE)";
    });
    SqlRows rows;
    Require(db.Query((pin_schema ? pinned : sql).For(db), {}, rows));
    VerifyAuthority(db, rows, 2);
  }
  // Both physical transactions perform bounded, ordered primary-key work. On a fresh, rapidly growing
  // Ready index, a bitmap plan can visit the entire backlog and sort before applying LIMIT. Scope this
  // preference to the transaction; SDK queries, the GC and other pool users keep their own plans.
  static uint64_t PinPhysicalPage(SqlSession& db) {
    static const metastore::SqlStatement start([](const metastore::SqlDialect& d) {
      return "SELECT " + d.Authority() +
             ",(SELECT version FROM kyte_schema_versions WHERE component='metaserver' FOR SHARE)," + d.Clock() +
             ",set_config('enable_bitmapscan','off',true)";
    });
    SqlRows rows;
    Require(db.Query(start.For(db), {}, rows));
    VerifyAuthority(db, rows, 4);
    uint64_t now = 0;
    if (!rows[0][2] || !kytestore::SystemUtil::ParseUnsigned(*rows[0][2], now) || !now)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid SQL lease clock"}};
    return now;
  }
  static void VerifyAuthority(SqlSession& db, const SqlRows& rows, size_t columns) {
    Require(db.CheckAuthority(rows));
    static const auto pg_version = std::to_string(SqlMetadataStore::kPostgresSchemaVersion);
    static const auto mysql_version = std::to_string(SqlMetadataStore::kCatalogSchemaVersion);
    const auto& version = db.Postgres() ? pg_version : mysql_version;
    if (rows.size() != 1 || rows[0].size() != columns || rows[0][1] != version)
      throw StoreFailure{{KYTESTORE_UNAVAILABLE, "MS schema version " + version + " is required"}};
  }
  uint64_t NowMicros() const override {
    // Sample lazily, after reads that may have waited for a conflicting writer.
    if (!clock_) {
      SqlRows rows;
      static const metastore::SqlStatement clock([](const metastore::SqlDialect& d) { return "SELECT " + d.Clock(); });
      Require(db_.Query(clock.For(db_), {}, rows));
      uint64_t now = 0;
      if (rows.size() != 1 || rows[0].size() != 1 || !rows[0][0] ||
          !kytestore::SystemUtil::ParseUnsigned(*rows[0][0], now) || !now)
        throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid SQL lease clock"}};
      clock_ = now;
    }
    return *clock_;
  }
  size_t ReadBytes() const override { return read_bytes_; }
  bool DerivedTaskIndexes() const override { return db_.Postgres(); }
  const StoreRow* Find(const StoreKey& key) const override {
    if (db_.Postgres() && PhysicalTasks::Owns(key)) return physical_.Find(key);
    if (db_.Postgres() && CatalogTasks::Owns(key.table)) {
      // A rescheduled natural key can be addressed with a different due time in this transaction.
      std::optional<StoreRow> row;
      Require(CatalogTasks::Find(db_, cluster_id_, key, RowLock(), row));
      auto& value = cache_[key];
      value = std::move(row);
      return value ? &*value : nullptr;
    }
    auto cached = cache_.find(key);
    if (cached != cache_.end()) return cached->second ? &*cached->second : nullptr;
    const auto encoded = RowCodec::Key(key);
    SqlRows rows;
    constexpr std::string_view read = "SELECT body FROM ms_records WHERE cluster_id=? AND record_key=?";
    constexpr std::string_view shared = "SELECT body FROM ms_records WHERE cluster_id=? AND record_key=? FOR SHARE";
    constexpr std::string_view update = "SELECT body FROM ms_records WHERE cluster_id=? AND record_key=? FOR UPDATE";
    constexpr std::string_view try_update =
        "SELECT body FROM ms_records WHERE cluster_id=? AND record_key=? FOR UPDATE NOWAIT";
    auto sql = shared;
    if (NonlockingRead()) sql = read;
    if (writable_ && !(access_ == MetadataStore::Access::ClaimWork && key.table == Table::Group))
      sql = yield_locks_ ? try_update : update;
    Require(db_.QueryBytes(sql, {cluster_id_, SqlBytes{encoded}}, rows));
    auto& value = cache_[key];
    if (rows.empty()) return nullptr;
    if (rows.size() != 1 || rows[0].size() != 1 || !rows[0][0])
      throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid MS record body"}};
    value = Decode(key, encoded, *rows[0][0]);
    return &*value;
  }
  std::optional<std::vector<uint64_t>> DiskGroups(std::span<const std::string_view> disks, uint64_t after,
                                                  uint64_t ceiling, size_t limit) const override {
    if (!db_.Postgres()) return std::nullopt;
    return physical_.DiskGroups(disks, after, ceiling, limit);
  }
  StorePage ReadyPage(const StoreKey& first, const StoreKey& last, size_t limit,
                      std::optional<unsigned> bucket) const override {
    if (db_.Postgres()) return physical_.Range(first, last, limit, false, false, bucket);
    return Range(first, last, limit, false);
  }
  StorePage Range(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse) const override {
    return SelectRange(first, last, limit, reverse, false);
  }
  std::vector<StoreKey> Keys(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse) const override {
    auto page = SelectRange(first, last, limit, reverse, true);
    std::vector<StoreKey> keys;
    keys.reserve(page.size());
    for (auto& [key, value] : page) keys.emplace_back(std::move(key));
    return keys;
  }

 private:
  std::string_view RowLock() const {
    if (NonlockingRead()) return {};
    if (!writable_) return " FOR SHARE";
    return yield_locks_ ? " FOR UPDATE NOWAIT" : " FOR UPDATE";
  }
  StorePage RecordRange(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse, bool keys_only) const {
    auto low = RowCodec::Key(first), high = RowCodec::Key(last);
    SqlRows rows;
    constexpr std::string_view keys_asc =
        "SELECT record_key FROM ms_records WHERE cluster_id=? AND record_key BETWEEN ? AND ? ORDER BY record_key "
        "LIMIT ?";
    constexpr std::string_view keys_desc =
        "SELECT record_key FROM ms_records WHERE cluster_id=? AND record_key BETWEEN ? AND ? ORDER BY record_key "
        "DESC LIMIT ?";
    auto statement = keys_only ? (reverse ? keys_desc : keys_asc) : RangeSql(reverse);
    Require(db_.QueryBytes(statement, {cluster_id_, SqlBytes{low}, SqlBytes{high}, uint64_t(limit)}, rows));
    StorePage page;
    page.reserve(rows.size());
    for (const auto& row : rows) {
      if (row.size() != (keys_only ? 1u : 2u) || !row[0] || (!keys_only && !row[1]))
        throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid MS range record"}};
      auto key = RowCodec::ReadKey(*row[0]);
      auto value = keys_only ? StoreRow{uint64_t{0}} : Decode(key, *row[0], *row[1]);
      page.emplace_back(std::move(key), std::move(value));
    }
    return page;
  }
  StorePage SelectRange(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse, bool keys_only) const {
    if (!limit || last < first) return {};
    if (access_ == MetadataStore::Access::ClaimWork && (first.table != Table::Ready || last.table != Table::Ready))
      throw StoreFailure{{KYTESTORE_INTERNAL, "work claim range must select ready tickets"}};
    limit = std::min(limit, size_t(INT64_MAX));
    if (!db_.Postgres()) return RecordRange(first, last, limit, reverse, keys_only);
    if (first.table != last.table) {
      StorePage page;
      for (int tag = int(reverse ? last.table : first.table); tag >= int(first.table) && tag <= int(last.table);
           tag += reverse ? -1 : 1) {
        const auto t = static_cast<Table>(tag);
        const StoreKey low = t == first.table ? first : StoreKey{t};
        StoreKey high = last;
        if (t != last.table) {
          high = {t, UINT64_MAX, UINT64_MAX};
          if (t == Table::GcMember)
            high.name.assign(8, '\xff');
          else if (t == Table::GcDue)
            high.name.assign(1, '\xff');
          else if (!CatalogTasks::Owns(t) && t != Table::Ready && t != Table::Work)
            high.name.assign(KYTESTORE_BLOB_NAME_MAX_BYTES, '\xff');
        }
        auto part = SelectRange(low, high, limit - page.size(), reverse, keys_only);
        page.insert(page.end(), std::make_move_iterator(part.begin()), std::make_move_iterator(part.end()));
        if (page.size() == limit) break;
      }
      return page;
    }
    if (CatalogTasks::Owns(first.table)) {
      StorePage page;
      const bool skip_busy = access_ == MetadataStore::Access::CatalogMaintenance ||
                             (access_ == MetadataStore::Access::GcPage && first.table == Table::GcDue);
      const auto lock = keys_only ? std::string_view{} : skip_busy ? " FOR UPDATE SKIP LOCKED" : RowLock();
      Require(CatalogTasks::Range(db_, cluster_id_, first, last, limit, reverse, lock, page));
      return page;
    }
    if (first.table == Table::Work || first.table == Table::Ready)
      return physical_.Range(first, last, limit, reverse, keys_only);
    if (first.table != Table::GcMember) return RecordRange(first, last, limit, reverse, keys_only);
    auto tickets = physical_.Range(first, last, limit, reverse, keys_only);
    if (first.owner == last.owner && first.index == last.index && PhysicalTasks::Owns(first)) return tickets;
    // A Group's zero-ID anchor remains in the catalog when all of its tickets have finished.
    auto anchors = RecordRange(first, last, limit, reverse, keys_only);
    if (anchors.empty()) return tickets;
    if (tickets.empty()) return anchors;
    auto split = anchors.size();
    anchors.insert(anchors.end(), std::make_move_iterator(tickets.begin()), std::make_move_iterator(tickets.end()));
    std::inplace_merge(
        anchors.begin(), anchors.begin() + split, anchors.end(),
        [reverse](const auto& a, const auto& b) { return reverse ? b.first < a.first : a.first < b.first; });
    if (anchors.size() > limit) anchors.resize(limit);
    return anchors;
  }

 public:
  std::vector<bool> ExistingKeys(std::span<const StoreKey> keys) const override {
    if (keys.empty()) return {};
    std::string sql = "SELECT record_key FROM ms_records WHERE cluster_id=? AND record_key IN (";
    std::vector<metastore::SqlParam> params{cluster_id_};
    std::vector<std::string> encoded;
    encoded.reserve(keys.size());
    for (const auto& key : keys) {
      encoded.push_back(RowCodec::Key(key));
      params.emplace_back(SqlBytes{encoded.back()});
      sql += "?,";
    }
    sql.back() = ')';
    SqlRows rows;
    Require(db_.QueryBytesBound(sql, params, rows));
    std::set<std::string_view> present;
    for (const auto& row : rows) {
      if (row.size() != 1 || !row.front()) RecordFormat::Invalid();
      present.emplace(*row.front());
    }
    std::vector<bool> found;
    for (const auto& key : encoded) found.push_back(present.contains(key));
    return found;
  }
  void PrefetchLeaseRows(std::span<const StoreKey> keys) const override {
    if (keys.size() < 2) return;
    std::vector<std::string> encoded;
    std::vector<metastore::SqlParam> params;
    // A renewal needs the grant and its single overwriteable receipt. The table tags sort
    // the parent before its receipt. Acquire both locks in that order in one SQL round trip.
    const bool heartbeat = keys.size() == 2 && keys[0].table == Table::NamedLease &&
                           keys[1].table == Table::LeaseRenewal && keys[0].owner == keys[1].owner &&
                           keys[0].name == keys[1].name;
    const auto table = heartbeat ? std::nullopt : std::optional{Table::LeaseHead};
    auto sql = "SELECT record_key,body FROM ms_records WHERE " + KeyList(table, keys, encoded, params) +
               " ORDER BY record_key";
    sql += RowLock();
    SqlRows rows;
    Require(db_.QueryBytesBound(sql, params, rows));
    // Merge the two ordered lists, including negative results. A duplicate or foreign row must
    // never cause us to mistake a live binding for an empty slot.
    size_t i = 0;
    for (const auto& row : rows) {
      if (row.size() != 2 || !row[0] || !row[1]) RecordFormat::Invalid();
      while (i < keys.size() && encoded[i] != *row[0]) cache_.insert_or_assign(keys[i++], std::nullopt);
      if (i == keys.size()) RecordFormat::Invalid();
      cache_.insert_or_assign(keys[i], Decode(keys[i], *row[0], *row[1]));
      ++i;
    }
    while (i < keys.size()) cache_.insert_or_assign(keys[i++], std::nullopt);
  }
  void SaveLeaseRows(StorePage fresh, StorePage existing) override {
    WriteRows(std::move(fresh), false, true);
    WriteRows(std::move(existing), true);
  }
  std::vector<GroupRecord> ReadGroups(std::span<const uint64_t> ids) const override {
    if (ids.empty()) return {};
    std::string sql = "SELECT record_key,body FROM ms_records WHERE cluster_id=? AND record_key IN (";
    std::vector<metastore::SqlParam> params;
    params.reserve(ids.size() + 1);
    params.emplace_back(cluster_id_);
    std::map<std::string, size_t, std::less<>> positions;
    for (auto id : ids) {
      auto [it, inserted] = positions.emplace(RowCodec::Key({Table::Group, id}), positions.size());
      if (!inserted) throw StoreFailure{{KYTESTORE_CORRUPTION, "duplicate group mapping"}};
      params.emplace_back(SqlBytes{it->first});
      sql += "?,";
    }
    sql.back() = ')';
    if (yield_locks_) sql += " ORDER BY record_key";
    sql += RowLock();
    SqlRows rows;
    Require(db_.QueryBytesBound(sql, params, rows));
    if (rows.size() != ids.size()) throw StoreFailure{{KYTESTORE_CORRUPTION, "referenced group is missing"}};
    std::vector<GroupRecord> groups(ids.size());
    for (const auto& row : rows) {
      if (row.size() != 2 || !row[0] || !row[1]) throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid group row"}};
      auto it = positions.find(*row[0]);
      if (it == positions.end()) throw StoreFailure{{KYTESTORE_CORRUPTION, "unexpected group key"}};
      auto decoded = Decode({Table::Group, ids[it->second]}, *row[0], *row[1]);
      groups[it->second] = std::get<GroupRecord>(std::move(decoded));
      positions.erase(it);
    }
    return groups;
  }
  void Put(StoreKey key, StoreRow row) override {
    BeforeWrite(key);
    if (db_.Postgres() && PhysicalTasks::Owns(key)) {
      StorePage rows;
      rows.emplace_back(std::move(key), std::move(row));
      physical_.WriteRows(std::move(rows), true);
      return;
    }
    if (db_.Postgres() && CatalogTasks::Owns(key.table)) {
      uint64_t affected = 0;
      Require(CatalogTasks::Write(db_, cluster_id_, key, row, true, affected));
      return;
    }
    auto encoded = RowCodec::Key(key);
    auto value = RowCodec::Encode(cluster_id_, encoded, row);
    const auto sql = db_.Postgres()
                         ? "INSERT INTO ms_records(cluster_id,record_key,body) VALUES(?,?,?) "
                           "ON CONFLICT(cluster_id,record_key) DO UPDATE SET body=excluded.body"
                         : "INSERT INTO ms_records(cluster_id,record_key,body) VALUES(?,?,?) AS new ON DUPLICATE KEY "
                           "UPDATE body=new.body";
    Require(db_.Write(sql, {cluster_id_, SqlBytes{encoded}, SqlBytes{value}}));
    cache_.insert_or_assign(std::move(key), std::move(row));
  }
  bool InsertIfAbsent(const StoreKey& key, const StoreRow& row) override {
    BeforeWrite(key);
    if (db_.Postgres() && PhysicalTasks::Owns(key)) return physical_.InsertIfAbsent(key, row);
    if (db_.Postgres() && CatalogTasks::Owns(key.table)) {
      uint64_t affected = 0;
      Require(CatalogTasks::Write(db_, cluster_id_, key, row, false, affected));
      return affected != 0;
    }
    const auto encoded = RowCodec::Key(key);
    const auto value = RowCodec::Encode(cluster_id_, encoded, row);
    uint64_t affected = 0;
    // The pool opens connections without CLIENT_FOUND_ROWS. A duplicate is an unchanged row (zero affected).
    // Avoid SELECT FOR UPDATE on an absent key, which locks the gap shared with unrelated inserts.
    Require(db_.Write(db_.Postgres() ? "INSERT INTO ms_records(cluster_id,record_key,body) VALUES(?,?,?) "
                                       "ON CONFLICT(cluster_id,record_key) DO NOTHING"
                                     : "INSERT INTO ms_records(cluster_id,record_key,body) VALUES(?,?,?) "
                                       "ON DUPLICATE KEY UPDATE record_key=ms_records.record_key",
                      {cluster_id_, SqlBytes{encoded}, SqlBytes{value}}, &affected));
    if (affected) cache_.insert_or_assign(key, row);
    return affected != 0;
  }
  void InsertNew(StorePage rows) override { WriteRows(std::move(rows), false); }
  bool CloseIdleSession(uint64_t id, const SessionRecord& session) override {
    if (!db_.Postgres()) return Transaction::CloseIdleSession(id, session);
    if (session.closed) return false;
    const StoreKey key{Table::Session, id}, expiry{Table::SessionExpiry, session.expires, id};
    const SessionRecord closed{session.expires, session.renew_sn, true};
    BeforeWrite(key);
    if (!CatalogTasks::CloseIdleSession(db_, cluster_id_, id, closed)) return false;
    cache_[key] = closed;
    RecordErase(expiry, {});
    return true;
  }
  size_t CollectIdleSessions(StorePage& due) override {
    if (!db_.Postgres() || due.empty()) return 0;
    if (access_ != MetadataStore::Access::GcPage) RecordFormat::Invalid();
    auto collected = CatalogTasks::CollectIdleSessions(db_, cluster_id_, NowMicros(), due);
    if (collected.empty()) return 0;
    std::sort(collected.begin(), collected.end());
    const auto erased = std::erase_if(due, [&](const auto& entry) {
      const auto& key = entry.first;
      if (key.name.size() != 1 || key.name[0] != char(Table::Session) ||
          !std::binary_search(collected.begin(), collected.end(), key.index))
        return false;
      const StoreKey session{Table::Session, key.index};
      cache_.erase(session);
      RecordErase(session, {});
      RecordErase(key, {});
      return true;
    });
    if (erased != collected.size()) RecordFormat::Invalid();
    return erased;
  }
  void RescheduleCatalog(const StoreKey& old_key, const StoreKey& new_key, uint64_t progress) override {
    if (!db_.Postgres()) return Transaction::RescheduleCatalog(old_key, new_key, progress);
    BeforeWrite(old_key);
    if (new_key != old_key) BeforeWrite(new_key);
    uint64_t changed = 0;
    Require(CatalogTasks::Reschedule(db_, cluster_id_, old_key, new_key, progress, changed));
    if (changed != 1) throw StoreFailure{{KYTESTORE_CONFLICT, "catalog task was rescheduled by another owner"}};
    if (new_key != old_key) RecordErase(old_key, {});
  }
  void SaveGroups(std::vector<GroupRecord> groups) override {
    StorePage rows;
    rows.reserve(groups.size());
    for (auto& g : groups) rows.emplace_back(StoreKey{Table::Group, g.chunk.plan.key.chunk_id}, std::move(g));
    WriteRows(std::move(rows), true);
  }
  void PutWorkRows(StorePage rows) override {
    for (const auto& [key, row] : rows)
      if (key.table != Table::Work && key.table != Table::Ready &&
          !(access_ == MetadataStore::Access::UnitReceipts && key.table == Table::Group))
        RecordFormat::Invalid();
    WriteRows(std::move(rows), true);
  }
  std::vector<StoreKey> PrefetchWorkRows(Table table, std::span<const StoreKey> keys, bool skip_busy) const override {
    if (table != Table::Work && table != Table::Group) RecordFormat::Invalid();
    if (keys.empty()) return {};
    if (db_.Postgres() && table == Table::Work) return physical_.Prefetch(keys, skip_busy);
    std::vector<std::string> encoded;
    std::vector<metastore::SqlParam> params;
    auto predicate = KeyList(table, keys, encoded, params);
    const auto lock = table == Table::Group && skip_busy ? " FOR SHARE" : " FOR UPDATE";
    SqlRows rows;
    Require(db_.QueryBytesBound("SELECT record_key,body FROM ms_records WHERE " + predicate + " ORDER BY record_key" +
                                    lock + (skip_busy ? " SKIP LOCKED" : ""),
                                params, rows));
    for (const auto& row : rows) {
      if (row.size() != 2 || !row[0] || !row[1]) RecordFormat::Invalid();
      const auto key = RowCodec::ReadKey(*row[0]);
      cache_.insert_or_assign(key, Decode(key, *row[0], *row[1]));
    }
    if (!skip_busy || rows.size() == keys.size()) return {};
    std::vector<StoreKey> busy;
    for (const auto& key : keys)
      if (!cache_.contains(key)) busy.push_back(key);
    if (busy.empty()) RecordFormat::Invalid();
    std::sort(busy.begin(), busy.end());
    // The Ready lock pins the dependency. A plain READ COMMITTED probe sees a locked row without waiting;
    // a committed dangling reference must surface as corruption instead of circulating forever.
    encoded.clear();
    params.clear();
    predicate = KeyList(table, busy, encoded, params);
    Require(db_.QueryBytesBound("SELECT record_key FROM ms_records WHERE " + predicate, params, rows));
    if (rows.size() != busy.size()) throw StoreFailure{{KYTESTORE_CORRUPTION, "missing work claim dependency"}};
    return busy;
  }
  void EraseGroupKeys(std::span<const StoreKey> keys, uint64_t blob) override {
    if (keys.size() <= 1 || !db_.Postgres()) return Transaction::EraseGroupKeys(keys, blob);
    // Borrow stable binary encodings for one primary-key lookup per element. RETURNING lists only rows
    // actually removed, including when a key was already absent or appeared twice in the input.
    std::vector<std::string> encoded;
    std::vector<std::string_view> params;
    encoded.reserve(keys.size());
    params.reserve(keys.size());
    for (const auto& key : keys) {
      if (key.table != Table::Group && (key.table != Table::Mapping || key.owner != blob)) RecordFormat::Invalid();
      BeforeWrite(key);
      params.emplace_back(encoded.emplace_back(RowCodec::Key(key)));
    }
    SqlRows rows;
    Require(
        db_.WriteReturning("WITH removed AS (DELETE FROM ms_records WHERE cluster_id=? AND record_key=ANY(?::bytea[]) "
                           "RETURNING record_key) SELECT record_key FROM removed",
                           {cluster_id_, metastore::SqlByteArray{params}}, rows));
    for (const auto& key : keys) cache_.insert_or_assign(key, std::nullopt);
    for (const auto& row : rows) {
      if (row.size() != 1 || !row[0]) RecordFormat::Invalid();
      RecordErase(RowCodec::ReadKey(*row[0]), {blob});
    }
  }
  void EraseReady(std::span<const StoreKey> keys) override {
    if (keys.empty()) return;
    if (DerivedTaskIndexes()) RecordFormat::Invalid();
    std::vector<std::string> encoded;
    std::vector<metastore::SqlParam> params;
    auto predicate = KeyList(Table::Ready, keys, encoded, params);
    for (const auto& key : keys) BeforeWrite(key);
    uint64_t affected = 0;
    Require(db_.WriteBound("DELETE FROM ms_records WHERE " + predicate, params, &affected));
    // Each selected index belongs to a locked ticket. A mismatch must roll back the claim.
    if (affected != keys.size()) throw StoreFailure{{KYTESTORE_CONFLICT, "ready index changed during batch"}};
    for (const auto& key : keys) {
      cache_.insert_or_assign(key, std::nullopt);
      RecordErase(key, {});
    }
  }
  Status ReserveIds(IdKind kind, uint64_t count, IdRange& range) override {
    range = {};
    if (!writable_ || kind >= IdKind::Count || !count) return {KYTESTORE_INVALID_ARGUMENT, "invalid ID reservation"};
    const auto key = uint64_t(kind);
    Require(db_.Write(db_.Postgres() ? "INSERT INTO ms_id_allocator(cluster_id,id_kind,reserved_through) VALUES(?,?,0) "
                                       "ON CONFLICT(cluster_id,id_kind) DO NOTHING"
                                     : "INSERT INTO ms_id_allocator(cluster_id,id_kind,reserved_through) VALUES(?,?,0) "
                                       "ON DUPLICATE KEY UPDATE reserved_through=ms_id_allocator.reserved_through",
                      {cluster_id_, key}));
    SqlRows rows;
    Require(db_.Query("SELECT reserved_through FROM ms_id_allocator WHERE cluster_id=? AND id_kind=? FOR UPDATE",
                      {cluster_id_, key}, rows));
    uint64_t high = 0;
    if (rows.size() != 1 || rows[0].size() != 1 || !rows[0][0] ||
        !kytestore::SystemUtil::ParseUnsigned(*rows[0][0], high))
      return {KYTESTORE_CORRUPTION, "invalid ID high-water mark"};
    const auto reserved = IdRange::After(high, count, kind == IdKind::Blob ? kytestore::kMaxBlobSequence : UINT64_MAX);
    if (!reserved.remaining) return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "ID sequence exhausted"};
    Require(db_.Write("UPDATE ms_id_allocator SET reserved_through=? WHERE cluster_id=? AND id_kind=?",
                      {reserved.last, cluster_id_, key}));
    range = reserved;
    return {};
  }
  bool RemoveRow(const StoreKey& key) override {
    BeforeWrite(key);
    if (db_.Postgres() && PhysicalTasks::Owns(key)) return physical_.Remove(key);
    if (db_.Postgres() && CatalogTasks::Owns(key.table)) {
      uint64_t affected = 0;
      Require(CatalogTasks::Remove(db_, cluster_id_, key, affected));
      cache_.erase(key);
      return affected != 0;
    }
    auto encoded = RowCodec::Key(key);
    uint64_t affected = 0;
    Require(db_.Write("DELETE FROM ms_records WHERE cluster_id=? AND record_key=?", {cluster_id_, SqlBytes{encoded}},
                      &affected));
    cache_.insert_or_assign(key, std::nullopt);
    return affected != 0;
  }
  void RollbackWrites() override {
    if (RequiresFullRollback()) throw StoreFailure{{KYTESTORE_INTERNAL, "this transaction requires a full rollback"}};
    if (!savepoint_) return;
    Require(db_.RollbackToSavepoint());
    // Preserve pointers to unrelated rows. Only rows modified since the savepoint changed visibility.
    for (const auto& key : changed_) cache_.erase(key);
    changed_.clear();
  }

 private:
  std::string KeyList(std::optional<Table> table, std::span<const StoreKey> keys, std::vector<std::string>& encoded,
                      std::vector<metastore::SqlParam>& params) const {
    std::string predicate = "cluster_id=? AND record_key IN (";
    encoded.reserve(keys.size());
    params.reserve(keys.size() + 1);
    params.emplace_back(cluster_id_);
    for (const auto& key : keys) {
      if (table && key.table != *table) RecordFormat::Invalid();
      params.emplace_back(SqlBytes{encoded.emplace_back(RowCodec::Key(key))});
      predicate += "?,";
    }
    predicate.back() = ')';
    return predicate;
  }
  void WriteRows(StorePage rows, bool replace, bool competing_claim = false) {
    if (rows.empty()) return;
    if (db_.Postgres()) {
      const auto typed = [](const auto& entry) {
        return PhysicalTasks::Owns(entry.first) || CatalogTasks::Owns(entry.first.table);
      };
      if (std::ranges::any_of(rows, typed)) {
        StorePage physical, catalog, ordinary;
        for (auto& entry : rows) {
          BeforeWrite(entry.first);
          if (PhysicalTasks::Owns(entry.first))
            physical.push_back(std::move(entry));
          else if (CatalogTasks::Owns(entry.first.table))
            catalog.push_back(std::move(entry));
          else
            ordinary.push_back(std::move(entry));
        }
        if (!physical.empty()) physical_.WriteRows(std::move(physical), replace);
        if (!catalog.empty()) {
          if (replace) RecordFormat::Invalid();  // PutWorkRows and SaveGroups accept only their own records.
          uint64_t affected = 0;
          auto status = CatalogTasks::InsertNew(db_, cluster_id_, catalog, affected);
          if (status.code == metastore::Code::kAlreadyExists || (status.ok() && affected != catalog.size()))
            throw StoreFailure{{KYTESTORE_CORRUPTION, "new catalog task already exists"}};
          Require(std::move(status));
        }
        rows = std::move(ordinary);
        if (rows.empty()) return;
      }
    }
    static constexpr std::string_view prefix = "INSERT INTO ms_records(cluster_id,record_key,body)";
    static const metastore::SqlKeyValueStatement insert(prefix);
    static const metastore::SqlKeyValueStatement upsert(
        prefix, " ON CONFLICT(cluster_id,record_key) DO UPDATE SET body=excluded.body",
        " AS new ON DUPLICATE KEY UPDATE body=new.body");
    std::vector<metastore::SqlKeyValue> bytes;
    bytes.reserve(rows.size());
    for (const auto& [key, row] : rows) {
      BeforeWrite(key);
      auto& [encoded, body] = bytes.emplace_back();
      encoded = RowCodec::Key(key);
      body = RowCodec::Encode(cluster_id_, encoded, row);
    }
    auto result = db_.WriteKeyValues(replace ? upsert : insert, cluster_id_, bytes);
    if (result.code == metastore::Code::kAlreadyExists && competing_claim)
      throw StoreFailure{{KYTESTORE_BUSY, "concurrent lease head claim"}};
    if (result.code == metastore::Code::kAlreadyExists)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "new catalog key already exists"}};
    Require(std::move(result));
    for (auto& [key, row] : rows) cache_.insert_or_assign(std::move(key), std::move(row));
  }
  std::string_view RangeSql(bool reverse) const {
    struct Statements {
      std::string snapshot;  // Consistent read of the map or the GC index.
      std::string shared;    // Foreground read that pins the selected rows.
      std::string update;    // Foreground mutation that waits for ownership.
      std::string nowait;    // GC mutation that yields to a competing owner.
      std::string claim;     // Work claim that skips tickets already held by another worker.
    };
    const auto build = [](std::string_view direction) {
      std::string base =
          "SELECT record_key,body FROM ms_records WHERE cluster_id=? "
          "AND record_key>=? AND record_key<=? ORDER BY record_key ";
      base.append(direction).append(" LIMIT ?");
      return Statements{base, base + " FOR SHARE", base + " FOR UPDATE", base + " FOR UPDATE NOWAIT",
                        base + " FOR UPDATE SKIP LOCKED"};
    };
    static const auto ascending = build("ASC"), descending = build("DESC");
    const auto& sql = reverse ? descending : ascending;
    if (access_ == MetadataStore::Access::ClaimWork) return sql.claim;
    if (NonlockingRead()) return sql.snapshot;
    if (!writable_) return sql.shared;
    return yield_locks_ ? sql.nowait : sql.update;
  }
  bool NonlockingRead() const {
    return access_ == MetadataStore::Access::ReadMap || access_ == MetadataStore::Access::GcRead;
  }
  bool RequiresFullRollback() const {
    using Access = MetadataStore::Access;
    return access_ == Access::ClaimWork || access_ == Access::UnitReceipts || access_ == Access::WriterPublication ||
           access_ == Access::GcWrite || access_ == Access::GcPage;
  }
  StoreRow Decode(const StoreKey& key, std::string_view encoded, std::string_view body) const {
    read_bytes_ += body.size();
    try {
      return RowCodec::Decode(cluster_id_, encoded, body);
    } catch (StoreFailure& error) {
      error.table = int(key.table);
      error.owner = key.owner;
      error.index = key.index;
      throw;
    }
  }
  void BeforeWrite(const StoreKey& key) {
    if (!writable_) throw StoreFailure{{KYTESTORE_CONFLICT, "write in a read-only MS transaction"}};
    if (access_ == MetadataStore::Access::ClaimWork && key.table != Table::Ready && key.table != Table::Work)
      throw StoreFailure{{KYTESTORE_INTERNAL, "work claim may only update tickets and their ready indexes"}};
    // These callbacks commit all their writes or roll back the whole transaction. Only the generic
    // decision path retains a rejected operation after undoing part of its work.
    if (RequiresFullRollback()) return;
    if (!savepoint_) {
      Require(db_.Savepoint());
      savepoint_ = true;
    }
    changed_.insert(key);
  }
  SqlSession& db_;
  const uint64_t cluster_id_;
  const MetadataStore::Access access_;
  const bool writable_;
  const bool yield_locks_;
  bool savepoint_ = false;
  mutable size_t read_bytes_ = 0;
  mutable std::optional<uint64_t> clock_;
  mutable std::map<StoreKey, std::optional<StoreRow>> cache_;
  PhysicalTasks physical_;
  std::set<StoreKey> changed_;
};

SqlMetadataStore::SqlMetadataStore(metastore::MetaStoreOptions options, uint64_t cluster_id, unsigned claim_workers)
    : endpoint_(kytestore::text::Concat(
          {options.backend, "://", options.host, ":", std::to_string(options.Port()), "/", options.database})),
      postgres_(options.backend == "postgres"),
      pool_(options, metastore::SqlPool::Isolation::Serializable),
      physical_pool_(
          [&] {
            if (!claim_workers || claim_workers > GroupClaimPolicy::kBuckets)
              throw std::invalid_argument("invalid physical SQL claim worker count");
            auto physical = options;
            physical.pool_size = 2 * claim_workers;  // Each claimant may overlap one receipt with its next claim.
            return physical;
          }(),
          metastore::SqlPool::Isolation::Serializable),
      background_pool_(
          [&] {
            options.pool_size = 1;
            options.pool_wait = std::chrono::milliseconds(20);
            options.io_timeout_seconds = 2;
            return options;
          }(),
          metastore::SqlPool::Isolation::Maintenance),
      cluster_id_(cluster_id) {}

void SqlMetadataStore::LogFailure(const Call& call, bool writable, const char* stage, const StoreFailure& f) {
  if (!kytestore::logging::Enabled(kytestore::logging::Level::WARNING)) return;
  // Keep corruption and ambiguous decisions visible during a sustained connectivity incident.
  const auto code = f.status.code;
  auto& limit = warnings_[code == KYTESTORE_CORRUPTION ? 0 : code == KYTESTORE_OUTCOME_UNKNOWN ? 1 : 2];
  if (!limit.Allow(kytestore::SystemUtil::MonotonicNanos(), 30000000000ULL)) return;
  const char* reason = "backend";
  if (code == KYTESTORE_CORRUPTION || f.status.message.starts_with("MS schema") ||
      (f.status.message.starts_with("incompatible MySQL table") ||
       f.status.message.starts_with("incompatible PostgreSQL table")) ||
      f.status.message.starts_with("schema metaserver"))
    reason = f.status.message.c_str();
  else if (f.status.cause_code == KYTESTORE_NOT_FOUND)
    reason = "sql_table_missing";
  LOG(WARNING,
      "MS metastore endpoint=%s cluster_id=%llu trace_id=%llu stage=%s writable=%u code=%s cause=%s "
      "table=%d owner=%llu index=%llu reason=%s",
      endpoint_.c_str(), static_cast<unsigned long long>(cluster_id_), static_cast<unsigned long long>(call.trace_id),
      stage, unsigned(writable), kytestore_status_label(code), kytestore_status_label(f.status.cause_code), f.table,
      static_cast<unsigned long long>(f.owner), static_cast<unsigned long long>(f.index), reason);
}

Status SqlMetadataStore::Schema(bool apply) {
  using namespace metastore;
  static_assert(RecordFormat::kVersion == 23, "Bump the MS schema version when changing stored rows");
  static_assert(KYTESTORE_BLOB_NAME_MAX_BYTES + 17 == 1041);
  static constexpr SqlColumn columns[] = {
      {"cluster_id", "bigint unsigned"}, {"record_key", "varbinary(1041)"}, {"body", "mediumblob"}};
  static constexpr SqlIndex indexes[] = {{"PRIMARY", "cluster_id,record_key", true}};
  static constexpr SqlTable records{
      "ms_records",
      "CREATE TABLE IF NOT EXISTS ms_records(cluster_id BIGINT UNSIGNED NOT NULL,record_key VARBINARY(1041) "
      "NOT NULL,body MEDIUMBLOB NOT NULL,PRIMARY KEY(cluster_id,record_key)) ENGINE=InnoDB",
      columns, indexes};
  static constexpr SqlColumn allocator_columns[] = {
      columns[0], {"id_kind", "tinyint unsigned"}, {"reserved_through", "bigint unsigned"}};
  static constexpr SqlIndex allocator_indexes[] = {{"PRIMARY", "cluster_id,id_kind", true}};
  static constexpr SqlTable allocator{
      "ms_id_allocator",
      "CREATE TABLE IF NOT EXISTS ms_id_allocator(cluster_id BIGINT UNSIGNED NOT NULL,id_kind TINYINT UNSIGNED "
      "NOT NULL,reserved_through BIGINT UNSIGNED NOT NULL,PRIMARY KEY(cluster_id,id_kind)) ENGINE=InnoDB",
      allocator_columns, allocator_indexes};
  if (!cluster_id_) return {KYTESTORE_INVALID_ARGUMENT, "missing MS cluster ID"};
  std::unique_ptr<SqlSession> db;
  try {
    SqlTransaction::Require(pool_.Acquire(db));
    SqlTransaction::Require(db->CheckAuthority());
    SqlSchemaBackend backend(*db);
    const auto tables = [&](bool create) -> metastore::Result {
      const auto visit = [&](const SqlTable& table) {
        return create ? backend.EnsureTable(table) : backend.VerifyTable(table);
      };
      auto s = visit(records);
      if (s.ok()) s = visit(allocator);
      if (s.ok() && postgres_) {
        s = visit(PhysicalTasks::Schema());
        for (const auto& table : CatalogTasks::Tables())
          if (s.ok()) s = visit(table);
      }
      return s;
    };
    const auto initialize = [&]() -> metastore::Result {
      auto s = tables(true);
      if (!s.ok()) return s;
      // Empty tables may remain after interrupted initial DDL. A populated, unversioned
      // catalog cannot establish which format or which outstanding ID grants it belongs to.
      SqlRows rows;
      std::string occupied = "SELECT 1 WHERE EXISTS(SELECT 1 FROM ms_records) OR EXISTS(SELECT 1 FROM ms_id_allocator)";
      if (postgres_) {
        occupied.append(" OR EXISTS(SELECT 1 FROM ").append(PhysicalTasks::Schema().name).append(")");
        for (const auto& table : CatalogTasks::Tables())
          occupied.append(" OR EXISTS(SELECT 1 FROM ").append(table.name).append(")");
      }
      s = db->Query(occupied, {}, rows);
      if (s.ok() && !rows.empty()) return {metastore::Code::kConflict, "unversioned MS catalog contains data"};
      return s.ok() && postgres_ ? sql::PostgresCreate::Install(*db) : s;
    };
    const auto verify = [&] {
      auto s = tables(false);
      return s.ok() && postgres_ ? sql::PostgresCreate::Verify(*db) : s;
    };
    const SchemaStep steps[] = {{initialize, verify}};
    const SchemaPlan plan{"metaserver", steps, postgres_ ? kPostgresSchemaVersion : kCatalogSchemaVersion};
    SqlTransaction::Require(apply ? SchemaManager::Apply(backend, plan) : SchemaManager::Check(backend, plan));
    return {};
  } catch (const StoreFailure& failure) {
    LogFailure({}, apply, "schema", failure);
    return failure.status;
  }
}
Status SqlMetadataStore::ApplySchema() { return Schema(true); }
Status SqlMetadataStore::CheckSchema() { return Schema(false); }

std::optional<Status> SqlMetadataStore::TryCreateBlob(const Call& call, const BlobCreateRows& rows) {
  if (!postgres_) return std::nullopt;
  if (!cluster_id_ || call.cluster_id != cluster_id_)
    return Status{KYTESTORE_CLUSTER_MISMATCH, "wrong MS store cluster"};
  const v2::local::IoDeadline deadline(call.timeout_us);
  if (!deadline.Remaining()) return Status{KYTESTORE_DEADLINE_EXCEEDED, "CreateBlob expired before checkout"};
  try {
    std::unique_ptr<SqlSession> db;
    SqlTransaction::Require(pool_.Acquire(db));
    bool inserted = false;
    SqlTransaction::Require(sql::PostgresCreate::Insert(*db, cluster_id_, rows, deadline, inserted));
    // The PL/pgSQL exception block rolls back all four rows before reporting a primary-key collision.
    // Releasing this lease before falling back also permits a one-connection pool to make progress.
    if (!inserted) return std::nullopt;
    return Status{};
  } catch (const StoreFailure& failure) {
    LogFailure(call, true, "create_blob", failure);
    return failure.status;
  } catch (const std::bad_alloc&) {
    return Status{KYTESTORE_OUT_OF_MEMORY, "CreateBlob encoding allocation failed"};
  }
}

Status SqlMetadataStore::ReadOne(const Call& call, const StoreKey& key, std::optional<StoreRow>& out) {
  if (!postgres_ || PhysicalTasks::Owns(key) || CatalogTasks::Owns(key.table))
    return MetadataStore::ReadOne(call, key, out);
  out.reset();
  if (!cluster_id_ || call.cluster_id != cluster_id_) return {KYTESTORE_CLUSTER_MISMATCH, "wrong MS store cluster"};
  const v2::local::IoDeadline deadline(call.timeout_us);
  static const Status timeout{KYTESTORE_DEADLINE_EXCEEDED, "metadata point read expired"};
  if (deadline.Expired()) return timeout;
  try {
    std::unique_ptr<SqlSession> db;
    SqlTransaction::Require(pool_.Acquire(db));
    const auto encoded = RowCodec::Key(key);
    // One statement snapshot covers both the schema and the value. The scalar subquery preserves the guard
    // row on a miss. The lease still uses its ordinary session reset on return.
    static const auto query = "SELECT " + metastore::SqlDialect(true).Authority() +
                              ",(SELECT version FROM public.kyte_schema_versions WHERE component='metaserver'),"
                              "(SELECT body FROM public.ms_records WHERE cluster_id=? AND record_key=?)";
    SqlRows rows;
    if (deadline.Expired()) return timeout;
    SqlTransaction::Require(db->Query(query, {cluster_id_, SqlBytes{encoded}}, rows));
    SqlTransaction::VerifyAuthority(*db, rows, 3);
    if (deadline.Expired()) return timeout;
    if (rows[0][2]) out = RowCodec::Decode(cluster_id_, encoded, *rows[0][2]);
    return {};
  } catch (StoreFailure& failure) {
    failure.table = static_cast<int>(key.table);
    failure.owner = key.owner;
    failure.index = key.index;
    LogFailure(call, false, "point_read", failure);
    return failure.status;
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, "metadata point read allocation failed"};
  }
}

Status SqlMetadataStore::Run(const Call& call, bool writable, const std::function<Status(Transaction&)>& action) {
  return Execute(call, writable ? Access::Write : Access::Read, action);
}
Status SqlMetadataStore::Background(const Call& call, bool writable,
                                    const std::function<Status(Transaction&)>& action) {
  return Execute(call, writable ? Access::GcWrite : Access::GcRead, action);
}
Status SqlMetadataStore::RunGcPage(const Call& call, const std::function<Status(Transaction&)>& action) {
  // An owner can be acquired only under a live Session lock. Closed Sessions cannot be reopened;
  // their exact locked rows and GC tickets are sufficient to retire them at READ COMMITTED.
  if (!postgres_) return Background(call, true, action);
  return Execute(call, Access::GcPage, action, SqlSession::Isolation::ReadCommittedWrite);
}
Status SqlMetadataStore::RunWriterPublication(const Call& call, const std::function<Status(Transaction&)>& action) {
  // OpenWrite locks the same Session row before inserting an OwnerBlob. At READ COMMITTED the
  // subsequent last-owner lookup sees all owners committed before we acquired that session lock.
  return Execute(call, Access::WriterPublication, action,
                 postgres_ ? SqlSession::Isolation::ReadCommittedWrite : SqlSession::Isolation::SessionDefault);
}
Status SqlMetadataStore::RunUnitReceipts(const Call& call, const std::function<Status(Transaction&)>& action) {
  // A CS confirms existing keys. After a competing disk updates the same Group, read its committed mask under
  // FOR UPDATE and add our slots. No range or absence check participates in this decision.
  return Execute(call, Access::UnitReceipts, action, SqlSession::Isolation::ReadCommittedWrite);
}
metastore::SqlPool& SqlMetadataStore::PoolFor(Access access) {
  switch (access) {
    case Access::ClaimWork:
    case Access::UnitReceipts:
    case Access::WorkResult:
      return physical_pool_;
    case Access::CatalogMaintenance:
    case Access::GcRead:
    case Access::GcWrite:
    case Access::GcPage:
      return background_pool_;
    default:
      return pool_;
  }
}
void SqlMetadataStore::Metrics(protocol::OpenMetricsCounters& out) const {
  if (!postgres_) return;
  constexpr std::array pools{"foreground", "physical", "catalog"};
  const auto stats = PoolStats();
  auto gauge = [&](std::string_view name, unsigned metastore::PoolStats::*field) {
    out.GaugeFamily(name);
    for (size_t i = 0; i < pools.size(); ++i) out.Sample(stats[i].*field, {{"pool", pools[i]}});
  };
  gauge("kytestore_metaserver_metastore_pool_in_use", &metastore::PoolStats::active);
  gauge("kytestore_metaserver_metastore_pool_capacity", &metastore::PoolStats::capacity);
  gauge("kytestore_metaserver_metastore_pool_waiters", &metastore::PoolStats::waiting);
  gauge("kytestore_metaserver_metastore_pool_peak_waiters", &metastore::PoolStats::peak_waiting);
  out.Family("kytestore_metaserver_metastore_pool_waits");
  for (size_t i = 0; i < pools.size(); ++i) out.Sample(stats[i].waits, {{"pool", pools[i]}});
  out.Family("kytestore_metaserver_metastore_pool_wait_microseconds");
  for (size_t i = 0; i < pools.size(); ++i) out.Sample(stats[i].wait_us, {{"pool", pools[i]}});
  out.Family("kytestore_metaserver_metastore_pool_timeouts");
  for (size_t i = 0; i < pools.size(); ++i) out.Sample(stats[i].timeouts, {{"pool", pools[i]}});
  out.Family("kytestore_metaserver_postgres_rejections");
  for (size_t i = 0; i < pools.size(); ++i) {
    out.Sample(stats[i].serialization_failures, {{"pool", pools[i]}, {"sqlstate", "40001"}});
    out.Sample(stats[i].deadlocks, {{"pool", pools[i]}, {"sqlstate", "40P01"}});
  }
}
Status SqlMetadataStore::RunCatalogMaintenance(const Call& call, const std::function<Status(Transaction&)>& action) {
  return Execute(call, Access::CatalogMaintenance, action, SqlSession::Isolation::Serializable);
}
Status SqlMetadataStore::RunWorkResult(const Call& call, const std::function<Status(Transaction&)>& action) {
  return Execute(call, Access::WorkResult, action);
}
Status SqlMetadataStore::RunWorkClaim(const Call& call, const std::function<Status(Transaction&)>& action) {
  return Execute(call, Access::ClaimWork, action);
}
Status SqlMetadataStore::ReadMapSnapshot(const Call& call, const std::function<Status(Transaction&)>& action) {
  return Execute(call, Access::ReadMap, action);
}
Status SqlMetadataStore::ReserveIds(const Call& call, IdKind kind, uint64_t count, IdRange& out) {
  out = {};
  if (!count || kind >= IdKind::Count) return {KYTESTORE_INVALID_ARGUMENT, "invalid ID reservation"};
  IdRange tentative;
  // This decision has only one input row, locked through publication. READ COMMITTED observes the winner after
  // waiting on a concurrent refill and avoids aborting another MS's grant on an obsolete snapshot.
  auto s = Execute(
      call, Access::Write, [&](SqlTransaction& tx) { return tx.ReserveIds(kind, count, tentative); },
      SqlSession::Isolation::ReadCommittedWrite);
  if (s.ok()) out = tentative;
  return s;
}
template <class Action>
Status SqlMetadataStore::Execute(const Call& call, Access access, const Action& action,
                                 SqlSession::Isolation isolation) {
  const bool writable = Writable(access), background = Collection(access);
  if (background && pool_.Saturated()) return {KYTESTORE_BUSY, "MS foreground SQL pool is saturated"};
  if (!cluster_id_ || call.cluster_id != cluster_id_) return {KYTESTORE_CLUSTER_MISMATCH, "wrong MS store cluster"};
  const v2::local::IoDeadline deadline(call.timeout_us);
  const auto timeout = Status{KYTESTORE_DEADLINE_EXCEEDED, "MS deadline expired before commit"};
  if (deadline.Expired()) return timeout;
  MetadataRemovalLog removals;
  const char* stage = "acquire";
  try {
    std::unique_ptr<SqlSession> db;
    auto& pool = PoolFor(access);
    SqlTransaction::Require(pool.Acquire(db));
    stage = "begin";
    if (access == Access::GcWrite) isolation = SqlSession::Isolation::Serializable;
    if (access == Access::ClaimWork) isolation = SqlSession::Isolation::ReadCommittedWrite;
    if (access == Access::ReadMap) isolation = SqlSession::Isolation::RepeatableRead;
    SqlTransaction::Require(db->Begin(isolation));
    stage = "authority";
    // PostgreSQL serializable SELECTs use a snapshot. Hold the version row across a decision so a schema
    // publication cannot race its commit. InnoDB already locks plain reads at SERIALIZABLE.
    const bool pin_schema = db->Postgres() || access == Access::ClaimWork || access == Access::ReadMap;
    std::optional<uint64_t> now;
    if (db->Postgres() && (access == Access::ClaimWork || access == Access::UnitReceipts))
      now = SqlTransaction::PinPhysicalPage(*db);
    else
      SqlTransaction::Authority(*db, pin_schema);
    if (deadline.Expired()) return timeout;
    SqlTransaction tx(*db, cluster_id_, access, now);
    stage = "records";
    auto result = action(tx);
    // Check the primary again after lock waits, before publishing either data or a business rejection.
    stage = "authority";
    SqlTransaction::Authority(*db, pin_schema);
    if (deadline.Expired()) return timeout;
    if (!result.ok()) {
      stage = "rollback";
      SqlTransaction::Require(db->Rollback());
      if (result.code == KYTESTORE_CORRUPTION) {
        stage = "records";
        throw StoreFailure{std::move(result)};
      }
      return result;
    }
    stage = "commit";
    // The business callback has already executed. Losing the COMMIT reply can leave a durable decision;
    // the operation ID is the authority for replay after reconnect.
    auto committed = SqlTransaction::Storage(db->CommitTransactionLocal());
    if (!committed.ok()) {
      if (!writable && committed.code == KYTESTORE_OUTCOME_UNKNOWN) committed.code = KYTESTORE_UNAVAILABLE;
      throw StoreFailure{std::move(committed)};
    }
    removals = tx.TakeRemovalLog();
  } catch (const StoreFailure& failure) {
    LogFailure(call, writable, stage, failure);
    return failure.status;
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, "MS metastore transaction allocation failed"};
  }
  // The database lease and row locks are released before writing to the process log.
  removals.Write(call, background);
  return {};
}
}  // namespace kyte::meta
