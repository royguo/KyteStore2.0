#include "index/filesystem.h"
#include "index/lease_record.h"

namespace neofs {
uint64_t FileSystem::Now() const {
  // A controlled clock supplies all passage of time in deterministic tests.
  return clock_ ? local_time_.Observe(clock_(), 0) : time_->Now();
}
// Rebuild only the membership hint, never a second copy of lease deadlines.
// Scan the open-file table in bounded windows before serving the first request.
// Do not filter by wall clock: an expired row is removed by its normal sweep
// or atomically replaced by the next writer.
Status FileSystem::RecoverWriters() {
  single_writers_.clear();
  Position cursor;
  for (;;) {
    ScanRows rows;
    auto s = journal_.Rows().Scan(kOpenFiles, cursor, kScanRows, rows, true);
    if (!s.ok()) return s;
    for (auto& [key, row] : rows) {
      const auto token = NumberAt(key.name, 9);
      if (!(token & kSingleWriterToken)) continue;
      if ((token & kReadOnlyPin) || !single_writers_.insert(key.rank).second) return Corrupt();
    }
    if (rows.size() < kScanRows) break;
    cursor = rows.rbegin()->first;
  }
  return {};
}

// Admission and recovery use exactly the same ordering and expiry decoder.
// Start above the private upload token and stop before the reader range.
static Status VisitWriters(Tables& t, Inode id, uint64_t from, auto visit) {
  std::vector<std::pair<uint64_t, std::string>> rows;
  do {
    rows.clear();
    auto s = t.Scan(kOpenFiles, id, from, rows, kMaxBatch, kReadOnlyPin - 1);
    if (!s.ok()) return s;
    for (const auto& [token, bytes] : rows) {
      uint64_t deadline, peer = 0;
      s = Expiration(bytes, deadline, false, &peer);
      if (s.ok()) s = visit(token, deadline, peer);
      if (!s.ok()) return s;
      from = token + 1;
    }
  } while (rows.size() == kMaxBatch);
  return {};
}

// Shared opens and writes by name normally need no lease IO. A single-writer
// open also checks ordinary writers on this inode.
Status FileSystem::CheckWriters(Tables& t, Inode id, std::optional<uint32_t> opening) {
  const auto flags = opening.value_or(0);
  if (flags & kOpenReader) return {};
  const bool exclusive = flags & kOpenSingleWriter;
  if (!exclusive && !single_writers_.contains(id)) return {};
  return VisitWriters(t, id, exclusive ? 1 : kSingleWriterToken,
                      [&](uint64_t token, uint64_t deadline, uint64_t peer) -> Status {
                        if (t.EditTime() < deadline || DrainWriter(peer)) return Error(KYTESTORE_BUSY);
                        // Remove expired predecessors in the same edit as the new grant.
                        // Replacement grants a different inode and leaves the old pins alone.
                        if (opening && !(flags & kOpenReplace)) {
                          auto s = ReleaseLocks(t, id, token);
                          return s.ok() ? t.Drop(kOpenFiles, id, token) : s;
                        }
                        return {};
                      });
}

// An inode owner's FIFO orders this check with opens, renewal, writes and close.
// No name lookup, timer or background sweep can intervene between comparison
// and removal. Only the lease row changes. Existing read pins stay valid.
Status FileSystem::InspectWriters(Tables& t, Inode id, const Request& request, Reply& out) {
  const auto now = request.op == Op::RecoverLease ? t.EditTime() : Now();
  WriterLease lease{id};
  uint64_t expected = 0;
  if (request.op == Op::RecoverLease && !DecodeGrant(request.Bytes(), expected))
    return Error(KYTESTORE_INVALID_ARGUMENT);
  bool matched = false;
  auto s = VisitWriters(t, id, 1, [&](uint64_t token, uint64_t deadline, uint64_t peer) -> Status {
    if (expected && token == (kSingleWriterToken | expected)) {
      if (DrainWriter(peer)) return Error(KYTESTORE_BUSY);
      matched = true;
    }
    if (deadline <= now && DrainWriter(peer)) return Error(KYTESTORE_BUSY);
    if (deadline <= now) return {};
    if (lease.grant) return Error(KYTESTORE_CORRUPTION);
    if (token & kSingleWriterToken) {
      lease.grant = token & ~kSingleWriterToken;
      if (lease.remaining_ms || !lease.grant || lease.grant >= kSequenceLimit) return Error(KYTESTORE_CORRUPTION);
    }
    lease.remaining_ms = std::max(lease.remaining_ms, deadline - now);
    return {};
  });
  if (!s.ok()) return s;

  if (request.op == Op::GetWriterLease) {
    out.data = EncodeWriterLease(lease);
    return {};
  }
  if (lease.remaining_ms && !lease.grant) return Error(KYTESTORE_BUSY);
  if (lease.grant && lease.grant != expected) return Error(KYTESTORE_CONFLICT);
  // Remove a matching row even if expiry raced the request. A clock rollback
  // must not reauthorize it. A repeated recovery after removal stages nothing.
  return matched ? ReleaseLease(t, id, kSingleWriterToken | expected) : Status{};
}

Status FileSystem::RenewBatch(const Request& request, Reply& reply) {
  // The wire validator checked every key and its owner. Fetch the lease
  // leaves together. A closed or expired slot cannot recreate its token
  // or prevent renewal of a live neighbor in this same publication.
  Tables t(journal_);
  std::vector<OpenToken> handles;
  std::vector<Position> keys;
  for (const auto& item : request.batch) {
    auto& key = handles.emplace_back();
    if (!DecodeHandle(item.name, key) || key.token == kOrphanPin) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!readers_.Deadline(key.inode, key.token)) keys.push_back(NumberKey(key.inode, key.token));
  }
  auto s = keys.empty() ? Status{} : t.Prefetch(kOpenFiles, keys);
  if (!s.ok()) return s;
  auto now = Now();
  const auto deadline = Deadline(now);
  std::vector<BatchResult> rows;
  size_t stored = 0;
  for (const auto& h : handles) {
    if (auto until = readers_.Deadline(h.inode, h.token)) {
      rows.push_back({now < until ? Status{} : Error(KYTESTORE_CLOSED), {}});
      continue;
    }
    const auto& key = keys[stored++];
    const Record* row;
    s = t.Fetch(kOpenFiles, key, row);
    if (!s.ok()) return s;
    uint64_t until = 0, peer = 0;
    if (row) {
      if (!row->embedded || row->inode != kOpenFiles) return Error(KYTESTORE_CORRUPTION);
      s = Expiration(row->data, until, false, &peer);
      if (!s.ok()) return s;
    }
    if (now >= until || (peer && peer != request.sender))
      rows.push_back({Error(KYTESTORE_CLOSED), {}});
    else {
      s = t.Set(kOpenFiles, key, Record{kOpenFiles, false, peer ? Deadline(now, peer) : deadline, true});
      if (!s.ok()) return s;
      rows.emplace_back();
    }
  }
  // A mixed renewal must pass durable admission before extending memory leases.
  if (!keys.empty()) s = t.Stage(config_.capacity);
  if (s.ok()) {
    for (size_t i = 0; i < handles.size(); ++i) {
      const auto& h = handles[i];
      if (rows[i].status.ok() && readers_.Deadline(h.inode, h.token)) readers_.Renew(h.inode, h.token, now);
    }
    reply.results = std::move(rows);
  }
  return s;
}
Status FileSystem::CheckOpen(Tables& t, Inode id, uint64_t token, uint64_t sender) {
  if (token == kOrphanPin) return Error(KYTESTORE_CLOSED);
  if (auto deadline = readers_.Deadline(id, token)) return Now() < deadline ? Status{} : Error(KYTESTORE_CLOSED);
  std::string bytes;
  auto s = t.Get(kOpenFiles, id, token, bytes);
  if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Error(KYTESTORE_CLOSED) : s;
  uint64_t deadline, peer = 0;
  s = Expiration(bytes, deadline, false, &peer);
  if (!s.ok()) return s;
  if (IsWritePin(token) && (!peer || peer != sender)) return Error(KYTESTORE_CLOSED);
  if (peer && sender && peer != sender) return Error(KYTESTORE_CLOSED);
  return Now() < deadline ? Status{} : Error(KYTESTORE_CLOSED);
}
Status FileSystem::Close(Tables& t, Inode inode, uint64_t token) {
  auto s = ReleaseLocks(t, inode, token);
  if (s.ok()) s = t.Drop(kOpenFiles, inode, token);
  // Lease expiry (including the hidden upload token) releases a pin, never a name.
  File f;
  if (s.ok()) s = Files(t, data_, config_.inlined_filesize_upper_limit).Load(inode, f);
  if (s.ok() && token == kOrphanPin && (f.nlink || f.NonData())) return Corrupt();
  return s.ok() && !f.nlink ? TryRetire(t, inode, f, token == kOrphanPin) : s;
}
Status FileSystem::ReleaseLease(Tables& t, Inode inode, uint64_t token) {
  if (readers_.Deadline(inode, token)) {
    readers_.Remove(inode, token);
    // An unlinked file already has an orphan marker. Maintenance owns reclamation.
    return {};
  }
  auto s = Close(t, inode, token);
  if (s.ok()) s = t.Stage(config_.capacity);
  if (s.ok() && (token & kSingleWriterToken)) single_writers_.erase(inode);
  return s;
}
Status FileSystem::UpdateLease(Tables& t, Inode id, uint64_t token, uint64_t peer) {
  if (!token) return Error(KYTESTORE_NO_SPACE);
  if (readers_.Deadline(id, token)) {
    readers_.Renew(id, token, Now());
    return {};
  }
  auto s = t.Put(kOpenFiles, id, token, Deadline(Now(), (token & kSingleWriterToken) || IsWritePin(token) ? peer : 0));
  return s.ok() ? t.Stage(config_.capacity) : s;
}

Status FileSystem::Grant(Tables& t, Inode id, uint64_t sequence, uint32_t flags, Reply& out, uint64_t peer,
                         std::optional<uint64_t> eof) {
  // Publish the inode changes and its first lease as one private edit.
  // No sequence is consumed if admission fails. The owner holds the
  // response until the commit covering the entire group is durable.
  if (!sequence || sequence >= kSequenceLimit) return Error(KYTESTORE_NO_SPACE);
  if (LeaseTag(flags) == kReadOnlyPin) {
    // O_CREAT can include a new inode (sequence is then one past it).
    // Only stage that edit. Opening an existing file normally writes nothing.
    if (sequence != journal_.Next()) {
      if (auto s = t.Stage(config_.capacity); !s.ok()) return s;
      journal_.AdvanceTo(sequence);
    }
    if (reader_next_ == reader_end_) {
      // The FIFO withholds its replies until the durable high watermark
      // covers this range. A replacement owner skips its entire unused tail.
      constexpr uint64_t kRange = 65536;
      reader_next_ = sequence;
      reader_end_ = std::min(sequence + kRange, kSequenceLimit);
      journal_.AdvanceTo(reader_end_);
      journal_.Rows().ReserveSequence();
    }
    const uint64_t token = kReadOnlyPin | reader_next_++;
    readers_.Add(id, token, Now());
    out.data = EncodeHandle({id, token}, eof);
    return {};
  }
  const auto token = sequence | LeaseTag(flags);
  auto s = UpdateLease(t, id, token, peer);
  if (!s.ok()) return s;
  // Change the hint only after successful staging. A failed group commit
  // discards this owner and rebuilds the hint from the confirmed prefix.
  if (flags & kOpenSingleWriter)
    single_writers_.insert(id);
  else if (!(flags & kOpenReader))
    single_writers_.erase(id);
  journal_.AdvanceTo(sequence + 1);
  out.data = EncodeHandle({id, token}, eof);
  return {};
}

Status FileSystem::CreateAndOpen(Tables& t, const Request& r, Reply& out) {
  const auto sequence = journal_.Next();
  if (sequence >= kSequenceLimit - 1) return Error(KYTESTORE_NO_SPACE);
  const auto id = (sequence << 16) | config_.shard;
  auto s = t.Set(r.parent, Key(r.name), Record{id, false, {}});
  File file;
  file.times = Times::New(t.EditTime());
  if (s.ok()) s = t.Put(kInodes, id, 0, file.Encode());
  if (s.ok()) s = InitialAttributes(t, id, r.Bytes());
  return s.ok() ? Grant(t, id, sequence + 1, r.limit, out, r.sender) : s;
}

Status FileSystem::Expire(bool& changed) {
  ScanRows rows;
  auto s = journal_.Rows().Scan(kOpenFiles, expiration_cursor_, kScanRows, rows, true);
  if (!s.ok()) return s;
  Position next;
  const auto now = Now();
  readers_.Expire(now);
  std::vector<std::pair<Inode, uint64_t>> expired;
  // Never borrow the page across another cache access.
  for (auto& [key, r] : rows) {
    next = key;
    const auto token = NumberAt(key.name, 9);
    if (token == kOrphanPin) {
      if (r.data != kOrphanValue) return Corrupt();
      if (!readers_.Protects(key.rank)) expired.emplace_back(key.rank, token);
    } else {
      uint64_t deadline, peer = 0;
      s = Expiration(r.data, deadline, token == 0, &peer);
      if (!s.ok()) return s;
      if (deadline <= now && (IsWritePin(token) || !DrainWriter(peer))) expired.emplace_back(key.rank, token);
    }
    if (expired.size() == 16) break;
  }
  if (rows.size() < kScanRows && expired.size() < 16) next = {};
  while (!expired.empty()) {
    Tables t(journal_);
    for (auto [id, token] : expired) {
      s = Close(t, id, token);
      if (!s.ok()) return s;
    }
    s = t.Stage(config_.capacity);
    // The expiration cursor advances only over an admitted prefix. A
    // crowded segment can still make progress on a smaller private edit.
    if (s.code == KYTESTORE_NO_SPACE && expired.size() > 1) {
      expired.resize(expired.size() / 2);
      next = NumberKey(expired.back().first, expired.back().second);
      continue;
    }
    if (!s.ok()) return s;
    for (auto [id, token] : expired)
      if (token & kSingleWriterToken) single_writers_.erase(id);
    changed = true;
    break;
  }
  expiration_cursor_ = std::move(next);
  return {};
}
}  // namespace neofs
