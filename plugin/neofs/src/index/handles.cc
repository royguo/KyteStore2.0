#include <chrono>

#include "index/filesystem.h"
#include "index/upload.h"

namespace neofs {
uint64_t FileSystem::Now() const {
  if (clock_) return clock_();
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
static Status Expiration(std::string_view bytes, uint64_t& deadline, bool ingest = false, uint64_t* owner = nullptr) {
  if (ingest) {
    UploadBinding binding;
    if (!binding.Decode(bytes)) return Error(KYTESTORE_CORRUPTION);
    deadline = binding.until;
    return {};
  }
  Decoder d(bytes);
  deadline = d.U64();
  if (bytes.size() == 16) {
    auto peer = d.U64();
    if (!peer) return Error(KYTESTORE_CORRUPTION);
    if (owner) *owner = peer;
  }
  return deadline && d.Done() ? Status{} : Error(KYTESTORE_CORRUPTION);
}
static std::string Deadline(uint64_t now, uint64_t peer = 0) {
  Encoder e;
  e.U64(now + kFileLeaseMs);
  if (peer) e.U64(peer);
  return std::move(e.bytes);
}
// Rebuild only the membership hint, never a second copy of lease deadlines.
// Scan the open-file table in bounded windows before serving the first request.
// Do not filter by wall clock: an expired row is removed by its normal sweep
// or atomically replaced by the next writer.
Status FileSystem::RecoverWriters() {
  single_writers_.clear();
  const auto& pages = journal_.Pages();
  auto it = pages.lower_bound({kOpenFiles, {}});
  while (it != pages.end() && it->first.directory == kOpenFiles) {
    std::vector<Index::const_iterator> window;
    while (it != pages.end() && it->first.directory == kOpenFiles && window.size() < kMaxBatch) window.push_back(it++);
    bool valid = true;
    auto s = journal_.Visit(
        window,
        [&](const PageKey&, PageView view) {
          Page scratch;
          for (const auto& [key, row] : view.Rows(scratch)) {
            const auto token = NumberAt(key.name, 9);
            if (!(token & kSingleWriterToken)) continue;
            if ((token & kReadOnlyPin) || !row.embedded || row.inode != kOpenFiles ||
                !single_writers_.insert(key.rank).second)
              valid = false;
          }
        },
        PageAccess::Scan);
    if (!s.ok()) return s;
    if (!valid) return Error(KYTESTORE_CORRUPTION);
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
                        if (opening && !(flags & kOpenReplace)) return t.Drop(kOpenFiles, id, token);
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
  std::vector<Position> keys;
  for (const auto& item : request.batch) {
    OpenToken key;
    if (!DecodeHandle(item.name, key)) return Error(KYTESTORE_INVALID_ARGUMENT);
    keys.push_back(NumberKey(key.inode, key.token));
  }
  auto s = t.Prefetch(kOpenFiles, keys);
  if (!s.ok()) return s;
  auto now = Now();
  const auto deadline = Deadline(now);
  std::vector<BatchResult> rows;
  for (const auto& key : keys) {
    const Record* row;
    s = t.Fetch(kOpenFiles, key, row);
    if (!s.ok()) return s;
    uint64_t until = 0, peer = 0;
    if (row) {
      auto value = std::get_if<std::string>(&row->data);
      if (!row->embedded || row->inode != kOpenFiles || !value) return Error(KYTESTORE_CORRUPTION);
      s = Expiration(*value, until, false, &peer);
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
  s = t.Stage(config_.capacity);
  if (s.ok()) reply.results = std::move(rows);
  return s;
}
Status FileSystem::CheckOpen(Tables& t, Inode id, uint64_t token, uint64_t sender) {
  std::string bytes;
  auto s = t.Get(kOpenFiles, id, token, bytes);
  if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Error(KYTESTORE_CLOSED) : s;
  uint64_t deadline, peer = 0;
  s = Expiration(bytes, deadline, false, &peer);
  if (peer && sender && peer != sender) return Error(KYTESTORE_CLOSED);
  if (!s.ok()) return s;
  return Now() < deadline ? Status{} : Error(KYTESTORE_CLOSED);
}
Status FileSystem::Close(Tables& t, Inode inode, uint64_t token) {
  auto s = t.Drop(kOpenFiles, inode, token);
  // Lease expiry (including the hidden upload token) releases a pin, never a name.
  File f;
  if (s.ok()) s = Files(t, data_, config_.inlined_filesize_upper_limit).Load(inode, f);
  return s.ok() && !f.nlink ? TryRetire(t, inode, f) : s;
}
Status FileSystem::ReleaseLease(Tables& t, Inode inode, uint64_t token) {
  auto s = Close(t, inode, token);
  if (s.ok()) s = t.Stage(config_.capacity);
  if (s.ok() && (token & kSingleWriterToken)) single_writers_.erase(inode);
  return s;
}
Status FileSystem::UpdateLease(Tables& t, Inode id, uint64_t token, uint64_t peer) {
  if (!token) return Error(KYTESTORE_NO_SPACE);
  auto s = t.Put(kOpenFiles, id, token, Deadline(Now(), token & kSingleWriterToken ? peer : 0));
  return s.ok() ? t.Stage(config_.capacity) : s;
}

Status FileSystem::Grant(Tables& t, Inode id, uint64_t sequence, uint32_t flags, Reply& out, uint64_t peer,
                         std::optional<uint64_t> eof) {
  // Publish the inode changes and its first lease as one private edit.
  // No sequence is consumed if admission fails. The owner holds the
  // response until the commit covering the entire group is durable.
  if (!sequence || sequence >= kSequenceLimit) return Error(KYTESTORE_NO_SPACE);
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
  return s.ok() ? Grant(t, id, sequence + 1, r.limit, out, r.sender) : s;
}

Status FileSystem::Expire(bool& changed) {
  auto& pages = journal_.Pages();
  auto it = pages.lower_bound({kOpenFiles, expiration_cursor_});
  if (it == pages.end() || it->first.directory != kOpenFiles) {
    expiration_cursor_ = {};
    return {};
  }
  Page scratch;
  PageView view;
  auto s = journal_.View(it->first, scratch, view);
  if (!s.ok()) return s;
  const auto now = Now();
  std::vector<std::pair<Inode, uint64_t>> expired;
  // Never borrow the page across another cache access.
  for (auto& [key, r] : view.Rows(scratch)) {
    uint64_t deadline, peer = 0;
    s = Expiration(std::get<std::string>(r.data), deadline, NumberAt(key.name, 9) == 0, &peer);
    if (!s.ok()) return s;
    if (deadline <= now && !DrainWriter(peer)) expired.emplace_back(key.rank, NumberAt(key.name, 9));
    if (expired.size() == 16) break;
  }
  ++it;
  auto next = it != pages.end() && it->first.directory == kOpenFiles ? it->first.low : Position{};
  if (!expired.empty()) {
    Tables t(journal_);
    for (auto [id, token] : expired) {
      s = Close(t, id, token);
      if (!s.ok()) return s;
    }
    s = t.Stage(config_.capacity);
    if (!s.ok()) return s;
    for (auto [id, token] : expired)
      if (token & kSingleWriterToken) single_writers_.erase(id);
    changed = true;
  }
  expiration_cursor_ = std::move(next);
  return {};
}
}  // namespace neofs
