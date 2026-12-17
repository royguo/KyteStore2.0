#include <chrono>

#include "index/filesystem.h"
#include "index/upload.h"

namespace neofs {
uint64_t FileSystem::Now() const {
  if (clock_) return clock_();
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
static Status Expiration(std::string_view bytes, uint64_t& deadline, bool ingest = false) {
  if (ingest) {
    UploadBinding binding;
    if (!binding.Decode(bytes)) return Error(KYTESTORE_CORRUPTION);
    deadline = binding.until;
    return {};
  }
  Decoder d(bytes);
  deadline = d.U64();
  return deadline && d.Done() ? Status{} : Error(KYTESTORE_CORRUPTION);
}
static std::string Deadline(uint64_t now) {
  Encoder e;
  e.U64(now + kFileLeaseMs);
  return std::move(e.bytes);
}
Status FileSystem::CheckOpen(Tables& t, Inode id, uint64_t token) {
  std::string bytes;
  auto s = t.Get(kOpenFiles, id, token, bytes);
  if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Error(KYTESTORE_CLOSED) : s;
  uint64_t deadline;
  s = Expiration(bytes, deadline);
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
Status FileSystem::UpdateLease(Tables& t, Inode id, uint64_t token) {
  if (!token || token >= kSequenceLimit) return Error(KYTESTORE_NO_SPACE);
  auto s = t.Put(kOpenFiles, id, token, Deadline(Now()));
  return s.ok() ? t.Stage(config_.capacity) : s;
}

Status FileSystem::Grant(Tables& t, Inode id, uint64_t token, Reply& out) {
  // Publish the inode changes and its first lease as one private edit.
  // No sequence is consumed if admission fails. The owner holds the
  // response until the commit covering the entire group is durable.
  auto s = UpdateLease(t, id, token);
  if (!s.ok()) return s;
  journal_.AdvanceTo(token + 1);
  out.data = EncodeHandle({id, token});
  return {};
}

Status FileSystem::CreateAndOpen(Tables& t, const Request& r, Reply& out) {
  const auto sequence = journal_.Next();
  if (sequence >= kSequenceLimit - 1) return Error(KYTESTORE_NO_SPACE);
  const auto id = (sequence << 16) | config_.shard;
  auto s = t.Set(r.parent, Key(r.name), Record{id, false, {}});
  if (s.ok()) s = t.Put(kInodes, id, 0, File{}.Encode());
  return s.ok() ? Grant(t, id, sequence + 1, out) : s;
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
    uint64_t deadline;
    s = Expiration(std::get<std::string>(r.data), deadline, NumberAt(key.name, 9) == 0);
    if (!s.ok()) return s;
    if (deadline <= now) expired.emplace_back(key.rank, NumberAt(key.name, 9));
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
    changed = true;
  }
  expiration_cursor_ = std::move(next);
  return {};
}
}  // namespace neofs
