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
  return s.ok() ? DeleteFile(t, inode, /*only_if_unlinked=*/true) : s;
}
Status FileSystem::Handle(Tables& t, Inode id, const Request& r, Reply& out) {
  if (r.op == Op::CloseFile) {
    auto s = Close(t, id, r.token);
    return s.ok() ? t.Stage(config_.capacity) : s;
  }
  const auto token = r.op == Op::OpenFile ? journal_.Next() : r.token;
  if (token >= kSequenceLimit) return Error(KYTESTORE_NO_SPACE);
  auto s = t.Put(kOpenFiles, id, token, Deadline(Now()));
  if (s.ok()) s = t.Stage(config_.capacity);
  if (s.ok() && r.op == Op::OpenFile) {
    journal_.AdvanceTo(token + 1);
    Encoder e;
    e.U64(id);
    e.U64(token);
    out.data = std::move(e.bytes);
  }
  return s;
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
