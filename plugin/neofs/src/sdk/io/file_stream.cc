#include <algorithm>
#include <chrono>
#include <mutex>

#include "format/reader_proof.h"
#include "neofs/sdk/stream.h"
#include "sdk/client_impl.h"

namespace neofs::sdk {
namespace {
Status Closed() { return {KYTESTORE_CLOSED, {}}; }
Status Invalid() { return {KYTESTORE_INVALID_ARGUMENT, {}}; }
}  // namespace

struct FileStream::State {
  using Clock = std::chrono::steady_clock;
  State(Client& owner, bool input)
      : client(owner), reading(input), window(owner.impl_->input_budget), output(owner.impl_->output_budget) {}

  Client& client;                      // Borrowed until Close.
  FileHandle file;                     // Never exposed or duplicated.
  std::mutex cursor;                   // Orders sequential operations and publication barriers.
  const bool reading;                  // Read-only or exclusive writer.
  uint32_t limit = kMaxRangeBytes;     // Explicit upper bound per read RPC.
  uint32_t initial = kMaxFileBytes;    // Initial sequential read hint.
  unsigned consecutive = 0;            // Saturates after two successful sequential reads.
  internal::StreamReservation window;  // Charge retained input to the client.
  std::string ahead;                   // Descriptor cursor is at the end of this window.
  uint64_t fence = 0;                  // Grant that supplied the retained read-ahead bytes.
  Clock::time_point until{};           // Bound reuse across recovery on the same grant.
  size_t consumed = 0;                 // First unread byte of the window.
  internal::WriteBuffer output;        // Prefix not yet sent to the descriptor.
  bool buffered = false;               // Preserve the first barrier failure after buffered acceptance.
  Status failure;                      // A failed buffered submission cannot safely be replayed.

  size_t Remaining() const { return ahead.size() - consumed; }
  void Discard() {
    std::string{}.swap(ahead);
    consumed = 0;
    fence = 0;
    window.Resize(0);
  }
  // This descriptor belongs to this stream alone. Rewind its local
  // offset to the first byte not yet delivered. Seek(Current) does no IO.
  Status Rewind(size_t refill = 0) {
    uint64_t position;
    auto s = client.Seek(file, -static_cast<int64_t>(Remaining() + refill), SeekWhence::kCurrent, position);
    if (s.ok()) Discard();
    return s;
  }
  uint64_t Grant() const { return client.impl_->ops.ReadFence(file.inode); }
  Status CheckWindow() {
    if (!Remaining()) return {};
    if (client.impl_->ops.ReaderClosed({file.inode, file.token})) return Closed();
    if (!fence || fence != Grant() || Clock::now() >= until) return Rewind();
    return {};
  }
  Status Submit(std::string_view bytes) {
    size_t confirmed;
    return client.Write(file, bytes, confirmed);
  }
  Status Drain() {
    if (failure.ok()) failure = output.Drain([&](auto bytes) { return Submit(bytes); });
    return failure;
  }
  Status Publish(bool sync) {
    std::lock_guard lock(cursor);
    auto s = Drain();
    if (!s.ok()) return s;
    s = sync ? client.FSync(file) : client.Flush(file);
    if (buffered && !s.ok()) failure = s;
    return s;
  }
};

FileStream::FileStream() = default;
FileStream::FileStream(FileStream&&) noexcept = default;
FileStream::~FileStream() {
  try {
    Close();
  } catch (...) {
    // The last descriptor stops renewing. A failed owner close expires normally.
  }
}
Status FileStream::Open(Client& client, std::string_view path, uint32_t rpc_bytes, uint32_t initial_read_bytes) {
  if (state_ || !rpc_bytes || !initial_read_bytes) return Invalid();
  auto next = std::make_unique<State>(client, true);
  next->limit = std::min(rpc_bytes, kMaxRangeBytes);
  next->initial = std::min(initial_read_bytes, next->limit);
  auto s = client.OpenFile(path, next->file, {.access = FileAccess::kReadOnly});
  if (s.ok()) state_ = std::move(next);
  return s;
}
Status FileStream::Create(Client& client, std::string_view path, bool overwrite, bool create_parents) {
  if (state_) return Invalid();
  auto next = std::make_unique<State>(client, false);
  auto s = client.CreateStream(path, next->file, overwrite, create_parents);
  if (s.ok()) state_ = std::move(next);
  return s;
}
Status FileStream::Append(Client& client, std::string_view path) {
  if (state_) return Invalid();
  auto next = std::make_unique<State>(client, false);
  auto s = client.OpenAppend(path, next->file, WriterMode::kExclusive);
  if (!s.ok()) return s;
  uint64_t start;
  s = client.Tell(next->file, start);
  if (!s.ok()) {
    client.CloseFile(next->file);
    return s;
  }
  next->output.Start(start);
  state_ = std::move(next);
  return {};
}
Status FileStream::GetPos(uint64_t& offset) const {
  if (!state_) return Closed();
  auto& f = *state_;
  std::lock_guard lock(f.cursor);
  auto s = f.client.Tell(f.file, offset);
  if (s.ok()) offset = offset - f.Remaining() + f.output.Pending();
  return s;
}
Status FileStream::Close() {
  if (!state_) return {};
  auto drained = state_->Drain();
  auto s = state_->client.CloseFile(state_->file);
  if (s.ok() || s.code == KYTESTORE_CLOSED) state_.reset();
  return drained.ok() ? s : drained;
}

Status FileStream::Read(uint32_t length, std::string& data) {
  if (!state_) return Closed();
  auto& f = *state_;
  if (!f.reading) return Invalid();
  std::lock_guard lock(f.cursor);
  if (auto s = f.CheckWindow(); !s.ok()) return s;
  const auto cached = f.Remaining();
  if (length <= cached) {
    data.assign(f.ahead, f.consumed, length);
    f.consumed += length;
    if (length && f.consecutive < 2) ++f.consecutive;
    return {};
  }
  const auto needed = static_cast<uint32_t>(length - cached);
  const auto target = f.consecutive < 2 ? f.initial : std::min(f.limit, std::max(f.initial, f.window.Target()));
  const auto charge = f.window.Size();
  const bool prefetch = needed < target && f.window.Resize(std::max(charge, target));
  std::string next;
  // Keep the old tail and both cursor positions intact on a failed refill.
  const auto before = cached ? f.fence : prefetch ? f.Grant() : 0;
  const auto sent = State::Clock::now();
  auto s = f.client.ReadStream(f.file, prefetch ? target : needed, next, f.limit);
  if (!s.ok()) {
    f.window.Resize(charge);
    return s;
  }
  if (cached && before != f.Grant()) {
    // The descriptor advanced, but no bytes from this call were delivered.
    if (auto rewind = f.Rewind(next.size()); !rewind.ok()) return rewind;
    return Error(KYTESTORE_UNAVAILABLE);
  }
  if (next.empty())
    f.consecutive = 0;
  else if (f.consecutive < 2)
    ++f.consecutive;
  if (next.size() <= needed) {
    if (cached) next.insert(0, f.ahead, f.consumed, cached);
    data = std::move(next);
    f.Discard();
  } else {
    data.assign(f.ahead, f.consumed, cached);
    data.append(next.data(), needed);
    f.fence = before;
    f.until = sent + kReaderMappingLifetime;
    f.ahead = std::move(next);
    f.consumed = needed;
  }
  return {};
}
Status FileStream::Read(uint64_t offset, uint32_t length, std::string& data) const {
  if (!state_) return Closed();
  return state_->client.PReadStream(state_->file, offset, length, data, state_->limit);
}
Status FileStream::ReadFully(uint64_t offset, size_t length, std::string& data) const {
  return state_ ? state_->client.ReadFully(state_->file, offset, length, data) : Closed();
}
Status FileStream::ReadVectored(std::span<const ReadRange> ranges, std::vector<std::string>& data) const {
  return state_ ? state_->client.ReadRanges(state_->file, ranges, data) : Closed();
}
Status FileStream::GetVisibleLength(uint64_t& bytes) const {
  if (!state_) return Closed();
  FileInfo info;
  auto s = state_->client.FStat(state_->file, info);
  if (s.ok()) bytes = info.size;
  return s;
}
Status FileStream::Available(uint64_t& bytes) const {
  if (!state_) return Closed();
  auto& f = *state_;
  std::lock_guard lock(f.cursor);
  if (auto s = f.CheckWindow(); !s.ok()) return s;
  auto s = f.client.Available(f.file, bytes);
  if (s.ok()) bytes += f.Remaining();
  return s;
}
Status FileStream::Skip(int64_t count, uint64_t& skipped) {
  if (!state_) return Closed();
  auto& f = *state_;
  if (!f.reading) return Invalid();
  std::lock_guard lock(f.cursor);
  if (auto s = f.CheckWindow(); !s.ok()) return s;
  const auto n = std::min<int64_t>(f.Remaining(), std::max<int64_t>(0, count));
  uint64_t extra = 0;
  if (count > n) {
    auto s = f.client.Skip(f.file, count - n, extra);
    if (!s.ok()) return s;
  }
  f.consumed += n;
  skipped = n + extra;
  if (skipped) f.consecutive = 0;
  return {};
}
Status FileStream::Seek(int64_t offset) {
  if (!state_) return Closed();
  auto& f = *state_;
  if (!f.reading) return Invalid();
  std::lock_guard lock(f.cursor);
  uint64_t position;
  auto s = f.client.Seek(f.file, offset, SeekWhence::kWithinFile, position);
  if (s.ok()) {
    f.Discard();
    f.consecutive = 0;
  }
  return s;
}

Status FileStream::WriteBuffered(std::string_view data) {
  if (!state_) return Closed();
  auto& f = *state_;
  if (f.reading) return Invalid();
  std::lock_guard lock(f.cursor);
  if (f.failure.ok() && !data.empty()) {
    f.buffered = true;
    f.failure = f.output.Write(data, [&](auto bytes) { return f.Submit(bytes); });
  }
  return f.failure;
}
Status FileStream::Write(std::string_view data, size_t& confirmed) {
  confirmed = 0;
  if (!state_) return Closed();
  auto& f = *state_;
  if (f.reading) return Invalid();
  std::lock_guard lock(f.cursor);
  auto s = f.Drain();
  if (!s.ok()) return s;
  s = f.client.Write(f.file, data, confirmed);
  f.output.Advance(confirmed);
  return s;
}
Status FileStream::Flush() const { return state_ ? state_->Publish(false) : Closed(); }
Status FileStream::Sync() const { return state_ ? state_->Publish(true) : Closed(); }
}  // namespace neofs::sdk
