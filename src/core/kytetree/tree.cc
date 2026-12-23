#include <chrono>

#include "engine.h"

namespace kytestore::tree {
void Options::Register(config::Registry& r) {
  r.Bind("page-bytes", page_bytes, "tree", "Encoded base page size including frame.").Unit("bytes").Range(256, 65536);
  r.Bind("max-deltas", max_deltas, "tree", "Maximum persisted delta fragments per logical page.")
      .Range(0, detail::kMaxDeltas);
  r.Bind("memory-bytes", memory_bytes, "tree", "Budget for clean and dirty decoded pages.")
      .Unit("bytes")
      .Range(65536, 1ull << 50);
  r.Bind("checkpoint-bytes", checkpoint_bytes, "tree", "Schedule a checkpoint at this WAL length.")
      .Unit("bytes")
      .Range(4096, 1ull << 34);
  r.Bind("flush-bytes", flush_bytes, "tree", "Target sequential metadata flush size.")
      .Unit("bytes")
      .Range(4096, 64u << 20);
  r.Bind("max-segments", max_segments, "tree", "Repack the live metadata after this many segments.").Range(2, 4096);
}
Status Tree::Open(BlobSdkRuntime runtime, std::shared_ptr<Storage> store, Options options, std::unique_ptr<Tree>& out) {
  BlobSdkRuntime::Stats stats{};
  if (auto s = runtime.GetStats(stats); !s.ok()) return s;
  return OpenImpl(std::move(runtime), std::move(store), options, out, false);
}
Status Tree::OpenSequenced(std::shared_ptr<Storage> store, Options options, std::unique_ptr<Tree>& out) {
  return OpenImpl({}, std::move(store), options, out, true);
}
Status Tree::OpenImpl(BlobSdkRuntime runtime, std::shared_ptr<Storage> store, Options options,
                      std::unique_ptr<Tree>& out, bool sequenced) {
  if (!store || out) return {KYTESTORE_INVALID_ARGUMENT, {}};
  config::Registry reg;
  Options candidate;
  candidate.Register(reg);
  candidate = options;
  // The serial owner can disable clean caching. The small dirty working
  // set is still needed to amortize WAL flushes in this diagnostic mode.
  if (sequenced)
    candidate.memory_bytes = std::max<uint64_t>({65536, candidate.memory_bytes, 8ull * candidate.page_bytes});
  reg.MarkApiInputs();
  if (auto error = reg.Resolve(); !error.empty()) return {KYTESTORE_INVALID_ARGUMENT, error};
  if (candidate.memory_bytes < 8ull * candidate.page_bytes)
    return {KYTESTORE_INVALID_ARGUMENT, "reserve at least eight pages"};
  auto context = std::make_shared<detail::Context>(candidate, store);
  context->retained = options.memory_bytes;
  context->Resize(0);
  {
    std::lock_guard lock(store->owner_lock_);
    if (!store->owner_.expired()) return {KYTESTORE_BUSY, "store already in use"};
    store->owner_ = context;
  }
  auto engine = std::make_shared<detail::Engine>(std::move(runtime), std::move(context), sequenced);
  if (auto s = engine->Recover(); !s.ok()) return s;
  out.reset(new Tree(std::move(engine)));
  return {};
}
Tree::~Tree() { Close(); }
Status Tree::Close() { return engine_->Close(); }
Status Tree::Flush() { return engine_->Flush(); }
Status Tree::Checkpoint(bool compact) { return engine_->Checkpoint(compact); }
void Tree::Evict() { engine_->context->cache.Clear(); }
Statistics Tree::Stats() const { return engine_->Stats(); }
ReadView Tree::Read() const {
  ReadView view;
  view.root_ = engine_->Read();
  if (view.root_) view.context_ = engine_->context;
  return view;
}
Status detail::Validate(const WriteBatch& batch, uint32_t page_bytes) {
  size_t bytes = detail::kRowPrefixBytes;
  for (auto& row : batch.Changes()) {
    const auto n = detail::Wire(row);
    if (n > page_bytes - detail::kPageOverhead || n > detail::kMaxFrame - bytes)
      return {KYTESTORE_REQUEST_TOO_LARGE, {}};
    bytes += n;
  }
  return {};
}
Status Tree::Commit(const WriteBatch& batch, std::optional<uint64_t> expected) {
  if (auto s = detail::Validate(batch, engine_->context->options.page_bytes); !s.ok()) return s;
  return engine_->Submit(detail::Normalize(batch.Changes()), expected);
}
Status Tree::Prepare(const WriteBatch& batch, PreparedCommit& out) {
  if (batch.Changes().empty() || out.base_) return {KYTESTORE_INVALID_ARGUMENT, {}};
  if (auto s = detail::Validate(batch, engine_->context->options.page_bytes); !s.ok()) return s;
  return engine_->Submit(detail::Normalize(batch.Changes()), {}, &out);
}
Status Tree::CommitPrepared(PreparedCommit pending) { return engine_->Finish(pending); }
}  // namespace kytestore::tree

namespace kytestore::tree::detail {
Status Engine::State() const {
  if (closed_) return {KYTESTORE_CLOSED, {}};
  if (!failure_.ok()) return failure_;
  if (!context->store->OwnsStore()) return {KYTESTORE_UNAVAILABLE, "tree storage ownership lost"};
  return {};
}
Status Engine::Unknown(Status error) {
  std::lock_guard lock(mutex_);
  failure_ = {KYTESTORE_OUTCOME_UNKNOWN, std::move(error.message), error.cause_code ? error.cause_code : error.code};
  return failure_;
}
Snapshot Engine::Read() const {
  std::lock_guard lock(mutex_);
  return State().ok() ? live_ : nullptr;
}
Status Engine::Flush() {
  Gate::Guard turn(writer_);
  std::lock_guard lock(mutex_);
  return State();
}

Status Engine::Install(Snapshot next, std::string_view frame) {
  const auto& o = context->options;
  const auto io_start = std::chrono::steady_clock::now();
  try {
    if (auto s = context->store->Commit(frame); !s.ok()) return Unknown(std::move(s));
  } catch (...) {
    // No exception after entering the storage adapter proves that the bytes were rejected.
    return Unknown({KYTESTORE_INTERNAL, {}});
  }
  auto io_us =
      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - io_start).count();
  context->Resize(next->dirty);
  bool due;
  {
    std::lock_guard lock(mutex_);
    live_ = std::move(next);
    tail_ += frame.size();
    stats_.wal_commit_us += io_us;
    stats_.wal_bytes += frame.size();
    due = tail_ >= o.checkpoint_bytes || live_->dirty >= o.memory_bytes / 2;
  }
  if (due && !sequenced_) Schedule();
  return {};
}

Status Engine::Finish(PreparedCommit& pending) {
  if (!sequenced_ || !pending.base_ || pending.working_.context_ != context) return {KYTESTORE_INVALID_ARGUMENT, {}};
  {
    Gate::Guard turn(writer_);
    {
      std::lock_guard lock(mutex_);
      if (auto s = State(); !s.ok()) return s;
      if (live_ != pending.base_) return {KYTESTORE_CONFLICT, "stale prepared root"};
    }
    pending.base_.reset();
    if (auto s = Install(std::move(pending.working_.root_), pending.frame_); !s.ok()) return s;
  }
  if (pending.spill_) {
    if (auto s = Checkpoint(false, true); !s.ok()) return Unknown(std::move(s));
  }
  return {};
}

Status Engine::Submit(const Rows& rows, std::optional<uint64_t> expected, PreparedCommit* prepare) {
  if (prepare && !sequenced_) return {KYTESTORE_UNSUPPORTED, {}};
  auto& o = context->options;
  for (;;) {
    bool spill = false;
    {
      Gate::Guard turn(writer_);
      Snapshot current;
      bool throttle;
      {
        std::lock_guard lock(mutex_);
        if (auto s = State(); !s.ok()) return s;
        current = live_;
        if (expected && current->lsn != *expected) return {KYTESTORE_CONFLICT, "stale write view"};
        if (rows.empty()) return {};
        throttle = sequenced_ ? (tail_ >= o.checkpoint_bytes || live_->dirty >= o.memory_bytes / 2)
                              : tail_ >= 2 * o.checkpoint_bytes;
      }
      if (!throttle) {
        Snapshot next;
        if (auto s = Apply(*context, current, rows, next); !s.ok()) return s;
        // A single admitted group can exceed a cold owner's page budget.
        // Only a sequenced caller can flush it before allowing the next RPC.
        spill = sequenced_ && !current->dirty && next->dirty > o.memory_bytes;
        if (next->dirty <= o.memory_bytes || spill) {
          // No allocation or storage read is required to publish after the WAL
          // barrier. Readers see exactly one of the two immutable directories.
          auto frame = WalFrame(next->lsn, rows);
          if (prepare) {
            prepare->base_ = current;
            prepare->working_.context_ = context;
            prepare->working_.root_ = std::move(next);
            prepare->frame_ = std::move(frame);
            prepare->spill_ = spill;
            return {};
          }
          if (auto s = Install(std::move(next), frame); !s.ok()) return s;
          if (!spill) return {};
        }
        if (!spill && !current->dirty) return {KYTESTORE_OUT_OF_MEMORY, "batch exceeds decoded page budget"};
      }
      std::lock_guard lock(mutex_);
      ++stats_.throttles;
    }
    // Do not wait on a checkpoint while owning the writer. Under sustained
    // pressure, finish a checkpoint without racing a newer writer, then retry.
    if (auto s = Checkpoint(false, true); !s.ok()) return spill ? Unknown(s) : s;
    if (spill) return {};
  }
}
void Engine::Schedule() {
  {
    std::lock_guard lock(mutex_);
    if (closed_ || pending_) return;
    pending_ = true;
  }
  auto s = runtime_.Post([self = shared_from_this()](kytestore_status_t code) noexcept {
    if (code) return self->Done({code, {}});
    {
      std::lock_guard lock(self->mutex_);
      ++self->stats_.background_runs;
    }
    self->Done(self->Checkpoint(false));
  });
  // An already committed batch stays successful. A rejected job may be
  // retried by the next write or executed by the admission pressure path.
  if (!s.ok()) Done(s);
}
void Engine::Done(Status status) {
  {
    std::lock_guard lock(mutex_);
    background_ = std::move(status);
    pending_ = false;
  }
  drained_.notify_all();
}
Status Engine::Close() {
  {
    std::unique_lock lock(mutex_);
    closed_ = true;
    drained_.wait(lock, [this] { return !pending_; });
  }
  Gate::Guard checkpoint(maintenance_);
  Gate::Guard write(writer_);
  std::lock_guard lock(mutex_);
  if (!failure_.ok()) return failure_;
  return background_.code == KYTESTORE_CLOSED ? Status{} : background_;
}
Statistics Engine::Stats() const {
  Statistics result;
  Snapshot root;
  {
    std::lock_guard lock(mutex_);
    result = stats_;
    root = live_;
  }
  result.lsn = root->lsn;
  result.pages = root->pages.size();
  result.dirty_bytes = root->dirty;
  result.cache_bytes = context->cache.Size();
  result.live_page_bytes = root->footprint.bytes;
  result.delta_pages = root->footprint.pages;
  result.delta_fragments = root->footprint.fragments;
  auto& c = context->counters;
  result.splits = c.splits;
  result.merges = c.merges;
  result.consolidations = c.consolidations;
  result.base_reads = c.bases;
  result.delta_reads = c.deltas;
  result.evictions = c.evictions;
  result.read_batches = c.reads;
  result.shared_reads = c.shared;
  return result;
}
}  // namespace kytestore::tree::detail
