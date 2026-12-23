#include "server/service.h"

#include <array>
#include <cstdio>
#include <cstdlib>

#include "format/aligned_batch.h"
#include "format/direct.h"
#include "server/request_group.h"

namespace neofs {
Status Service::Start(uint64_t owner, ConfirmRemote confirm, SendCommand exchange) {
  exchange_ = std::move(exchange);
  confirm_ = std::move(confirm);
  auto s = backend_.Acquire(owner);
  if (s.ok()) s = directory_->Open();
  if (s.ok() && !backend_.Live()) return Error(KYTESTORE_UNAVAILABLE);
  if (s.ok()) {
    readers_.Reset(Proof(directory_->Prefix()));
    if (!shard_)
      for (size_t i = 0; i < kEditSlots; ++i) edits_[i].pending = directory_->PendingAtOpen(i);
  }
  ready_ = s.ok();
  return s;
}
void Service::Withdraw() {
  {
    std::lock_guard lock(mutex_);
    ready_ = false;
    RejectPendingLocked();
  }
  if (budget_) budget_->WakeWaiters();
}
void Service::RejectPendingLocked() {
  // The first claimed_ jobs may be referenced from a suspended coroutine.
  // Leave those to their leader. Return untouched requests immediately,
  // including their shared WAL reservation, without waiting for that IO.
  while (queue_.size() > claimed_) {
    auto* job = queue_.back();
    queue_.pop_back();
    job->code = KYTESTORE_UNAVAILABLE;
    job->done = true;
    job->wake.notify_all();
  }
}
void Service::Stop() {
  Withdraw();
  std::unique_lock lock(mutex_);
  confirmed_.wait(lock, [this] { return !checking_; });
  confirm_ = {};
}
// Hold the queue mutex from successful confirmation to enqueue. A cold RPC
// releases it, leaving a revocable job visible until the response is checked.
Status Service::Confirm(Inode id, Job& job, std::unique_lock<std::mutex>& lock) {
  if (id == kRoot || !IsStriped(id) || static_cast<uint16_t>(id) == shard_ || directory_->Confirmed(id)) return {};
  if (checking_ || !confirm_ || !Healthy()) return Error(KYTESTORE_UNAVAILABLE);
  checking_ = &job;
  lock.unlock();
  Status s;
  try {
    s = confirm_(id);
  } catch (...) {
    s = Error(KYTESTORE_INTERNAL);
  }
  lock.lock();
  checking_ = nullptr;
  if (!ready_) confirmed_.notify_all();
  if (!s.ok()) return s;
  if (job.revoked || !directory_ || !Healthy()) return Error(KYTESTORE_UNAVAILABLE);
  directory_->Remember(id);
  return {};
}
void Service::Revoke(Inode id) {
  if (!IsStriped(id) || static_cast<uint16_t>(id) == shard_) return;
  std::lock_guard lock(mutex_);
  directory_->Forget(id);
  auto revoke = [&](Job* job) {
    const auto& r = job->request;
    if (r.parent == id || (HasTargetName(r.op) && r.destination == id)) job->revoked = true;
  };
  if (checking_) revoke(checking_);
  // Transaction commands execute alone. Only the waiting suffix can
  // contain validated names that have not reached their FIFO turn.
  for (auto* job : queue_)
    if (job != queue_.front()) revoke(job);
}
bool Service::UpdatesReadView(const Request& r) const {
  if (r.op != Op::Transaction) return ChangesReadView(r.op, r.limit);
  if (r.limit != static_cast<uint32_t>(Phase::Apply)) return false;
  NamespaceEdit m;
  return !m.Decode(r.data, count_) || !m.directory;
}
// The FIFO has published the whole group. A head change or an operation whose full
// effects are unknown must also revoke handles not named by any individual job.
void Service::RecordChanges(std::span<Job*> jobs, ChangedInodes& published, const PublishedPrefix& previous) {
  const auto next = Proof(directory_->Prefix());
  if (!next.SameHead(Proof(previous))) return readers_.Reset(next);
  if (next.end == previous.length) return;
  bool changed = false;
  for (auto* job : jobs) {
    const auto& r = job->request;
    if (!UpdatesReadView(r)) continue;
    changed = true;
    // Apply collects only successfully installed blocks. Rejected
    // descriptors cannot alter a stream. An empty or overflowing list
    // still forces a shard reset, including recovery during maintenance.
    if (r.op == Op::PublishData && r.limit == kDeferred) continue;
    if ((r.op == Op::PublishData || r.op == Op::Maintain) && jobs.size() == 1 && !job->code) break;
    if (!EditsOneFile(r)) return readers_.Reset(next);
    published.Add(r.parent);
  }
  if (changed) readers_.Commit(next, published.Files());
}
static bool Transient(kytestore_status_t code) {
  switch (code) {
    case KYTESTORE_CONFLICT:
    case KYTESTORE_CLOSED:
    case KYTESTORE_BUSY:
    case KYTESTORE_UNAVAILABLE:
    case KYTESTORE_IO_ERROR:
    case KYTESTORE_IO_TIMEOUT:
    case KYTESTORE_DEADLINE_EXCEEDED:
    case KYTESTORE_OUTCOME_UNKNOWN:
      return true;
    default:
      return false;
  }
}

static bool Reopenable(const Status& s) { return Transient(s.code) && (!s.cause_code || Transient(s.cause_code)); }

bool Service::Recover(const Status& reason, PublishedPrefix expected) {
  using namespace std::chrono;
  if (!Healthy() || !backend_.HeadConfirmed() || !Reopenable(reason)) return false;
  auto now = steady_clock::now();
  while (!recoveries_.empty() && now - recoveries_.front() >= seconds(30)) recoveries_.pop_front();
  if (recoveries_.size() >= 3) {
    std::fprintf(stderr, "NeoFS recovery budget exhausted shard=%u\n", shard_);
    return false;
  }
  recoveries_.push_back(now);
  std::fprintf(stderr, "NeoFS recovering shard=%u status=%d cause=%d\n", shard_, reason.code, reason.cause_code);
  // Only the FIFO leader touches tentative state. Detach it under the queue lock,
  // then close the old append handle outside the lock and before opening anything new.
  // Requests already behind this group stay queued. New arrivals see UNAVAILABLE.
  std::unique_ptr<FileSystem> retired;
  {
    std::lock_guard lock(mutex_);
    retired = std::move(directory_);
  }
  retired.reset();
  for (auto delay : {0, 250, 1000}) {
    if (delay) kytestore::BlobSdkEvent{}.WaitFor(milliseconds(delay));
    if (!Healthy() || !backend_.HeadConfirmed()) return false;
    auto fresh = std::make_unique<FileSystem>(config_, backend_, helpers_, lease_clock_);
    // Replay only the published prefix. Open always publishes a distinct checkpoint
    // under the same MS fence. Never retry a mutation or append to a suspect tail.
    auto s = fresh->Open(expected);
    if (s.ok() && Healthy()) {
      std::lock_guard lock(mutex_);
      if (!ready_) return false;
      readers_.Reset(Proof(fresh->Prefix()));
      directory_ = std::move(fresh);
      std::fprintf(stderr, "NeoFS recovered shard=%u elapsed_ms=%lld\n", shard_,
                   static_cast<long long>(duration_cast<milliseconds>(steady_clock::now() - now).count()));
      return true;
    }
    if (!Reopenable(s) || !backend_.HeadConfirmed()) break;
  }
  return false;
}

void Service::Run(Job** jobs, size_t n) noexcept {
  if (jobs[0]->revoked) {
    jobs[0]->code = KYTESTORE_BUSY;
    return;
  }
  using Clock = std::chrono::steady_clock;
  auto micros = [](auto elapsed) { return std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count(); };
  const bool publish = jobs[0]->request.op == Op::PublishData && jobs[0]->request.limit == kDeferred;
  const auto dispatched = counters_ ? Clock::now() : Clock::time_point{};
  uint64_t wait_us = 0, apply_us = 0, commit_us = 0;
  if (counters_) {
    for (size_t i = 0; i < n; ++i) wait_us += micros(dispatched - jobs[i]->enqueued);
    counters_->wait_us.fetch_add(wait_us, std::memory_order_relaxed);
    counters_->jobs.fetch_add(n, std::memory_order_relaxed);
    counters_->groups.fetch_add(1, std::memory_order_relaxed);
  }
  uint32_t mutations = 0;
  kytestore_status_t failure = KYTESTORE_OK, cause = KYTESTORE_OK;
  bool recovered = false;
  const char* stage = "apply";
  try {
    if (!Healthy()) failure = KYTESTORE_UNAVAILABLE;
    Publication group;
    if (publish) {
      group = std::exchange(ahead_, {});
      if (!failure) failure = group.failure;
      if (counters_) apply_us = group.apply_us;
      for (; group.count < n && !failure;) {
        StagePublication(*jobs[group.count], group);
        failure = group.failure;
      }
      mutations = group.mutations;
    }
    auto& published = group.published;
    size_t individual_until = 0;
    for (size_t i = 0; !publish && i < n && !failure;) {
      std::span<Job*> remaining(jobs + i, n - i);
      const auto writes = i < individual_until ? 0 : WritePrefix(remaining);
      const auto count = writes ? writes : CompatiblePrefix(remaining, config_.read_group_items);
      if (count > 1) {
        bool staged = false;
        auto s = writes ? TryQueuedWrites(*directory_, remaining.first(count), staged)
                        : ApplyGroup(*directory_, remaining.first(count), mutations);
        if (writes && s.ok()) {
          if (!staged) {
            // Admission declined without an edit. Process each job exactly once.
            individual_until = i + count;
            continue;
          }
          mutations += count;
        }
        if (s.ok()) {
          i += count;
          continue;
        }
        if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_CRC_FAILED || s.code == KYTESTORE_INTERNAL) {
          failure = s.code;
          break;
        }
        // Reads may retry individually, but never re-execute a mutation on a group error.
        if (Mutates(jobs[i]->request.op)) {
          for (size_t j = 0; j < count; ++j) jobs[i + j]->code = s.code;
          i += count;
          continue;
        }
      }
      auto& job = *jobs[i++];
      directory_->Attach(job.request);
      auto s = directory_->Apply(job.request, job.reply, &published);
      job.code = s.code;
      if (s.ok() && job.request.op == Op::Transaction && job.request.limit == static_cast<uint32_t>(Phase::Prepare)) {
        NamespaceEdit m;
        if (m.Decode(job.request.data, count_) && m.VictimDirectory()) Revoke(m.VictimDirectory());
      }
      if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_CRC_FAILED || s.code == KYTESTORE_INTERNAL)
        failure = s.code;
      if (s.ok() && Mutates(job.request.op)) {
        // A positioned write batch has one lease, one stage and one
        // acknowledgement. There are no per-item replies to count.
        if (job.request.batch.empty() || job.request.WriteBatch())
          ++mutations;
        else
          for (const auto& item : job.reply.results) mutations += item.status.ok();
      }
    }
    if (!failure && mutations && !Healthy()) failure = KYTESTORE_UNAVAILABLE;
    if (!failure && mutations) {
      stage = "commit";
      auto expected = directory_->Prefix();
      const auto op = jobs[0]->request.op;
      auto begin = publish && counters_ ? Clock::now() : Clock::time_point{};
      auto s = publish && helpers_.Runtime()
                   ? CommitPublications(n, mutations)
                   : directory_->Commit(op == Op::Maintain || op == Op::Transaction ? 0 : mutations);
      if (publish && counters_) {
        apply_us += micros(begin - dispatched);
        commit_us = micros(Clock::now() - begin);
      }
      failure = s.code;
      cause = s.cause_code;
      if (failure)
        // A pressure checkpoint may have advanced the durable head just
        // before the failed WAL frame. Only a confirmed tail can raise the witness.
        recovered = Recover(s, directory_->Prefix());
      else
        RecordChanges({jobs, n}, published, expected);
    }
    // A pure reader heartbeat is read-only. On a writer renewal, return
    // the identical proof on the commit acknowledgement, never before it.
    if (!failure) {
      for (size_t i = 0; i < n; ++i) {
        auto& job = *jobs[i];
        if (job.code) continue;
        const auto& r = job.request;
        if (r.reusable && !job.reply.extents.empty())
          job.reply.mapping_proof = readers_.Reply(r.reader_base);
        else if (r.op == Op::SyncTokens || (r.op == Op::RenewFile && !r.batch.empty() && r.limit))
          job.reply.data = readers_.Reply(r.limit == kRenewChanges ? r.Bytes() : std::string_view{});
      }
    }
    if (!Healthy()) {
      recovered = false;
      stage = "ownership";
      failure = KYTESTORE_UNAVAILABLE;
    }
  } catch (...) {
    failure = KYTESTORE_INTERNAL;
  }
  if (publish && counters_) {
    if (!mutations) apply_us += micros(Clock::now() - dispatched);
    const auto sample = counters_->batches.fetch_add(1, std::memory_order_relaxed);
    counters_->publishes.fetch_add(n, std::memory_order_relaxed);
    counters_->apply_us.fetch_add(apply_us, std::memory_order_relaxed);
    counters_->commit_us.fetch_add(commit_us, std::memory_order_relaxed);
    if (failure) counters_->failures.fetch_add(1, std::memory_order_relaxed);
    if (failure || (counters_->trace_every && sample % counters_->trace_every == 0))
      std::fprintf(stderr,
                   "NeoFS nm_write stage=group shard=%u requests=%zu successful=%u queue_sum_us=%lu "
                   "apply_us=%lu commit_us=%lu status=%d\n",
                   shard_, n, mutations, wait_us, apply_us, commit_us, failure);
  }
  if (failure) {
    // Reopening replaces the whole directory, including the private prefix.
    // Never re-execute dependent requests against the recovered root.
    discarded_ = ahead_.count;
    ahead_ = {};
    if (counters_) counters_->discarded.fetch_add(discarded_, std::memory_order_relaxed);
    // No result in the group can safely expose tentative state, including dependent negative lookups.
    if (!recovered) failure_ = cause ? cause : failure;
    if (!recovered && ready_.exchange(false))
      std::fprintf(stderr,
                   "NeoFS stopped serving after group failure shard=%u stage=%s status=%d mutations=%u lease_live=%d\n",
                   shard_, stage, failure, mutations, static_cast<int>(backend_.Live()));
    for (size_t i = 0; i < n; i++) jobs[i]->code = Mutates(jobs[i]->request.op) ? KYTESTORE_OUTCOME_UNKNOWN : failure;
  }
}
Status Service::Handle(std::string_view bytes, std::string& response, bool coordinator, uint64_t sender) {
  if (!Healthy()) return Error(KYTESTORE_UNAVAILABLE);
  Job local;
  // Submit drains the queued job before the Peer handler releases its frame.
  if (!DecodePeerRequest(bytes, local.request)) return Error(KYTESTORE_PROTOCOL_ERROR);
  local.request.sender = sender;
  if (local.request.op == Op::Coordinate) {
    Request edit;
    if (!DecodeRequest(local.request.data, edit)) return Error(KYTESTORE_INVALID_ARGUMENT);
    Inode expected = 0;
    if (Removal(edit.op) && !edit.data.empty()) {
      // Keep the guard in the decision. Every participant must distinguish
      // a recursive cleanup from an unconditional deletion after restart.
      if (!ValidRemovalGuard(edit.data, count_, edit.op != Op::Unlink)) return Error(KYTESTORE_INVALID_ARGUMENT);
      expected = ExpectedInode(edit.data);
    }
    // Only a guarded CreateOrReplace may attach admission flags to an
    // exact replace. Older coordinators reject nonzero edit.limit.
    uint32_t admission = 0;
    if (edit.op == Op::Replace && edit.limit) {
      expected = local.request.destination;
      if (!Sequence(expected) || !ValidDirectory(expected, count_) || IsStriped(expected) ||
          (edit.limit != kOpenReplace && edit.limit != (kOpenReplace | kOpenSingleWriter)))
        return Error(KYTESTORE_INVALID_ARGUMENT);
      admission = edit.limit;
      edit.limit = 0;
    } else if (local.request.destination)
      return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!ValidNamespaceEdit(edit, count_)) return Error(KYTESTORE_INVALID_ARGUMENT);
    // Contention with maintenance or a different edit occurs before the
    // first command. Only this rejection is safe for transport retry.
    const bool remove = Removal(edit.op);
    std::unique_lock<SlotGate> selected;
    size_t slot = 0;
    for (size_t i = remove ? 1 : 0; i < (remove ? kEditSlots : 1); ++i) {
      auto& candidate = edits_[i];
      std::unique_lock guard(candidate.gate, std::try_to_lock);
      if (!guard) continue;
      // Repeated retries against one offline stripe must not consume every
      // slot. Only a retry on the same binding can inherit its recovery work.
      if (remove && candidate.pending) {
        if (candidate.pending->parent != edit.parent || candidate.pending->name != edit.name) continue;
        slot = i;
        selected = std::move(guard);
        break;
      }
      if (!selected) {
        slot = i;
        selected = std::move(guard);
      }
    }
    if (!selected) return Error(KYTESTORE_UNAVAILABLE);
    auto result = Coordinate(slot, &edit, expected, admission);
    if (result.ok() && !Healthy()) result = Error(KYTESTORE_OUTCOME_UNKNOWN);
    response = EncodeReply({}, result.code);
    return {};
  }
  if (local.request.op == Op::Transaction) {
    if (!coordinator || local.request.limit >= static_cast<uint32_t>(Phase::LoadDecision))
      return Error(KYTESTORE_INVALID_ARGUMENT);
    auto result = Submit(local);
    if (!result.ok()) return result;
    response = EncodeReply(local.reply, local.code);
    return {};
  }
  auto valid = Validate(local.request, shard_, count_);
  if (!valid.ok()) return valid;
  static const auto sample = [] {
    auto* value = std::getenv("NEOFS_DIRECT_TRACE_EVERY");
    return value ? std::strtoul(value, nullptr, 10) : 0ul;
  }();
  static std::atomic<uint64_t> requests{0};
  const bool trace =
      sample && local.request.op == Op::PublishData && !(requests.fetch_add(1, std::memory_order_relaxed) % sample);
  using Clock = std::chrono::steady_clock;
  auto start = trace ? Clock::now() : Clock::time_point{};
  auto s = Submit(local);
  if (trace) {
    auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count();
    direct::Transfer t;
    direct::AlignedBatch batch;
    if (local.request.limit == kDeferred && batch.Decode(local.request.Bytes(), UINT64_MAX, shard_))
      std::fprintf(stderr,
                   "NeoFS nm_write stage=publish shard=%u peer=%lu blob=%lu begin=%lu end=%lu blocks=%zu "
                   "metadata_bytes=%zu elapsed_us=%lld status=%d\n",
                   shard_, sender, batch.id.low, batch.begin, batch.End(), batch.blocks.size(),
                   local.request.Bytes().size(), elapsed, s.ok() ? local.code : s.code);
    else if (t.Decode(local.request.data) && !t.parts.empty())
      std::fprintf(stderr,
                   "NeoFS nm_write stage=publish shard=%u peer=%lu blob=%lu end=%lu rows=%zu metadata_bytes=%zu "
                   "elapsed_us=%lld status=%d\n",
                   shard_, sender, t.parts.back().id.low, t.parts.back().end, t.rows.size(), local.request.data.size(),
                   elapsed, s.ok() ? local.code : s.code);
  }
  if (!s.ok()) return s;
  response = EncodeReply(local.reply, local.code, local.request.reusable);
  return {};
}
Status Service::Snapshot(Stats& out) {
  // Use the same FIFO boundary as SDK GetStats. Never inspect mutable
  // journal counters from the background thread during an in-flight edit.
  Reply reply;
  auto s = Exchange(shard_, {Op::Stats}, reply);
  if (!s.ok()) return s;
  return DecodeStats(reply.data, out) ? Status{} : Error(KYTESTORE_PROTOCOL_ERROR);
}
Status Service::Maintain(bool* more, bool* contended) {
  if (more) *more = false;
  if (contended) *contended = false;
  Status recovery;
  if (!shard_) {
    for (size_t slot = 0; slot < kEditSlots; ++slot) {
      std::unique_lock guard(edits_[slot].gate, std::try_to_lock);
      if (!guard) {
        if (!slot) recovery = Error(KYTESTORE_BUSY);
        continue;
      }
      if (!edits_[slot].pending) continue;
      auto s = Coordinate(slot, nullptr);
      if (!s.ok()) recovery = s;
    }
  }

  // An unavailable stripe must not prevent local token expiry or garbage collection.
  Job job;
  job.request.op = Op::Maintain;
  auto s = Submit(job, contended);
  if (more) *more = s.ok() && !job.code && job.reply.data == "more";
  if (!s.ok()) return s;
  return job.code ? Error(job.code) : recovery;
}
Status Service::Submit(Job& local, bool* contended) {
  WalBudget::Reservation reservation;
  if (budget_ && local.request.op == Op::PublishData && local.request.limit == kDeferred) {
    size_t blocks;
    SegmentId id;
    if (!direct::AlignedBatch::Inspect(local.request.Bytes(), id, blocks)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!reservation.Acquire(*budget_, blocks, &ready_))
      return Error(ready_ ? KYTESTORE_REQUEST_TOO_LARGE : KYTESTORE_UNAVAILABLE);
    // The lease may have expired while admission was parked.
  }
  std::unique_lock lock(mutex_);
  if (!Healthy() || !directory_) return Error(KYTESTORE_UNAVAILABLE);
  if (local.request.op != Op::Transaction) {
    auto s = Confirm(local.request.parent, local, lock);
    if (s.ok() && HasTargetName(local.request.op)) s = Confirm(local.request.destination, local, lock);
    if (!s.ok()) return s;
  }
  // A short publish can arrive and finish between two maintenance passes.
  // Sampling the queue alone would run the cleaner at its idle rate in every
  // gap. Consume one bit per pass under the existing shard mutex. No clocks
  // or additional atomics on the request path.
  if (local.request.op == Op::Maintain) {
    if (contended) *contended = foreground_since_tick_ || !queue_.empty();
    foreground_since_tick_ = false;
  } else {
    foreground_since_tick_ = true;
  }
  if (counters_) local.enqueued = std::chrono::steady_clock::now();
  queue_.push_back(&local);
  if (awaiting_jobs_) wal_wake_.notify_all();
  local.wake.wait(lock, [&] { return local.done || queue_.front() == &local; });
  if (!local.done) {
    // A cross-shard rename may temporarily block unrelated file operations.
    // Reject only before this FIFO leader has attached, grouped or staged
    // anything. Give the peer worker back so the release can arrive. The
    // ordinary SDK admission retry is bounded. BUSY replies from executed
    // operations (including writer conflicts) must never enter that retry.
    if (!local.revoked && directory_ && local.request.op != Op::Maintain &&
        directory_->BlockedByGlobalEdit(local.request.op)) {
      queue_.pop_front();
      if (!queue_.empty()) queue_.front()->wake.notify_all();
      return Error(KYTESTORE_UNAVAILABLE);
    }
    // Never sleep to fill a batch. New arrivals can queue while this
    // prefix runs. No follower is released before its journal sync.
    std::array<Job*, GroupPolicy::kMaxJobs> group{};
    const size_t n = policy_.Count(queue_);
    std::copy_n(queue_.begin(), n, group.begin());
    claimed_ = n;
    lock.unlock();
    Run(group.data(), n);
    lock.lock();
    // Serialize completion with Withdraw. A previously admitted write
    // may have reached storage even when its receipt arrived too late.
    const bool withdrawn = !ready_;
    for (size_t i = 0; i < n; i++) {
      if (withdrawn && !group[i]->code)
        group[i]->code = Mutates(group[i]->request.op) ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_UNAVAILABLE;
      group[i]->done = true;
      queue_.pop_front();
      if (i) group[i]->wake.notify_all();
    }
    // Withdraw can race with a successful return from Run, before this
    // leader takes the lock. Never hand staged work to a new leader then.
    if (withdrawn && ahead_.count) {
      if (counters_) counters_->discarded.fetch_add(ahead_.count, std::memory_order_relaxed);
      discarded_ += ahead_.count;
      ahead_ = {};
    }
    for (size_t i = 0; i < discarded_; ++i) {
      auto* job = queue_.front();
      queue_.pop_front();
      job->code = KYTESTORE_OUTCOME_UNKNOWN;
      job->done = true;
      job->wake.notify_all();
    }
    discarded_ = 0;
    claimed_ = ahead_.count;
    if (withdrawn) RejectPendingLocked();
    if (!queue_.empty()) queue_.front()->wake.notify_all();
  }
  if (contended) *contended |= !queue_.empty();
  lock.unlock();
  if (local.code) local.reply = {};

  return {};
}
}  // namespace neofs
