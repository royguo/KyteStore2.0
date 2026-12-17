#include "server/service.h"

#include <array>
#include <cstdio>
#include <thread>

#include "server/request_group.h"

namespace neofs {
Status Service::Start(uint64_t owner, ConfirmRemote confirm, SendCommand exchange) {
  exchange_ = std::move(exchange);
  confirm_ = std::move(confirm);
  auto s = backend_.Acquire(owner);
  if (s.ok()) s = directory_->Open();
  if (s.ok() && !backend_.Live()) return Error(KYTESTORE_UNAVAILABLE);
  if (s.ok()) reader_revision_ = directory_->Prefix();
  ready_ = s.ok();
  return s;
}
void Service::Stop() {
  ready_ = false;
  std::lock_guard lock(confirmation_);
  confirm_ = {};
}
Status Service::Confirm(Inode id) {
  if (id == kRoot || !IsStriped(id) || static_cast<uint16_t>(id) == shard_) return {};
  {
    std::lock_guard lock(mutex_);
    if (!directory_) return Error(KYTESTORE_UNAVAILABLE);
    if (directory_->Confirmed(id)) return {};
  }
  // Never wait for another owner from inside a commit or while holding the queue lock.
  // Competing first uses retry before dispatch, leaving workers free for reciprocal validations.
  std::unique_lock gate(confirmation_, std::try_to_lock);
  if (!gate || !confirm_ || !Healthy()) return Error(KYTESTORE_UNAVAILABLE);
  // Another thread can finish the first lookup between our cache miss and the gate.
  {
    std::lock_guard lock(mutex_);
    if (!directory_) return Error(KYTESTORE_UNAVAILABLE);
    if (directory_->Confirmed(id)) return {};
  }
  auto s = confirm_(id);
  if (!s.ok()) return s;
  std::lock_guard lock(mutex_);
  if (!directory_) return Error(KYTESTORE_UNAVAILABLE);
  directory_->Remember(id);
  return {};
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
    if (delay) std::this_thread::sleep_for(milliseconds(delay));
    if (!Healthy() || !backend_.HeadConfirmed()) return false;
    auto fresh = std::make_unique<FileSystem>(config_, backend_);
    // Replay only the published prefix. Open always publishes a distinct checkpoint
    // under the same MS fence. Never retry a mutation or append to a suspect tail.
    auto s = fresh->Open(expected);
    if (s.ok() && Healthy()) {
      std::lock_guard lock(mutex_);
      reader_revision_ = fresh->Prefix();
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
  uint32_t mutations = 0;
  kytestore_status_t failure = KYTESTORE_OK;
  bool recovered = false;
  const char* stage = "apply";
  try {
    if (!Healthy()) failure = KYTESTORE_UNAVAILABLE;
    size_t individual_until = 0;
    for (size_t i = 0; i < n && !failure;) {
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
      auto s = directory_->Apply(job.request, job.reply);
      job.code = s.code;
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
    if (!failure && mutations) {
      stage = "commit";
      auto expected = directory_->Prefix();
      const auto op = jobs[0]->request.op;
      auto s = directory_->Commit(op == Op::Maintain || op == Op::Transaction ? 0 : mutations);
      failure = s.code;
      if (failure)
        recovered = Recover(s, expected);
      else {
        // Recovery publishes a different head even on a same-process reopen.
        // Idle maintenance and durable deadline extensions do not revoke readers.
        auto prefix = directory_->Prefix();
        if (prefix.head != expected.head || prefix.length != expected.length) {
          for (size_t i = 0; i < n; ++i) {
            const auto& r = jobs[i]->request;
            if (!ChangesReadView(r.op, r.limit)) continue;
            reader_revision_ = prefix;
            break;
          }
        }
      }
    }
    // A pure reader heartbeat is read-only. On a writer renewal, return
    // the identical proof on the commit acknowledgement, never before it.
    if (!failure) {
      for (size_t i = 0; i < n; ++i) {
        auto& job = *jobs[i];
        if (job.code) continue;
        const auto& r = job.request;
        const bool mapped = r.reusable && !job.reply.extents.empty();
        const bool poll =
            r.op == Op::SyncTokens || (r.op == Op::RenewFile && !r.batch.empty() && r.limit == kRenewReader);
        if (!mapped && !poll) continue;
        Encoder e;
        e.U16(shard_);
        e.U64(reader_revision_.head.high);
        e.U64(reader_revision_.head.low);
        e.U64(reader_revision_.length);
        // A miss can observe a newer commit between two heartbeats. Only
        // mappings carrying the same proof may share a cache generation.
        (mapped ? job.reply.mapping_proof : job.reply.data) = std::move(e.bytes);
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
  if (failure) {
    // No result in the group can safely expose tentative state, including dependent negative lookups.
    if (!recovered && ready_.exchange(false))
      std::fprintf(stderr,
                   "NeoFS stopped serving after group failure shard=%u stage=%s status=%d mutations=%u lease_live=%d\n",
                   shard_, stage, failure, mutations, static_cast<int>(backend_.Live()));
    for (size_t i = 0; i < n; i++) jobs[i]->code = Mutates(jobs[i]->request.op) ? KYTESTORE_OUTCOME_UNKNOWN : failure;
  }
}
Status Service::Handle(std::string_view bytes, std::string& response, bool coordinator) {
  if (!Healthy()) return Error(KYTESTORE_UNAVAILABLE);
  Job local;
  // Submit drains the queued job before the Peer handler releases its frame.
  if (!DecodePeerRequest(bytes, local.request)) return Error(KYTESTORE_PROTOCOL_ERROR);
  if (local.request.op == Op::Coordinate) {
    Request edit;
    if (!DecodeRequest(local.request.data, edit)) return Error(KYTESTORE_INVALID_ARGUMENT);
    Inode expected = 0;
    if ((edit.op == Op::Unlink || edit.op == Op::Rmdir) && !edit.data.empty()) {
      // The persistent decision already records the guarded source. Consume
      // the optional request guard here so its durable encoding stays unchanged.
      if (!ValidRemovalGuard(edit.data, count_)) return Error(KYTESTORE_INVALID_ARGUMENT);
      expected = ExpectedInode(edit.data);
      edit.data.clear();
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
    std::unique_lock guard(moves_, std::try_to_lock);
    if (!guard) return Error(KYTESTORE_UNAVAILABLE);
    auto result = Coordinate(&edit, expected, admission);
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
  auto s = Confirm(local.request.parent);
  if (s.ok() && HasTargetName(local.request.op)) s = Confirm(local.request.destination);
  if (!s.ok()) return s;
  s = Submit(local);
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
  if (!shard_) {
    std::unique_lock guard(moves_, std::try_to_lock);
    if (!guard) return Error(KYTESTORE_BUSY);
    auto s = Coordinate(nullptr);
    if (!s.ok()) return s;
  }

  Job job;
  job.request.op = Op::Maintain;
  auto s = Submit(job, contended);
  if (more) *more = s.ok() && !job.code && job.reply.data == "more";
  return s.ok() ? Error(job.code) : s;
}
Status Service::Submit(Job& local, bool* contended) {
  std::unique_lock lock(mutex_);
  if (!Healthy() || !directory_) return Error(KYTESTORE_UNAVAILABLE);
  if (contended) *contended = !queue_.empty();
  queue_.push_back(&local);
  if (gathering_ && !policy_.Wait(queue_).count()) queue_.front()->wake.notify_one();
  local.wake.wait(lock, [&] { return local.done || queue_.front() == &local; });
  if (!local.done) {
    // Wait at most once, releasing the mutex. A read wakes the leader as well, but cannot join the
    // write group. Only the leader enters Directory and nobody receives a reply before Sync succeeds.
    auto budget = policy_.Wait(queue_);
    if (budget.count()) {
      gathering_ = true;
      local.wake.wait_for(lock, budget, [&] { return !policy_.Wait(queue_).count(); });
      gathering_ = false;
    }
    std::array<Job*, GroupPolicy::kMaxJobs> group{};
    const size_t n = policy_.Count(queue_);
    std::copy_n(queue_.begin(), n, group.begin());
    lock.unlock();
    Run(group.data(), n);
    lock.lock();
    policy_.Completed(queue_);
    for (size_t i = 0; i < n; i++) {
      group[i]->done = true;
      queue_.pop_front();
      if (i) group[i]->wake.notify_one();
    }
    if (!queue_.empty()) queue_.front()->wake.notify_one();
  }
  if (contended) *contended |= !queue_.empty();
  lock.unlock();
  if (local.code) local.reply = {};

  return {};
}
}  // namespace neofs
