#include "dispatch_profile.h"

#include <algorithm>
#include <cinttypes>

namespace neofs::mount {
void DispatchProfile::Record(Op op, const Job& job, bool independent, size_t replies, Tick end) noexcept {
  auto& m = metadata[op];
  ++m.jobs;
  m.replies += replies;
  m.submit += job.post - job.submit;
  m.queue += job.start - job.post;
  m.execute += job.ready - job.start;
  m.ready += job.retire - job.ready;
  m.reply += end - job.retire;
  // Independent jobs can bypass other known inodes but never an unresolved
  // LOOKUP. Don't attribute same-inode or lookahead delays without evidence.
  // A later job that bypassed this one had to be ready before this one.
  auto required = independent ? name_ready_ : prior_ready_;
  if (required > job.ready) m.ordered += required - job.ready;
  if (auto* r = job.row) {
    r->submit = job.submit;
    r->post = job.post;
    r->start = job.start;
    r->ready = job.ready;
    r->retire = job.retire;
    r->end = end;
    r->ordered = required > job.ready ? required - job.ready : 0;
  }
  prior_ready_ = std::max(prior_ready_, job.ready);
  if (op == kLookup) name_ready_ = std::max(name_ready_, job.ready);
}

void DispatchProfile::Read(Tick submit, Tick callback, Tick end) noexcept {
  reads_.fetch_add(1, std::memory_order_relaxed);
  data_.fetch_add(callback - submit, std::memory_order_relaxed);
  reply_.fetch_add(end - callback, std::memory_order_relaxed);
}

void DispatchProfile::Report(FILE* output) const noexcept {
  if (trace) trace->Report(output);
  static constexpr const char* names[] = {"poll",     "receive", "process", "collect", "notification",
                                          "capacity", "inode",   "drain",   "reply"};
  static constexpr const char* ops[] = {"lookup", "getattr", "open", "release"};
  static_assert(std::size(names) == kPhases && std::size(ops) == kOps);
  for (size_t i = 0; i < phases.size(); ++i) {
    std::fprintf(output, "NeoFS dispatch phase=%s calls=%" PRIu64 " wall_ns=%" PRIu64 "\n", names[i], phases[i].count,
                 phases[i].ns);
  }
  for (size_t i = 0; i < metadata.size(); ++i) {
    const auto& m = metadata[i];
    std::fprintf(output,
                 "NeoFS dispatch op=%s jobs=%" PRIu64 " replies=%" PRIu64 " submit_ns=%" PRIu64 " queue_ns=%" PRIu64
                 " execute_ns=%" PRIu64 " ready_ns=%" PRIu64 " ordered_min_ns=%" PRIu64 " reply_ns=%" PRIu64 "\n",
                 ops[i], m.jobs, m.replies, m.submit, m.queue, m.execute, m.ready, m.ordered, m.reply);
  }
  std::fprintf(output, "NeoFS dispatch op=read jobs=%" PRIu64 " callback_ns=%" PRIu64 " reply_ns=%" PRIu64 "\n",
               reads_.load(), data_.load(), reply_.load());
}
}  // namespace neofs::mount
