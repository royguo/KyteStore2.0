// Only linked into the transaction chaos NM. Observe real coordinator
// messages after their local WAL barrier, never alter a journal or an MS grant.
#include <unistd.h>

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>

#include "index/namespace_edit.h"
#include "kytestore/c/peer.h"

namespace {
using namespace neofs;
using Result = kytestore_blob_status_t;

// The last successful Prepare reply is the last point before the
// coordinator can persist Committed. Do not deliver it on a crash.
struct Receipt {
  kytestore_peer_completion_t next;
  std::string event;
  std::string loan;  // A delayed frame must survive through its completion.
  bool lose;         // Drop only the receipt, after the remote operation has succeeded.
  static void Done(void* context, Result s, kytestore_peer_bytes_t bytes) {
    std::unique_ptr<Receipt> r(static_cast<Receipt*>(context));
    if (r->loan.empty()) {
      Reply reply;
      if (!s.code && DecodeReply({bytes.data, bytes.size}, reply).ok()) {
        std::fprintf(stderr, "%s after=1\n", r->event.c_str());
        if (!r->lose) std::raise(SIGKILL);
        s = {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_UNAVAILABLE};
      }
    } else {
      std::fprintf(stderr, "%s delayed_status=%d cause=%d\n", r->event.c_str(), s.code, s.cause_code);
    }
    r->next.done(r->next.context, s, bytes);
  }
};
}  // namespace

extern "C" decltype(kytestore_blob_peer_call_async) __real_kytestore_blob_peer_call_async;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_peer_call_async(kytestore_peer_t* peer, uint64_t id,
                                                                         kytestore_blob_string_view_t request,
                                                                         kytestore_peer_completion_t done) {
  auto send = [&] { return __real_kytestore_blob_peer_call_async(peer, id, request, done); };
  std::string_view frame(request.data, request.size);
  uint64_t target, source;
  uint16_t shard;
  if (!TakeGrant(frame, target, source) || !source || !RequestShard(frame, 6, shard)) return send();
  Request r;
  if (!DecodePeerRequest(frame, r) || r.op != Op::Transaction) return send();
  auto phase = static_cast<Phase>(r.limit);
  const char* label = phase == Phase::Prepare   ? "prepare"
                      : phase == Phase::Apply   ? "apply"
                      : phase == Phase::Release ? "release"
                                                : nullptr;
  if (!label) return send();
  const auto marker = "txn-" + std::to_string(getpid());
  std::string action, expected;
  unsigned remote;
  if (!(std::ifstream(marker) >> action >> expected >> remote) || expected != label || shard != remote) return send();
  NamespaceEdit edit;
  if (!edit.Decode(r.data, 6)) std::abort();
  const auto event = "NeoFS txn fault " + action + " phase=" + label + " shard=" + std::to_string(shard) +
                     " serial=" + std::to_string(edit.serial) + " source=" + std::to_string(source) +
                     " target=" + std::to_string(target);
  // Keep the decision pending until the participant is actually offline.
  // All other RPCs, including those to unrelated participant IDs, continue.
  if (action == "hold") {
    std::fprintf(stderr, "%s\n", event.c_str());
    return {KYTESTORE_UNAVAILABLE, KYTESTORE_OK};
  }
  if (action != "lose" && std::remove(marker.c_str())) return send();
  if (action == "watch") {
    std::fprintf(stderr, "%s\n", event.c_str());
    return send();
  }
  if (action == "kill" || action == "capture") {
    if (action == "capture") {
      std::ofstream out("txn.delayed", std::ios::binary);
      out.write(request.data, request.size);
      if (!out) std::abort();
    }
    std::fprintf(stderr, "%s after=0\n", event.c_str());
    std::raise(SIGKILL);
    std::abort();
  }
  auto* receipt = new Receipt{done, event, {}, action == "lose"};
  if (action == "replay") {
    // Deliver the exact frame from the old grant instead of the first
    // equivalent recovery RPC. Require a live target with the same fence.
    std::ifstream in("txn.delayed", std::ios::binary);
    receipt->loan.assign(std::istreambuf_iterator<char>(in), {});
    std::string_view prior = receipt->loan;
    uint64_t old_target, old_source;
    if (!TakeGrant(prior, old_target, old_source) || prior != frame || old_target != target || old_source >= source)
      std::abort();
    request = {receipt->loan.data(), receipt->loan.size()};
  } else if (action != "receipt" && !receipt->lose)
    std::abort();
  done = {receipt, Receipt::Done};
  auto s = send();
  if (s.code) delete receipt;  // Submission failure has no callback.
  return s;
}
