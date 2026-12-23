#include "fsck/scan.h"

namespace neofs::fsck {
namespace {
struct Observation {
  Anchor anchor;
  kytestore_status_t problem = KYTESTORE_OK;
  bool operator==(const Observation&) const = default;
};

// A missing MS row can mean the shard has never been mounted. A missing
// Blob behind a published MS reference needs a second observation before
// declaring damage. An intervening mount may have reclaimed the old head.
Status Observe(Source& src, uint16_t shard, Observation& out) {
  auto s = src.Inspect(shard, out.anchor);
  if (out.anchor.fence && out.anchor.head.low &&
      (s.code == KYTESTORE_NOT_FOUND || s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_CRC_FAILED)) {
    out.problem = s.code;
    return {};
  }
  return s;
}

Status InspectShard(Source& src, const Config& c, const Observation& observed, Namespace& names, Report& out) {
  const auto& anchor = observed.anchor;
  if (observed.problem != KYTESTORE_OK) {
    out.stage = "published_head";
    out.blob = anchor.head;
    return {KYTESTORE_CORRUPTION, "published checkpoint missing or invalid", observed.problem};
  }
  ReplayBackend storage(src, anchor, out);
  out.stage = "inventory";
  if (auto s = src.Inventory(c.shard, storage.inventory); !s.ok()) return s;
  const auto size = storage.inventory.size();
  out.stage = "replay";
  Parents parents(c.shard);
  Journal journal(c, storage);
  // Supply the entire observed EOF as the required prefix. The online
  // cold start may trim a torn final frame. An offline audit must flag it.
  if (auto s = journal.Replay(parents, {anchor.head, anchor.length}); !s.ok()) return s;
  out.meta_blobs += size - storage.inventory.size();
  out.stage = "transaction";
  if (auto s = Transactions(journal, c, out); !s.ok()) return s;
  if (auto s = names.Collect(journal, c, parents); !s.ok()) return s;
  out.inode = 0;
  if (auto s = VerifyData(src, storage, journal, c, out); !s.ok()) return s;
  if (!storage.inventory.empty()) {
    if (!out.candidates) out.candidate = *storage.inventory.begin();
    out.candidates += storage.inventory.size();
  }
  ++out.checked;
  out.inode = 0;
  return {};
}
}  // namespace

Report Check(Source& src, Config c, uint64_t max_inodes) {
  Report out;
  try {
    std::vector<Observation> heads(c.options.shard_count);
    if (heads.empty()) {
      out.status = Error(KYTESTORE_INVALID_ARGUMENT);
      return out;
    }
    for (size_t i = 0; i < heads.size(); ++i) {
      out.shard = i;
      out.status = Observe(src, i, heads[i]);
      if (!out.status.ok()) return out;
      const auto& anchor = heads[i].anchor;
      if (!anchor.fence || !anchor.head.high || !anchor.head.low) {
        out.status = {KYTESTORE_NOT_FOUND, "shard has no published checkpoint"};
        return out;
      }
    }
    Namespace names(out, max_inodes);
    for (size_t i = 0; i < heads.size(); ++i) {
      out.shard = c.shard = i;
      out.status = InspectShard(src, c, heads[i], names, out);
      if (!out.status.ok()) break;
    }
    // A pending transaction can legitimately leave participants at
    // different steps. Never infer a global link error in that window.
    if (out.status.ok() && !out.transactions) out.status = names.Verify();
    // Recheck *every* fence after the last scan, including on failures.
    // Reclamation by a concurrent mount can otherwise look like data loss.
    for (size_t i = 0; i < heads.size(); ++i) {
      Observation now;
      auto s = Observe(src, i, now);
      if (!s.ok() || now != heads[i]) {
        out.shard = i;
        out.stage = "recheck";
        out.inode = out.offset = 0;
        out.blob = {};
        out.status = s.ok() ? Error(KYTESTORE_CONFLICT) : s;
        return out;
      }
    }
    if (out.status.ok()) {
      out.inode = 0;
      out.stage = "complete";
      // An open durable stream may contain CS-acknowledged bytes beyond
      // the MS EOF. Only the next NM can fence that writer and prove closure.
      out.result = out.transactions || out.streams ? Result::RecoveryRequired : Result::Clean;
    } else if (out.status.code == KYTESTORE_CORRUPTION || out.status.code == KYTESTORE_CRC_FAILED) {
      out.result = Result::Corrupt;
    }
  } catch (const std::bad_alloc&) {
    out.status = {KYTESTORE_NO_SPACE, {}};
  }
  return out;
}
}  // namespace neofs::fsck
