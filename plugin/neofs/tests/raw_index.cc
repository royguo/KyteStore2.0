#include "raw_index.h"

#include <unordered_map>
namespace neofs::test {
PageKey RawIndex::Locate(Inode dir, const Position& pos) const {
  auto it = journal_.Range(dir, pos);
  return it == journal_.Pages().end() ? PageKey{dir, {}} : it->first;
}
Status RawIndex::Load(const PageKey& key, Page& page, const Changes* prefetched) {
  if (!journal_.Pages().contains(key)) return {};
  PageView source;
  auto s = journal_.View(key, page, source, prefetched);
  if (s.ok()) source.CopyTo(page);
  return s;
}
// The raw journal fixture has no coordinator to follow a remote parent. Only it
// needs this conservative check for a striped descendant below a moved directory.
static bool CrossesBoundary(const Parents& parents, Inode moved, Inode from, Inode remote) {
  while (from != kRoot && !parents.Remote(from)) from = parents.Ancestor(from);
  if (from == remote) return false;
  for (const auto& [id, parent] : parents.Links()) {
    if (!IsStriped(id) || id == kRoot) continue;
    for (auto cur = parent; !IsStriped(cur) && !parents.Remote(cur); cur = parents.Ancestor(cur))
      if (cur == moved) return true;
  }
  return false;
}
Status RawIndex::Rename(const Request& r, const Changes* prefetched) {
  if (!parents_.Contains(r.parent)) return Error(KYTESTORE_NOT_FOUND);
  auto pos = Key(r.name);
  auto source = Locate(r.parent, pos);
  if (!journal_.MayContain(journal_.Pages().find(source), pos)) return Error(KYTESTORE_NOT_FOUND);
  Page page;
  auto loaded = Load(source, page, prefetched);
  if (!loaded.ok()) return loaded;
  auto found = page.find(pos);
  if (found == page.end()) return Error(KYTESTORE_NOT_FOUND);
  if (IsStriped(found->second.inode)) return Error(KYTESTORE_UNSUPPORTED);
  if (!parents_.Contains(r.destination)) return Error(KYTESTORE_NOT_FOUND);
  if (r.parent == r.destination && r.name == r.data) return {};
  auto record = std::move(found->second);
  if (record.directory) {
    for (Inode cur = r.destination; cur != kRoot; cur = parents_.Ancestor(cur)) {
      if (cur == record.inode) return Error(KYTESTORE_INVALID_ARGUMENT);
      if (parents_.Remote(cur) && CrossesBoundary(parents_, record.inode, r.parent, cur))
        return Error(KYTESTORE_UNSUPPORTED);
    }
  }
  auto target = Key(r.data);
  auto dest = Locate(r.destination, target);
  Page other;
  if (dest != source) {
    auto s = Load(dest, other, prefetched);
    if (!s.ok()) return s;
  }
  auto& target_page = dest == source ? page : other;
  Inode removed = 0;
  if (auto it = target_page.find(target); it != target_page.end()) {
    if (r.op != Op::Replace) return Error(KYTESTORE_ALREADY_EXISTS);
    const auto& existing = it->second;
    if (IsStriped(existing.inode)) return Error(KYTESTORE_UNSUPPORTED);
    if (existing.directory != record.directory) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (existing.directory && !Empty(existing.inode)) return Error(KYTESTORE_BUSY);
    removed = existing.inode;
    target_page.erase(it);
  }
  page.erase(pos);
  Changes changes;
  // Same-page moves must use the post-erase image. Both sides share one commit, even if insertion splits.
  if (dest == source)
    other = std::move(page);
  else
    changes[source] = std::move(page);
  other.emplace(std::move(target), record);
  Split(std::move(dest), std::move(other), changes, PayloadLimit(config_.capacity));
  auto s = journal_.Stage(std::move(changes), RawJournal::Edit::Move);
  if (s.ok() && record.directory) {
    if (removed) parents_.Erase(removed);
    parents_.Move(record.inode, r.destination);
  }
  return s;
}
Status RawIndex::Apply(const Request& r, Reply& reply) {
  if (!r.batch.empty() && (r.op == Op::Read || r.op == Op::Lookup)) {
    const Request* request = &r;
    return ReadGroup({&request, 1}, reply);
  }
  auto s = Validate(r, config_.shard, config_.options.shard_count);
  if (!s.ok()) return s;
  if (IsRename(r.op)) return r.batch.empty() ? Rename(r) : RenameMany(r, reply);
  if (!r.batch.empty() && Mutates(r.op)) return MutateMany(r, reply);
  if (r.op == Op::Stats) {
    reply.data = EncodeStats(journal_.Counters());
    return {};
  }
  if (!parents_.Contains(r.parent)) return Error(KYTESTORE_NOT_FOUND);
  if (r.op == Op::CheckDirectory) return {};
  if (r.op == Op::List) return List(r, reply);
  auto pos = Key(r.name);
  auto key = Locate(r.parent, pos);
  const bool create = r.op == Op::Create || r.op == Op::Mkdir || r.op == Op::MkdirStriped;
  if (!create && !journal_.MayContain(journal_.Pages().find(key), pos)) return Error(KYTESTORE_NOT_FOUND);
  Page page;
  if (r.op == Op::Lookup || r.op == Op::Read) {
    PageView view;
    s = journal_.View(key, page, view);
    if (!s.ok()) return s;
    RecordView record;
    if (!view.Find(pos, record)) return Error(KYTESTORE_NOT_FOUND);
    if (r.op == Op::Lookup)
      reply.entries.push_back(record.Describe(r.name));
    else if (record.directory)
      return Error(KYTESTORE_INVALID_ARGUMENT);
    else if (auto ref = std::get_if<Payload>(&record.data)) {
      ContentRead read{*ref, &reply.data};
      return journal_.ReadContents({&read, 1});
    } else
      reply.data = std::get<std::string_view>(record.data);
    return {};
  }
  s = Load(key, page);
  if (!s.ok()) return s;
  auto it = page.find(pos);
  if (create) {
    if (it != page.end()) return Error(KYTESTORE_ALREADY_EXISTS);
    auto sequence = journal_.Next();
    if (r.op == Op::MkdirStriped) {
      const auto count = config_.options.shard_count;
      sequence = StripedSequence(sequence, count, r.stripe_count ? r.stripe_count : count);
    }
    if (sequence >= kSequenceLimit) return Error(KYTESTORE_NO_SPACE);
    const Inode id = (sequence << 16) | config_.shard | (r.op == Op::MkdirStriped ? kStriped : 0);
    Record fresh{id, r.op != Op::Create, r.data};
    page.emplace(pos, fresh);
    Changes changes;
    Split(key, std::move(page), changes, PayloadLimit(config_.capacity));
    s = journal_.Stage(std::move(changes));
    if (!s.ok()) return s;
    journal_.AdvanceTo(sequence + 1);
    if (fresh.directory) parents_.Insert(id, r.parent);
    reply.entries.push_back(fresh.Describe(r.name));
    return {};
  }
  if (it == page.end()) return Error(KYTESTORE_NOT_FOUND);
  auto& record = it->second;
  // Removing an anchor would require a distributed empty check and invalidation on every participating shard.
  if (IsStriped(record.inode)) return Error(KYTESTORE_UNSUPPORTED);
  if (record.directory != (r.op == Op::Rmdir)) return Error(KYTESTORE_INVALID_ARGUMENT);
  if (record.directory && !Empty(record.inode)) return Error(KYTESTORE_BUSY);
  auto id = record.inode;
  if (r.op == Op::Write)
    record.data = r.data;
  else
    page.erase(it);
  Changes changes;
  Split(std::move(key), std::move(page), changes, PayloadLimit(config_.capacity));
  s = journal_.Stage(std::move(changes));
  if (s.ok() && r.op == Op::Rmdir) parents_.Erase(id);
  return s;
}
Status RawIndex::RenameMany(const Request& r, Reply& reply) {
  // At most two original intervals per pair. This short-lived snapshot permits a single
  // physical gather per window. Re-resolve boundaries and consult staged edits on each move.
  Changes original;
  const auto& index = journal_.Pages();
  std::vector<Index::const_iterator> reads;
  auto add = [&](Index::const_iterator it) {
    if (it != index.end() && original.try_emplace(it->first).second) reads.push_back(it);
  };
  if (parents_.Contains(r.parent) && parents_.Contains(r.destination)) {
    for (const auto& item : r.batch) {
      auto pos = Key(item.name);
      auto source = journal_.Range(r.parent, pos);
      if (!journal_.MayContain(source, pos)) continue;
      add(source);
      add(journal_.Range(r.destination, Key(item.data)));
    }
  }
  auto s = journal_.VisitBatch(reads, [&](const PageKey& key, PageView page) { page.CopyTo(original.at(key)); });
  if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_CRC_FAILED) return s;
  if (!s.ok()) original.clear();  // Fall back to individual reads. No edits have been staged yet.
  reply.results.resize(r.batch.size());
  for (size_t i = 0; i < r.batch.size(); ++i) {
    const auto& item = r.batch[i];
    auto result = Rename({r.op, r.parent, item.name, r.destination, item.data}, &original);
    if (result.code == KYTESTORE_CORRUPTION || result.code == KYTESTORE_CRC_FAILED) return result;
    reply.results[i].status = result;
  }
  return {};
}

Status RawIndex::MutateMany(const Request& r, Reply& reply) {
  reply.results.resize(r.batch.size());
  if (!parents_.Contains(r.parent)) {
    for (auto& item : reply.results) item.status = Error(KYTESTORE_NOT_FOUND);
    return {};
  }
  struct Working {
    Page records;          // One private copy per touched interval, not per input name.
    bool changed = false;  // No journal record for a range containing only rejected operations.
  };
  std::map<PageKey, Working> working;
  std::vector<std::pair<Working*, Position>> actions;
  const auto& index = journal_.Pages();
  std::vector<Index::const_iterator> reads;
  for (const auto& item : r.batch) {
    auto pos = Key(item.name);
    auto it = journal_.Range(r.parent, pos);
    // Batches contain one operation type. Writes and unlinks cannot create a missing name.
    if (r.op != Op::Create && !journal_.MayContain(it, pos)) {
      actions.emplace_back(nullptr, std::move(pos));
      continue;
    }
    auto [page, first] = working.try_emplace(it == index.end() ? PageKey{r.parent, {}} : it->first);
    if (first && it != index.end()) reads.push_back(it);
    actions.emplace_back(&page->second, std::move(pos));
  }
  auto s = journal_.VisitBatch(reads, [&](const PageKey& key, PageView page) { page.CopyTo(working.at(key).records); });
  if (!s.ok()) return s;
  auto next = journal_.Next();
  for (size_t i = 0; i < actions.size(); ++i) {
    auto& [bucket, pos] = actions[i];
    if (!bucket) {
      reply.results[i].status = Error(KYTESTORE_NOT_FOUND);
      continue;
    }
    auto& page = bucket->records;
    auto found = page.find(pos);
    auto& result = reply.results[i];
    const auto& item = r.batch[i];
    if (r.op == Op::Create) {
      if (found != page.end())
        result.status = Error(KYTESTORE_ALREADY_EXISTS);
      else if (next >= kSequenceLimit)
        result.status = Error(KYTESTORE_NO_SPACE);
      else {
        Record record{(next++ << 16) | config_.shard, false, item.data};
        result.entry = record.Describe(item.name);
        page.emplace(std::move(pos), std::move(record));
      }
    } else if (found == page.end())
      result.status = Error(KYTESTORE_NOT_FOUND);
    else if (IsStriped(found->second.inode))
      result.status = Error(KYTESTORE_UNSUPPORTED);
    else if (found->second.directory)
      result.status = Error(KYTESTORE_INVALID_ARGUMENT);
    else if (r.op == Op::Write)
      found->second.data = item.data;
    else
      page.erase(found);
    if (result.status.ok()) bucket->changed = true;
  }
  Changes changes;
  for (auto& [key, bucket] : working)
    if (bucket.changed) Split(key, std::move(bucket.records), changes, PayloadLimit(config_.capacity));
  if (changes.empty()) return {};
  s = journal_.Stage(std::move(changes));
  if (s.code == KYTESTORE_NO_SPACE) {
    // Stage rejected the whole plan before any page or sequence changed. Admit items individually
    // so that low space still allows small writes, deletions and a prefix of a large create batch.
    reply.results.clear();
    for (const auto& item : r.batch) {
      Reply single;
      auto status = Apply({r.op, r.parent, item.name, 0, item.data}, single);
      if (status.code == KYTESTORE_CORRUPTION || status.code == KYTESTORE_CRC_FAILED) return status;
      reply.results.push_back(
          {std::move(status), single.entries.empty() ? Entry{} : std::move(single.entries.front())});
    }
    return {};
  }
  if (s.ok()) journal_.AdvanceTo(next);
  return s;
}
}  // namespace neofs::test
