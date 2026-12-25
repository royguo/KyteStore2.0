#include <fcntl.h>

#include "adapters/posix/attributes.h"
#include "callbacks.h"

namespace neofs::mount {
using sdk::posix::Errno;

// LOOKUP and GETATTR have the same wire query for a live name. Lookup
// establishes a new reference. Getattr must resolve the original inode,
// including an unlinked file that still has an open description.
class StatRequest final : public MetadataRequest {
 public:
  StatRequest(fuse_req_t req, Inode id, Inode parent, DirectoryHandle directory, std::string name,
              const File* file = nullptr, bool directory_stat = false)
      : MetadataRequest(req, id),
        client_(State(req).client),
        parent_(parent),
        directory_(directory),
        name_(std::move(name)),
        file_(file),
        directory_stat_(directory_stat),
        extra_(State(req).inode_attributes ? &fields_ : nullptr) {}

  bool IndependentReply() const override { return file_ != nullptr; }
  std::optional<DirectoryBinding> Directory() const override {
    if (!directory_stat_) return {};
    return DirectoryBinding{directory_, parent_, name_};
  }

  int Execute() override {
    if (file_) return file_->Stat(info_, extra_);
    if (inode == FUSE_ROOT_ID) {
      auto status = client_.Stat("/", info_);
      if (status.ok() && extra_) status = client_.GetAttributes(inode, *extra_);
      return Errno(status);
    }
    if (!parent_) return ESTALE;
    return Errno(client_.Stat(directory_, name_, info_, child_, extra_));
  }

  void Reply(fuse_req_t req, int error) override {
    auto& mount = State(req);
    if (!inode) {
      // The target was unknown at submission. Another request may have
      // already published its pending writes while Stat was in flight.
      // Recheck only a live local writer, even if Publish is now a no-op.
      if (!error && !info_.directory && mount.writers.Contains(info_.inode)) {
        mount.writes.Wait(info_.inode);
        error = mount.writers.Publish(info_.inode);
        if (!error) error = Execute();
      }
      if (error) return (void)fuse_reply_err(req, error);
      auto entry = Entry(info_, mount.MetadataTTL());
      if (int e = CompleteStat(mount, entry.attr, extra_)) return (void)fuse_reply_err(req, e);
      if (mount.names.Enabled()) {
        // No positive directory dentries. A path walk must still discover
        // a renamed ancestor. Its permissions can be reused on a live dirfd.
        if (info_.directory) entry.attr_timeout = mount.names.Seconds();
        const auto previous = mount.nodes.find(info_.inode);
        if (mount.writers.Contains(info_.inode) || (previous != mount.nodes.end() && previous->second.readers))
          mount.names.Erase(parent_, name_);
        else
          mount.names.Remember(parent_, name_, entry.attr, started_);
      }
      mount.Remember(info_, parent_, child_, directory_);
      if (fuse_reply_entry(req, &entry) != 0) mount.Forget(info_.inode, 1);
      return;
    }
    if (!file_ && inode != FUSE_ROOT_ID && (error || info_.inode != inode)) {
      // Never mix the former inode's size with a replacement's attributes.
      error = sdk::posix::ResolveAttributes(inode, error, info_, mount.files);
      if (!error && extra_) error = Errno(client_.GetAttributes(inode, *extra_));
    }
    if (error) return (void)fuse_reply_err(req, error);
    auto attr = Attributes(info_);
    if (int e = CompleteStat(mount, attr, extra_)) return (void)fuse_reply_err(req, e);
    if (!file_ && parent_) mount.names.Erase(parent_, name_);
    const double ttl =
        info_.directory && mount.names.Enabled() && inode != FUSE_ROOT_ID ? mount.names.Seconds() : mount.MetadataTTL();
    fuse_reply_attr(req, &attr, ttl);
  }

 private:
  const LookupCache::Clock::time_point started_ = LookupCache::Clock::now();  // Bound even a delayed reply.
  sdk::Client& client_;                                                       // Outlives all mount callbacks.
  Inode parent_;                                                              // Zero for unknown bindings.
  DirectoryHandle directory_;    // Copied before the kernel can forget the parent.
  std::string name_;             // libfuse reuses the receive buffer immediately.
  const File* file_;             // Optional stable description. RELEASE waits for this inode.
  bool directory_stat_;          // No LOOKUP, file, or descriptor may share this result.
  FileInfo info_;                // Returned attributes and inode identity.
  DirectoryHandle child_;        // Directory identity from the same lookup.
  sdk::InodeAttributes fields_;  // Optional extended attributes.
  sdk::InodeAttributes* extra_;  // Null for formats without inode attributes.
};

static void Lookup(fuse_req_t req, fuse_ino_t parent, const char* name) {
  auto& mount = State(req);
  ++mount.lookups;
  if (std::string_view(name).size() > 255) return (void)fuse_reply_err(req, ENAMETOOLONG);
  auto it = mount.nodes.find(parent);
  if (it == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  if (auto hit = mount.names.Lookup(parent, name, LookupCache::Clock::now())) {
    auto node = mount.nodes.find(hit->st_ino);
    if (node != mount.nodes.end() && node->second.parent_id == parent && node->second.name == name &&
        !node->second.readers && !mount.writers.Contains(node->first)) {
      // A cache slot cannot resurrect a forgotten binding or take the
      // place of a file pin. OPEN still obtains its own fresh NM grant.
      fuse_entry_param entry{};
      entry.ino = node->first;
      entry.attr = *hit;
      node->second.binding = Node::Binding::Cached;
      ++node->second.lookups;
      ++mount.name_hits;
      if (fuse_reply_entry(req, &entry) != 0) mount.Forget(entry.ino, 1);
      return;
    }
  }
  mount.metadata.Submit(std::make_unique<StatRequest>(req, 0, parent, it->second.directory, name));
}

static void SubmitAttr(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi, bool group) {
  auto& mount = State(req);
  if (int error = mount.writers.Publish(id)) return (void)fuse_reply_err(req, error);
  ++mount.getattr;
  auto file = fi ? mount.files.find(fi->fh) : mount.files.end();
  if (file != mount.files.end()) {
    if (file->second.Id() != id) return (void)fuse_reply_err(req, EBADF);
    mount.metadata.Submit(std::make_unique<StatRequest>(req, id, 0, DirectoryHandle{}, "", &file->second));
    return;
  }
  auto node = mount.nodes.find(id);
  if (node == mount.nodes.end())
    mount.metadata.Submit(std::make_unique<StatRequest>(req, id, 0, DirectoryHandle{}, ""));
  else {
    const auto& n = node->second;
    // With a live descriptor even a GETATTR without fh may be fstat of
    // an unlinked inode. Never give Linux a positive file attribute TTL.
    if (group && !fi && !n.readers && !mount.writers.Contains(id)) {
      auto hit = mount.names.Lookup(n.parent_id, n.name, LookupCache::Clock::now());
      if (hit && hit->st_ino == id) {
        ++mount.attr_hits;
        return (void)fuse_reply_attr(req, hit, 0);
      }
    }
    const bool directory = group && !fi && (id == FUSE_ROOT_ID || n.directory != DirectoryHandle{});
    mount.metadata.Submit(std::make_unique<StatRequest>(req, id, n.parent_id, n.parent, n.name, nullptr, directory));
  }
}

static void GetAttr(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi) { SubmitAttr(req, id, fi, true); }

void ReplySetAttr(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi) {
  // The result belongs to a mutation, even when it targets a directory.
  SubmitAttr(req, id, fi, false);
}

// An OpenFile is non-movable. Keep its map node private until OPEN succeeds
// so fallback FSTAT cannot observe a half-open descriptor.
using Description = decltype(Mount::files)::node_type;
class OpenRequest final : public MetadataRequest {
 public:
  OpenRequest(fuse_req_t req, Inode id, const Node& node, fuse_file_info fi)
      : MetadataRequest(req, id), parent_(node.parent), name_(node.name), fi_(fi) {
    auto& mount = State(req);
    if (node.binding == Node::Binding::Cached) {
      cached_ = mount.names.SnapshotForOpen(node.parent_id, node.name, inode);
      stale_ = !cached_;
    }
    fields_ = mount.inode_attributes;
    fi_.fh = mount.next_handle++;
    validate_ = !mount.immutable && (fi.flags & O_ACCMODE) == O_RDONLY;
    file_ = mount.files.extract(mount.files.try_emplace(fi_.fh, mount.client, &mount.writers).first);
  }

  DispatchProfile::Op Operation() const override { return DispatchProfile::kOpen; }
  // Only reader opens are submitted to the asynchronous window.
  bool IndependentReply() const override { return true; }
  int Execute() override {
    if (!cached_ && !stale_)
      return file_.mapped().Acquire(parent_, name_, inode, fi_.flags, validate_ ? &revision_ : nullptr);
    if (stale_) return ESTALE;
    FileInfo info;
    sdk::InodeAttributes header;
    auto* fields = fields_ ? &header : nullptr;
    auto error = file_.mapped().Acquire(parent_, name_, inode, fi_.flags, &revision_, {}, &info, fields);
    if (error) return error == ENOENT || error == EINVAL || error == EOPNOTSUPP ? ESTALE : error;
    auto attr = Attributes(info);
    if (fields) ApplyFields(attr, *fields);
    if (LookupCache::Matches(*cached_, attr)) return 0;
    if (!file_.mapped().TryReleaseReader()) file_.mapped().Close();
    return ESTALE;
  }
  void Reply(fuse_req_t req, int error) override {
    auto& mount = State(req);
    auto& pages = mount.nodes.at(inode).pages;
    if (error) {
      pages = {};
      if (error == ESTALE && (cached_ || stale_)) {
        mount.names.Erase(mount.nodes.at(inode).parent_id, name_);
        ++mount.revalidations;
      }
      return (void)fuse_reply_err(req, error);
    }
    mount.files.insert(std::move(file_));
    bool reuse = false;
    if (validate_) {
      reuse = pages.Open(fi_.fh, revision_);
      if (reuse)
        ++mount.reuse;
      else
        ++mount.cold;
    } else {
      pages = {};
    }
    mount.ConfigureFile(fi_, reuse);
    // Interrupted OPENs never get a RELEASE from the kernel.
    if (fuse_reply_open(req, &fi_) != 0)
      mount.files.erase(fi_.fh);
    else if ((fi_.flags & O_ACCMODE) == O_RDONLY)
      ++mount.nodes.at(inode).readers;
  }

 private:
  DirectoryHandle parent_;             // Snapshot of the name binding before admission.
  std::string name_;                   // Validated against inode by File::Acquire.
  fuse_file_info fi_;                  // Private copy, including the reserved handle.
  Description file_;                   // Retains the pin even on interrupted opens.
  bool validate_;                      // Mutable read-only OPEN needs a fresh proof.
  std::optional<struct stat> cached_;  // Attributes actually used by Linux for this lookup.
  bool stale_ = false;                 // The slot was invalidated or replaced before OPEN.
  bool fields_ = false;                // Whether the NM can supply POSIX attributes.
  ReaderProof revision_{};             // Compared with the last cold read on the dispatcher.
};

static void Open(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi) {
  auto& mount = State(req);
  const bool reader = (fi->flags & (O_ACCMODE | O_TRUNC)) == O_RDONLY;
  if (reader)
    mount.metadata.Wait(id);
  else
    mount.metadata.Drain();
  auto node = mount.nodes.find(id);
  if (node == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  if (node->second.binding == Node::Binding::Rebound) {
    // LOOKUPs already queued cannot be the kernel's retry of this OPEN.
    // Finish them before arming the retry. Their replies can rehash nodes.
    mount.metadata.Drain();
    node = mount.nodes.find(id);
    if (node == mount.nodes.end()) return (void)fuse_reply_err(req, ESTALE);
  }
  if (node->second.NeedsLookup()) {
    ++mount.revalidations;
    return (void)fuse_reply_err(req, ESTALE);
  }
  if (int error = mount.writers.Publish(id)) return (void)fuse_reply_err(req, error);
  if (!mount.immutable) mount.reads.WaitInode(id);
  if (reader) {
    mount.metadata.Submit(std::make_unique<OpenRequest>(req, id, node->second, *fi));
  } else {
    // Write pins, truncation and the per-inode writer table stay serialized.
    auto& current = node->second;
    if (current.binding == Node::Binding::Cached) {
      // An unconditional ESTALE can exhaust Linux's single retry when
      // multiple callers race to append. Validate before any mutation.
      auto hint = mount.names.Lookup(current.parent_id, current.name, LookupCache::Clock::now());
      FileInfo info;
      DirectoryHandle child;
      sdk::InodeAttributes header;
      auto* fields = mount.inode_attributes ? &header : nullptr;
      auto status = mount.client.Stat(current.parent, current.name, info, child, fields);
      if (!status.ok()) {
        mount.names.Erase(current.parent_id, current.name);
        return (void)fuse_reply_err(req, Errno(status));
      }
      auto attr = Attributes(info);
      if (fields) ApplyFields(attr, header);
      if (!hint || !LookupCache::Matches(*hint, attr)) {
        mount.names.Erase(current.parent_id, current.name);
        ++mount.revalidations;
        return (void)fuse_reply_err(req, ESTALE);
      }
      current.binding = Node::Binding::Fresh;
    }
    OpenRequest request(req, id, current, *fi);
    mount.names.Erase(current.parent_id, current.name);
    request.Reply(req, request.Execute());
  }
}

class ReleaseRequest final : public MetadataRequest {
 public:
  ReleaseRequest(fuse_req_t req, Description file) : MetadataRequest(req, file.mapped().Id()), file_(std::move(file)) {}
  DispatchProfile::Op Operation() const override { return DispatchProfile::kRelease; }
  int Execute() override { return file_.mapped().Close(); }
  void Reply(fuse_req_t req, int error) override {
    // A rejected post never ran Execute. The kernel will not send RELEASE
    // again. Close the pin here only when the SDK has not yet been called.
    if (file_.mapped().Id()) error = file_.mapped().Close();
    fuse_reply_err(req, error);
  }

 private:
  Description file_;  // Removed from the mount after its last read and stat.
};

static void Release(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi) {
  auto& mount = State(req);
  mount.metadata.Wait(id);
  auto it = mount.files.find(fi->fh);
  if (it == mount.files.end() || it->second.Id() != id) return (void)fuse_reply_err(req, EBADF);
  mount.reads.Wait(it->second.pending);
  auto file = mount.files.extract(it);
  if (file.mapped().ReadOnly()) {
    if (auto it = mount.nodes.find(id); it != mount.nodes.end() && it->second.readers) --it->second.readers;
    // Locked descriptions and a saturated release queue still take
    // the acknowledged path. Never park the dispatcher waiting on NM.
    if (file.mapped().TryReleaseReader()) return (void)fuse_reply_err(req, 0);
    mount.metadata.Submit(std::make_unique<ReleaseRequest>(req, std::move(file)));
  } else {
    mount.metadata.Drain();
    fuse_reply_err(req, file.mapped().Close());
  }
}

// Deferred jobs own a copy of the name (at most NAME_MAX), optional
// profiling data and, for OPEN, an extracted file table node.
static_assert(sizeof(StatRequest) + 256 + sizeof(DispatchProfile::Job) <= MetadataWindow::kDeferredBytes);
static_assert(sizeof(OpenRequest) + sizeof(OpenFile) + 256 + sizeof(DispatchProfile::Job) <=
              MetadataWindow::kDeferredBytes);
static_assert(sizeof(ReleaseRequest) + sizeof(OpenFile) + sizeof(DispatchProfile::Job) <=
              MetadataWindow::kDeferredBytes);

void InstallMetadata(fuse_lowlevel_ops& ops) {
  ops.lookup = Request<Lookup>::Concurrent;
  ops.getattr = Request<GetAttr>::Concurrent;
  ops.open = Request<Open>::Concurrent;
  ops.release = Request<Release>::Concurrent;
}
}  // namespace neofs::mount
