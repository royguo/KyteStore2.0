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
      mount.Remember(info_, parent_, child_, directory_);
      auto& node = mount.nodes.at(info_.inode);
      if (mount.names.Enabled()) {
        const double ttl = mount.names.Remaining(started_, LookupCache::Clock::now());
        // Keep path traversal authoritative for directories, symlinks and
        // hard links. Only a unique, idle regular file can skip a LOOKUP.
        if (info_.directory) entry.attr_timeout = ttl;
        if (ttl > 0 && node.locks == Node::LockAccess::None && LookupCache::Eligible(entry.attr) && !node.readers &&
            !mount.writers.Contains(info_.inode) &&
            (node.binding == Node::Binding::Fresh || node.binding == Node::Binding::Cached)) {
          entry.attr_timeout = entry.entry_timeout = ttl;
          node.binding = Node::Binding::Cached;
          ++mount.cached_entries;
        }
      }
      if (fuse_reply_entry(req, &entry) != 0) {
        // An interrupted reply may leave an earlier dentry and EOF live.
        node.DataChanged();
        mount.Forget(info_.inode, 1);
      } else {
        // Only a delivered zero-TTL LOOKUP retires the old cached EOF.
        node.LookedUp();
      }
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
    auto ttl = mount.MetadataTTL();
    if (auto it = mount.nodes.find(inode); it != mount.nodes.end()) {
      it->second.published_size = info_.size;
      if (mount.names.Enabled() && it->second.locks == Node::LockAccess::None && !file_ && inode != FUSE_ROOT_ID &&
          (info_.directory || (LookupCache::Eligible(attr) && !it->second.readers && !mount.writers.Contains(inode))))
        ttl = mount.names.Remaining(started_, LookupCache::Clock::now());
    }
    if (fuse_reply_attr(req, &attr, ttl) != 0) mount.DataChanged(inode);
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
    // Request size and identity in the reader grant, including for the
    // first open. A remote close may race the original LOOKUP.
    check_ = mount.names.Enabled() && node.locks != Node::LockAccess::Uncached && (fi.flags & O_ACCMODE) == O_RDONLY;
    fi_.fh = mount.next_handle++;
    validate_ = !mount.immutable && (fi.flags & O_ACCMODE) == O_RDONLY;
    file_ = mount.files.extract(mount.files.try_emplace(fi_.fh, mount.client, &mount.writers).first);
  }

  DispatchProfile::Op Operation() const override { return DispatchProfile::kOpen; }
  // Only reader opens are submitted to the asynchronous window.
  bool IndependentReply() const override { return true; }
  int Execute() override {
    auto error = file_.mapped().Acquire(parent_, name_, inode, fi_.flags, validate_ ? &revision_ : nullptr, {},
                                        check_ ? &info_ : nullptr);
    if (error == ENOENT || (check_ && (error == EINVAL || error == EISDIR || error == EOPNOTSUPP))) return ESTALE;
    return error;
  }
  void Reply(fuse_req_t req, int error) override {
    auto& mount = State(req);
    auto& node = mount.nodes.at(inode);
    auto& pages = node.pages;
    if (!error && check_ && (node.parent != parent_ || node.name != name_ || !node.Matches(info_))) {
      // Let Linux refresh the inode before retrying OPEN. A cold page
      // cache alone would leave the previous EOF in the kernel.
      if (!file_.mapped().TryReleaseReader()) file_.mapped().Close();
      error = ESTALE;
    }
    if (error) {
      pages = {};
      if (error == ESTALE) ++mount.revalidations;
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
  DirectoryHandle parent_;  // Snapshot of the name binding before admission.
  std::string name_;        // Validated against inode by File::Acquire.
  fuse_file_info fi_;       // Private copy, including the reserved handle.
  Description file_;        // Retains the pin even on interrupted opens.
  bool validate_;           // Mutable read-only OPEN needs a fresh proof.
  FileInfo info_{};         // Inode fields read in the grant operation.
  bool check_ = false;      // Mutable private mount with cached attributes.
  ReaderProof revision_{};  // Compared with the last cold read on the dispatcher.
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
    // A write pin has no projected size. Validate a possibly cached EOF
    // before read/write or append. O_TRUNC checks identity in Acquire
    // before the truncate and sets the kernel EOF to zero itself.
    if (current.binding == Node::Binding::Cached && current.locks != Node::LockAccess::Uncached &&
        !(fi->flags & O_TRUNC)) {
      FileInfo info;
      auto status = mount.client.Stat(current.parent, current.name, info);
      if (!status.ok() && Errno(status) != ENOENT) return (void)fuse_reply_err(req, Errno(status));
      if (!status.ok() || info.inode != id || !current.Matches(info)) {
        ++mount.revalidations;
        return (void)fuse_reply_err(req, ESTALE);
      }
    }
    if (fi->flags & O_TRUNC) current.DataChanged();
    OpenRequest request(req, id, current, *fi);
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
