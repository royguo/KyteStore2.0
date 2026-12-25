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
    fuse_reply_attr(req, &attr, mount.MetadataTTL());
  }

 private:
  sdk::Client& client_;          // Outlives all mount callbacks.
  Inode parent_;                 // Zero for unknown bindings.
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
    fi_.fh = mount.next_handle++;
    validate_ = !mount.immutable && (fi.flags & O_ACCMODE) == O_RDONLY;
    file_ = mount.files.extract(mount.files.try_emplace(fi_.fh, mount.client, &mount.writers).first);
  }

  int Execute() override {
    return file_.mapped().Acquire(parent_, name_, inode, fi_.flags, validate_ ? &revision_ : nullptr);
  }
  void Reply(fuse_req_t req, int error) override {
    auto& mount = State(req);
    auto& pages = mount.nodes.at(inode).pages;
    if (error) {
      pages = {};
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
    if (fuse_reply_open(req, &fi_) != 0) mount.files.erase(fi_.fh);
  }

 private:
  DirectoryHandle parent_;  // Snapshot of the name binding before admission.
  std::string name_;        // Validated against inode by File::Acquire.
  fuse_file_info fi_;       // Private copy, including the reserved handle.
  Description file_;        // Retains the pin even on interrupted opens.
  bool validate_;           // Mutable read-only OPEN needs a fresh proof.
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
  if (int error = mount.writers.Publish(id)) return (void)fuse_reply_err(req, error);
  if (!mount.immutable) mount.reads.WaitInode(id);
  if (reader) {
    mount.metadata.Submit(std::make_unique<OpenRequest>(req, id, node->second, *fi));
  } else {
    // Write pins, truncation and the per-inode writer table stay serialized.
    OpenRequest request(req, id, node->second, *fi);
    request.Reply(req, request.Execute());
  }
}

class ReleaseRequest final : public MetadataRequest {
 public:
  ReleaseRequest(fuse_req_t req, Description file) : MetadataRequest(req, file.mapped().Id()), file_(std::move(file)) {}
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
    mount.metadata.Submit(std::make_unique<ReleaseRequest>(req, std::move(file)));
  } else {
    mount.metadata.Drain();
    fuse_reply_err(req, file.mapped().Close());
  }
}

void InstallMetadata(fuse_lowlevel_ops& ops) {
  ops.lookup = Request<Lookup>::Concurrent;
  ops.getattr = Request<GetAttr>::Concurrent;
  ops.open = Request<Open>::Concurrent;
  ops.release = Request<Release>::Concurrent;
}
}  // namespace neofs::mount
