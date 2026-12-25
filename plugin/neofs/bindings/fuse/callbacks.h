#pragma once

#include <cerrno>
#include <new>
#include <tuple>
#include <type_traits>

#include "mount.h"

namespace neofs::mount {
inline Mount& State(fuse_req_t req) { return *static_cast<Mount*>(fuse_req_userdata(req)); }

// No C++ exception may escape a libfuse callback.
template <auto Fn>
struct Request;
template <typename... Args, void (*Fn)(fuse_req_t, Args...)>
struct Request<Fn> {
  static void Run(fuse_req_t req, Args... args) noexcept {
    // Default to a barrier. Mutations and less frequent operations see
    // all prior namespace observations and fully installed handles.
    State(req).metadata.Drain();
    Concurrent(req, args...);
  }
  static void Change(fuse_req_t req, Args... args) noexcept {
    // Drain first, so an older observation cannot refill an invalidated slot.
    State(req).metadata.Drain();
    State(req).names.Clear();
    Concurrent(req, args...);
  }
  static void Concurrent(fuse_req_t req, Args... args) noexcept {
    try {
      // Metadata, barriers and RELEASE must not race an outstanding
      // write to this inode. Unrelated inodes can continue immediately.
      if constexpr (std::is_same_v<std::tuple_element_t<0, std::tuple<Args...>>, fuse_ino_t>)
        State(req).writes.Wait(std::get<0>(std::tie(args...)));
      Fn(req, args...);
    } catch (const std::bad_alloc&) {
      fuse_reply_err(req, ENOMEM);
    } catch (...) {
      fuse_reply_err(req, EIO);
    }
  }
};

struct stat Attributes(const FileInfo& info);
fuse_entry_param Entry(const FileInfo& info, double ttl);
sdk::CreationAttributes Creation(fuse_req_t req, mode_t mode);
void ApplyFields(struct stat& attr, const sdk::InodeAttributes& fields);
int CompleteStat(Mount& mount, struct stat& attr, const sdk::InodeAttributes* fields = nullptr);
int SetFields(fuse_req_t req, Inode id, const struct stat& attr, int mask);
void ReplySetAttr(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi);
void InstallMetadata(fuse_lowlevel_ops& ops);
void InstallAttributes(fuse_lowlevel_ops& ops);
void InstallDirectoryOps(fuse_lowlevel_ops& ops);
}  // namespace neofs::mount
