#include "sdk/client_impl.h"

namespace neofs::sdk {
Status Client::GetWriterLease(std::string_view path, WriterLeaseInfo& out) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  WriterLease lease;
  auto s = impl_->At(leaf.parent, [&](Inode parent) { return impl_->ops.GetWriterLease(parent, leaf.name, lease); });
  if (!s.ok()) return s;
  WriterLeaseId id;
  id.cluster_ = impl_->info.cluster_id;
  id.filesystem_ = impl_->info.filesystem_id;
  id.inode_ = lease.inode;
  id.grant_ = lease.grant;
  out = {lease.remaining_ms != 0, lease.grant != 0, lease.remaining_ms, id};
  return {};
}

Status Client::IsFileClosed(std::string_view path, bool& closed) const {
  WriterLeaseInfo lease;
  auto s = GetWriterLease(path, lease);
  if (s.ok()) closed = !lease.active;
  return s;
}

Status Client::RecoverLease(std::string_view path, const WriterLeaseId& expected) const {
  if (!impl_->info.filesystem_id) return Error(KYTESTORE_CLOSED);
  if (!expected.inode_ || expected.cluster_ != impl_->info.cluster_id ||
      expected.filesystem_ != impl_->info.filesystem_id)
    return Error(KYTESTORE_INVALID_ARGUMENT);
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return impl_->At(leaf.parent, [&](Inode parent) {
    return impl_->ops.RecoverLease(parent, leaf.name, expected.inode_, expected.grant_);
  });
}

Status Client::RecoverLease(std::string_view path, bool& recovered) const {
  internal::Leaf leaf;
  std::string storage;
  if (!impl_->paths.Normalize(path, storage) || !leaf.Split(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  // Reserve the retry slot before resolving the parent. A deleted parent on
  // retry then retires the pending path just like a missing final component.
  Inode resolved = 0;
  auto s = impl_->recoveries.Run(
      path,
      [&](WriterLease& lease) {
        return impl_->At(leaf.parent, [&](Inode parent) {
          resolved = parent;
          return impl_->ops.GetWriterLease(parent, leaf.name, lease);
        });
      },
      [&](const WriterLease& lease) {
        auto recover = [&](Inode parent) {
          return impl_->ops.RecoverLease(parent, leaf.name, lease.inode, lease.grant);
        };
        return resolved ? recover(resolved) : impl_->At(leaf.parent, recover);
      });
  if (s.ok()) recovered = true;
  return s;
}
}  // namespace neofs::sdk
