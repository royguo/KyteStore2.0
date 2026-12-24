#pragma once

#include "index/namespace_edit.h"

namespace neofs {
// An ephemeral proposal. Recovery uses only the recorded NamespaceEdit.
// Keep file-specific admission, validation and participant ordering here.
class NamespacePlan {
 public:
  Status Parse(const Request& request, uint16_t count);
  bool Matches(const NamespaceEdit& prior) const;
  bool Pooled() const { return Removal(edit_.op); }
  transaction::Binding Key() const { return {edit_.parent, edit_.name}; }
  uint32_t Admission() const { return admission_; }
  // On a no-op return success with the input Idle record unchanged.
  Status Inspect(uint16_t count, const transaction::Exchange& send, NamespaceEdit& record) const;
  Status Validate(uint16_t count, const transaction::Exchange& send, const NamespaceEdit& record) const;

 private:
  Request edit_;            // Inner request without transient admission flags.
  Inode expected_ = 0;      // Optional identity captured by the SDK.
  uint32_t admission_ = 0;  // Live-writer checks used only in Prepare.
};
}  // namespace neofs
