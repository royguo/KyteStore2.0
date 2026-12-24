#pragma once

#include "index/namespace_edit.h"

namespace neofs {
class Tables;
class Journal;
struct Config;

namespace transaction {
enum class Lock : uint8_t { Released, Prepared, Applied };

// A receipt is also the replay fence. A released slot retains only the serial,
// so the number of completed removals does not determine memory usage.
struct Receipt {
  uint64_t serial = 0;         // Last coordinator serial accepted in this slot.
  Lock lock = Lock::Released;  // State covered by the same journal edit as the namespace update.
  NamespaceEdit intent;        // Present only during a scoped prepare or apply.
  std::string Encode() const;
  bool Decode(std::string_view bytes, uint16_t count);
  bool Restore(uint64_t slot, std::string_view bytes, const Config& config);
};

// The shard FIFO owns a participant from WAL replay until this mount is
// retired. A failed local commit discards both its receipts and staged rows.
class Participant {
 public:
  // Build only modifies private rows. Publish updates the derived in-memory
  // indexes after both the rows and their Applied marker have been staged.
  using Build = std::function<Status(Tables&, const NamespaceEdit&, bool preview, uint64_t admission)>;
  using Publish = std::function<Status(const NamespaceEdit&)>;
  Status Restore(Tables& tables, const Config& config, Pending& recovered);
  Status Handle(const Request&, Reply&, Journal&, const Config&, uint64_t now, const Build&, const Publish&);
  bool Global() const { return slots_[0].lock != Lock::Released && !slots_[0].intent.serial; }
  bool Active() const { return active_ != 0; }
  const auto& Receipts() const { return slots_; }

 private:
  void Install(size_t slot, Receipt receipt);
  std::array<Receipt, kEditSlots> slots_{};  // Stable slot indexes shared with the coordinator.
  size_t active_ = 0;                        // Number of outstanding scoped edits on this participant.
};
}  // namespace transaction
}  // namespace neofs
