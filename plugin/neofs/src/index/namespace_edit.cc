#include "index/namespace_edit.h"

#include "codec.h"

namespace neofs {
bool ValidNamespaceEdit(const Request& edit, uint16_t count) {
  if (!ValidDirectory(edit.parent, count) || edit.direct || !edit.batch.empty() || edit.limit || edit.stripe_count ||
      !ValidName(edit.name))
    return false;
  if (HasTargetName(edit.op)) return ValidDirectory(edit.destination, count) && ValidName(edit.data);
  return (edit.op == Op::Unlink || edit.op == Op::Rmdir) && edit.data.empty() && !edit.destination;
}
Request Command(Phase phase, std::string bytes, uint64_t serial) {
  return {Op::Transaction, kRoot, "", serial, std::move(bytes), static_cast<uint32_t>(phase)};
}
std::string NamespaceEdit::Encode() const {
  Encoder e;
  e.U64(serial);
  e.U8(static_cast<uint8_t>(state));
  if (state != Decision::Idle) {
    e.String(EncodeRequest(edit));
    e.U64(source);
    e.U64(target);
    e.U8(directory);
  }
  return std::move(e.bytes);
}
bool NamespaceEdit::Decode(std::string_view bytes, uint16_t count) {
  Decoder d(bytes);
  serial = d.U64();
  state = static_cast<Decision>(d.U8());
  if (state == Decision::Idle) return d.Done();
  if (state > Decision::Committed || !serial || !DecodeRequest(d.String(1024), edit) ||
      !ValidNamespaceEdit(edit, count))
    return false;
  source = d.U64();
  target = d.U64();
  auto dir = d.U8();
  directory = dir;
  return d.Done() && dir <= 1 && Sequence(source) && ValidDirectory(source, count) &&
         (!target || (edit.op == Op::Replace && Sequence(target) && ValidDirectory(target, count) &&
                      (!directory || target != source))) &&
         (directory || (!IsStriped(source) && !IsStriped(target))) &&
         (IsRename(edit.op) || (!target && directory == (edit.op == Op::Rmdir)));
}
std::set<uint16_t> NamespaceEdit::Participants(uint16_t count) const {
  std::set<uint16_t> owners{Route(edit.parent, edit.name, count)};
  auto home = [&](Inode id) {
    if (id && id != kRoot) owners.insert(static_cast<uint16_t>(id));
  };
  home(edit.parent);
  if (HasTargetName(edit.op)) {
    home(edit.destination);
    owners.insert(Route(edit.destination, edit.data, count));
  }
  if (directory || !IsRename(edit.op)) home(source);
  home(target);
  return owners;
}
}  // namespace neofs
