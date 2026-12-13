#pragma once
#include "coordinator/topology/directory.h"
#include "protocol/control_frame.h"
namespace kyte::coordinator::topology {
class RecordCodec : private protocol::ControlFrame {
 public:
  static std::string Store(const Record&);
  static bool Load(std::string_view, Record&);
};
}  // namespace kyte::coordinator::topology
