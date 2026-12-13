#pragma once
#include "protocol/control_frame.h"
#include "protocol/topology/resources.h"

namespace kyte::coordinator::resources {
class Wire : public protocol::ControlFrame {
 public:
  static bool Matches(const Frame& f) { return std::string_view(f.data(), 4) == "KTR1"; }
  static void Encode(const Request&, size_t bytes, Frame&);
  static bool Decode(const Frame&, Request&, size_t& bytes);
  static bool DecodeChanges(std::string_view, Request&);
  static std::string EncodePage(const Reply&);
  static bool DecodePage(std::string_view, const Request&, Reply&);
  static void Encode(const Result&, uint64_t cluster, const Reply&, size_t bytes, Frame&);
  static bool Decode(const Frame&, uint64_t cluster, Result&, Reply&, size_t& bytes);
};
}  // namespace kyte::coordinator::resources
