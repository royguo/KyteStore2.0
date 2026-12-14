#pragma once

#include "metaserver/record_format.h"

namespace kytestore::tests::meta_fixture {
// Compare every routing field, including the target dictionary and UAW tail proofs.
inline std::string EncodeReadMap(const kyte::meta::BlobReadMap& map) {
  kyte::meta::RowWriter writer;
  writer(map.info);
  for (const auto& block : map.blocks) writer(block);
  return std::move(writer.data);
}
}  // namespace kytestore::tests::meta_fixture
