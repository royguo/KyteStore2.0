#pragma once

#include <cstddef>
#include <cstdint>

namespace neofs {
// Data records contain a reverse pointer. The inode and extent tables store
// the forward address. Both use little-endian fields with no native padding.
inline constexpr uint32_t kDataMagic = 0x0244464e;    // NFD, version 2.
inline constexpr size_t kDataHeader = 4 + 8 + 8 + 4;  // Magic, inode, logical block index and byte length.
inline constexpr size_t kAddressBytes = 16 + 8 + 4;   // Blob ID, payload offset and byte length.
}  // namespace neofs
