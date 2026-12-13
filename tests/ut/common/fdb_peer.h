#pragma once

#include <map>
#include <string>

namespace kytestore::tests::fdb_peer {
using Image = std::map<std::string, std::string>;

// Each isolated mock executable supplies the committed keys visible when a database opens.
Image InitialImage();
}  // namespace kytestore::tests::fdb_peer
