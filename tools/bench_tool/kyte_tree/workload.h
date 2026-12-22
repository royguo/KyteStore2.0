#pragma once
#include <random>

#include "kytestore/tree/tree.h"

namespace kytestore::tree::bench {
struct Settings {
  Options tree;                        // Identical to the library's registered options.
  std::string directory = "/tmp";      // Parent directory, always allocate a fresh child.
  std::string workload = "overwrite";  // Aligned extent updates or small-file namespace operations.
  uint32_t file_mib = 2048;            // Logical input, no file payload is generated.
  uint32_t ops = 262144;               // Timed logical operations.
  uint32_t batch = 256;                // Logical operations per WAL batch.
  uint32_t interval = 32768;           // Logical operations per sample, zero for the entire run.
  uint32_t window = 0;                 // Random window in 4 KiB blocks. Zero covers the whole file.
  uint64_t seed = 7289;                // Lane zero of nm_bench.
  uint32_t cpus = 2;                   // Shared SDK runtime CPU budget.
  uint32_t Blocks() const { return file_mib * 256; }
};

void Require(bool condition, std::string_view message);
void Check(Status result);
struct Layout {
  uint64_t inode = 42;   // Stable file identity for the extent key prefix.
  uint64_t cluster = 1;  // Physical cluster encoded in both payload pointers.
  uint64_t initial = 1;  // Seed Blob sequence.
  uint64_t writes = 2;   // Overwrite stream sequence.
};
struct File {
  explicit File(const Settings& o, Layout layout = {});
  using Updates = std::vector<std::pair<uint64_t, uint64_t>>;
  void Install(Tree& tree, uint64_t begin, Updates updates);
  std::string Key(uint64_t block) const;
  void Seed(Tree& tree);
  void Write(Tree& tree, uint64_t begin, uint32_t count);
  void Verify(const ReadView& view) const;
  void Read(const ReadView& view, uint32_t count);
  const Layout layout;             // Pre-existing, distinct physical streams for one file.
  const std::string prefix;        // Ordered extent table tag and big-endian inode.
  const Settings& options;         // Immutable workload settings.
  std::mt19937_64 random;          // Same modulo generator as the NM replay.
  std::vector<uint64_t> expected;  // Verification oracle only. Never routes a lookup.
  uint64_t changed = 0;            // Distinct positions transferred from the seed segment.
};
void Names(Tree& tree, uint64_t start, uint32_t count, std::string_view action);
}  // namespace kytestore::tree::bench
