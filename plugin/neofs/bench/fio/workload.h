#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <numeric>
#include <random>
#include <string>
#include <vector>

#include "neofs/sdk/file.h"

namespace neofs::fio {
struct Workload {
  std::string engine = "sdk";          // sdk, fuse, mmap or all, run separately in that order.
  std::string writer_mode = "shared";  // Lease for timed SDK writes. Both replays the same plan on the same inodes.
  std::string mount;                   // Local root of the same NeoFS namespace for mounted engines.
  std::string rw = "randread";         // read/write traverse in order, randread/randwrite shuffle without replacement.
  std::string advice = "normal";       // Linux access hint. Never changes SDK options.
  uint32_t bs = 4096;                  // Bytes in each complete, aligned user operation.
  uint32_t jobs = 8;                   // Application threads, one blocking operation per thread.
  uint32_t files = 8;                  // Distinct files shared evenly by jobs.
  uint32_t file_mib = 8;               // Prepopulated logical MiB per file.
  uint32_t operations = 0;             // Blocks per file per pass. Zero visits all blocks.
  uint32_t seed = 42;                  // Initial seed for the per-file permutation.
  uint32_t passes = 1;                 // Repeat the same offsets on the same open files.

  bool Write() const { return rw == "write" || rw == "randwrite"; }
  std::vector<sdk::WriterMode> WriterModes() const {
    using enum sdk::WriterMode;
    if (writer_mode == "exclusive") return {kExclusive};
    if (writer_mode == "both") {
      // Consecutive seeds alternate which lease sees the first run.
      if (seed % 2) return {kExclusive, kShared};
      return {kShared, kExclusive};
    }
    return {kShared};
  }
  uint64_t Bytes() const { return uint64_t{file_mib} << 20; }
  uint32_t Blocks() const { return Bytes() / bs; }
  uint32_t Count() const { return operations ? operations : Blocks(); }
  std::string Validate() const {
    if (engine != "all" && engine != "sdk" && engine != "fuse" && engine != "mmap")
      return "expected sdk, fuse, mmap or all";
    if (engine != "sdk" && (mount.empty() || mount.front() != '/')) return "specify an absolute --mount-target";
    if (rw != "read" && rw != "randread" && !Write()) return "expected read, randread, write or randwrite";
    if (writer_mode != "shared" && writer_mode != "exclusive" && writer_mode != "both")
      return "--writer-mode must be shared, exclusive or both";
    if (writer_mode != "shared" && (engine != "sdk" || !Write()))
      return "exclusive and both require --engine=sdk and --rw=write or randwrite";
    if (advice != "normal" && advice != "random" && advice != "sequential") return "invalid access hint";
    if (bs != 4096 && bs != 65536) return "--bs must be 4096 or 65536";
    if (!files || !jobs || jobs > 128 || jobs % files) return "--jobs must be a multiple of --files and at most 128";
    if (!file_mib || uint64_t{files} * file_mib > 16384) return "use 1 MiB or more per file and at most 16 GiB total";
    if (Count() > Blocks() || Count() < jobs / files)
      return "use at least one operation per job and at most one pass per file";
    if (!passes || passes > 32) return "use 1 to 32 passes";
    return {};
  }
};

// Partition the permutation, not the address space. Parallel writers never
// overlap, and a short random pass still samples the whole prefilled file.
struct Schedule {
  std::vector<uint32_t> order;  // Block number at each issue position.
  std::vector<bool> changed;    // Blocks to check against the last write pass.
  Schedule(const Workload& w, uint32_t file) : order(w.Blocks()), changed(w.Blocks()) {
    std::iota(order.begin(), order.end(), 0);
    if (w.rw.starts_with("rand")) {
      std::mt19937 gen(w.seed + file);
      std::shuffle(order.begin(), order.end(), gen);
    }
    order.resize(w.Count());
    for (auto k : order) changed[k] = true;
  }
};

// Put the identity on every page, including the last page of a large read.
// Comparing the entire buffer also prevents a mapping test touching one byte.
inline void Fill(char* data, uint32_t bs, uint32_t file, uint32_t block, uint32_t pass) {
  for (uint32_t i = 0; i < bs; i += 4096) {
    uint64_t stamp = (uint64_t{pass} << 56) | (uint64_t{file} << 48) | (uint64_t{block} << 8) | (i / 4096);
    std::memset(data + i, static_cast<unsigned char>(stamp + block + pass + file), 4096);
    std::memcpy(data + i, &stamp, sizeof(stamp));
  }
}
}  // namespace neofs::fio
