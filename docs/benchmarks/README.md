# Storage benchmarks

The five-node baseline uses **48 independent 256 MiB files** and four SDK processes. Each test runs for three rounds at both 4 KiB and 64 KiB. One application process owns one SDK, and each file has a single producer. The producer can keep multiple operations in flight.

| Workload | Initial state | Timed operation | End condition |
|---|---|---|---|
| Random overwrite | Full files | Uniform, block-aligned offsets drawn with replacement | One file's worth of writes per file, then synchronize |
| Sequential append | New empty files | Independent streams at increasing offsets, starting at zero | Publish exactly 256 MiB per file, without wrapping |
| Random read | Full files after sampling mappings | Uniform, block-aligned offsets drawn with replacement | Stop new requests after the timed interval and drain |
| Sequential read | Full files after sampling mappings | Read each file from byte zero to EOF | Exactly one pass per file |

The driver grows the files, reads them in order, runs the random reads and finally overwrites them. This order keeps both read tests on the same unmodified bytes. After the overwrite, a fresh client visits every block and compares its contents to the last write at that offset. Verification runs do not count toward the benchmark.

## Comparing runs

- Vary the number of files at a fixed CPU budget and total queue depth first. Then vary processes and depth independently. Record the entire sweep and repeat the selected configuration on fresh files.
- Record N, queue depth per file, number of SDKs, CPU affinity, cache state, network, disk layout, replication, final synchronization and test duration. Report median throughput and the observed range. Retain errors in the run artifacts.
- Compute aggregate IOPS from completed logical blocks over the interval from the earliest measured start to the last completion. Do not add independently measured peak rates. Merge latency histograms before computing percentiles. A batched API reports batch latency.
- Use the same file and block sizes on both layers. A KyteStore Blob accepts appends only. Leave random overwrite unavailable. Keep sequential bandwidth separate from random IOPS and report all eight NeoFS workloads.
- For comparisons with published data, cite the original test, identify the CPU denominator and mark missing results. A 4 KiB transfer inside a file is different from opening a 4 KiB file.

## Selected reports

- [2026-12-23 · Five-node NeoFS and KyteStore on 256 MiB files with concurrent 4 KiB and 64 KiB append, overwrite and read workloads](2026-12-23-five-node-neofs-kytestore-256-mib-files-4-kib-64-kib/README.md)

See the [matrix runner](../../plugin/neofs/bench/README.md#multi-file-baseline) for a repeatable run. Keep routine results in the lab's private run directory. Only publish reports explicitly selected by the repository owner. Use a date and a descriptive scenario for both the folder and report title. Keep the two illustrations beside the report.
