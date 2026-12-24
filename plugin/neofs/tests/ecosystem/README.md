# NeoFS Java ecosystem tests

Use these opt-in tests to check real Java libraries against the installed NeoFS Hadoop client. The normal core and plugin builds, including `--with-java`, leave the ecosystem dependencies and tests out of the build and package.

## Run locally

Use a Linux development host with a JDK 17 or 21, Python 3, Maven 3.9, PostgreSQL server and client tools, and the [NeoFS cluster test prerequisites](../../README.md#plugin-and-cluster-tests). Allow space for four 512 MiB disk images, temporary PostgreSQL data, logs and the Maven cache. The runner starts a private CO, MS, four CS processes and two NMs serving four shards. Each suite uses a private `core-site.xml` and a fresh directory on the same filesystem. The two table suites stop and restart only the NMs and JVMs in this fixture. No deployed cluster or framework service is required.

From the repository root, use an existing full KyteStore UT build and installed SDK, or run `./build.sh` once to prepare them. Then run

```sh
./build_plugins.sh --plugin neofs --with-java
./plugin/neofs/test-ecosystem.sh
```

To run only the combined engine and table tests, use

```sh
./plugin/neofs/test-ecosystem.sh --suite spark-iceberg,flink-paimon
```

To prepare just the selected tests on a connected machine and rerun them locally without Maven or javac, use

```sh
./plugin/neofs/test-ecosystem.sh --suite parquet,orc,iceberg --build-only
./plugin/neofs/test-ecosystem.sh --suite parquet,orc,iceberg --test-only
```

`--build-only` needs the installed `java/neofs-hadoop.jar` and starts no servers. Each selected Maven profile resolves a separate classpath. `--offline` lets Maven recompile from an already populated local cache. `--test-only` uses the compiled classes and the same cached JAR paths. It rejects a changed test source, POM or NeoFS JAR. Keep the Java and native libraries from the same build together.

| Option | Default | Use |
| --- | --- | --- |
| `--suite` | `all` | Comma-separated subset of the eight names below |
| `--core-build` | `build-release-libcxx-ut` | Full core test tree with PostgreSQL, Photon, SPDK and fault injection |
| `--neofs-root` | `NEOFS_ROOT` or `output/neofs` | Installed NeoFS prefix with the JAR, JNI library and `neofs_metaserver` |
| `--sdk-root` | `KYTESTORE_SDK_ROOT` or `output/release/sdk` | Blob SDK prefix for native libraries. Falls back to `output/debug/sdk` when appropriate |
| `--build-dir` | `plugin/neofs/build-ecosystem` | Per-suite classes, dependency paths and one `run-*` log directory per invocation |
| `--timeout` | 180 | Maximum seconds per JVM |

## Coverage

The [test POM](pom.xml) pins Hadoop 3.4.2. Each suite has its own classpath. The table suites launch separate JVMs for publication, recovery and verification. Iceberg starts a second JVM to race two independent catalog commits without sharing a process-wide lock. For the six individual suites, the [shared harness](Harness.java) checks Hadoop service registration, opens an independent NeoFS client, verifies nonempty output and checks recursive removal. The framework jobs run locally against real NeoFS storage. These tests do not measure multi-host throughput or cover framework cluster deployment.

| Suite | Library | What must succeed |
| --- | --- | --- |
| [parquet](ParquetCase.java) | Parquet 1.17.1 | Write nullable columns, read row groups in reverse, read disjoint ranges through Hadoop, preserve stream position and seek after EOF |
| [orc](OrcCase.java) | ORC 2.1.3 | Write multiple stripes with a 16 MiB block hint, verify every row and seek across index boundaries |
| [iceberg](IcebergCase.java) | Iceberg 1.12.0 | Append Parquet files in HadoopCatalog, reject a stale commit, publish exactly one of two competing updates from the same metadata version, delete a file from the current snapshot and read historical snapshots after reopening |
| [flink](FlinkCase.java) | Flink 2.3.1 | Read NeoFS files with FileSource, ignore a hidden marker, verify a completed checkpoint with 4 MiB plus 19 bytes of random state on NeoFS, fail the job once, resume at the exact next record and verify all 8,193 ordered FileSink rows in one part |
| [paimon](PaimonCase.java) | Paimon 2.1.1 | Check visibility before commit, upsert keys, replay a checkpoint with the same writer identity, compact four buckets, delete 256 keys and reopen to verify all 768 surviving values |
| [spark](SparkCase.java) | Spark SQL 4.0.1 | Retry one failed task, write partitioned Parquet with FileOutputCommitter v1, overwrite with v2, replace just one partition dynamically and verify distinct keys, values, filtered counts, commit markers and removal of staging paths |
| [spark-iceberg](SparkIcebergCase.java) | Spark SQL 4.0.1 and Iceberg 1.12.0 | Insert two 1,024-row batches into HadoopCatalog through Spark SQL. Validate all keys, values, snapshot ancestry and historical reads after uncertain commits |
| [flink-paimon](FlinkPaimonCase.java) | Flink 2.2.2 and Paimon 2.1.1 | Stream to the Paimon Flink sink. Restart from a completed NeoFS checkpoint, check commit identity, snapshot totals and 4,096 distinct rows in an append-only table |

## Table commit failures

The Paimon connector is built for Flink 2.2. Use its own `flink-paimon/neofs-flink.jar`. The separate `flink` profile continues to target Flink 2.3.1. Keep the two classpaths separate. The [Flink adapter guide](../../bindings/flink/README.md) describes deployment and transient directory errors.

Each table suite uses four separate warehouses. A [test-only Hadoop wrapper](CommitProbe.java) delegates real IO to NeoFS and injects each fault at the exact publication rename. The [runner](commit_faults.py) validates the table path and identifies the temporary file's home shard from the low 16 bits of its inode. This can differ from the destination directory entry's shard. Only the publishing JVM uses the wrapper. A missing barrier fails the suite.

| Cut | Injected failure | Required result |
| --- | --- | --- |
| `before` | Kill the writer JVM immediately before publishing the new metadata file | Only the seed rows are visible. Spark checks the previous snapshot before reissuing the known batch. Flink restores its pending commit and source position. |
| `after` | Kill the JVM after successful rename and before the connector receives the result. Kill the inode owner as well. | A fresh reader sees the same published inode on the substitute. Spark skips the completed batch. Flink replays its checkpoint without adding duplicate rows. |
| `live` | Pause publication, kill the NM, then resume the original writer after takeover | The live writer completes the publication. If the connector replaces an unsuccessful temporary file, verify the inode from the successful rename. |
| `lost` | Let NeoFS complete the rename, then throw one `IOException` to the connector instead of returning the result | Without a process restart, the framework resolves the uncertain outcome. The original published inode survives and the batch appears exactly once. |
| `cold` | Once the preferred owners have returned, kill both NMs without a graceful shutdown | All four leases advance and another JVM reopens every warehouse and validates the committed rows. |

The test confirms ownership through NM metrics and new peer IDs and fences in server logs. It uses real process exits and leaves the RPCs, leases, WAL and metadata intact. Each Spark test is the only writer to its table. In production, use a unique batch identifier to reconcile uncertain appends before resubmitting. Counting snapshots alone cannot identify a batch from concurrent writers.

The Flink test uses a bounded sequence in streaming mode. A short per-record delay allows a checkpoint while rows remain. It rejects end-of-input commits as substitutes for the interrupted checkpoint. Only the completed checkpoint on NeoFS supplies the source offset and sink state. The test disables automatic job restarts and permits zero failed checkpoints. Its independent recovery process explicitly starts a new job. The append-only table has no primary key that could hide a duplicate by merging rows.

Keep the table data until the offline `neofs_fsck` pass. Require a complete clean result for all four shards with no pending transactions, open streams, unpublished data or counter drift. A clean check can still include unreferenced application files. A staged file left by a killed writer is not evidence of a corrupt filesystem. Apply each table format's retention rules before deleting orphan files.

## Interpret results

For the joint suites, check `faults.json` for publication phases, ownership changes and fences. Check `fsck.json` and the process exit status in addition to `results.json`. A suite that passed before the offline inspection cannot establish filesystem consistency by itself.

A successful run prints `PASS` for each selected suite. Inspect `results.json` in the printed log directory for individual results, durations and capability limitations. JVM failures leave the remaining suites runnable while the cluster is healthy and produce a nonzero exit status. The runner preserves per-suite logs and server logs including sampled NM RPCs, then stops the processes and removes the disposable storage.

Spark and Flink deliberately log a task failure. Spark counts failed attempts so automatic retries cannot hide another error. Flink checks the exact `chk-<id>/_metadata` before it injects a failure, then checks restored operator state against the source.

Flink 2.3.1 may log `Trying to open gateway for unseen checkpoint` in `notifyCheckpointAborted` when a checkpoint overlaps shutdown. This also reproduced with a local filesystem delaying only checkpoint directory creation. Inspect the checkpoint ID, job outcome, restored sequence and payload verification before diagnosing a storage error. A successful run still requires the exact recovered state and successful cleanup.

The Flink suite builds the [optional NeoFS FileSink adapter](../../bindings/flink/README.md) in the selected build directory under `flink/neofs-flink.jar`. Missing recoverable writer support fails the suite. The checks include lease fencing, a competing writer, checkpoint truncation, an interrupted resume, a repeated commit, an unrelated destination of the same length and exact Unicode names. A separate JVM stops without closing its writer after syncing a 65,539-byte suffix. Recovery verifies the original 1,048,593 bytes, replaces the suffix and reads through EOF. The MiniCluster shuts down before recursive test cleanup so its own checkpoint disposal can finish first.
