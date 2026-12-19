# NeoFS Java ecosystem tests

Use these opt-in tests to check real Java libraries against the installed NeoFS Hadoop client. The normal core and plugin builds, including `--with-java`, leave the ecosystem dependencies and tests out of the build and package.

## Run locally

Use a Linux development host with a JDK 17 or 21, Python 3, Maven 3.9, PostgreSQL server and client tools, and the [NeoFS cluster test prerequisites](../../README.md#plugin-and-cluster-tests). Allow space for four 512 MiB disk images, temporary PostgreSQL data, logs and the Maven cache. The runner starts a private CO, MS, four CS processes and two NMs serving four shards. Each JVM uses a private `core-site.xml` and a fresh directory on the same filesystem. No deployed cluster or framework service is required.

From the repository root, use an existing full KyteStore UT build and installed SDK, or run `./build.sh` once to prepare them. Then run

```sh
./build_plugins.sh --plugin neofs --with-java
./plugin/neofs/test-ecosystem.sh
```

To prepare just the selected tests on a connected machine and rerun them locally without Maven or javac, use

```sh
./plugin/neofs/test-ecosystem.sh --suite parquet,orc,iceberg --build-only
./plugin/neofs/test-ecosystem.sh --suite parquet,orc,iceberg --test-only
```

`--build-only` needs the installed `java/neofs-hadoop.jar` and starts no servers. Each selected Maven profile resolves a separate classpath. `--offline` lets Maven recompile from an already populated local cache. `--test-only` uses the compiled classes and the same cached JAR paths. It rejects a changed test source, POM or NeoFS JAR. Keep the Java and native libraries from the same build together.

| Option | Default | Use |
| --- | --- | --- |
| `--suite` | `all` | Comma-separated subset of the six names below |
| `--core-build` | `build-release-libcxx-ut` | Full core test tree with PostgreSQL, Photon, SPDK and fault injection |
| `--neofs-root` | `NEOFS_ROOT` or `output/neofs` | Installed NeoFS prefix with the JAR, JNI library and `neofs_metaserver` |
| `--sdk-root` | `KYTESTORE_SDK_ROOT` or `output/release/sdk` | Blob SDK prefix for native libraries. Falls back to `output/debug/sdk` when appropriate |
| `--build-dir` | `plugin/neofs/build-ecosystem` | Per-suite classes, dependency paths and one `run-*` log directory per invocation |
| `--timeout` | 180 | Maximum seconds per JVM |

## Coverage

The [test POM](pom.xml) pins Hadoop 3.4.2. Each suite runs in its own JVM to keep framework dependency versions separate. The [shared harness](Harness.java) checks Hadoop service registration, opens an independent NeoFS client, verifies nonempty output and checks recursive removal. The framework jobs run locally against real NeoFS storage. These tests do not measure multi-host throughput or cover framework cluster deployment.

| Suite | Library | What must succeed |
| --- | --- | --- |
| [parquet](ParquetCase.java) | Parquet 1.17.1 | Write nullable columns, read row groups in reverse, read disjoint ranges through Hadoop, preserve stream position and seek after EOF |
| [orc](OrcCase.java) | ORC 2.1.3 | Write multiple stripes with a 16 MiB block hint, verify every row and seek across index boundaries |
| [iceberg](IcebergCase.java) | Iceberg 1.12.0 | Append Parquet files in HadoopCatalog, reject a stale commit, delete a file from the current snapshot and read historical snapshots after reopening |
| [flink](FlinkCase.java) | Flink 2.3.1 | Read NeoFS files with FileSource, ignore a hidden marker, verify a completed checkpoint with 4 MiB plus 19 bytes of random state on NeoFS, fail the job once and resume at the exact next record |
| [paimon](PaimonCase.java) | Paimon 2.1.1 | Check visibility before commit, upsert keys, replay a checkpoint with the same writer identity, compact and verify the resulting snapshot |
| [spark](SparkCase.java) | Spark SQL 4.0.1 | Retry one failed task, write partitioned Parquet with FileOutputCommitter v1, overwrite with v2, verify distinct keys, values, filtered counts, commit markers and removal of staging paths |

## Interpret results

A successful run prints `PASS` for each selected suite. Inspect `results.json` in the printed log directory for individual results, durations and capability limitations. JVM failures leave the remaining suites runnable while the cluster is healthy and produce a nonzero exit status. The runner preserves per-suite logs and server logs including sampled NM RPCs, then stops the processes and removes the disposable storage.

Spark and Flink deliberately log a task failure. Spark counts failed attempts so automatic retries cannot hide another error. Flink checks the exact `chk-<id>/_metadata` before it injects a failure, then checks restored operator state against the source.

Flink 2.3.1 may log `Trying to open gateway for unseen checkpoint` in `notifyCheckpointAborted` when a checkpoint overlaps shutdown. This also reproduced with a local filesystem delaying only checkpoint directory creation. Inspect the checkpoint ID, job outcome, restored sequence and payload verification before diagnosing a storage error. A successful run still requires the exact recovered state and successful cleanup.

**Flink FileSink limitation.** The Flink 2.3.1 Hadoop bridge only enables its recoverable writer for `hdfs` and `viewfs`. The Flink suite reports this rejection separately as `LIMITATION`. A passing checkpoint recovery test covers FileSource and filesystem checkpoints. Applications using FileSink with recoverable writes need a Flink-specific adapter or a different sink.
