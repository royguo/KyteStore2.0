# NeoFS FileSink for Flink

Use this optional adapter for recoverable Flink output to `neofs://`. Flink 2.3.1's default Hadoop writer accepts only `hdfs` and `viewfs` and expects a Hadoop DistributedFileSystem for lease recovery. The adapter registers a Flink filesystem factory for `neofs`. It delegates ordinary file operations to the [NeoFS Hadoop client](../java/README.md). FileSource and filesystem checkpoints can still use the standard Hadoop bridge with a fully qualified NeoFS URI.

## Build and deploy

Use the NeoFS build prerequisites, JDK 17 or 21 and Maven 3.9. Run these commands from the KyteStore root after building the Blob SDK.

```sh
./build_plugins.sh --plugin neofs --with-java
./plugin/neofs/test-ecosystem.sh --suite flink --build-only
```

The second command prints the path to `plugin/neofs/build-ecosystem/flink/neofs-flink.jar`. It compiles the adapter and test without starting a cluster. Neither JAR contains third-party classes. The normal NeoFS build leaves this adapter out.

1. Make `neofs-flink.jar` and the matching `output/neofs/java/neofs-hadoop.jar` visible together to the Flink filesystem service loader on the submitting client, JobManager and every TaskManager. Use the same shared classpath as Flink's Hadoop bridge. Avoid loading another copy of the JNI client from a job JAR.
2. Provide Flink 2.3.1 with `flink-hadoop-fs`, `flink-connector-files` and Hadoop 3.4.2. The adapter uses Flink's Hadoop runtime classes. Retest other versions before deploying.
3. Install the matching [native libraries and Hadoop configuration](../../../../docs/guides/plugin-neofs.md#use-the-java-sdk) on each host. Configure the SDK bind address per host. Use the qualified URI returned by `NeoFileSystem.getUri()`, including the formatted filesystem ID.
4. Use the ordinary Flink FileSink API. Enable checkpointing in streaming jobs. Reserve a dedicated output directory per job.

Run `./plugin/neofs/test-ecosystem.sh --suite flink --test-only` with the local cluster prerequisites to verify the [restart and replay cases](../../tests/ecosystem/FlinkCase.java).

## Recovery contract

Each part uses a private hidden sibling. A successful checkpoint syncs the bytes and saves the qualified target, temporary file identifier, inode, durable offset and observed writer lease. Recovery fences only that lease, discards an uncommitted suffix and reopens the part at the verified offset. A newer active writer causes a conflict.

The committer closes the part before publishing it with an exact, non-overwriting rename. A retry after a lost reply accepts an absent source only if the published inode and length match. A missing file or a conflicting target fails the operation. This contract assumes exclusive ownership of the job directory and immutable published files. Do not modify staging files or run two jobs from the same checkpoint.

Cancellation before the first checkpoint removes the private part on a clean close. A crash or an abandoned checkpoint can leave hidden parts. Retain them until no checkpoint or savepoint can refer to them. The adapter cannot infer that retention policy. Checkpoint handles are specific to this adapter and the original formatted filesystem.
