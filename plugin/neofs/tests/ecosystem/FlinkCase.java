import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.BasePathBucketAssigner;

public final class FlinkCase extends Harness {
    static final long END = 8192;

    public static void main(String[] args) throws Exception {
        new FlinkCase().run("flink", args);
    }

    /** Failure is triggered by a real completed checkpoint, never by a guessed sleep interval. */
    public static final class Sequence extends RichMapFunction<String, Long>
            implements CheckpointedFunction, CheckpointListener {
        private static final long serialVersionUID = 1L;
        private final String result;
        private transient ListState<Long> state;
        private transient ListState<byte[]> payload;
        private transient byte[] bytes;
        private transient long next;
        private transient long restored;
        private long firstUseful = Long.MAX_VALUE;
        private transient volatile long completed;

        Sequence(String result) { this.result = result; }

        @Override public void initializeState(FunctionInitializationContext context) throws Exception {
            state = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("next", Long.class));
            // Exercise repeated cross-buffer writes and the final short tail with incompressible state.
            payload = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("payload", byte[].class));
            bytes = new byte[(4 << 20) + 19];
            new java.util.Random(17).nextBytes(bytes);
            if (context.isRestored()) {
                var saved = payload.get().iterator();
                check(saved.hasNext() && java.util.Arrays.equals(saved.next(), bytes) && !saved.hasNext(),
                        "checkpoint payload did not round-trip");
                restored = context.getRestoredCheckpointId().orElseThrow();
                next = state.get().iterator().next();
                check(next > 0 && next < END, "expected a checkpoint in the middle of the stream");
                System.out.println("Restored Flink checkpoint=" + restored + " next=" + next);
            }
        }

        @Override public void snapshotState(FunctionSnapshotContext context) throws Exception {
            state.clear();
            state.add(next);
            payload.clear();
            payload.add(bytes);
            // A barrier may precede the first input. Only fail on a nonempty checkpoint.
            if (next > 0) firstUseful = Math.min(firstUseful, context.getCheckpointId());
        }

        @Override public void notifyCheckpointComplete(long id) {
            if (restored == 0 && id >= firstUseful) completed = Math.max(id, completed);
        }

        @Override public Long map(String line) throws Exception {
            long value = Long.parseLong(line);
            if (completed != 0) {
                // Flink can be deleting the preceding checkpoint concurrently.
                // Inspect only the exact checkpoint whose completion was notified.
                var path = new org.apache.hadoop.fs.Path(new Path(result).getParent().toString(), "checkpoints");
                var fs = path.getFileSystem(new org.apache.hadoop.conf.Configuration());
                var job = getRuntimeContext().getJobInfo().getJobId();
                var metadata = new org.apache.hadoop.fs.Path(path, job + "/chk-" + completed + "/_metadata");
                check(fs.getFileStatus(metadata).getLen() > 0, "missing checkpoint " + metadata);
                check(fs.createNewFile(new org.apache.hadoop.fs.Path(path.getParent(), "injected")),
                      "duplicate failure injection");
                throw new IOException("Injected Flink failure after checkpoint completion");
            }
            check(value == next, "Flink resumed at " + value + " instead of " + next);
            next++;
            if (restored == 0) Thread.sleep(2);
            if (value == END) {
                check(restored > 0, "Flink finished without restoring the checkpoint");
                var file = new Path(result);
                try (var out = file.getFileSystem().create(file, FileSystem.WriteMode.NO_OVERWRITE)) {
                    out.write(("restored:" + restored + ":" + next).getBytes(StandardCharsets.UTF_8));
                    out.sync();
                }
            }
            return value;
        }
    }

    /** Leave a durable prefix and a synced tail without closing the output or running JVM hooks. */
    public static final class CrashWriter {
        public static void main(String[] args) throws Exception {
            var conf = new org.apache.hadoop.conf.Configuration();
            check(args[0].equals(conf.get("fs.neofs.coordinator")), "wrong writer configuration");
            FileSystem.initialize(new Configuration(), null);
            var target = new Path(args[1]);
            var writer = target.getFileSystem().createRecoverableWriter();
            var codec = writer.getResumeRecoverableSerializer();
            var out = writer.open(target);
            out.write(prefix());
            var checkpoint = out.persist();
            out.write(new byte[65539]);
            out.sync();
            try (var state = new java.io.DataOutputStream(Files.newOutputStream(java.nio.file.Path.of(args[2])))) {
                state.writeInt(codec.getVersion());
                state.write(codec.serialize(checkpoint));
            }
            Runtime.getRuntime().halt(42);
        }
    }

    private static byte[] prefix() {
        var data = new byte[(1 << 20) + 17];
        new java.util.Random(23).nextBytes(data);
        return data;
    }

    private void crashRecovery(Path target) throws Exception {
        var state = Files.createTempFile("part", ".state");
        var child = peer(CrashWriter.class, target.toString(), state.toString())
                .redirectOutput(ProcessBuilder.Redirect.INHERIT).start();
        try {
            check(child.waitFor(30, TimeUnit.SECONDS) && child.exitValue() == 42, "writer missed crash point");
            var writer = target.getFileSystem().createRecoverableWriter();
            try (var input = new java.io.DataInputStream(Files.newInputStream(state))) {
                var saved = writer.getResumeRecoverableSerializer().deserialize(input.readInt(), input.readAllBytes());
                var resumed = writer.recover(saved);
                check(resumed.getPos() == prefix().length, "lost checkpoint offset after JVM exit");
                resumed.write(37);
                resumed.closeForCommit().commitAfterRecovery();
            }
            var fs = root.getFileSystem(conf);
            try (var in = fs.open(new org.apache.hadoop.fs.Path(target.toUri()))) {
                byte[] original = prefix();
                check(java.util.Arrays.equals(in.readNBytes(original.length), original), "damaged checkpoint prefix");
                check(in.read() == 37 && in.read() == -1, "crashed writer tail survived");
            }
            System.out.println("Flink recovered a 1048593-byte prefix after abrupt writer JVM exit");
        } finally {
            if (child.isAlive()) child.destroyForcibly().waitFor();
            Files.deleteIfExists(state);
        }
    }

    @FunctionalInterface
    interface Attempt { void run() throws IOException; }

    private static void rejected(Attempt attempt) throws IOException {
        try {
            attempt.run();
            throw new AssertionError("unsafe FileSink operation accepted");
        } catch (IOException expected) {
            // Callers also inspect the surviving data or writer after the failed operation.
        }
    }

    private void checkRecovery(Path dir) throws Exception {
        var fs = root.getFileSystem(conf);
        var writer = dir.getFileSystem().createRecoverableWriter();
        var resumes = writer.getResumeRecoverableSerializer();
        var commits = writer.getCommitRecoverableSerializer();
        // The combining accent and literal percent must survive both Flink serializers byte-for-byte.
        var file = new Path(dir, "part 100% Δ e\u0301");
        var published = new org.apache.hadoop.fs.Path(file.toUri());
        try (var cancelled = writer.open(file)) { cancelled.write(7); }
        check(fs.listStatus(published.getParent()).length == 0, "cancelled part survived without a checkpoint");
        var previous = writer.open(file);
        previous.write(new byte[]{1, 2, 3});
        byte[] bytes = resumes.serialize(previous.persist());
        var saved = resumes.deserialize(resumes.getVersion(), bytes);
        rejected(() -> resumes.deserialize(resumes.getVersion() + 1, bytes));
        rejected(() -> resumes.deserialize(resumes.getVersion(), java.util.Arrays.copyOf(bytes, bytes.length - 1)));
        previous.write(99);
        previous.sync();
        check(!fs.exists(published), "uncommitted part visible");
        // Pause the old writer instead of closing it. Replaying its checkpoint
        // after takeover must never revoke the replacement writer.
        var resumed = writer.recover(saved);
        check(resumed.getPos() == 3, "uncommitted suffix survived");
        rejected(() -> writer.recover(saved));
        previous.write(42);
        rejected(previous::sync);
        rejected(previous::close);
        resumed.write(4);
        resumed.sync();
        var closed = resumed.closeForCommit().getRecoverable();
        var commit = commits.deserialize(commits.getVersion(), commits.serialize(closed));
        var publication = writer.recoverForCommit(commit);
        publication.commitAfterRecovery();
        writer.recoverForCommit(commit).commitAfterRecovery();
        try (var in = fs.open(published)) {
            check(in.readInt() == 0x01020304 && in.read() == -1, "FileSink resumed with the wrong bytes");
        }
        // Absence of both names, or another inode of equal length, cannot prove a prior commit.
        check(fs.delete(published, false), "delete published part");
        rejected(publication::commitAfterRecovery);
        try (var out = fs.create(published, false)) { out.writeInt(999); }
        rejected(publication::commitAfterRecovery);
        var conflict = writer.open(file);
        conflict.write(0);
        rejected(conflict.closeForCommit()::commit);
        try (var in = fs.open(published)) {
            check(in.readInt() == 999, "conflicting publication overwrote a different part");
        }
        // Flink may promote an open snapshot directly to a pending commit.
        var prefix = new Path(dir, "prefix");
        var out = writer.open(prefix);
        out.write(42);
        var checkpoint = out.persist();
        out.write(7);
        out.close();
        try (var abandoned = writer.recover(checkpoint)) {
            check(abandoned.getPos() == 1, "unexpected recovered prefix");
            abandoned.write(8);
        }
        writer.recoverForCommit(checkpoint).commitAfterRecovery();
        try (var in = fs.open(new org.apache.hadoop.fs.Path(prefix.toUri()))) {
            check(in.read() == 42 && in.read() == -1, "promoted checkpoint contains a tail");
        }
        System.out.println("Flink verified writer fencing, prefix recovery, replay and destination identity");
    }

    @Override void exercise() throws Exception {
        var dir = new Path(root.toString() + "/checkpoints");
        var result = new org.apache.hadoop.fs.Path(root, "complete");
        var settings = new Configuration();
        settings.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        settings.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, dir.toString());
        settings.set(CheckpointingOptions.FS_SMALL_FILE_THRESHOLD, MemorySize.ZERO);
        settings.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        settings.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 1);
        settings.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(200));
        FileSystem.initialize(settings, null);
        check("neofs".equals(dir.getFileSystem().getUri().getScheme()), "checkpoint path resolved outside NeoFS");
        checkRecovery(new Path(root.toString() + "/replay"));
        crashRecovery(new Path(root.toString() + "/crash/restarted"));
        var parts = new Path(root.toString() + "/parts");
        var sink = FileSink.forRowFormat(parts, new SimpleStringEncoder<Long>("UTF-8"))
                .withBucketAssigner(new BasePathBucketAssigner<Long>()).build();
        check(parts.getFileSystem().createRecoverableWriter().supportsResume(), "missing NeoFS recoverable writer");
        // Keep one split so restoring the operator and its FileSource must
        // agree on a single next record. Hidden markers must be skipped.
        var inputDir = new org.apache.hadoop.fs.Path(root, "events");
        var fs = inputDir.getFileSystem(conf);
        var events = new org.apache.hadoop.fs.Path(inputDir, "part-0");
        try (var out = new BufferedWriter(new OutputStreamWriter(fs.create(events, false), StandardCharsets.UTF_8))) {
            for (long i = 0; i <= END; i++) out.write(i + "\n");
        }
        try (var out = fs.create(new org.apache.hadoop.fs.Path(inputDir, "_SUCCESS"), false)) {
            out.write("not a record\n".getBytes(StandardCharsets.UTF_8));
        }
        var source = FileSource.forRecordStreamFormat(new TextLineInputFormat(), new Path(inputDir.toString())).build();
        try (var env = StreamExecutionEnvironment.createLocalEnvironment(1, settings)) {
            env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
            env.enableCheckpointing(300);
            env.fromSource(source, WatermarkStrategy.noWatermarks(), "events").uid("events")
                    .map(new Sequence(result.toString())).uid("sequence")
                    .sinkTo(sink).uid("parts");
            // Wait for checkpoint disposal as well as job completion. Otherwise
            // the harness can race a late checkpoint delete during root cleanup.
            var cluster = new MiniClusterConfiguration.Builder().setConfiguration(settings)
                    .setNumTaskManagers(1).setNumSlotsPerTaskManager(1).withRandomPorts().build();
            try (var mini = new MiniCluster(cluster)) {
                mini.start();
                var graph = env.getStreamGraph();
                graph.setJobName("neofs-checkpoint-restart");
                mini.executeJobBlocking(graph.getJobGraph());
            }
        }
        // The default row-format writer stays open across checkpoints. Restoring it
        // must discard the uncommitted suffix and finish the same part exactly once.
        var files = fs.listStatus(new org.apache.hadoop.fs.Path(parts.toUri()));
        check(files.length == 1 && files[0].getPath().getName().startsWith("part-"), "unexpected Flink part files");
        try (var rows = new BufferedReader(new InputStreamReader(fs.open(files[0].getPath()), StandardCharsets.UTF_8))) {
            for (long i = 0; i <= END; ++i) {
                check(Long.toString(i).equals(rows.readLine()), "missing or duplicate Flink value at " + i);
            }
            check(rows.readLine() == null, "unexpected trailing Flink records");
        }
        System.out.println("Flink FileSink recovered and published a single part with " + (END + 1) + " ordered rows");
        check(result.getFileSystem(conf).exists(new org.apache.hadoop.fs.Path(root, "injected")),
              "expected failure was not injected");
        try (var input = result.getFileSystem(conf).open(result)) {
            String actual = new String(input.readAllBytes(), StandardCharsets.UTF_8);
            check(actual.matches("restored:[1-9][0-9]*:8193"), "incorrect terminal record " + actual);
        }
    }
}
