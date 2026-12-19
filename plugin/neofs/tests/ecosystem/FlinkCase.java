import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;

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
        // This optional FileSink capability has a separate scheme allowlist in
        // upstream Flink. A missing recoverable writer does not disable checkpoints.
        try {
            dir.getFileSystem().createRecoverableWriter();
            System.out.println("Flink exposed a recoverable writer for neofs");
        } catch (UnsupportedOperationException error) {
            if (!error.getMessage().contains("only supported for HDFS")) throw error;
            System.out.println("LIMITATION Flink FileSink: " + error.getMessage());
        }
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
                    .sinkTo(new DiscardingSink<>());
            env.execute("neofs-checkpoint-restart");
        }
        check(result.getFileSystem(conf).exists(new org.apache.hadoop.fs.Path(root, "injected")),
              "expected failure was not injected");
        try (var input = result.getFileSystem(conf).open(result)) {
            String actual = new String(input.readAllBytes(), StandardCharsets.UTF_8);
            check(actual.matches("restored:[1-9][0-9]*:8193"), "incorrect terminal record " + actual);
        }
    }
}
