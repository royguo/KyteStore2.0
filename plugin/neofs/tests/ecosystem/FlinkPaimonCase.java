import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.hadoop.fs.Path;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.sink.FlinkSinkBuilder;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataTypes;

/** A real Flink checkpoint and Paimon committer, with an independent JVM for recovery. */
public final class FlinkPaimonCase {
    private static final Identifier ID = Identifier.create("db", "events");
    private static final int SEED = 32;
    private static final int END = 4096;

    public static final class Sequence extends RichMapFunction<Long, RowData> implements CheckpointedFunction {
        private static final long serialVersionUID = 1L;
        private final String cut;
        private final long expected;
        private final int prefix;
        private transient ListState<Integer> saved;
        private transient int next;

        Sequence(String cut, long expected, int prefix) {
            this.cut = cut;
            this.expected = expected;
            this.prefix = prefix;
        }

        @Override public void snapshotState(FunctionSnapshotContext context) throws Exception {
            saved.update(List.of(next));
            System.out.println("Flink snapshot " + cut + " id=" + context.getCheckpointId() + " next=" + next);
        }

        @Override public void initializeState(FunctionInitializationContext context) throws Exception {
            saved = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("next", Integer.class));
            Harness.check(context.isRestored() == (expected != 0), "unexpected restart");
            next = SEED;
            if (context.isRestored()) {
                Harness.check(context.getRestoredCheckpointId().orElseThrow() == expected, "wrong checkpoint");
                next = saved.get().iterator().next();
                Harness.check(next == prefix && next > SEED && next < END, "wrong prefix");
                System.out.println("Flink restored " + cut + " checkpoint=" + expected + " next=" + next);
            }
        }

        @Override public RowData map(Long value) throws Exception {
            Harness.check(value == next, "source and checkpoint disagree at " + value + " next=" + next);
            if (expected == 0) Thread.sleep(1); // Allow a mid-stream checkpoint, never trigger a fault by time.
            return GenericRowData.of(next++, value * 7 + 1);
        }
    }

    private static void seed(org.apache.paimon.catalog.Catalog catalog) throws Exception {
        catalog.createDatabase("db", false);
        // Append-only rows make duplicate checkpoint application observable. A primary
        // key table could conceal a second application behind key-based merging.
        catalog.createTable(ID, Schema.newBuilder().column("id", DataTypes.INT())
                .column("payload", DataTypes.BIGINT()).option("bucket", "-1")
                .option("file.format", "parquet").option("write-only", "true").build(), false);
        var builder = catalog.getTable(ID).newBatchWriteBuilder();
        try (var out = builder.newWrite(); var commit = builder.newCommit()) {
            for (int i = 0; i < SEED; ++i) out.write(GenericRow.of(i, 7L * i + 1));
            commit.commit(out.prepareCommit());
        }
    }

    private static void verify(Table table, String cut, int count) throws Exception {
        var latest = table.latestSnapshot().orElseThrow();
        var commits = new HashSet<String>();
        long previous = 0;
        for (long id = 1; id <= latest.id(); id++) {
            var snapshot = table.snapshot(id);
            Harness.check(snapshot.id() == id && snapshot.totalRecordCount() >= previous
                    && snapshot.deltaRecordCount() == snapshot.totalRecordCount() - previous,
                    "broken Paimon snapshot chain " + id);
            previous = snapshot.totalRecordCount();
            Harness.check(commits.add(snapshot.commitUser() + ":" + snapshot.commitIdentifier()),
                    "duplicate Paimon checkpoint " + id);
        }
        var read = table.newReadBuilder();
        var seen = new BitSet();
        try (var rows = read.newRead().createReader(read.newScan().plan())) {
            rows.forEachRemaining(row -> {
                int id = row.getInt(0);
                Harness.check(id >= 0 && id < count && !seen.get(id) && row.getLong(1) == 7L * id + 1,
                        "duplicate or corrupt Paimon row " + id);
                seen.set(id);
            });
        }
        Harness.check(seen.cardinality() == count && latest.totalRecordCount() == count,
                "missing Paimon rows " + seen.cardinality() + " expected " + count);
        System.out.println("Paimon verified " + cut + " snapshots=" + commits.size() + " rows=" + count);
    }

    private static void write(Table table, Path directory, String cut, Snapshot interrupted) throws Exception {
        long resume = interrupted == null ? 0 : interrupted.commitIdentifier();
        int prefix = interrupted == null ? SEED : Math.toIntExact(interrupted.totalRecordCount());
        var settings = new Configuration();
        var checkpoints = new Path(directory, "checkpoints");
        settings.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        settings.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpoints.toString());
        settings.set(CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS, Duration.ofMillis(500));
        settings.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        // Fail on a single failed checkpoint, including a failed mkdir during takeover.
        settings.set(CheckpointingOptions.TOLERABLE_FAILURE_NUMBER, 0);
        FileSystem.initialize(settings, null);
        Harness.check(new org.apache.flink.core.fs.Path(checkpoints.toString()).getFileSystem()
                .createRecoverableWriter().supportsResume(), "missing NeoFS Flink adapter");
        try (var env = StreamExecutionEnvironment.createLocalEnvironment(1, settings)) {
            env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
            env.enableCheckpointing(800);
            var rows = env.fromSource(new NumberSequenceSource(SEED, END - 1), WatermarkStrategy.noWatermarks(),
                    "sequence").uid("sequence").map(new Sequence(cut, resume, prefix)).uid("verify-source")
                    .returns(InternalTypeInfo.ofFields(new IntType(), new BigIntType()));
            new FlinkSinkBuilder(table).forRowData(rows).parallelism(1).build();
            var graph = env.getStreamGraph().getJobGraph();
            if (resume != 0) {
                // Derive the checkpoint from the interrupted Paimon publication and
                // the dedicated job directory. Never restore local JVM state.
                var fs = checkpoints.getFileSystem(new org.apache.hadoop.conf.Configuration());
                var jobs = fs.listStatus(checkpoints, p -> p.getName().matches("[0-9a-f]{32}"));
                Harness.check(jobs.length == 1, "expected a single job before restart");
                var checkpoint = new Path(jobs[0].getPath(), "chk-" + resume);
                Harness.check(fs.getFileStatus(new Path(checkpoint, "_metadata")).getLen() > 0,
                        "missing completed checkpoint " + checkpoint);
                graph.setSavepointRestoreSettings(SavepointRestoreSettings.forPath(checkpoint.toString()));
            }
            var cluster = new MiniClusterConfiguration.Builder().setConfiguration(settings)
                    .setNumTaskManagers(1).setNumSlotsPerTaskManager(1).withRandomPorts().build();
            try (var mini = new MiniCluster(cluster)) {
                mini.start();
                mini.executeJobBlocking(graph);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var conf = new org.apache.hadoop.conf.Configuration();
        var root = CommitProbe.root("flink-paimon", args, conf);
        String mode = args[1];
        for (String cut : mode.equals("verify") ? CommitProbe.CUTS : List.of(args[2])) {
            var dir = new Path(root, cut);
            var context = CatalogContext.create(Options.fromMap(Map.of("warehouse", new Path(dir, "warehouse")
                    .toString())), conf);
            try (var catalog = CatalogFactory.createCatalog(context)) {
                if (mode.equals("start")) seed(catalog);
                var table = catalog.getTable(ID);
                switch (mode) {
                    case "start" -> {
                        CommitProbe.arm(cut, ".*/snapshot/snapshot-[0-9]+");
                        write(table, dir, cut, null);
                        Harness.check(cut.equals("live") || cut.equals("lost"), "missed Paimon publication");
                    }
                    case "recover" -> {
                        var path = CommitProbe.publication(cut, conf, cut.equals("after"));
                        Snapshot snapshot;
                        try (var in = path.getFileSystem(conf).open(path)) {
                            snapshot = Snapshot.fromJson(new String(in.readAllBytes(), StandardCharsets.UTF_8));
                        }
                        long id = snapshot.commitIdentifier();
                        int prefix = Math.toIntExact(snapshot.totalRecordCount());
                        Harness.check(id > 0 && id != Long.MAX_VALUE && prefix > SEED && prefix < END,
                                "expected in-stream snapshot " + id);
                        verify(table, cut, cut.equals("before") ? SEED : prefix);
                        write(table, dir, cut, snapshot);
                        var recovered = table.snapshot(snapshot.id());
                        Harness.check(recovered.commitIdentifier() == id
                                && recovered.commitUser().equals(snapshot.commitUser())
                                && recovered.totalRecordCount() == prefix, "different commit after restore");
                    }
                    case "verify" -> {
                        if (!cut.equals("before")) CommitProbe.publication(cut, conf, true);
                        var first = table.snapshot(2);
                        Harness.check(first.commitIdentifier() > 0 && first.commitIdentifier() != Long.MAX_VALUE
                                && first.totalRecordCount() > SEED && first.totalRecordCount() < END,
                                "missing mid-stream checkpoint");
                    }
                    default -> throw new IllegalArgumentException(mode);
                }
                verify(table, cut, END);
            }
        }
        if (mode.equals("verify")) System.out.println("PASS flink-paimon");
    }
}
