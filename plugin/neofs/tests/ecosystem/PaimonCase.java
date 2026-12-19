import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.fs.Path;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.types.DataTypes;

public final class PaimonCase extends Harness {
    private static final Identifier ID = Identifier.create("db", "events");
    private static final String USER = "neofs-test-writer";

    public static void main(String[] args) throws Exception {
        new PaimonCase().run("paimon", args);
    }

    private void verify(Table table, boolean updated) throws Exception {
        var scan = table.newReadBuilder();
        var plan = scan.newScan().plan();
        var actual = new HashMap<Integer, Long>();
        try (var rows = scan.newRead().createReader(plan)) {
            rows.forEachRemaining(row -> {
                int id = row.getInt(0);
                check(actual.put(id, row.getLong(1)) == null, "duplicate Paimon key " + id);
            });
        }
        check(actual.size() == 1024, "Paimon row count " + actual.size());
        for (int i = 0; i < 1024; i++) {
            long expected = updated && i % 2 == 0 ? -i - 1L : i;
            check(actual.get(i) == expected, "wrong value for " + i);
        }
    }

    @Override void exercise() throws Exception {
        var warehouse = new Path(root, "warehouse").toString();
        var context = CatalogContext.create(Options.fromMap(Map.of("warehouse", warehouse)), conf);
        List<CommitMessage> saved;
        long committed;
        try (var catalog = CatalogFactory.createCatalog(context)) {
            catalog.createDatabase("db", false);
            catalog.createTable(ID, Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("value", DataTypes.BIGINT()).primaryKey("id").option("bucket", "1")
                    .option("file.format", "parquet").option("num-sorted-run.compaction-trigger", "8").build(), false);
            var table = catalog.getTable(ID);
            var builder = table.newStreamWriteBuilder().withCommitUser(USER);
            try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
                for (int i = 0; i < 1024; i++) writer.write(GenericRow.of(i, (long) i));
                commit.commit(1, writer.prepareCommit(true, 1));
                for (int i = 0; i < 1024; i += 2) writer.write(GenericRow.of(i, -i - 1L));
                saved = writer.prepareCommit(true, 2);
                verify(table, false);
                commit.commit(2, saved);
                committed = table.latestSnapshot().orElseThrow().id();
            }
        }
        try (var catalog = CatalogFactory.createCatalog(context)) {
            var table = catalog.getTable(ID);
            verify(table, true);
            var builder = table.newStreamWriteBuilder().withCommitUser(USER);
            try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
                check(commit.filterAndCommit(Map.of(2L, saved)) == 0, "duplicate checkpoint committed");
                check(table.latestSnapshot().orElseThrow().id() == committed, "extra snapshot");
                writer.compact(BinaryRow.EMPTY_ROW, 0, true);
                commit.commit(3, writer.prepareCommit(true, 3));
            }
            var compacted = table.latestSnapshot().orElseThrow();
            check(compacted.id() > committed && compacted.commitKind() == Snapshot.CommitKind.COMPACT,
                  "compaction did not publish a snapshot");
            verify(table, true);
            System.out.println("Paimon checkpoint replay suppressed, compaction snapshot=" + compacted.id());
        }
    }
}
