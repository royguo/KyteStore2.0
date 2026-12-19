import java.util.HashSet;
import java.util.Map;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

public final class IcebergCase extends Harness {
    private static final TableIdentifier ID = TableIdentifier.of("analytics", "events");

    public static void main(String[] args) throws Exception {
        new IcebergCase().run("iceberg", args);
    }

    private DataFile append(Table table, int base) throws Exception {
        var path = table.location() + "/data/" + base + ".parquet";
        var writer = Parquet.writeData(table.io().newOutputFile(path)).schema(table.schema()).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).<Record>build();
        try (writer) {
            for (long key = base; key < base + 1024; key++) {
                var record = GenericRecord.create(table.schema());
                record.setField("id", key);
                writer.write(record);
            }
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file;
    }

    private void verify(Table table, long snapshot, long first, int count) throws Exception {
        var seen = new HashSet<Long>();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (Record row : rows) {
                long key = (Long) row.getField("id");
                check(key >= first && key < first + count && seen.add(key), "unexpected key " + key);
            }
        }
        check(seen.size() == count, "snapshot " + snapshot + " rows=" + seen.size());
    }

    @Override void exercise() throws Exception {
        String warehouse = new Path(root, "warehouse").toString();
        long before, after;
        try (var catalog = new HadoopCatalog(conf, warehouse)) {
            var table = catalog.createTable(ID, new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var first = append(table, 0);
            before = table.currentSnapshot().snapshotId();
            // Hold an independent stale base through publication of the second snapshot.
            var stale = ((HasTableOperations) catalog.loadTable(ID)).operations();
            var base = stale.current();
            append(table, 1024);
            after = table.currentSnapshot().snapshotId();
            try {
                stale.commit(base, base.replaceProperties(Map.of("lost", "true")));
                throw new AssertionError("stale Iceberg commit overwrote the winning commit");
            } catch (CommitFailedException expected) {
                table.refresh();
                check(table.currentSnapshot().snapshotId() == after, "lost winning snapshot");
            }
            table.newDelete().deleteFile(first).commit();
        }
        try (var catalog = new HadoopCatalog(conf, warehouse)) {
            var reopened = catalog.loadTable(ID);
            check(!reopened.properties().containsKey("lost"), "stale metadata escaped");
            verify(reopened, before, 0, 1024);
            verify(reopened, after, 0, 2048);
            verify(reopened, reopened.currentSnapshot().snapshotId(), 1024, 1024);
            System.out.println("Iceberg snapshot counts 1024 -> 2048 -> 1024, stale writer rejected");
        }
    }
}
