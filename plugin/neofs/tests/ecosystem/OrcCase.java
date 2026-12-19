import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;

public final class OrcCase extends Harness {
    public static void main(String[] args) throws Exception {
        new OrcCase().run("orc", args);
    }

    @Override void exercise() throws Exception {
        Path path = new Path(root, "part.orc");
        var schema = TypeDescription.fromString("struct<id:bigint,value:bigint>");
        var batch = schema.createRowBatch(1024);
        var keys = (LongColumnVector) batch.cols[0];
        var values = (LongColumnVector) batch.cols[1];
        final int count = 32771;
        try (var writer = OrcFile.createWriter(path, OrcFile.writerOptions(conf).setSchema(schema)
                .blockSize(16L << 20).stripeSize(65536).rowIndexStride(1000).compress(CompressionKind.NONE))) {
            for (int i = 0; i < count; i++) {
                keys.vector[batch.size] = i;
                values.vector[batch.size++] = Long.reverse(i * 7919L);
                if (batch.size == batch.getMaxSize() || i == count - 1) {
                    writer.addRowBatch(batch);
                    batch.reset();
                }
            }
        }
        try (var file = OrcFile.createReader(path, OrcFile.readerOptions(conf)); var reader = file.rows()) {
            check(file.getNumberOfRows() == count && file.getStripes().size() > 1, "wrong stripe footer");
            int next = 0;
            while (reader.nextBatch(batch)) {
                for (int i = 0; i < batch.size; i++, next++) {
                    check(keys.vector[i] == next && values.vector[i] == Long.reverse(next * 7919L), "row " + next);
                }
            }
            check(next == count, "short scan");
            for (int offset : new int[] {count - 1, 1000, 999, 0, 28171, 4095}) {
                reader.seekToRow(offset);
                check(reader.nextBatch(batch) && keys.vector[0] == offset
                        && values.vector[0] == Long.reverse(offset * 7919L), "seek " + offset);
            }
            System.out.println("ORC stripes=" + file.getStripes().size() + " rows=" + count);
        }
    }
}
