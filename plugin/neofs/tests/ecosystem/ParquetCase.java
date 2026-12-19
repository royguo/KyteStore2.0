import java.io.EOFException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.ParquetFileRange;
import org.apache.parquet.schema.MessageTypeParser;

public final class ParquetCase extends Harness {
    public static void main(String[] args) throws Exception {
        new ParquetCase().run("parquet", args);
    }

    @Override void exercise() throws Exception {
        Path path = new Path(root, "rows.parquet");
        var schema = MessageTypeParser.parseMessageType("message rows { required int64 id; optional binary v (UTF8); }");
        var groups = new SimpleGroupFactory(schema);
        final int count = 16387;
        try (var writer = ExampleParquetWriter.builder(HadoopOutputFile.fromPath(path, conf)).withConf(conf)
                .withType(schema).withRowGroupSize(32768L).withPageSize(4096).withDictionaryEncoding(false).build()) {
            for (int i = 0; i < count; ++i) {
                var row = groups.newGroup().append("id", (long) i);
                if (i % 7 != 0) row.append("v", "record-" + i);
                writer.write(row);
            }
        }
        var input = HadoopInputFile.fromPath(path, conf);
        var options = ParquetReadOptions.builder().withUseHadoopVectoredIo(true).build();
        try (var reader = ParquetFileReader.open(input, options)) {
            var blocks = reader.getFooter().getBlocks();
            check(blocks.size() > 1 && reader.getRecordCount() == count, "incorrect footer");
            var io = new ColumnIOFactory().getColumnIO(schema);
            int end = count;
            for (int g = blocks.size() - 1; g >= 0; --g) {
                try (var pages = reader.readRowGroup(g)) {
                    int first = end - Math.toIntExact(pages.getRowCount());
                    var records = io.getRecordReader(pages, new GroupRecordConverter(schema));
                    for (int i = first; i < end; ++i) {
                        var row = records.read();
                        check(row.getLong(0, 0) == i, "out-of-order row " + i);
                        check(i % 7 == 0 ? row.getFieldRepetitionCount(1) == 0
                                          : row.getString(1, 0).equals("record-" + i), "payload " + i);
                    }
                    end = first;
                }
            }
            check(end == 0, "unread rows");
            System.out.println("Reverse Parquet row groups=" + blocks.size());
        }
        try (var stream = input.newStream()) {
            // A Parquet scan may silently fall back to sequential reads. Exercise
            // its Hadoop bridge explicitly, issuing the last range first.
            var allocator = HeapByteBufferAllocator.getInstance();
            check(stream.readVectoredAvailable(allocator), "Parquet cannot issue Hadoop vectored reads");
            var ranges = List.of(new ParquetFileRange(input.getLength() - 4, 4), new ParquetFileRange(0, 4));
            stream.seek(23);
            stream.readVectored(ranges, allocator);
            for (var range : ranges) {
                var bytes = range.getDataReadFuture().get(10, TimeUnit.SECONDS);
                check(bytes.remaining() == 4 && bytes.getInt() == 0x50415231, "bad vectored read");
                allocator.release(bytes);
            }
            check(stream.getPos() == 23, "vectored read changed stream position");
            var magic = ByteBuffer.allocateDirect(4);
            stream.seek(input.getLength() - 4);
            stream.readFully(magic);
            check(magic.getInt(0) == 0x50415231, "bad trailer");
            try {
                stream.readFully(new byte[1]);
                throw new AssertionError("readFully past EOF succeeded");
            } catch (EOFException expected) {
                stream.seek(0);
                stream.readFully(magic.clear());
                check(magic.getInt(0) == 0x50415231, "bad header after EOF");
            }
        }
    }
}
