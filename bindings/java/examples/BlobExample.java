import io.kytestore.BlobClient;
import io.kytestore.BlobHandle;
import io.kytestore.BlobId;
import io.kytestore.BlobName;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class BlobExample {
    public static void main(String[] args) {
        if (args.length != 2) throw new IllegalArgumentException("Expected Coordinator endpoints and a new Blob name");
        byte[] message = "hello from Java".getBytes(StandardCharsets.UTF_8);
        try (var client = BlobClient.connect(args[0])) {
            BlobId id = client.create(BlobName.of(args[1]), BlobClient.CreateOptions.replicated(1L << 20, 1));
            try (BlobHandle writer = client.open(id, BlobClient.Mode.APPEND)) {
                BlobHandle.AppendResult receipt = writer.appendAsync(message).join();
                if (receipt.offset() != 0 || receipt.length() != message.length || writer.syncBlobMetaAsync().join() != message.length) {
                    throw new AssertionError("Unexpected append receipt or published EOF");
                }
                writer.closeAsync().join();
            }
            try (BlobHandle reader = client.open(id, BlobClient.Mode.READ_ONLY)) {
                byte[] result = reader.pread(0, message.length);
                if (!Arrays.equals(message, result)) throw new AssertionError("Blob bytes differ");
                System.out.println(new String(result, StandardCharsets.UTF_8));
            }
        }
    }
}
