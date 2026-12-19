package io.kytestore;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.concurrent.CompletableFuture;

/** The native request holds a global reference to this object until all borrowed storage has been returned. */
final class IoRequest<T> {
    static {
        Thread dispatcher = new Thread(() -> {
            for (;;) Native.deliverNext();
        }, "kytestore-blob-completions");
        dispatcher.setDaemon(true);
        dispatcher.start();
    }

    // Peer replies have a variable length. The Java dispatcher copies the actual
    // number of bytes once and releases the original TCP receive buffer.
    static final class Peer {
        private final CompletableFuture<Void> ready = new CompletableFuture<>();
        private int code;
        private int cause;
        private byte[] reply;

        private void completed(int code, int cause, byte[] bytes) {
            this.code = code;
            this.cause = cause;
            reply = bytes;
            ready.complete(null);
        }
    }

    static CompletableFuture<byte[]> peer(long handle, long destination, byte[] data) {
        var rpc = new Peer();
        Native.peerCallAsync(handle, destination, data, rpc);
        return rpc.ready.thenApplyAsync(done -> {
            new BlobStatus(rpc.code, rpc.cause).check();
            return rpc.reply;
        });
    }

    interface Decoder<T> { T decode(BlobStatus status, ByteBuffer data, ByteBuffer result); }

    final ByteBuffer data;
    final ByteBuffer result;
    private final CompletableFuture<Void> completion = new CompletableFuture<>();
    private final Decoder<T> decoder;
    private int code;
    private int cause;

    IoRequest(int size, int resultWords, Decoder<T> decoder) {
        data = ByteBuffer.allocateDirect(size);
        result = ByteBuffer.allocateDirect(resultWords * Long.BYTES).order(ByteOrder.nativeOrder());
        this.decoder = decoder;
    }

    // Publish both status words before waking callers. The dispatcher never allocates the decoded I/O result.
    private void completed(int code, int cause) {
        this.code = code;
        this.cause = cause;
        completion.complete(null);
    }

    CompletableFuture<Void> completion() { return completion; }
    private T decode() { return decoder.decode(new BlobStatus(code, cause), data, result); }
    T await() {
        completion.join();
        return decode();
    }
    CompletableFuture<T> futureAfter(CompletableFuture<Void> predecessor) {
        if (predecessor.isDone()) return future();
        return completion.thenCombineAsync(predecessor, (done, previous) -> decode());
    }
    CompletableFuture<T> future() {
        return completion.thenApplyAsync(done -> decode());
    }
}
