package io.kytestore;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/** An ordered read-only or append handle. Submitters may use it concurrently. */
public final class BlobHandle implements AutoCloseable {
    /** Absolute offset and acknowledged byte count of a successful append. */
    public record AppendResult(long offset, long length) {}
    public record ReadRange(long offset, int length) {
        public ReadRange {
            BlobClient.nonnegative(offset);
            checkSize(length);
        }
    }
    /** Only successful ranges carry bytes. EOF is a successful empty range. */
    public record ReadResult(BlobStatus status, byte[] bytes) {}
    /** Overall status is the first failing range in input order. Each range keeps its own result. */
    public record ReadBatch(BlobStatus status, List<ReadResult> ranges) {
        public ReadBatch { ranges = List.copyOf(ranges); }
    }

    private final BlobClient owner;
    private long peer;
    private CompletableFuture<Void> lastCompletion;
    // Observers receive copies. Cancelling a Java future must never skip native release or lose a close failure.
    private CompletableFuture<Void> closing;

    BlobHandle(BlobClient owner, long client, BlobId id, BlobClient.Mode mode) {
        this.owner = owner;
        peer = Native.open(client, id.high(), id.low(), mode == BlobClient.Mode.APPEND);
    }

    private long openPeer() {
        if (peer == 0 || closing != null) throw new BlobException(BlobStatus.CLOSED, 0);
        return peer;
    }
    private static void checkSize(long size) {
        BlobClient.nonnegative(size);
        if (size > (64 << 20)) throw new BlobException(BlobStatus.REQUEST_TOO_LARGE, 0);
    }
    private static int timeout(int millis) {
        if (millis < 0) throw new IllegalArgumentException("Negative timeout");
        return millis;
    }
    private static byte[] bytes(ByteBuffer data, int start, long count) {
        byte[] value = new byte[Math.toIntExact(count)];
        data.get(start, value);
        return value;
    }

    public AppendResult append(byte[] data) { return append(data, 0); }
    public AppendResult append(byte[] data, int timeoutMs) { return submitAppend(data, timeoutMs).await(); }
    public CompletableFuture<AppendResult> appendAsync(byte[] data) { return appendAsync(data, 0); }
    public CompletableFuture<AppendResult> appendAsync(byte[] data, int timeoutMs) {
        return submitAppend(data, timeoutMs).future();
    }

    private synchronized IoRequest<AppendResult> submitAppend(byte[] bytes, int timeoutMs) {
        long handle = openPeer();
        checkSize(bytes.length);
        var io = new IoRequest<AppendResult>(bytes.length, 2, (status, data, result) -> {
            status.check();
            return new AppendResult(result.getLong(0), result.getLong(Long.BYTES));
        });
        io.data.put(bytes);
        Native.append(handle, io.data, timeout(timeoutMs), io, io.result);
        lastCompletion = io.completion();
        return io;
    }

    public byte[] pread(long offset, int length) { return pread(offset, length, 0); }
    public byte[] pread(long offset, int length, int timeoutMs) { return submitRead(offset, length, timeoutMs).await(); }
    public CompletableFuture<byte[]> preadAsync(long offset, int length) { return preadAsync(offset, length, 0); }
    public CompletableFuture<byte[]> preadAsync(long offset, int length, int timeoutMs) {
        return submitRead(offset, length, timeoutMs).future();
    }

    private synchronized IoRequest<byte[]> submitRead(long offset, int length, int timeoutMs) {
        long handle = openPeer();
        BlobClient.nonnegative(offset);
        checkSize(length);
        var io = new IoRequest<byte[]>(length, 1, (status, data, result) -> {
            status.check();
            return bytes(data, 0, result.getLong(0));
        });
        Native.pread(handle, offset, io.data, timeout(timeoutMs), io, io.result);
        lastCompletion = io.completion();
        return io;
    }

    public ReadBatch multiPread(List<ReadRange> ranges) { return multiPread(ranges, 0); }
    public ReadBatch multiPread(List<ReadRange> ranges, int timeoutMs) { return submitBatch(ranges, timeoutMs).await(); }
    public CompletableFuture<ReadBatch> multiPreadAsync(List<ReadRange> ranges) { return multiPreadAsync(ranges, 0); }
    public CompletableFuture<ReadBatch> multiPreadAsync(List<ReadRange> ranges, int timeoutMs) {
        return submitBatch(ranges, timeoutMs).future();
    }

    private synchronized IoRequest<ReadBatch> submitBatch(List<ReadRange> ranges, int timeoutMs) {
        long handle = openPeer();
        int count = ranges.size();
        if (count > 128) throw new BlobException(BlobStatus.REQUEST_TOO_LARGE, 0);
        long[] offsets = new long[count];
        int[] lengths = new int[count];
        long total = 0;
        for (int i = 0; i < count; i++) {
            var range = ranges.get(i);
            offsets[i] = range.offset;
            lengths[i] = range.length;
            total += range.length;
        }
        checkSize(total);
        var io = new IoRequest<ReadBatch>((int)total, count * 3, (status, data, result) -> {
            var entries = new ArrayList<ReadResult>(count);
            int start = 0;
            for (int i = 0; i < count; i++) {
                int at = i * 3 * Long.BYTES;
                long size = result.getLong(at);
                var rangeStatus = new BlobStatus((int)result.getLong(at + Long.BYTES),
                                                 (int)result.getLong(at + 2 * Long.BYTES));
                entries.add(new ReadResult(rangeStatus, bytes(data, start, size)));
                start += lengths[i];
            }
            return new ReadBatch(status, entries);
        });
        Native.multiPread(handle, offsets, lengths, io.data, timeout(timeoutMs), io, io.result);
        lastCompletion = io.completion();
        return io;
    }

    /** Publish the writer's confirmed absolute EOF to MS after earlier I/O. Keeps the writer open. */
    public long syncBlobMeta() { return submitSyncBlobMeta().await(); }

    /** Complete with the published EOF. Check every earlier append result separately. */
    public CompletableFuture<Long> syncBlobMetaAsync() { return submitSyncBlobMeta().future(); }

    private synchronized IoRequest<Long> submitSyncBlobMeta() {
        long handle = openPeer();
        var io = new IoRequest<Long>(0, 1, (status, data, result) -> {
            status.check();
            return result.getLong(0);
        });
        Native.syncBlobMetaAsync(handle, io, io.result);
        lastCompletion = io.completion();
        return io;
    }

    /** Stop accepting I/O and drain admitted requests. Concurrent callers observe the same close attempt. */
    public synchronized CompletableFuture<Void> closeAsync() {
        if (peer == 0) return CompletableFuture.completedFuture(null);
        if (closing != null) return closing.copy();
        var io = new IoRequest<Void>(0, 0, (status, data, result) -> {
            synchronized (this) {
                closing = null;
                if (status.code() == BlobStatus.OK) release();
            }
            status.check();
            return null;
        });
        Native.closeAsync(peer, io, io.result);
        lastCompletion = io.completion();
        closing = io.future();
        return closing.copy();
    }

    /** Confirm publication and release the handle. A failed close retains the handle for retry. */
    @Override public void close() {
        CompletableFuture<Void> pending;
        synchronized (this) {
            if (peer == 0) return;
            pending = closing;
            if (pending == null) {
                Native.closeHandle(peer);
                release();
                return;
            }
        }
        // The asynchronous decoder takes the monitor to retire the handle. Never wait for it under that lock.
        try {
            pending.join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof BlobException error) throw error;
            throw failure;
        }
    }

    /** Drop the local reference without confirming publication. Use after an unrecoverable close failure. */
    public synchronized void release() {
        if (peer != 0) {
            // Native callbacks are FIFO. The last admitted request covers every outstanding borrow on this handle.
            if (lastCompletion != null) lastCompletion.join();
            Native.releaseHandle(peer);
            peer = 0;
            lastCompletion = null;
            owner.handleReleased();
        }
    }
}
