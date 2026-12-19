package io.kytestore;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;

/** A handle shared by concurrent submitters. Read completion order is selected at open. */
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
    private final Set<CompletableFuture<Void>> borrowed = ConcurrentHashMap.newKeySet();
    // Null permits completion as soon as the result is ready. Accessed under the submission monitor.
    private CompletableFuture<Void> order;
    // Observers receive copies. Cancelling a Java future must never skip native release or lose a close failure.
    private CompletableFuture<Void> closing;

    BlobHandle(BlobClient owner, long client, BlobId id, BlobClient.Mode mode) {
        this.owner = owner;
        if (mode != BlobClient.Mode.READ_ONLY) order = CompletableFuture.completedFuture(null);
        peer = Native.openMode(client, id.high(), id.low(), mode.nativeMode);
    }

    // Track native borrows independently of the Java observer. A later read can finish first,
    // and cancellation of a user future never releases a direct buffer. The dispatcher removes
    // completed borrows without taking the handle monitor held by release().
    private void track(IoRequest<?> io) {
        var done = io.completion();
        borrowed.add(done);
        done.thenRun(() -> borrowed.remove(done));
    }

    // Sequence result publication on the Java decoder pool too. A cancelled observer can
    // complete before its predecessor. Keep the predecessor in the chain even in that case.
    private <T> CompletableFuture<T> asyncResult(IoRequest<T> io) {
        if (order == null) return io.future();
        var result = io.futureAfter(order);
        var done = result.handle((value, error) -> (Void)null);
        order = order.isDone() ? done : CompletableFuture.allOf(order, done);
        return result;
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
    public synchronized CompletableFuture<AppendResult> appendAsync(byte[] data, int timeoutMs) {
        return asyncResult(submitAppend(data, timeoutMs));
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
        track(io);
        return io;
    }

    public byte[] pread(long offset, int length) { return pread(offset, length, 0); }
    public byte[] pread(long offset, int length, int timeoutMs) { return submitRead(offset, length, timeoutMs).await(); }
    public CompletableFuture<byte[]> preadAsync(long offset, int length) { return preadAsync(offset, length, 0); }
    public synchronized CompletableFuture<byte[]> preadAsync(long offset, int length, int timeoutMs) {
        return asyncResult(submitRead(offset, length, timeoutMs));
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
        track(io);
        return io;
    }

    public ReadBatch multiPread(List<ReadRange> ranges) { return multiPread(ranges, 0); }
    public ReadBatch multiPread(List<ReadRange> ranges, int timeoutMs) { return submitBatch(ranges, timeoutMs).await(); }
    public CompletableFuture<ReadBatch> multiPreadAsync(List<ReadRange> ranges) { return multiPreadAsync(ranges, 0); }
    public synchronized CompletableFuture<ReadBatch> multiPreadAsync(List<ReadRange> ranges, int timeoutMs) {
        return asyncResult(submitBatch(ranges, timeoutMs));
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
        track(io);
        return io;
    }

    /** Publish the writer's confirmed absolute EOF to MS after earlier I/O. Keeps the writer open. */
    public long syncBlobMeta() { return submitSyncBlobMeta().await(); }

    /** Complete with the published EOF. Check every earlier append result separately. */
    public synchronized CompletableFuture<Long> syncBlobMetaAsync() { return asyncResult(submitSyncBlobMeta()); }

    private synchronized IoRequest<Long> submitSyncBlobMeta() {
        long handle = openPeer();
        var io = new IoRequest<Long>(0, 1, (status, data, result) -> {
            status.check();
            return result.getLong(0);
        });
        Native.syncBlobMetaAsync(handle, io, io.result);
        track(io);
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
        track(io);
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
            // No new submissions can enter while we hold the monitor.
            for (var done : borrowed) done.join();
            Native.releaseHandle(peer);
            peer = 0;
            owner.handleReleased();
        }
    }
}
