package io.kytestore.neofs;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import org.apache.hadoop.fs.FileRange;

/** Bound allocation and JNI local references independently of the number of ranges in a caller's list. */
final class VectorReads {
    static final int BYTES = 4 << 20;
    static final int ITEMS = 256;

    interface Source {
        void batch(long[] offsets, Object[] targets, int[] bounds) throws IOException;
        void readFully(long position, ByteBuffer target) throws IOException;
        void recordBatchBytes(int bytes);
    }

    private record Request(long offset, int length, CompletableFuture<ByteBuffer> result) {}

    private VectorReads() {}

    static ThreadPoolExecutor executor(int cpus) {
        int workers = Math.min(cpus, 4);
        ThreadPoolExecutor pool = new ThreadPoolExecutor(workers, workers, 30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(workers * 2), job -> {
                    Thread t = new Thread(job, "neofs-vectored-read");
                    t.setDaemon(true);
                    return t;
                });
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    static void submit(ThreadPoolExecutor pool, Source source, List<? extends FileRange> ranges,
                       IntFunction<ByteBuffer> allocate, Consumer<ByteBuffer> release) throws IOException {
        Objects.requireNonNull(allocate);
        Objects.requireNonNull(release);
        List<FileRange> ordered = new ArrayList<>(ranges);
        ordered.sort(Comparator.comparingLong(FileRange::getOffset));
        long end = 0;
        List<Request> requests = new ArrayList<>(ordered.size());
        for (FileRange range : ordered) {
            int length = range.getLength();
            long offset = range.getOffset();
            if (offset < 0) throw new EOFException("Negative range offset");
            if (length < 0 || offset > Long.MAX_VALUE - length || offset < end) {
                throw new IllegalArgumentException("Invalid or overlapping NeoFS vector ranges");
            }
            requests.add(new Request(offset, length, new CompletableFuture<>()));
            end = offset + length;
        }
        // Validate the entire request before publishing any futures. Never keep mutable FileRange objects.
        for (int i = 0; i < ordered.size(); ++i) ordered.get(i).setData(requests.get(i).result());
        for (int first = 0; first < requests.size();) {
            int last = first + 1;
            int bytes = requests.get(first).length();
            while (bytes > 0 && last < requests.size() && last - first < ITEMS) {
                int next = requests.get(last).length();
                if (next == 0 || next > BYTES - bytes) break;
                bytes += next;
                last++;
            }
            List<Request> group = requests.subList(first, last);
            Runnable task = () -> run(source, group, allocate, release);
            try {
                pool.execute(task);
            } catch (RejectedExecutionException busy) {
                // Caller backpressure when the bounded worker queue fills. Open streams retain the native client.
                task.run();
            }
            first = last;
        }
    }

    private static void run(Source source, List<Request> requests, IntFunction<ByteBuffer> allocate,
                            Consumer<ByteBuffer> release) {
        int size = requests.size();
        ByteBuffer[] buffers = null;
        try {
            buffers = new ByteBuffer[size];
            long[] offsets = new long[size];
            int[] bounds = new int[2 * size];
            Object[] targets = new Object[size];
            int total = 0;
            for (int i = 0; i < size; ++i) {
                Request request = requests.get(i);
                int length = request.length();
                ByteBuffer b = Objects.requireNonNull(allocate.apply(length));
                buffers[i] = b;
                if (b.isReadOnly() || b.capacity() < length || !(b.hasArray() || b.isDirect())) {
                    throw new IllegalArgumentException("Vector allocator returned an unusable buffer");
                }
                b.clear().limit(length);
                offsets[i] = request.offset();
                targets[i] = b.isDirect() ? b : b.array();
                bounds[2 * i] = b.isDirect() ? 0 : b.arrayOffset();
                bounds[2 * i + 1] = length;
                total += length;
            }
            if (size == 1) {
                single(source, requests.get(0), buffers[0], release);
                return;
            }
            try {
                source.batch(offsets, targets, bounds);
            } catch (EOFException partial) {
                // The native exact batch publishes nothing on EOF. Resolve valid ranges independently.
                for (int i = 0; i < size; i++) single(source, requests.get(i), buffers[i], release);
                return;
            }
            source.recordBatchBytes(total);
            for (int i = 0; i < size; ++i) finish(requests.get(i), buffers[i], null, release);
        } catch (Throwable failure) {
            for (int i = 0; i < size; i++) {
                finish(requests.get(i), buffers == null ? null : buffers[i], failure, release);
            }
        }
    }

    private static void single(Source source, Request request, ByteBuffer target, Consumer<ByteBuffer> release) {
        try {
            source.readFully(request.offset(), target);
            target.flip();
            finish(request, target, null, release);
        } catch (Throwable failure) {
            finish(request, target, failure, release);
        }
    }

    private static void finish(Request request, ByteBuffer buffer, Throwable failure, Consumer<ByteBuffer> release) {
        if (failure == null && request.result().complete(buffer)) return;
        // A failed read or cancellation leaves ownership with the allocator. Release exactly once.
        if (buffer != null) {
            try {
                release.accept(buffer);
            } catch (Throwable cleanup) {
                if (failure != null && cleanup != failure) failure.addSuppressed(cleanup);
            }
        }
        if (failure != null) request.result().completeExceptionally(failure);
    }
}
