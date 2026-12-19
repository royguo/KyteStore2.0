package io.kytestore.neofs;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.fs.FileRange;

/** Verify RPC grouping and ownership without a server or a clock-dependent throughput assertion. */
final class VectorContract implements VectorReads.Source {
    private final AtomicInteger batches = new AtomicInteger();
    private final AtomicInteger bytes = new AtomicInteger();
    private volatile IOException failure;

    @Override public void batch(long[] offsets, Object[] targets, int[] bounds) throws IOException {
        batches.incrementAndGet();
        if (failure != null) throw failure;
        for (int i = 0; i < offsets.length; i++) {
            int base = bounds[2 * i];
            ByteBuffer target = targets[i] instanceof ByteBuffer b ? b : ByteBuffer.wrap((byte[]) targets[i]);
            target.put(base, (byte) offsets[i]);
        }
    }

    @Override public void readFully(long position, ByteBuffer buffer) throws IOException {
        if (position == 77) throw new EOFException("past EOF");
        if (buffer.hasRemaining()) buffer.put((byte) position);
        buffer.position(buffer.limit());
    }

    @Override public void recordBatchBytes(int count) { bytes.addAndGet(count); }

    private static List<FileRange> ranges(int count, int length) {
        List<FileRange> inputs = new ArrayList<>();
        for (int i = count; i > 0; i--) inputs.add(FileRange.createFileRange((long) i * (length + 1), length));
        return inputs;
    }

    private void windows(ThreadPoolExecutor pool) throws Exception {
        for (List<FileRange> input : List.of(ranges(512, 32), ranges(4, VectorReads.BYTES / 2))) {
            int previous = batches.get();
            int length = input.get(0).getLength();
            VectorReads.submit(pool, this, input, len -> ByteBuffer.allocate(len + 8).position(8).slice(),
                    b -> { throw new AssertionError(); });
            for (FileRange r : input) {
                ByteBuffer result = r.getData().get(10, TimeUnit.SECONDS);
                assert result.position() == 0 && result.limit() == length && result.get(0) == (byte) r.getOffset();
            }
            assert batches.get() - previous == 2;
        }
        assert bytes.get() == 512 * 32 + VectorReads.BYTES * 2;
        for (long stride : new long[]{4096, 65536}) {
            var sparse = new ArrayList<FileRange>();
            for (int i = 0; i < 256; ++i) sparse.add(FileRange.createFileRange(i * stride, 4096));
            int previous = batches.get();
            VectorReads.submit(pool, this, sparse, ByteBuffer::allocate, b -> { throw new AssertionError(); });
            for (var r : sparse) assert r.getData().get(5, TimeUnit.SECONDS).remaining() == 4096;
            assert batches.get() - previous == 1; // Native SDK selects RPC widths for dense and sparse ranges.
        }
        FileRange range = FileRange.createFileRange(0, 8);
        Contract.expect(IllegalArgumentException.class, () -> VectorReads.submit(pool, this,
                List.of(range, FileRange.createFileRange(2, 6)), ByteBuffer::allocate, b -> {}));
        assert range.getData() == null;
        Contract.expect(IllegalArgumentException.class, () -> VectorReads.submit(pool, this,
                List.of(FileRange.createFileRange(Long.MAX_VALUE, 5)), ByteBuffer::allocate, b -> {}));
    }

    private void failures(ThreadPoolExecutor pool) throws Exception {
        AtomicInteger returned = new AtomicInteger();
        List<FileRange> input = ranges(3, 25);
        failure = new IOException("storage failure");
        VectorReads.submit(pool, this, input, ByteBuffer::allocateDirect, b -> returned.incrementAndGet());
        for (FileRange r : input) {
            assert Contract.expect(ExecutionException.class, () -> r.getData().get(5, TimeUnit.SECONDS))
                    .getCause() == failure;
        }
        assert returned.get() == 3;
        failure = new EOFException();
        FileRange good = FileRange.createFileRange(1, 1);
        FileRange bad = FileRange.createFileRange(77, 1);
        VectorReads.submit(pool, this, List.of(good, bad), ByteBuffer::allocate, b -> returned.incrementAndGet());
        assert good.getData().get(5, TimeUnit.SECONDS).get() == 1;
        assert Contract.expect(ExecutionException.class, () -> bad.getData().get(5, TimeUnit.SECONDS))
                .getCause() instanceof EOFException;
        assert returned.get() == 4;
        failure = null;
        AtomicInteger allocated = new AtomicInteger();
        VectorReads.submit(pool, this, input, len -> {
            if (allocated.incrementAndGet() == 2) throw new IllegalStateException("allocator failure");
            return ByteBuffer.allocate(len);
        }, b -> returned.incrementAndGet());
        for (FileRange r : input) {
            assert Contract.expect(ExecutionException.class, () -> r.getData().get(5, TimeUnit.SECONDS))
                    .getCause() instanceof IllegalStateException;
        }
        assert returned.get() == 5;
    }

    private void cancelled(ThreadPoolExecutor pool) throws Exception {
        CountDownLatch wait = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);
        List<FileRange> input = ranges(2, 30);
        VectorReads.submit(pool, this, input, size -> {
            try {
                if (!wait.await(5, TimeUnit.SECONDS)) throw new AssertionError("blocked allocator");
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
            return ByteBuffer.allocateDirect(size);
        }, b -> returned.countDown());
        assert input.get(0).getData().cancel(false);
        wait.countDown();
        assert input.get(1).getData().get(5, TimeUnit.SECONDS).remaining() == 30;
        assert returned.await(5, TimeUnit.SECONDS);
    }

    static void run() throws Exception {
        VectorContract test = new VectorContract();
        ThreadPoolExecutor pool = VectorReads.executor(2);
        try {
            test.windows(pool);
            test.failures(pool);
            test.cancelled(pool);
        } finally {
            pool.shutdown();
            assert pool.awaitTermination(10, TimeUnit.SECONDS);
        }
    }
}
