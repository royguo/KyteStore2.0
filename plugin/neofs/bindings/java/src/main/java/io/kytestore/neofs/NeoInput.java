package io.kytestore.neofs;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import org.apache.hadoop.fs.ByteBufferPositionedReadable;
import org.apache.hadoop.fs.ByteBufferReadable;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.StreamCapabilities;

/** Sequential methods own the cursor and read-ahead window. Positioned IO never acquires their monitor. */
final class NeoInput extends FSInputStream
        implements ByteBufferReadable, ByteBufferPositionedReadable, StreamCapabilities, VectorReads.Source {
    private static final int WINDOW = 1 << 20;
    private final NativeHandle handle;
    private final FileSystem.Statistics stats;
    private final ThreadPoolExecutor reads;
    private final int capacity;
    private byte[] buffer;
    private int next;
    private int end;
    private volatile boolean closed;

    NeoInput(long pointer, int capacity, FileSystem.Statistics stats, ThreadPoolExecutor reads) {
        handle = new NativeHandle(pointer, Native.INPUT);
        this.capacity = capacity;
        this.stats = stats;
        this.reads = reads;
    }

    @Override public boolean hasCapability(String name) {
        return READBYTEBUFFER.equalsIgnoreCase(name) || PREADBYTEBUFFER.equalsIgnoreCase(name)
                || VECTOREDIO.equalsIgnoreCase(name);
    }

    private void check() throws IOException {
        if (closed) throw new IOException("Input stream closed");
    }

    long visibleLength() throws IOException { return handle.use(Native::visibleLength); }

    @Override public synchronized long getPos() throws IOException {
        return handle.use(Native::position) - (end - next);
    }

    @Override public synchronized int available() throws IOException {
        long remaining = handle.use(Native::available);
        return (int) Math.min(Integer.MAX_VALUE, Math.min(Integer.MAX_VALUE, remaining) + end - next);
    }

    @Override public synchronized void seek(long position) throws IOException {
        if (position < 0) throw new EOFException("Negative seek position");
        handle.use(h -> { Native.seek(h, position); return null; });
        next = end = 0;
    }

    @Override public boolean seekToNewSource(long position) throws IOException {
        check();
        return false;
    }

    @Override public synchronized long skip(long count) throws IOException {
        check();
        if (count <= 0) return 0;
        int cached = (int) Math.min(count, end - next);
        long skipped = count == cached ? 0 : handle.use(h -> Native.skip(h, count - cached));
        next += cached;
        return skipped + cached;
    }

    private int counted(int n) {
        if (n > 0) stats.incrementBytesRead(n);
        return n;
    }

    private boolean fill() throws IOException {
        if (next < end) return true;
        if (buffer == null) buffer = new byte[capacity];
        int n = handle.use(h -> Native.read(h, -1, buffer, 0, buffer.length, false));
        next = 0;
        end = Math.max(0, n);
        return n > 0;
    }

    @Override public synchronized int read() throws IOException {
        check();
        if (!fill()) return -1;
        counted(1);
        return Byte.toUnsignedInt(buffer[next++]);
    }

    @Override public synchronized int read(byte[] data, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, data.length);
        check();
        if (length == 0) return 0;
        if (next == end && length >= capacity) {
            return counted(handle.use(h -> Native.read(h, -1, data, offset, Math.min(length, WINDOW), false)));
        }
        if (!fill()) return -1;
        int n = Math.min(length, end - next);
        System.arraycopy(buffer, next, data, offset, n);
        next += n;
        return counted(n);
    }

    @Override public synchronized int read(ByteBuffer target) throws IOException {
        check();
        writable(target);
        if (!target.hasRemaining()) return 0;
        if (next < end) {
            int n = Math.min(target.remaining(), end - next);
            target.put(buffer, next, n);
            next += n;
            return counted(n);
        }
        return transfer(-1, target, false);
    }

    private static void writable(ByteBuffer target) {
        if (target.isReadOnly()) throw new ReadOnlyBufferException();
        if (!target.isDirect() && !target.hasArray()) throw new IllegalArgumentException("Unsupported buffer");
    }

    private int transfer(long position, ByteBuffer target, boolean exact) throws IOException {
        writable(target);
        int begin = target.position();
        Object data = target.isDirect() ? target : target.array();
        int start = target.isDirect() ? begin : target.arrayOffset() + begin;
        int n = transfer(position, data, start, target.remaining(), exact);
        if (n > 0) target.position(begin + n);
        return n;
    }

    private int transfer(long position, Object data, int start, int length, boolean exact) throws IOException {
        check();
        if (position > Long.MAX_VALUE - length) throw new EOFException("Read range overflow");
        int done = 0;
        while (done < length) {
            int n = Math.min(WINDOW, length - done);
            long offset = position + done;
            int dst = start + done;
            int read = handle.use(h -> Native.read(h, offset, data, dst, n, exact));
            if (!exact) return counted(read);
            done += read;
        }
        return counted(done);
    }

    private static long offset(long position) throws EOFException {
        if (position < 0) throw new EOFException("Negative read position");
        return position;
    }

    @Override public int read(long position, byte[] data, int start, int length) throws IOException {
        Objects.checkFromIndexSize(start, length, data.length);
        return transfer(offset(position), data, start, length, false);
    }

    @Override public void readFully(long position, byte[] data, int start, int length) throws IOException {
        Objects.checkFromIndexSize(start, length, data.length);
        transfer(offset(position), data, start, length, true);
    }

    @Override public int read(long position, ByteBuffer target) throws IOException {
        return transfer(offset(position), target, false);
    }

    @Override public void readFully(long position, ByteBuffer target) throws IOException {
        transfer(offset(position), target, true);
    }

    @Override public int minSeekForVectorReads() { return 0; }
    @Override public int maxReadSizeForVectorReads() { return VectorReads.BYTES; }

    @Override public void readVectored(List<? extends FileRange> ranges, IntFunction<ByteBuffer> allocate)
            throws IOException {
        readVectored(ranges, allocate, ignored -> {});
    }

    // The release overload was added after Hadoop 3.3.6. Keep the same class usable with both interfaces.
    public void readVectored(List<? extends FileRange> ranges, IntFunction<ByteBuffer> allocate,
                             Consumer<ByteBuffer> release) throws IOException {
        check();
        VectorReads.submit(reads, this, ranges, allocate, release);
    }

    @Override public void batch(long[] offsets, Object[] targets, int[] bounds) throws IOException {
        handle.use(h -> { Native.readBatch(h, offsets, targets, bounds); return null; });
    }

    @Override public void recordBatchBytes(int bytes) { counted(bytes); }

    @Override public synchronized void close() throws IOException {
        closed = true;
        buffer = null;
        handle.close();
    }
}
