package io.kytestore.neofs;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.Syncable;
import org.apache.hadoop.util.Progressable;

/** One ordered exclusive writer. Small writes share a JVM buffer until a barrier or close. */
final class NeoOutput extends OutputStream implements Syncable, StreamCapabilities {
    private final NativeHandle handle;
    private final byte[] buffer;
    private final Progressable progress;
    private int used;
    private IOException failed;
    private boolean closed;

    private NeoOutput(NativeHandle handle, int capacity, Progressable progress) {
        this.handle = handle;
        buffer = new byte[capacity];
        this.progress = progress;
    }

    static FSDataOutputStream wrap(long pointer, int size, FileSystem.Statistics stats, Progressable progress)
            throws IOException {
        NativeHandle handle = new NativeHandle(pointer, Native.OUTPUT);
        try {
            // The append lease includes the original EOF. A separate path lookup would race a rename.
            long position = handle.use(Native::outputPosition);
            return new FSDataOutputStream(new NeoOutput(handle, size, progress), stats, position);
        } catch (IOException | RuntimeException | Error e) {
            handle.close();
            throw e;
        }
    }

    @Override public boolean hasCapability(String capability) {
        return "hflush".equalsIgnoreCase(capability) || HSYNC.equalsIgnoreCase(capability);
    }

    private void check() throws IOException {
        if (closed) throw new IOException("Output stream closed");
        if (failed != null) throw new IOException("NeoFS writer failed previously", failed);
    }

    private void submit(byte[] data, int start, int length) throws IOException {
        try {
            handle.use(h -> { Native.write(h, data, start, length); return null; });
        } catch (IOException e) {
            failed = e;
            throw e;
        }
        if (progress != null) progress.progress();
    }

    private void drain() throws IOException {
        int n = used;
        // Retire the bytes before submitting. A lost acknowledgement must never lead to a replay on close.
        used = 0;
        if (n > 0) submit(buffer, 0, n);
    }

    @Override public synchronized void write(int value) throws IOException {
        check();
        if (used == buffer.length) drain();
        buffer[used++] = (byte) value;
    }

    @Override public synchronized void write(byte[] data, int start, int length) throws IOException {
        Objects.checkFromIndexSize(start, length, data.length);
        check();
        if (length > buffer.length - used) drain();
        while (length >= buffer.length) {
            int n = Math.min(length, 1 << 20);
            submit(data, start, n);
            start += n;
            length -= n;
        }
        System.arraycopy(data, start, buffer, used, length);
        used += length;
    }

    @FunctionalInterface
    private interface Barrier { void apply(long handle) throws IOException; }

    private synchronized void sync(Barrier op) throws IOException {
        check();
        drain();
        try {
            handle.use(h -> { op.apply(h); return null; });
        } catch (IOException e) {
            failed = e;
            throw e;
        }
    }

    @Override public void flush() throws IOException { sync(Native::flush); }
    @Override public void hflush() throws IOException { sync(Native::hflush); }
    @Override public void hsync() throws IOException { sync(Native::hsync); }

    @Override public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        try (handle) {
            if (failed != null) throw new IOException("Closing a failed NeoFS writer", failed);
            drain();
        }
    }
}
