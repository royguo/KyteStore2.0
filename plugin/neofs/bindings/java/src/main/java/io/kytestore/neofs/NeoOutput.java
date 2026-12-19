package io.kytestore.neofs;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.Syncable;
import org.apache.hadoop.util.Progressable;

/** One ordered exclusive writer. The native SDK buffers small writes until a barrier or close. */
final class NeoOutput extends OutputStream implements Syncable, StreamCapabilities {
    private final NativeHandle handle;
    private final byte[] one = new byte[1];
    private final Progressable progress;
    private boolean closed;

    private NeoOutput(NativeHandle handle, Progressable progress) {
        this.handle = handle;
        this.progress = progress;
    }

    static FSDataOutputStream wrap(long pointer, FileSystem.Statistics stats,
                                   Progressable progress) throws IOException {
        NativeHandle handle = new NativeHandle(pointer, Native.OUTPUT);
        try {
            // The append lease includes the original EOF. A separate path lookup would race a rename.
            long position = handle.use(Native::outputPosition);
            return new FSDataOutputStream(new NeoOutput(handle, progress), stats, position);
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
    }

    private void submit(byte[] data, int start, int length) throws IOException {
        handle.use(h -> { Native.writeBuffered(h, data, start, length); return null; });
        if (progress != null) progress.progress();
    }

    @Override public synchronized void write(int value) throws IOException {
        check();
        one[0] = (byte) value;
        submit(one, 0, 1);
    }

    @Override public synchronized void write(byte[] data, int start, int length) throws IOException {
        Objects.checkFromIndexSize(start, length, data.length);
        check();
        if (length > 0) submit(data, start, length);
    }

    @FunctionalInterface
    private interface Barrier { void apply(long handle) throws IOException; }

    private synchronized void sync(Barrier op) throws IOException {
        check();
        handle.use(h -> { op.apply(h); return null; });
    }

    @Override public void flush() throws IOException { sync(Native::flush); }
    @Override public void hflush() throws IOException { sync(Native::hflush); }
    @Override public void hsync() throws IOException { sync(Native::hsync); }

    @Override public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        handle.close();
    }
}
