package io.kytestore.neofs;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.hadoop.fs.FileAlreadyExistsException;

/** Private JNI boundary. Paths are standard UTF-8, never JNI modified UTF-8. */
final class Native {
    static final int CLIENT = 1;
    static final int INPUT = 2;
    static final int OUTPUT = 3;
    static final int ITERATOR = 4;

    static {
        System.loadLibrary("neofs_java");
    }

    private Native() {}

    record Entry(byte[] path, long length, boolean directory, int copies, long blockSize, long mtime, long atime) {}

    // Called by JNI before any cleanup call can replace the thread-local native error.
    private static void fail(String status, String cause, byte[] error) throws IOException {
        String message = new String(error, StandardCharsets.UTF_8);
        NeoIOException nativeError = new NeoIOException(status, cause, message);
        IOException converted = switch (status) {
            case "not_found" -> new FileNotFoundException(message);
            case "already_exists" -> new FileAlreadyExistsException(message);
            case "read_past_end" -> new EOFException(message);
            case "unsupported" -> throw new UnsupportedOperationException(message, nativeError);
            default -> throw nativeError;
        };
        converted.initCause(nativeError);
        throw converted;
    }

    static native long connectWithStreams(byte[] seeds, int namespace, int cpus, long memory, int address, int port,
            int peerWorkers, int perPeer, int maxOutbound, int maxInbound, int ioThreads,
            int maxInflight, int perDisk, int readAhead, int writeBuffer, long readBudget, long writeBudget)
            throws IOException;
    static native byte[] uri(long client) throws IOException;
    static native long[] defaults(long client) throws IOException;
    static native void release(long handle, int type) throws IOException;
    static native Entry stat(long client, byte[] path) throws IOException;
    static native long[] identity(long client, byte[] path) throws IOException;
    static native byte[] resolve(long client, byte[] path) throws IOException;
    static native boolean capability(long client, byte[] path, byte[] name) throws IOException;
    static native Entry[] statPaths(long client, byte[][] paths) throws IOException;
    static native boolean hasType(long client, byte[] path, boolean directory) throws IOException;
    static native boolean exists(long client, byte[] path) throws IOException;
    static native void mkdirs(long client, byte[] path) throws IOException;
    static native void mkdirsWithStripes(long client, byte[] path, int stripes) throws IOException;
    static native boolean delete(long client, byte[] path, boolean recursive) throws IOException;
    static native boolean rename(long client, byte[] source, byte[] destination) throws IOException;
    static native void renameExact(long client, byte[] source, byte[] destination, boolean replace) throws IOException;
    static native void setTimes(long client, byte[] path, long modified, long accessed) throws IOException;
    static native byte[] configJson(long client) throws IOException;
    static native byte[] metrics(long client) throws IOException;
    static native long[] space(long client, int maxAgeMs) throws IOException;
    static native long[] fsStatus(long client) throws IOException;
    static native long[] summary(long client, byte[] path) throws IOException;
    static native long[] blocks(long length, long blockSize, long start, long size) throws IOException;
    static native long list(long client, byte[] path, boolean files, boolean recursive) throws IOException;
    static native Entry[] next(long iterator) throws IOException;
    static native boolean createNewFile(long client, byte[] path) throws IOException;
    static native void truncate(long client, byte[] path, long length) throws IOException;
    static native boolean closed(long client, byte[] path) throws IOException;
    static native boolean recover(long client, byte[] path) throws IOException;
    static native byte[] exclusiveLease(long client, byte[] path) throws IOException;
    static native void recoverObserved(long client, byte[] path, byte[] lease) throws IOException;
    static native long openWithHint(long client, byte[] path, int hint) throws IOException;
    static native long create(long client, byte[] path, boolean overwrite, boolean recursive) throws IOException;
    static native long append(long client, byte[] path) throws IOException;
    static native void writeBuffered(long out, byte[] data, int start, int length) throws IOException;
    static native long outputPosition(long out) throws IOException;
    static native void flush(long out) throws IOException;
    static native void hflush(long out) throws IOException;
    static native void hsync(long out) throws IOException;
    static native void seek(long in, long position) throws IOException;
    static native long skip(long in, long count) throws IOException;
    static native long position(long in) throws IOException;
    static native long available(long in) throws IOException;
    static native long visibleLength(long in) throws IOException;
    // A position of -1 selects the sequential cursor. Targets are byte[] or direct ByteBuffer.
    static native int read(long in, long position, Object target, int start, int length, boolean exact)
            throws IOException;
    static native void readBatch(long in, long[] offsets, Object[] targets, int[] bounds) throws IOException;
}
