package io.kytestore.neofs;

import java.io.Closeable;
import java.io.IOException;
import java.util.NoSuchElementException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.PathFilter;
import org.apache.hadoop.fs.RemoteIterator;

/** Keep one page across JNI and one item of lookahead. Abandoned cursors are reclaimed by NativeHandle. */
final class NeoListing<T extends FileStatus> implements RemoteIterator<T>, Closeable {
    interface MapStatus<T> {
        T map(FileStatus row) throws IOException;
    }

    private final NativeHandle cursor;
    private final NeoFileSystem fs;
    private final PathFilter filter;
    private final MapStatus<T> mapper;
    private Native.Entry[] page;
    private int index;
    private T next;
    private boolean done;

    NeoListing(long pointer, NeoFileSystem fs, PathFilter filter, MapStatus<T> mapper) {
        cursor = new NativeHandle(pointer, Native.ITERATOR);
        this.fs = fs;
        this.filter = filter;
        this.mapper = mapper;
    }

    @Override public boolean hasNext() throws IOException {
        if (done) return false;
        try {
            while (next == null) {
                if (page == null || index == page.length) {
                    page = cursor.use(Native::next);
                    index = 0;
                }
                Native.Entry row = page[index++];
                if (row == null) {
                    close();
                    return false;
                }
                FileStatus file = fs.status(row);
                if (filter.accept(file.getPath())) next = mapper.map(file);
            }
            return true;
        } catch (IOException | RuntimeException e) {
            close();
            throw e;
        }
    }

    @Override public T next() throws IOException {
        if (!hasNext()) throw new NoSuchElementException();
        T result = next;
        next = null;
        return result;
    }

    @Override public void close() throws IOException {
        done = true;
        page = null;
        next = null;
        cursor.close();
    }
}
