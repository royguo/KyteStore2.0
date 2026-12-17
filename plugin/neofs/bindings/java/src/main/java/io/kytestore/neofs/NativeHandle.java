package io.kytestore.neofs;

import java.io.Closeable;
import java.io.IOException;
import java.lang.ref.Cleaner;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/** Native streams and iterators retain their own client references. Only close excludes positioned reads. */
final class NativeHandle implements Closeable {
    private static final Cleaner CLEANER = Cleaner.create();

    @FunctionalInterface
    interface Call<T> {
        T apply(long pointer) throws IOException;
    }

    private static final class State implements Runnable {
        final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
        final int type;
        long pointer;

        State(long pointer, int type) {
            this.pointer = pointer;
            this.type = type;
        }

        void release() throws IOException {
            lock.writeLock().lock();
            try {
                long old = pointer;
                pointer = 0;
                if (old != 0) Native.release(old, type);
            } finally {
                lock.writeLock().unlock();
            }
        }

        @Override
        public void run() {
            try {
                release();
            } catch (IOException ignored) {
                // Explicit close reports failures. Cleaner only reclaims abandoned resources.
            }
        }
    }

    private final State state;
    private final Cleaner.Cleanable cleanup;

    NativeHandle(long pointer, int type) {
        state = new State(pointer, type);
        cleanup = CLEANER.register(this, state);
    }

    <T> T use(Call<T> call) throws IOException {
        state.lock.readLock().lock();
        try {
            if (state.pointer == 0) throw new IOException("NeoFS handle closed");
            return call.apply(state.pointer);
        } finally {
            state.lock.readLock().unlock();
        }
    }

    @Override
    public void close() throws IOException {
        try {
            state.release();
        } finally {
            cleanup.clean();
        }
    }
}
