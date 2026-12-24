package io.kytestore.neofs.flink;

import io.kytestore.neofs.NeoIOException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** Flink may create its next checkpoint directory while an NM grant is moving. */
final class MkdirRetry {
    private static final System.Logger LOG = System.getLogger(MkdirRetry.class.getName());
    private static final Duration MAX_WAIT = Duration.ofSeconds(20);

    private MkdirRetry() {}

    @FunctionalInterface interface Create { boolean mkdirs() throws IOException; }

    // Leave at least half of a short checkpoint timeout for writing the checkpoint.
    static long budgetMillis(Duration timeout) {
        return timeout.compareTo(MAX_WAIT.multipliedBy(2)) >= 0 ? MAX_WAIT.toMillis() : timeout.toMillis() / 2;
    }

    static long delayMillis(String status, long remaining, int retries) {
        if (!"unavailable".equals(status) && !"busy".equals(status)) return 0;
        long delay = Math.min(1000L, 50L << Math.min(retries, 5));
        return delay < remaining ? delay : 0;
    }

    // This loop is only for idempotent mkdirs. Never repeat a write or a publication.
    static boolean run(Create create, long budgetMillis) throws IOException {
        long start = System.nanoTime();
        for (int retries = 0; ; retries++) {
            try {
                boolean result = create.mkdirs();
                if (retries != 0 && result) {
                    LOG.log(System.Logger.Level.INFO, "NeoFS Flink mkdirs recovered retries=" + retries
                            + " elapsed_ms=" + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
                }
                return result;
            } catch (NeoIOException failure) {
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                long delay = delayMillis(failure.getStatus(), budgetMillis - elapsed, retries);
                if (delay == 0) throw failure;
                if (retries == 0) {
                    LOG.log(System.Logger.Level.WARNING, "NeoFS Flink mkdirs retry status=" + failure.getStatus()
                            + " budget_ms=" + budgetMillis);
                }
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    var cancel = new InterruptedIOException("Interrupted while waiting for NeoFS mkdirs");
                    cancel.initCause(e);
                    throw cancel;
                }
                if (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) >= budgetMillis) throw failure;
            }
        }
    }
}
