package io.kytestore.neofs.flink;

import io.kytestore.neofs.DirectoryErrors;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/** Runs in the standard Java CTest configuration without loading Flink or a native client. */
public final class MkdirRetryTest {
    private static void terminal(IOException failure, long budget) throws IOException {
        var calls = new AtomicInteger();
        try {
            MkdirRetry.run(() -> {
                if (calls.incrementAndGet() != 1) throw new AssertionError("unexpected replay");
                throw failure;
            }, budget);
            throw new AssertionError("lost failure");
        } catch (IOException observed) {
            if (observed != failure) throw observed;
        }
    }

    public static void main(String[] args) throws Exception {
        assert MkdirRetry.budgetMillis(Duration.ofSeconds(4)) == 2000;
        assert MkdirRetry.budgetMillis(Duration.ofMinutes(10)) == 20000;
        assert MkdirRetry.delayMillis("unavailable", 20000, 0) == 50;
        assert MkdirRetry.delayMillis("busy", 20000, 10) == 1000;
        assert MkdirRetry.delayMillis("busy", 1000, 10) == 0;
        for (String status : new String[]{"outcome_unknown", "not_found", "corruption", "io_error", "closed"}) {
            terminal(DirectoryErrors.error(status), 20000);
        }
        terminal(new IOException("unavailable"), 20000);
        terminal(DirectoryErrors.error("busy"), 1);
        var calls = new AtomicInteger();
        boolean result = MkdirRetry.run(() -> {
            if (calls.incrementAndGet() == 1) throw DirectoryErrors.error("unavailable");
            return true;
        }, 5000);
        assert result && calls.get() == 2;
        Thread.currentThread().interrupt();
        try {
            MkdirRetry.run(() -> { throw DirectoryErrors.error("busy"); }, 5000);
            throw new AssertionError("ignored interrupt");
        } catch (InterruptedIOException stopped) {
            assert Thread.interrupted();
        }
    }
}
