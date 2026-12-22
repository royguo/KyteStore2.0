package io.kytestore;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongFunction;

/** Independently pooled TCP requests between SDKs in one topology group. Close before the owning BlobClient. */
public final class PeerConnection implements AutoCloseable {
    /** Host-order IPv4 addresses. Zero bind address listens on all interfaces. Zero port selects a free port.
     * Zero budgets and limits select SDK defaults. All durations are milliseconds. */
    public record Options(int advertiseIpv4, int bindIpv4, int port, boolean readOnly, int leaseMs, int idleMs,
                          int timeoutMs, int routeCacheMs, int maxOutbound, int maxPerPeer, int maxInbound,
                          int workers, int maxMessageBytes) {
        public Options(int advertiseIpv4, boolean readOnly) {
            this(advertiseIpv4, 0, 0, readOnly, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        }
        public Options {
            if (port < 0 || port > 65535 || leaseMs < 0 || idleMs < 0 || timeoutMs < 0 || routeCacheMs < 0 ||
                maxOutbound < 0 || maxPerPeer < 0 || maxInbound < 0 || workers < 0 || maxMessageBytes < 0)
                throw new IllegalArgumentException("Invalid peer port or negative limit");
        }
        private int[] fields() {
            return new int[]{advertiseIpv4, bindIpv4, port, readOnly ? 1 : 0, leaseMs, idleMs, timeoutMs,
                             routeCacheMs, maxOutbound, maxPerPeer, maxInbound, workers, maxMessageBytes};
        }
        public void validate() { Native.validatePeer(fields()); }
    }
    public record Info(long sdkId, int shardId, int port, int pooledOutbound, long connectionsOpened) {}

    /** One inbound exchange can handle several ready frames. Idle sockets count only as connections. */
    public record Ingress(int connections, int limit, int active, int peak, int callbackThreads,
                          long dispatched, long throttled, long rejected) {}

    /** Called concurrently on native workers. Throw BlobException to return an SDK error and its cause. */
    @FunctionalInterface public interface Handler {
        byte[] handle(long sourceSdkId, byte[] request);
    }
    private static final ThreadLocal<Boolean> IN_HANDLER = new ThreadLocal<>();
    static final class Dispatcher {
        private final Handler handler;
        Dispatcher(Handler handler) { this.handler = Objects.requireNonNull(handler); }

        private long dispatch(long source, byte[] request, byte[][] reply) {
            IN_HANDLER.set(Boolean.TRUE);
            try {
                reply[0] = Objects.requireNonNull(handler.handle(source, request));
                return BlobStatus.OK;
            } catch (BlobException e) {
                return e.status().packed();
            } catch (OutOfMemoryError error) {
                return BlobStatus.OUT_OF_MEMORY;
            } catch (Throwable error) {
                return BlobStatus.INTERNAL;
            } finally {
                IN_HANDLER.remove();
            }
        }
    }

    private final BlobClient client;
    private final int shardCount;
    private long peer;
    private int active;

    PeerConnection(BlobClient client, long nativeClient, int ns, BlobName group, int shardCount, Options options,
                   PluginTopology.Placement placement, Handler handler, boolean background) {
        this.client = client;
        this.shardCount = shardCount;
        peer = Native.openPeer(nativeClient, ns, group.nativeBytes(), shardCount, options.fields(),
                               placement.nativeIds(shardCount), placement.capabilities(), background,
                               new Dispatcher(handler));
    }

    // No monitor is held during a network call or handler. Withdrawal may run concurrently with either.
    private <T> T use(LongFunction<T> action) {
        long p;
        synchronized (this) {
            if (peer == 0) throw new BlobException(BlobStatus.CLOSED, 0);
            p = peer;
            ++active;
        }
        try { return action.apply(p); }
        finally {
            synchronized (this) {
                if (--active == 0) notifyAll();
            }
        }
    }

    public Info info() {
        long[] fields = new long[5];
        return use(p -> {
            Native.peerInfo(p, fields);
            return new Info(fields[0], (int)fields[1], (int)fields[2], (int)fields[3], fields[4]);
        });
    }
    /** Read the local listener counters without polling the Coordinator or remote peers. */
    public Ingress ingress() {
        return use(p -> {
            var fields = new long[8];
            Native.peerIngress(p, fields);
            return new Ingress((int)fields[0], (int)fields[1], (int)fields[2], (int)fields[3],
                               (int)fields[4], fields[5], fields[6], fields[7]);
        });
    }
    public byte[] call(long destinationSdkId, byte[] request) {
        Objects.requireNonNull(request);
        return use(p -> Native.peerCall(p, destinationSdkId, request));
    }
    /** Snapshots request before returning. Rejection throws immediately. An accepted call finishes on
     * the returned future. Cancellation cannot retract a transmitted request. Closing the peer can
     * fail an outstanding call with CLOSED or OUTCOME_UNKNOWN. */
    public CompletableFuture<byte[]> callAsync(long destinationSdkId, byte[] request) {
        Objects.requireNonNull(request);
        return use(p -> IoRequest.peer(p, destinationSdkId, request));
    }
    private void range(int first, int count) {
        if (first < 0 || count < 1 || first > shardCount - count)
            throw new IllegalArgumentException("Invalid shard range");
    }
    /** Look up a single writer locally. A vacant shard returns NOT_FOUND. */
    public long cachedWriter(int shard) {
        long id = cachedWriters(shard, 1)[0];
        if (id == 0) throw new BlobException(BlobStatus.NOT_FOUND, 0);
        return id;
    }
    /** Zero denotes a vacancy. All cached queries require background routes and never wait for Coordinator. */
    public long[] cachedWriters(int first, int count) {
        range(first, count);
        long[] ids = new long[count];
        return use(p -> {
            Native.cachedWriters(p, first, ids);
            return ids;
        });
    }
    /** A vacant shard returns a member with SDK ID zero. */
    public List<PluginTopology.Member> cachedWriterMembers(int first, int count) {
        range(first, count);
        var members = new PluginTopology.Members();
        use(p -> { Native.cachedWriterMembers(p, first, count, members); return null; });
        return List.copyOf(members.entries);
    }
    public PluginTopology.Snapshot cachedTopology() {
        var members = new PluginTopology.Members();
        use(p -> { Native.cachedTopology(p, members); return null; });
        return new PluginTopology.Snapshot(shardCount, members);
    }
    /** Terminal and safe from a handler. Close is still required to drain workers and leave Coordinator. */
    public void stopHeartbeat() { use(p -> { Native.stopHeartbeat(p); return null; }); }

    /** Stop admission, drain outgoing calls, then join native workers before releasing the handler and client. */
    @Override public void close() {
        if (IN_HANDLER.get() != null) throw new BlobException(BlobStatus.BUSY, 0);
        long p;
        boolean interrupted = false;
        synchronized (this) {
            if (peer == 0) return;
            p = peer;
            peer = 0;
            while (active != 0) {
                try { wait(); }
                catch (InterruptedException e) { interrupted = true; }
            }
        }
        Native.closePeer(p);
        client.handleReleased();
        if (interrupted) Thread.currentThread().interrupt();
    }
}
