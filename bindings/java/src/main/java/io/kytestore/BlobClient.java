package io.kytestore;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongFunction;

/** A client for one physical KyteStore cluster. Close all its handles before closing the client. */
public final class BlobClient implements AutoCloseable {
    /** First protocol to try for a ChunkServer data stream. The SDK can fall back to the other advertised protocol. */
    public enum TransportProtocol {
        kTCP(0), kRDMA(1);
        final int code;
        TransportProtocol(int code) { this.code = code; }
    }

    /** Local SSD cache shared by this client's handles. Zero capacity disables the cache. */
    public record ChunkCache(Path directory, long capacityBytes, int blockBytes, Policy policy) {
        public enum Policy {
            LRU(0);
            final int code;
            Policy(int code) { this.code = code; }
        }
        public static final ChunkCache DISABLED = new ChunkCache(Path.of(""), 0, 0, Policy.LRU);
        public ChunkCache {
            Objects.requireNonNull(directory);
            Objects.requireNonNull(policy);
            if (capacityBytes < 0 || blockBytes < 0) throw new IllegalArgumentException("Negative cache size");
        }
    }

    /** Timeouts and cooldown are milliseconds. Zero selects each native default. */
    public record Options(int requestTimeoutMs, int readSourceTimeoutMs, int readSourceCooldownMs, long maxMemoryBytes,
                          int ioThreads, int maxInflightRpcs, int readTimeoutMs, int writeTimeoutMs,
                          int connectionsPerDisk, int maxEcAppendBatchBytes, TransportProtocol transportProtocol,
                          int rdmaMaxSge, int rdmaDirectDepth, ChunkCache chunkCache, int cpuBudget,
                          int connectionIdleTimeoutMs) {
        public Options(int requestTimeoutMs, int readSourceTimeoutMs, int readSourceCooldownMs, long maxMemoryBytes,
                       int ioThreads, int maxInflightRpcs, int readTimeoutMs, int writeTimeoutMs,
                       int connectionsPerDisk, int maxEcAppendBatchBytes, TransportProtocol transportProtocol,
                       int rdmaMaxSge, int rdmaDirectDepth, ChunkCache chunkCache, int cpuBudget) {
            this(requestTimeoutMs, readSourceTimeoutMs, readSourceCooldownMs, maxMemoryBytes, ioThreads, maxInflightRpcs,
                 readTimeoutMs, writeTimeoutMs, connectionsPerDisk, maxEcAppendBatchBytes, transportProtocol,
                 rdmaMaxSge, rdmaDirectDepth, chunkCache, cpuBudget, 0);
        }
        public Options(int requestTimeoutMs, int readSourceTimeoutMs, int readSourceCooldownMs, long maxMemoryBytes,
                          int ioThreads, int maxInflightRpcs, int readTimeoutMs, int writeTimeoutMs,
                          int connectionsPerDisk, int maxEcAppendBatchBytes, TransportProtocol transportProtocol,
                          int rdmaMaxSge, int rdmaDirectDepth, ChunkCache chunkCache) {
            this(requestTimeoutMs, readSourceTimeoutMs, readSourceCooldownMs, maxMemoryBytes, ioThreads, maxInflightRpcs,
                 readTimeoutMs, writeTimeoutMs, connectionsPerDisk, maxEcAppendBatchBytes, transportProtocol,
                 rdmaMaxSge, rdmaDirectDepth, chunkCache, 0);
        }
        public Options(int requestTimeoutMs, int readSourceTimeoutMs, int readSourceCooldownMs, long maxMemoryBytes,
                       int ioThreads, int maxInflightRpcs, int readTimeoutMs, int writeTimeoutMs,
                       int connectionsPerDisk, int maxEcAppendBatchBytes, TransportProtocol transportProtocol,
                       int rdmaMaxSge, int rdmaDirectDepth) {
            this(requestTimeoutMs, readSourceTimeoutMs, readSourceCooldownMs, maxMemoryBytes, ioThreads, maxInflightRpcs,
                 readTimeoutMs, writeTimeoutMs, connectionsPerDisk, maxEcAppendBatchBytes, transportProtocol,
                 rdmaMaxSge, rdmaDirectDepth, ChunkCache.DISABLED);
        }
        public Options(int requestTimeoutMs, int readSourceTimeoutMs, int readSourceCooldownMs, long maxMemoryBytes,
                       int ioThreads, int maxInflightRpcs, int readTimeoutMs, int writeTimeoutMs,
                       int connectionsPerDisk, int maxEcAppendBatchBytes, TransportProtocol transportProtocol) {
            this(requestTimeoutMs, readSourceTimeoutMs, readSourceCooldownMs, maxMemoryBytes, ioThreads, maxInflightRpcs,
                 readTimeoutMs, writeTimeoutMs, connectionsPerDisk, maxEcAppendBatchBytes, transportProtocol, 0, 0);
        }
        public Options(int requestTimeoutMs, int readSourceTimeoutMs, int readSourceCooldownMs, long maxMemoryBytes,
                       int ioThreads, int maxInflightRpcs, int readTimeoutMs, int writeTimeoutMs,
                       int connectionsPerDisk, int maxEcAppendBatchBytes) {
            this(requestTimeoutMs, readSourceTimeoutMs, readSourceCooldownMs, maxMemoryBytes, ioThreads, maxInflightRpcs,
                 readTimeoutMs, writeTimeoutMs, connectionsPerDisk, maxEcAppendBatchBytes, TransportProtocol.kTCP);
        }
        public Options withTransportProtocol(TransportProtocol transportProtocol) {
            return new Options(requestTimeoutMs, readSourceTimeoutMs, readSourceCooldownMs, maxMemoryBytes, ioThreads,
                               maxInflightRpcs, readTimeoutMs, writeTimeoutMs, connectionsPerDisk, maxEcAppendBatchBytes,
                               transportProtocol, rdmaMaxSge, rdmaDirectDepth, chunkCache, cpuBudget, connectionIdleTimeoutMs);
        }
        /** Request scatter width and in-flight depth for this client. Each zero selects automatic sizing. */
        public Options withRdmaParams(int maxSge, int directDepth) {
            return new Options(requestTimeoutMs, readSourceTimeoutMs, readSourceCooldownMs, maxMemoryBytes, ioThreads,
                               maxInflightRpcs, readTimeoutMs, writeTimeoutMs, connectionsPerDisk, maxEcAppendBatchBytes,
                               transportProtocol, maxSge, directDepth, chunkCache, cpuBudget, connectionIdleTimeoutMs);
        }
        public Options withChunkCache(ChunkCache cache) {
            return new Options(requestTimeoutMs, readSourceTimeoutMs, readSourceCooldownMs, maxMemoryBytes, ioThreads,
                               maxInflightRpcs, readTimeoutMs, writeTimeoutMs, connectionsPerDisk, maxEcAppendBatchBytes,
                               transportProtocol, rdmaMaxSge, rdmaDirectDepth, cache, cpuBudget, connectionIdleTimeoutMs);
        }
        /** Bound SDK workers and managed memory. Control and data RPCs share the workers. Zero IO threads selects automatic sizing. */
        public Options withResources(int cpus, long memoryBytes) {
            return new Options(requestTimeoutMs, readSourceTimeoutMs, readSourceCooldownMs, memoryBytes, ioThreads,
                               maxInflightRpcs, readTimeoutMs, writeTimeoutMs, connectionsPerDisk, maxEcAppendBatchBytes,
                               transportProtocol, rdmaMaxSge, rdmaDirectDepth, chunkCache, cpus, connectionIdleTimeoutMs);
        }
        /** Per-disk lane ceiling and idle timeout. Zero selects automatic sizing and the native timeout. */
        public Options withConnectionPool(int lanes, int idleTimeoutMs) {
            return new Options(requestTimeoutMs, readSourceTimeoutMs, readSourceCooldownMs, maxMemoryBytes, ioThreads,
                               maxInflightRpcs, readTimeoutMs, writeTimeoutMs, lanes, maxEcAppendBatchBytes,
                               transportProtocol, rdmaMaxSge, rdmaDirectDepth, chunkCache, cpuBudget, idleTimeoutMs);
        }
        public static final Options DEFAULT = new Options(0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        public Options {
            Objects.requireNonNull(transportProtocol);
            Objects.requireNonNull(chunkCache);
            if (cpuBudget < 0 || requestTimeoutMs < 0 || readSourceTimeoutMs < 0 || readSourceCooldownMs < 0 || maxMemoryBytes < 0 ||
                ioThreads < 0 || maxInflightRpcs < 0 || readTimeoutMs < 0 || writeTimeoutMs < 0 ||
                connectionsPerDisk < 0 || maxEcAppendBatchBytes < 0 || rdmaMaxSge < 0 || rdmaDirectDepth < 0 ||
                connectionIdleTimeoutMs < 0)
                throw new IllegalArgumentException("Negative SDK option");
        }
    }

    public enum Protection {
        REPLICA(1), EC_AW(3), EC_UAW(4);
        final int code;
        Protection(int code) { this.code = code; }
        static Protection fromCode(long code) {
            for (Protection type : values()) if (type.code == code) return type;
            throw new IllegalStateException("Unknown protection type " + code);
        }
    }

    /** Capacity, stripe and estimated retained size are in bytes. Zero counts select the native defaults. */
    public record CreateOptions(long capacity, Protection protection, int replicas, int dataUnits,
                                int parityUnits, int stripeSize, long expectedSize) {
        public CreateOptions {
            Objects.requireNonNull(protection);
            if (capacity <= 0 || expectedSize < 0 || stripeSize < 0 ||
                replicas < 0 || replicas > 65535 || dataUnits < 0 || dataUnits > 65535 ||
                parityUnits < 0 || parityUnits > 65535) throw new IllegalArgumentException("Invalid Blob geometry");
        }

        public static CreateOptions replicated(long capacity, int copies) {
            return new CreateOptions(capacity, Protection.REPLICA, copies, 0, 0, 0, 0);
        }
    }

    /** Published EOF and first retained offset are absolute byte offsets. */
    public record Stat(long capacity, long publishedEnd, long firstValidOffset, long linkCount, Protection protection,
                       int replicas, int dataUnits, int parityUnits, int stripeSize) {}
    /** Retained logical bytes and estimated storage bytes including protection and allocation overhead. */
    public record NamespaceUsage(long logicalBytes, long physicalBytes) {}
    public static final int DEFAULT_NAMESPACE_ID = 1;
    public record Namespace(int id, String name, String description, boolean softDeleted) {}
    /** Registry entry preserving the exact bytes supplied by any SDK, including non-UTF-8 names. */
    public record NamespaceBytes(int id, BlobName name, BlobName description, boolean softDeleted) {}
    public record Binding(BlobName name, BlobId id) {}
    /** Effective CS-initiated RDMA READ (Blob append) and WRITE (Blob read) settings for one disk connection. */
    public record RdmaQpInfo(int readSge, int writeSge, int readDepth, int writeDepth) {}
    public record Page<T>(List<T> entries, boolean hasMore) {
        public Page { entries = List.copyOf(entries); }
    }
    /**
     * Up to 256 names per page and 64 concurrent unlinks. Zero selects 256 names, 8 concurrent unlinks
     * or unlimited pages. The exclusive afterName must share the prefix or be BlobName.EMPTY to start.
     */
    public record UnlinkOptions(int pageSize, int concurrency, int maxPages, BlobName afterName) {
        public static final UnlinkOptions DEFAULT = new UnlinkOptions(0, 0, 0, BlobName.EMPTY);
        public UnlinkOptions {
            Objects.requireNonNull(afterName);
            if (pageSize < 0 || concurrency < 0 || maxPages < 0)
                throw new IllegalArgumentException("Negative unlink option");
        }
    }
    /**
     * Per-call counts include completed unlinks, names already gone and failed unlinks. Check status even when
     * failed is zero. On error, nextAfter stops before the first failure even if later unlinks succeeded.
     */
    public record UnlinkResult(BlobStatus status, long unlinked, long missing, long failed,
                               BlobName nextAfter, boolean hasMore) {}
    /** Called synchronously after listing each nonempty page, before its first unlink. */
    @FunctionalInterface public interface PageCheck {
        BlobStatus check();
    }
    /** READ_ONLY completes independent reads as ready. READ_ONLY_ORDERED keeps callbacks in submission order. */
    public enum Mode {
        READ_ONLY(0), APPEND(1), READ_ONLY_ORDERED(2);
        final int nativeMode;
        Mode(int nativeMode) { this.nativeMode = nativeMode; }
    }
    public enum RenameMode { NO_REPLACE, REPLACE_EXISTING }

    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private final AtomicInteger handles = new AtomicInteger();
    private long peer;

    private BlobClient() {}
    public static BlobClient connect(String coordinatorEndpoints) {
        return connect(coordinatorEndpoints, Options.DEFAULT);
    }
    public static BlobClient connect(String coordinatorEndpoints, Options options) {
        var client = new BlobClient();
        var cache = options.chunkCache;
        client.peer = Native.connectWithConnectionPool(coordinatorEndpoints.getBytes(StandardCharsets.UTF_8), options.requestTimeoutMs,
                options.readSourceTimeoutMs, options.readSourceCooldownMs, options.maxMemoryBytes, options.ioThreads,
                options.maxInflightRpcs, options.readTimeoutMs, options.writeTimeoutMs, options.connectionsPerDisk,
                options.maxEcAppendBatchBytes, options.transportProtocol.code, options.rdmaMaxSge, options.rdmaDirectDepth,
                BlobName.of(cache.directory.toString()).nativeBytes(), cache.capacityBytes, cache.blockBytes, cache.policy.code,
                options.cpuBudget, options.connectionIdleTimeoutMs);
        return client;
    }
    public static BlobClient fromFile(Path yaml) {
        var client = new BlobClient();
        client.peer = Native.fromFile(yaml.toString().getBytes(StandardCharsets.UTF_8));
        return client;
    }

    <T> T use(LongFunction<T> action) {
        var lock = lifecycle.readLock();
        lock.lock();
        try {
            if (peer == 0) throw new BlobException(BlobStatus.CLOSED, 0);
            return action.apply(peer);
        } finally { lock.unlock(); }
    }

    /** Resolve the C and C++ default sentinel on operations that allow an omitted namespace. */
    public static int resolveNamespaceId(int id) {
        return id == 0 ? DEFAULT_NAMESPACE_ID : namespaceId(id);
    }
    private static int namespaceId(int id) {
        if (id < 1 || id > 65535) throw new IllegalArgumentException("Namespace ID must be 1 through 65535");
        return id;
    }
    /** Probe and retain a negotiated data connection to one live disk. Requires kRDMA. */
    public RdmaQpInfo probeAndSetParams() {
        int[] values = new int[4];
        return use(p -> {
            Native.probeAndSetParams(p, values);
            return new RdmaQpInfo(values[0], values[1], values[2], values[3]);
        });
    }
    public void createNamespace(int id, String name) { createNamespace(id, name, ""); }
    public void createNamespace(int id, String name, String description) {
        createNamespace(id, BlobName.of(name), BlobName.of(description));
    }
    public void createNamespace(int id, BlobName name, BlobName description) {
        use(p -> {
            Native.createNamespace(p, namespaceId(id), name.nativeBytes(), description.nativeBytes());
            return null;
        });
    }
    public void renameNamespace(int id, String name) { renameNamespace(id, BlobName.of(name)); }
    public void renameNamespace(int id, BlobName name) {
        use(p -> { Native.renameNamespace(p, namespaceId(id), name.nativeBytes()); return null; });
    }
    public void softDeleteNamespace(int id) {
        use(p -> { Native.softDeleteNamespace(p, namespaceId(id)); return null; });
    }
    public Page<Namespace> listNamespaces(int afterId, int limit) {
        var page = listNamespaceBytes(afterId, limit);
        return new Page<>(page.entries.stream().map(e -> new Namespace(e.id, e.name.toString(),
            e.description.toString(), e.softDeleted)).toList(), page.hasMore);
    }
    public Page<NamespaceBytes> listNamespaceBytes(int afterId, int limit) {
        if (afterId < 0 || afterId > 65535 || limit < 1 || limit > 64)
            throw new IllegalArgumentException("Invalid namespace cursor or page size");
        int[] ids = new int[limit];
        byte[][] names = new byte[limit][], descriptions = new byte[limit][];
        boolean[] deleted = new boolean[limit];
        boolean more = use(p -> Native.listNamespaces(p, afterId, ids, names, descriptions, deleted));
        var entries = new ArrayList<NamespaceBytes>();
        for (int i = 0; i < limit && names[i] != null; i++)
            entries.add(new NamespaceBytes(ids[i], BlobName.ofBytes(names[i]),
                                           BlobName.ofBytes(descriptions[i]), deleted[i]));
        return new Page<>(entries, more);
    }

    public BlobId create(BlobName name, CreateOptions options) { return create(name, options, DEFAULT_NAMESPACE_ID); }
    public BlobId create(BlobName name, CreateOptions options, int namespaceId) {
        long[] id = new long[2];
        return use(p -> {
            Native.create(p, name.nativeBytes(), options.capacity, options.protection.code, options.replicas,
                          options.dataUnits, options.parityUnits, options.stripeSize, options.expectedSize, resolveNamespaceId(namespaceId), id);
            return new BlobId(id[0], id[1]);
        });
    }

    public BlobId lookup(BlobName name) { return lookup(name, DEFAULT_NAMESPACE_ID); }
    public BlobId lookup(BlobName name, int namespaceId) {
        long[] id = new long[2];
        return use(p -> {
            Native.lookup(p, name.nativeBytes(), resolveNamespaceId(namespaceId), id);
            return new BlobId(id[0], id[1]);
        });
    }

    public void hardLink(BlobId id, BlobName name) {
        use(p -> { Native.link(p, id.high(), id.low(), name.nativeBytes()); return null; });
    }
    public void rename(BlobId id, BlobName oldName, BlobName newName, RenameMode mode) {
        Objects.requireNonNull(mode);
        use(p -> {
            Native.rename(p, id.high(), id.low(), oldName.nativeBytes(), newName.nativeBytes(),
                          mode == RenameMode.REPLACE_EXISTING);
            return null;
        });
    }
    public void unlink(BlobId id, BlobName name) {
        use(p -> { Native.unlink(p, id.high(), id.low(), name.nativeBytes()); return null; });
    }
    /** Unlink names matching a nonempty byte prefix in one explicit namespace, without a page limit. */
    public UnlinkResult unlinkByPrefix(int namespaceId, BlobName prefix) {
        return unlinkByPrefix(namespaceId, prefix, UnlinkOptions.DEFAULT);
    }
    /**
     * Unlink matching names page by page. The last unlink retires the Blob. Native errors return partial
     * progress in the result. To resume, pass nextAfter as afterName with the same namespace and prefix.
     */
    public UnlinkResult unlinkByPrefix(int namespaceId, BlobName prefix, UnlinkOptions options) {
        return unlinkByPrefix(namespaceId, prefix, options, null);
    }
    /** A non-OK check stops before that page and preserves partial progress. It is not atomic with deletion. */
    public UnlinkResult unlinkByPrefix(int namespaceId, BlobName prefix, UnlinkOptions options, PageCheck check) {
        java.util.function.LongSupplier guard = check == null ? null : () -> {
            try { return check.check().packed(); }
            catch (BlobException e) { return e.status().packed(); }
        };
        long[] fields = new long[5];
        byte[][] next = new byte[1][];
        boolean more = use(p -> Native.checkedUnlinkByPrefix(p, namespaceId(namespaceId), prefix.nativeBytes(),
            options.pageSize, options.concurrency, options.maxPages, options.afterName.nativeBytes(), fields, next, guard));
        return new UnlinkResult(new BlobStatus((int)fields[0], (int)fields[1]), fields[2], fields[3], fields[4],
                                BlobName.ofBytes(next[0]), more);
    }
    public void delete(BlobId id) {
        use(p -> { Native.delete(p, id.high(), id.low()); return null; });
    }

    public Page<Binding> list(BlobName prefix, BlobName after, int limit) {
        return list(prefix, after, limit, DEFAULT_NAMESPACE_ID);
    }
    public Page<Binding> list(BlobName prefix, BlobName after, int limit, int namespaceId) {
        return page(null, prefix, after, limit, resolveNamespaceId(namespaceId));
    }
    public Page<BlobName> listNames(BlobId id, BlobName after, int limit) {
        var page = page(Objects.requireNonNull(id), BlobName.EMPTY, after, limit, id.namespaceId());
        return new Page<>(page.entries.stream().map(Binding::name).toList(), page.hasMore);
    }

    private Page<Binding> page(BlobId id, BlobName prefix, BlobName after, int limit, int namespaceId) {
        if (limit < 1 || limit > 256) throw new IllegalArgumentException("Page size must be 1 through 256");
        byte[][] names = new byte[limit][];
        long[] ids = new long[2 * limit];
        boolean more = use(p -> Native.list(p, namespaceId, id == null ? 0 : id.high(), id == null ? 0 : id.low(),
                                           prefix.nativeBytes(), after.nativeBytes(), names, ids));
        var bindings = new ArrayList<Binding>();
        for (int i = 0; i < limit && names[i] != null; i++) {
            var key = id == null ? new BlobId(ids[2 * i], ids[2 * i + 1]) : id;
            bindings.add(new Binding(BlobName.ofBytes(names[i]), key));
        }
        return new Page<>(bindings, more);
    }

    public Stat stat(BlobId id) {
        long[] v = new long[9];
        use(p -> { Native.stat(p, id.high(), id.low(), v); return null; });
        return new Stat(v[0], v[1], v[2], v[3], Protection.fromCode(v[4]), (int)v[5],
                        (int)v[6], (int)v[7], (int)v[8]);
    }
    /** Estimate one Blob without contacting the cluster. */
    public static NamespaceUsage estimateBlobUsage(Stat stat) {
        if (stat.capacity < 0 || stat.firstValidOffset < 0 || stat.publishedEnd < 0 || stat.linkCount < 0 ||
            stat.linkCount > 0xffff_ffffL || stat.replicas < 0 || stat.replicas > 65535 ||
            stat.dataUnits < 0 || stat.dataUnits > 65535 || stat.parityUnits < 0 || stat.parityUnits > 65535 ||
            stat.stripeSize < 0) throw new IllegalArgumentException("Invalid Blob stat");
        long[] bytes = new long[2];
        Native.estimateBlobUsage(stat.capacity, stat.publishedEnd, stat.firstValidOffset, stat.linkCount,
                                 stat.protection.code, stat.replicas, stat.dataUnits, stat.parityUnits,
                                 stat.stripeSize, bytes);
        return new NamespaceUsage(bytes[0], bytes[1]);
    }
    public NamespaceUsage getNamespaceUsage() { return getNamespaceUsage(DEFAULT_NAMESPACE_ID); }
    /** Scan the namespace, counting hard links once. Concurrent changes may span multiple pages. */
    public NamespaceUsage getNamespaceUsage(int namespaceId) {
        long[] bytes = new long[2];
        return use(p -> {
            Native.namespaceUsage(p, resolveNamespaceId(namespaceId), bytes);
            return new NamespaceUsage(bytes[0], bytes[1]);
        });
    }
    /** Half-open range of bytes relative to the start of a Blob. */
    public record BlobRange(long offset, long length) {
        public BlobRange {
            nonnegative(offset);
            if (length <= 0 || length > Long.MAX_VALUE - offset)
                throw new IllegalArgumentException("invalid discard range");
        }
    }

    public void discard(BlobId id, long offset, long length) {
        discard(id, List.of(new BlobRange(offset, length)));
    }

    /** Discard sealed replicated data atomically. Reopen readers to see the new map. */
    public void discard(BlobId id, List<BlobRange> ranges) {
        if (ranges.isEmpty() || ranges.size() > 256)
            throw new IllegalArgumentException("expected 1 to 256 ranges");
        long[] pairs = new long[2 * ranges.size()];
        int n = 0;
        for (var range : ranges) {
            pairs[n++] = range.offset();
            pairs[n++] = range.length();
        }
        use(p -> { Native.discard(p, id.high(), id.low(), pairs); return null; });
    }

    public void truncate(BlobId id, long length) {
        nonnegative(length);
        use(p -> { Native.truncate(p, id.high(), id.low(), length); return null; });
    }
    public long ftruncate(BlobId id, long beforeOffset) {
        nonnegative(beforeOffset);
        return use(p -> Native.ftruncate(p, id.high(), id.low(), beforeOffset));
    }

    /** Redacted startup settings and effective resource limits for this SDK. */
    public String configJson() { return new String(use(Native::configJson), StandardCharsets.UTF_8); }

    /** OpenMetrics text for this instance. */
    public String metrics() { return use(Native::metrics); }

    /** A namespace-scoped facade. It borrows this client and starts no renewal thread. */
    public LeaseClient leases(int namespaceId) { return new LeaseClient(this, resolveNamespaceId(namespaceId)); }

    public ResourceTopology resourceTopology(int namespaceId) {
        return resourceTopology(namespaceId, BlobName.EMPTY);
    }
    public ResourceTopology resourceTopology(int namespaceId, BlobName directory) {
        return new ResourceTopology(this, resolveNamespaceId(namespaceId), Objects.requireNonNull(directory));
    }

    /** A directory of SDK endpoints. No sockets are opened until a peer is explicitly requested. */
    public PluginTopology topology(int namespaceId, BlobName group, int shardCount) {
        return new PluginTopology(this, resolveNamespaceId(namespaceId), Objects.requireNonNull(group), shardCount);
    }

    PeerConnection openPeer(LongFunction<PeerConnection> start) {
        // Reserve the client before starting the listener. A worker may call back into this client during open.
        long p;
        var lock = lifecycle.readLock();
        lock.lock();
        try {
            if (peer == 0) throw new BlobException(BlobStatus.CLOSED, 0);
            handles.incrementAndGet();
            p = peer;
        } finally { lock.unlock(); }
        try { return start.apply(p); }
        catch (RuntimeException | Error e) {
            handleReleased();
            throw e;
        }
    }

    public BlobHandle open(BlobId id, Mode mode) {
        Objects.requireNonNull(mode);
        return use(p -> {
            var handle = new BlobHandle(this, p, id, mode);
            handles.incrementAndGet();
            return handle;
        });
    }

    static void nonnegative(long value) {
        if (value < 0) throw new IllegalArgumentException("Expected a nonnegative byte offset or length");
    }
    void handleReleased() { handles.decrementAndGet(); }

    @Override public void close() {
        // A page check can re-enter this client. Never upgrade its read lock on the callback thread.
        if (lifecycle.getReadHoldCount() != 0) throw new BlobException(BlobStatus.BUSY, 0);
        var lock = lifecycle.writeLock();
        lock.lock();
        try {
            if (handles.get() != 0) throw new BlobException(BlobStatus.BUSY, 0);
            if (peer != 0) {
                Native.releaseClient(peer);
                peer = 0;
            }
        } finally { lock.unlock(); }
    }
}
