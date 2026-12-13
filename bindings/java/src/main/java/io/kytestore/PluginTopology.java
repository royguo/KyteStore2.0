package io.kytestore;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Coordinator SDK membership within one namespace, group and fixed shard count. */
public final class PluginTopology {
    /** Required zero-based shard IDs and an opaque unsigned capability byte. */
    public record Placement(List<Integer> shardIds, int capabilities) {
        public Placement {
            shardIds = List.copyOf(shardIds);
            if (capabilities < 0 || capabilities > 255 || shardIds.isEmpty() || shardIds.size() > 65535)
                throw new IllegalArgumentException("Invalid shard set or capabilities");
        }

        // JNI char[] preserves the entire unsigned 16-bit shard domain. No text conversion takes place.
        char[] nativeIds(int shardCount) {
            char[] ids = new char[shardIds.size()];
            var seen = new BitSet();
            for (int i = 0; i < ids.length; ++i) {
                int id = shardIds.get(i);
                if (id < 0 || id >= shardCount || seen.get(id))
                    throw new IllegalArgumentException("Duplicate or out-of-range shard ID " + id);
                seen.set(id);
                ids[i] = (char)id;
            }
            return ids;
        }
    }

    /** IPv4 is a host-order integer. shardId is the lowest registered shard or the exact writer lookup key. */
    public record Member(long sdkId, int ipv4, int port, int shardId, boolean readOnly, int capabilities) {}

    // Both direct listing and local peer snapshots use this importer. Masks are private to the snapshot.
    static final class Members {
        final List<Member> entries = new ArrayList<>();
        final Map<Long, BitSet> masks = new HashMap<>();
        private void add(long sdkId, int ipv4, int port, int shardId, boolean readOnly, int capabilities, byte[] mask) {
            entries.add(new Member(sdkId, ipv4, port, shardId, readOnly, capabilities));
            if (mask != null) masks.put(sdkId, BitSet.valueOf(mask));
        }
    }

    public static final class Snapshot {
        private final List<Member> members;
        private final Map<Long, Member> index = new HashMap<>();
        private final Map<Long, BitSet> masks;
        private final Member[] writers;

        Snapshot(int shardCount, Members source) {
            members = List.copyOf(source.entries);
            masks = source.masks;
            writers = new Member[shardCount];
            for (var member : members) {
                index.put(member.sdkId, member);
                if (member.readOnly) continue;
                var mask = masks.get(member.sdkId);
                if (mask == null) writers[member.shardId] = member;
                else mask.stream().forEach(id -> writers[id] = new Member(member.sdkId, member.ipv4, member.port,
                                                                          id, false, member.capabilities));
            }
        }

        public List<Member> members() { return members; }
        public Optional<Member> find(long sdkId) { return Optional.ofNullable(index.get(sdkId)); }
        public Optional<Member> writer(int shardId) {
            return shardId < 0 || shardId >= writers.length ? Optional.empty() : Optional.ofNullable(writers[shardId]);
        }
        public List<Integer> shards(long sdkId) {
            var member = index.get(sdkId);
            if (member == null) return List.of();
            var mask = masks.get(sdkId);
            return mask == null ? List.of(member.shardId) : mask.stream().boxed().toList();
        }
    }

    private final BlobClient client;
    private final int namespaceId;
    private final BlobName group;
    private final int shardCount;

    PluginTopology(BlobClient client, int namespaceId, BlobName group, int shardCount) {
        if (shardCount < 1 || shardCount > 65535) throw new IllegalArgumentException("Expected 1..65535 shards");
        this.client = client;
        this.namespaceId = namespaceId;
        this.group = group;
        this.shardCount = shardCount;
    }

    /** Prepare a manual registration. Call join on the same ticket after an uncertain result. */
    public Ticket ticket(int ipv4, int port, boolean readOnly, int ttlMs, Placement placement) {
        return new Ticket(ipv4, port, readOnly, ttlMs, placement);
    }

    /** A single registration attempt. Explicit renewals are serialized. Close leaves a joined registration. */
    public final class Ticket implements AutoCloseable {
        private final int ipv4, port, ttlMs, capabilities;
        private final boolean readOnly;
        private final char[] ids;
        private final byte[] incarnation = new byte[32];
        private final long[] fields = new long[4];
        private boolean closed;

        private Ticket(int ipv4, int port, boolean readOnly, int ttlMs, Placement placement) {
            if (port < 1 || port > 65535 || ttlMs <= 0) throw new IllegalArgumentException("Invalid port or TTL");
            this.ipv4 = ipv4;
            this.port = port;
            this.readOnly = readOnly;
            this.ttlMs = ttlMs;
            this.capabilities = placement.capabilities;
            this.ids = placement.nativeIds(shardCount);
        }
        public synchronized long sdkId() { return fields[0]; }
        public synchronized long sequence() { return fields[1]; }
        public synchronized int shardId() { return (int)fields[2]; }
        public synchronized long remainingMs() { return fields[3]; }
        public synchronized Ticket join() {
            if (closed) throw new BlobException(BlobStatus.CLOSED, 0);
            client.use(p -> {
                Native.join(p, namespaceId, group.nativeBytes(), shardCount, ipv4, port, readOnly, ttlMs,
                            ids, capabilities, incarnation, fields);
                return null;
            });
            return this;
        }
        private void update(boolean leave) {
            if (closed || sdkId() == 0) throw new BlobException(BlobStatus.CLOSED, 0);
            client.use(p -> {
                Native.updateTicket(p, namespaceId, group.nativeBytes(), shardCount, incarnation, fields, leave);
                return null;
            });
        }
        public synchronized void renew() { update(false); }
        public synchronized void leave() {
            if (!closed && sdkId() != 0) update(true);
            closed = true;
        }
        @Override public void close() { leave(); }
    }

    /** Register a managed TCP peer with on-demand route discovery. */
    public PeerConnection openPeer(PeerConnection.Options options, Placement placement, PeerConnection.Handler handler) {
        return open(false, options, placement, handler);
    }
    /** Warm the routes during open, then refresh them in the background. */
    public PeerConnection openPeerWithBackgroundRoutes(PeerConnection.Options options, Placement placement,
                                                        PeerConnection.Handler handler) {
        return open(true, options, placement, handler);
    }
    private PeerConnection open(boolean background, PeerConnection.Options options, Placement placement,
                                PeerConnection.Handler handler) {
        return client.openPeer(p -> new PeerConnection(client, p, namespaceId, group, shardCount, options,
                                                        placement, handler, background));
    }

    public Snapshot list() {
        var members = new Members();
        client.use(p -> {
            Native.listTopology(p, namespaceId, group.nativeBytes(), shardCount, members);
            return null;
        });
        return new Snapshot(shardCount, members);
    }
}
