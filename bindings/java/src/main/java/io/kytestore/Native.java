package io.kytestore;

import java.nio.ByteBuffer;

final class Native {
    static { System.loadLibrary("kytestore_java"); }
    private Native() {}

    static native String label(int code);
    static native long fromFile(byte[] path);
    static native long connectWithConnectionPool(byte[] seeds, int requestTimeout, int sourceTimeout, int cooldown, long memory,
                               int threads, int inflight, int readTimeout, int writeTimeout, int connections, int batch,
                               int transportProtocol, int maxSge, int directDepth, byte[] cacheDir, long cacheBytes,
                               int blockBytes, int cachePolicy, int cpuBudget, int connectionIdleTimeoutMs);
    static native void probeAndSetParams(long client, int[] values);
    static native void releaseClient(long client);
    static native void create(long client, byte[] name, long capacity, int type, int replicas, int dataUnits,
                              int parityUnits, int stripeSize, long expectedSize, int namespaceId, long[] id);
    static native void lookup(long client, byte[] name, int namespaceId, long[] id);
    static native void link(long client, long high, long low, byte[] name);
    static native void rename(long client, long high, long low, byte[] oldName, byte[] newName, boolean replace);
    static native void unlink(long client, long high, long low, byte[] name);
    static native boolean checkedUnlinkByPrefix(long client, int namespaceId, byte[] prefix, int pageSize, int concurrency,
                                         int maxPages, byte[] afterName, long[] fields, byte[][] nextAfter,
                                         java.util.function.LongSupplier guard);
    static native void estimateBlobUsage(long capacity, long end, long first, long links, int type, int replicas,
                                          int data, int parity, int stripe, long[] result);
    static native void namespaceUsage(long client, int namespaceId, long[] result);
    static native boolean list(long client, int namespaceId, long high, long low, byte[] prefix, byte[] after, byte[][] names, long[] ids);
    static native void createNamespace(long client, int id, byte[] name, byte[] description);
    static native void renameNamespace(long client, int id, byte[] name);
    static native void softDeleteNamespace(long client, int id);
    static native boolean listNamespaces(long client, int afterId, int[] ids, byte[][] names, byte[][] descriptions,
                                         boolean[] deleted);
    static native void stat(long client, long high, long low, long[] fields);
    static native void truncate(long client, long high, long low, long length);
    static native void discard(long client, long high, long low, long[] ranges);
    static native long ftruncate(long client, long high, long low, long before);
    static native void delete(long client, long high, long low);
    static native byte[] configJson(long client);
    static native String metrics(long client);
    static native void changeLease(long client, int ns, byte[] resource, int action, long owner, long fence,
                                    int ttlMs, long high, long low, long[] state);
    static native void batchRenewLeases(long client, int ns, byte[][] resources, long[] grants, int ttlMs,
                                        int timeoutMs, long[] results);
    static native void leaseHeads(long client, int ns, byte[] resource, long owner, long fence,
                                  byte[] directory, long[] ids, long high, long low, long[] heads);

    static native long readAssignments(long client, int ns, byte[] directory, ResourceTopology.Groups groups);
    static native long applyAssignments(long client, int ns, byte[] directory, long revision, byte[] request,
                                        long[] resources, byte[][] from, byte[][] to);

    static native void join(long client, int ns, byte[] group, int shards, int ipv4, int port, boolean readOnly,
                             int ttlMs, char[] placement, int capabilities, byte[] incarnation, long[] ticket);
    static native void updateTicket(long client, int ns, byte[] group, int shards, byte[] incarnation, long[] ticket,
                                     boolean leave);
    static native void listTopology(long client, int ns, byte[] group, int shards, PluginTopology.Members members);

    static native void validatePeer(int[] options);
    static native long openPeer(long client, int ns, byte[] group, int shards, int[] options, char[] placement,
                                 int capabilities, boolean background, PeerConnection.Dispatcher dispatcher);
    static native void peerInfo(long peer, long[] info);
    static native void peerIngress(long peer, long[] snapshot);
    static native void cachedWriters(long peer, int first, long[] ids);
    static native void cachedWriterMembers(long peer, int first, int count, PluginTopology.Members members);
    static native void cachedTopology(long peer, PluginTopology.Members members);
    static native void peerCallAsync(long peer, long destination, byte[] request, IoRequest.Peer owner);
    static native byte[] peerCall(long peer, long destination, byte[] request);
    static native void stopHeartbeat(long peer);
    static native void closePeer(long peer);

    static native long openMode(long client, long high, long low, int mode);
    static native void closeHandle(long handle);
    static native void releaseHandle(long handle);
    static native void syncBlobMetaAsync(long handle, IoRequest<?> request, ByteBuffer result);
    static native void closeAsync(long handle, IoRequest<?> request, ByteBuffer result);

    static native void append(long handle, ByteBuffer data, int timeout, IoRequest<?> request, ByteBuffer result);
    static native void pread(long handle, long offset, ByteBuffer data, int timeout, IoRequest<?> request, ByteBuffer result);
    static native void multiPread(long handle, long[] offsets, int[] lengths, ByteBuffer data, int timeout,
                                 IoRequest<?> request, ByteBuffer result);
    static native void deliverNext();
}
