import io.kytestore.BlobClient;
import io.kytestore.BlobException;
import io.kytestore.BlobHandle;
import io.kytestore.BlobId;
import io.kytestore.BlobName;
import io.kytestore.BlobStatus;
import io.kytestore.LeaseClient;
import io.kytestore.PeerConnection;
import io.kytestore.PluginTopology;
import io.kytestore.ResourceTopology;
import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class JavaBlobContract {
    static void check(boolean condition) {
        if (!condition) throw new AssertionError();
    }

    static void fails(int code, Runnable operation) {
        try {
            operation.run();
        } catch (BlobException error) {
            if (error.status().code() != code || error.status().causeCode() != BlobStatus.OK)
                throw new AssertionError("Expected SDK status " + code + ", received " + error.status(), error);
            return;
        } catch (CompletionException completion) {
            if (completion.getCause() instanceof BlobException error && error.status().code() == code) return;
            throw completion;
        }
        throw new AssertionError("Expected SDK status " + code);
    }

    static void invalid(Runnable operation) {
        try {
            operation.run();
            throw new AssertionError("Expected an invalid Java argument");
        } catch (IllegalArgumentException expected) { }
    }

    static void local() throws Exception {
        // The status is part of the serialized exception, including the native cause.
        try (var stream = new ObjectOutputStream(new ByteArrayOutputStream())) {
            stream.writeObject(new BlobException(BlobStatus.OUTCOME_UNKNOWN, BlobStatus.IO_TIMEOUT));
        }
        var usage = BlobClient.estimateBlobUsage(new BlobClient.Stat(100, 13, 8, 2,
            BlobClient.Protection.REPLICA, 3, 0, 0, 0));
        check(usage.logicalBytes() == 5 && usage.physicalBytes() >= 15);
        fails(BlobStatus.INVALID_ARGUMENT, () -> BlobClient.estimateBlobUsage(new BlobClient.Stat(100, 5, 8, 2,
            BlobClient.Protection.REPLICA, 3, 0, 0, 0)));
        invalid(() -> BlobClient.estimateBlobUsage(new BlobClient.Stat(100, 13, 8, 2,
            BlobClient.Protection.REPLICA, 65537, 0, 0, 0)));
        var cache = new BlobClient.ChunkCache(Path.of("/unused"), 1 << 20, 4097, BlobClient.ChunkCache.Policy.LRU);
        var cached = BlobClient.Options.DEFAULT.withChunkCache(cache).withRdmaParams(3, 1)
            .withTransportProtocol(BlobClient.TransportProtocol.kTCP);
        check(cached.chunkCache().equals(cache) && cached.rdmaMaxSge() == 3);
        fails(BlobStatus.INVALID_ARGUMENT, () -> BlobClient.connect("127.0.0.1:1", cached));
        fails(BlobStatus.INVALID_ARGUMENT, () -> new PeerConnection.Options(0, false).validate());
        new PeerConnection.Options(0x7f000001, true).validate();
        var hex = "8000000000000000ffffffffffffffff";
        check(BlobId.parse(hex).equals(new BlobId(Long.MIN_VALUE, -1)) && BlobId.parse(hex).toString().equals(hex));
        byte[] raw = {(byte)0xff};
        var name = BlobName.ofBytes(raw);
        raw[0] = 1;
        check(name.bytes()[0] == (byte)0xff);
        check(new BlobStatus(BlobStatus.OUTCOME_UNKNOWN, BlobStatus.IO_TIMEOUT).toString().equals("outcome_unknown (io_timeout)"));
        fails(BlobStatus.INVALID_ARGUMENT, () -> BlobClient.connect("invalid"));
        var options = new BlobClient.Options(0, 0, 0, 0, 65, 0, 0, 0, 0, 0);
        fails(BlobStatus.INVALID_ARGUMENT, () -> BlobClient.connect("127.0.0.1:1", options));
        var budget = BlobClient.Options.DEFAULT.withConnectionPool(0, 37).withResources(3, 256L << 20)
            .withRdmaParams(0, 0).withChunkCache(BlobClient.ChunkCache.DISABLED)
            .withTransportProtocol(BlobClient.TransportProtocol.kTCP);
        check(budget.cpuBudget() == 3 && budget.maxMemoryBytes() == 256L << 20);
        try (var client = BlobClient.connect("127.0.0.1:1", budget)) {
            check(client.configJson().contains("\"name\":\"io-threads\",\"value\":\"3\""));
            check(client.configJson().contains("\"name\":\"control-threads\",\"value\":\"0\""));
            check(client.configJson().contains("\"name\":\"worker-limit\",\"value\":\"3\""));
            check(client.configJson().contains("\"name\":\"connections-per-disk\",\"value\":\"18\""));
            check(client.configJson().contains("\"name\":\"connection-idle-timeout-ms\",\"value\":\"37\""));
        }
        try (var client = BlobClient.connect("127.0.0.1:1", budget.withConnectionPool(32, 0))) {
            check(client.configJson().contains("\"name\":\"connections-per-disk\",\"value\":\"32\""));
            check(client.configJson().contains("\"name\":\"connection-idle-timeout-ms\",\"value\":\"1000\""));
        }
        try {
            budget.withResources(-1, 256L << 20);
            throw new AssertionError("Negative CPU budget accepted");
        } catch (IllegalArgumentException expected) { }
        invalid(() -> budget.withConnectionPool(-1, 37));
        invalid(() -> budget.withConnectionPool(0, -1));
        var rdma = BlobClient.Options.DEFAULT.withTransportProtocol(BlobClient.TransportProtocol.kRDMA);
        check(rdma.rdmaMaxSge() == 0 && rdma.rdmaDirectDepth() == 0);
        var capped = BlobClient.Options.DEFAULT.withRdmaParams(7, 3)
            .withTransportProtocol(BlobClient.TransportProtocol.kRDMA);
        check(capped.rdmaMaxSge() == 7 && capped.rdmaDirectDepth() == 3);
        try {
            rdma.withRdmaParams(0, -1);
            throw new AssertionError("Negative RDMA depth accepted");
        } catch (IllegalArgumentException expected) { }
        check(BlobClient.Options.DEFAULT.transportProtocol() == BlobClient.TransportProtocol.kTCP);
        check(rdma.transportProtocol() == BlobClient.TransportProtocol.kRDMA);
        try (var client = BlobClient.connect("127.0.0.1:1", rdma)) {
            check(client.configJson().contains("connections-per-disk"));
            check(client.metrics().contains("# TYPE"));
        }
        Path config = Files.createTempFile("kytestore-java", ".yml");
        try {
            Files.writeString(config, "coordinator-endpoints:\n  - \"127.0.0.1:1\"\n");
            var client = BlobClient.fromFile(config);
            check(client.metrics().contains("# TYPE"));
            var invalid = client.unlinkByPrefix(BlobClient.DEFAULT_NAMESPACE_ID, BlobName.EMPTY);
            check(invalid.status().equals(new BlobStatus(BlobStatus.INVALID_ARGUMENT, BlobStatus.OK)));
            check(invalid.unlinked() == 0 && invalid.missing() == 0 && invalid.failed() == 0);
            try {
                client.unlinkByPrefix(65537, BlobName.of("j/"));
                throw new AssertionError("Namespace ID narrowed to the default namespace");
            } catch (IllegalArgumentException expected) { }
            try {
                client.probeAndSetParams();
                throw new AssertionError("TCP-only SDK accepted an RDMA probe");
            } catch (BlobException error) {
                check(error.status().code() == BlobStatus.INVALID_ARGUMENT || error.status().code() == BlobStatus.UNSUPPORTED);
            }
            check(BlobClient.resolveNamespaceId(0) == BlobClient.DEFAULT_NAMESPACE_ID);
            invalid(() -> client.unlinkByPrefix(0, BlobName.of("j/")));
            invalid(() -> client.createNamespace(0, "invalid"));
            var group = BlobName.of("local");
            invalid(() -> client.topology(1, group, 65536));
            invalid(() -> client.resourceTopology(65537));
            invalid(() -> client.leases(-1));
            var directory = client.topology(1, group, 65535);
            invalid(() -> directory.ticket(1, 1, false, 1000, new PluginTopology.Placement(List.of(65535), 0)));
            invalid(() -> directory.ticket(1, 1, false, 1000, new PluginTopology.Placement(List.of(1, 1), 0)));
            var leases = client.leases(1);
            invalid(() -> leases.inspectHeads(group, new long[1025]));
            invalid(() -> leases.batchRenew(List.of(), 500, 200));
            var map = client.resourceTopology(1);
            invalid(() -> map.transferResources(0, group, BlobName.EMPTY, group, new long[1025]));
            client.close();
            client.close();
            fails(BlobStatus.CLOSED, () -> leases.inspect(group));
            fails(BlobStatus.CLOSED, map::readAssignments);
            fails(BlobStatus.CLOSED, directory::list);
            fails(BlobStatus.CLOSED, () -> client.getNamespaceUsage(1));
            fails(BlobStatus.CLOSED, client::metrics);
            fails(BlobStatus.CLOSED, client::probeAndSetParams);
            fails(BlobStatus.CLOSED, () -> client.unlinkByPrefix(1, BlobName.of("j/")));
        } finally { Files.delete(config); }
        fails(BlobStatus.NOT_FOUND, () -> BlobClient.fromFile(config));
    }

    static void leases(BlobClient client, int ns, BlobId id) {
        var api = client.leases(ns);
        var key = BlobName.of("java/lock");
        var dir = BlobName.of("java/heads");
        var grant = api.acquire(key, 91, 30000);
        check(grant.owner() == 91 && grant.fence() != 0 && grant.head().isEmpty());
        fails(BlobStatus.BUSY, () -> api.acquire(key, 92, 30000));
        var renewed = api.renew(key, grant, 30000);
        check(renewed.fence() == grant.fence() && renewed.expiresUs() >= grant.expiresUs());
        api.publishHead(key, renewed, id);
        var live = new LeaseClient.Renewal(key, renewed);
        var stale = new LeaseClient.Renewal(BlobName.of("unowned"), renewed);
        var results = api.batchRenew(List.of(stale, live), 30000, 5000);
        check(results.size() == 2 && results.get(0).status().code() == BlobStatus.CONFLICT);
        check(results.get(0).state().isEmpty() && results.get(1).status().code() == BlobStatus.OK);
        check(results.get(1).state().orElseThrow().head().orElseThrow().equals(id));
        fails(BlobStatus.INVALID_ARGUMENT, () -> api.batchRenew(List.of(live, live), 30000, 5000));
        fails(BlobStatus.INVALID_ARGUMENT, () -> api.bindHeads(key, renewed, dir, 1, 1));
        var bound = api.bindHeads(key, renewed, dir, 0, -1L);
        check(bound.size() == 2 && bound.get(0).isEmpty() && bound.get(1).isEmpty());
        api.publishBoundHead(key, renewed, dir, -1L, id);
        api.release(key, renewed);
        var released = api.inspect(key);
        check(released.owner() == 0 && released.head().orElseThrow().equals(id));
        var heads = api.inspectHeads(dir, 0, 1, -1L);
        check(heads.get(0).isEmpty() && heads.get(1).isEmpty() && heads.get(2).orElseThrow().equals(id));
        var successor = api.acquire(key, 92, 30000);
        check(successor.fence() != grant.fence());
        fails(BlobStatus.CONFLICT, () -> api.publishBoundHead(key, renewed, dir, 0, id));
        fails(BlobStatus.CONFLICT, () -> api.publishHead(key, grant, id));
        check(api.bindHeads(key, successor, dir, -1L).get(0).orElseThrow().equals(id));
        api.release(key, successor);
    }

    static void assignments(BlobClient client, int ns) {
        var dir = BlobName.of("assignments");
        var api = client.resourceTopology(ns, dir);
        var a = BlobName.of("A");
        var b = BlobName.ofBytes(new byte[]{'B', (byte)0xff});
        check(api.readAssignments().revision() == 0);
        var initial = List.of(new ResourceTopology.Change(0, BlobName.EMPTY, a),
                              new ResourceTopology.Change(5, BlobName.EMPTY, b),
                              new ResourceTopology.Change(6, BlobName.EMPTY, b));
        check(api.applyAssignments(0, BlobName.of("seed"), initial) == 1);
        fails(BlobStatus.CONFLICT, () -> api.transferResources(1, BlobName.of("wrong"), b, a, 5, 0));
        var before = api.readAssignments();
        check(before.revision() == 1 && before.resourcesOf(b).orElseThrow().equals(List.of(5L, 6L)));
        var move = BlobName.of("move");
        check(api.transferResources(1, move, b, a, 6, 5) == 2);
        check(api.transferResources(1, move, b, a, 6, 5) == 2);
        fails(BlobStatus.CONFLICT, () -> api.transferResources(1, move, b, a, 5));
        var after = api.readAssignments();
        check(after.revision() == 2 && after.ownerOf(5).orElseThrow().equals(a));
        check(after.ownerGroups().get(a).equals(List.of(0L, 5L, 6L)));
        check(after.resourcesOf(b).orElseThrow().isEmpty() && after.resourcesOf(dir).isEmpty());
        check(before.ownerOf(5).orElseThrow().equals(b));
        check(client.resourceTopology(0, dir).readAssignments().ownerGroups().isEmpty());
        check(api.transferResources(2, BlobName.of("release"), a, BlobName.EMPTY, 6) == 3);
        check(api.readAssignments().ownerOf(6).isEmpty());
    }

    static final int LOOPBACK = 0x7f000001;
    static void topology(BlobClient client, int ns) {
        var api = client.topology(ns, BlobName.of("manual"), 65535);
        var shards = new PluginTopology.Placement(List.of(65534, 0, 8, 7), 255);
        try (var writer = api.ticket(LOOPBACK, 41001, false, 30000, shards).join();
             var reader = api.ticket(LOOPBACK, 41002, true, 30000, shards).join()) {
            var id = writer.sdkId();
            check(id != 0 && writer.join().sdkId() == id && writer.shardId() == 0);
            writer.renew();
            check(writer.sequence() == 1 && writer.remainingMs() > 0);
            fails(BlobStatus.CONFLICT, () -> api.ticket(LOOPBACK, 41003, false, 30000,
                new PluginTopology.Placement(List.of(3, 8), 0)).join());
            var view = api.list();
            check(view.members().size() == 2 && view.writer(3).isEmpty());
            check(view.find(reader.sdkId()).orElseThrow().readOnly());
            check(view.shards(id).equals(List.of(0, 7, 8, 65534)));
            var high = view.writer(65534).orElseThrow();
            check(high.sdkId() == id && high.capabilities() == 255 && high.shardId() == 65534);
            writer.leave();
            check(api.list().writer(8).isEmpty() && view.writer(8).isPresent());
            fails(BlobStatus.CLOSED, writer::renew);
        }
        check(api.list().members().isEmpty());
    }

    static void peers(BlobClient client, BlobClient other, int ns) throws Exception {
        var group = BlobName.of("java-peers");
        var placement = new PluginTopology.Placement(List.of(0, 2), 37);
        var writerOptions = new PeerConnection.Options(LOOPBACK, LOOPBACK, 0, false, 9000, 30000,
                                                       5000, 250, 8, 2, 8, 2, 4096);
        var readerOptions = new PeerConnection.Options(LOOPBACK, LOOPBACK, 0, true, 9000, 30000,
                                                       5000, 250, 8, 2, 8, 2, 4096);
        var from = new AtomicLong();
        var self = new AtomicReference<PeerConnection>();
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        PeerConnection.Handler echo = (source, request) -> {
            from.set(source);
            if (request.length == 1) {
                switch (request[0]) {
                    case 1 -> throw new BlobException(BlobStatus.CONFLICT, BlobStatus.IO_TIMEOUT);
                    case 2 -> throw new IllegalStateException("injected handler failure");
                    case 3 -> self.get().close();
                    case 4 -> {
                        entered.countDown();
                        try { check(resume.await(4, TimeUnit.SECONDS)); }
                        catch (InterruptedException e) { throw new AssertionError(e); }
                    }
                    case 5 -> { return new byte[4097]; }
                    default -> { }
                }
            }
            return request;
        };
        var topology = client.topology(ns, group, 3);
        try (var writer = topology.openPeer(writerOptions, placement, echo)) {
            self.set(writer);
            check(writer.ingress().limit() == 2 && writer.ingress().active() == 0);
            long destination = writer.info().sdkId();
            check(writer.info().port() > 0 && writer.info().shardId() == 0);
            fails(BlobStatus.BUSY, client::close);
            fails(BlobStatus.UNSUPPORTED, writer::cachedTopology);
            fails(BlobStatus.CONFLICT, () -> topology.openPeer(writerOptions, placement, echo));
            var reader = other.topology(ns, group, 3).openPeerWithBackgroundRoutes(readerOptions, placement,
                                                                                   (source, data) -> data);
            try (reader) {
                long sender = reader.info().sdkId();
                check(sender != destination && reader.cachedWriter(2) == destination);
                check(Arrays.equals(reader.cachedWriters(0, 3), new long[]{destination, 0, destination}));
                var members = reader.cachedWriterMembers(0, 3);
                check(members.get(1).sdkId() == 0 && members.get(2).capabilities() == 37);
                var view = reader.cachedTopology();
                check(view.find(sender).orElseThrow().readOnly() && view.shards(sender).equals(List.of(0, 2)));
                check(view.writer(2).orElseThrow().equals(members.get(2)));
                fails(BlobStatus.NOT_FOUND, () -> reader.cachedWriter(1));
                invalid(() -> reader.cachedWriters(2, 2));
                var bytes = new byte[]{0, (byte)0xff, 41};
                check(Arrays.equals(reader.call(destination, bytes), bytes) && from.get() == sender);
                check(reader.call(destination, new byte[0]).length == 0 && reader.info().connectionsOpened() == 1);
                try {
                    reader.call(destination, new byte[]{1});
                    throw new AssertionError("Handler error lost");
                } catch (BlobException error) {
                    check(error.status().equals(new BlobStatus(BlobStatus.CONFLICT, BlobStatus.IO_TIMEOUT)));
                }
                fails(BlobStatus.INTERNAL, () -> reader.call(destination, new byte[]{2}));
                fails(BlobStatus.BUSY, () -> reader.call(destination, new byte[]{3}));
                fails(BlobStatus.REQUEST_TOO_LARGE, () -> reader.call(destination, new byte[4097]));
                fails(BlobStatus.REQUEST_TOO_LARGE, () -> reader.call(destination, new byte[]{5}));
                check(Arrays.equals(writer.call(sender, bytes), bytes));
                var requests = new ArrayList<CompletableFuture<byte[]>>();
                for (int i = 0; i < 8; ++i) {
                    var input = bytes.clone();
                    requests.add(reader.callAsync(destination, input));
                    input[0] = 1;
                }
                for (var future : requests) check(Arrays.equals(future.get(3, TimeUnit.SECONDS), bytes));
                check(reader.callAsync(destination, new byte[0]).get(3, TimeUnit.SECONDS).length == 0);
                var largest = new byte[4096];
                largest[4095] = 99;
                check(Arrays.equals(reader.callAsync(destination, largest).get(3, TimeUnit.SECONDS), largest));
                fails(BlobStatus.REQUEST_TOO_LARGE, () -> reader.callAsync(destination, new byte[4097]));
                try {
                    reader.callAsync(destination, new byte[]{1}).join();
                    throw new AssertionError("Async handler error lost");
                } catch (CompletionException completion) {
                    check(completion.getCause() instanceof BlobException error &&
                          error.status().equals(new BlobStatus(BlobStatus.CONFLICT, BlobStatus.IO_TIMEOUT)));
                }
                for (int i = 0; i < 64; ++i) check(Arrays.equals(reader.call(destination, bytes), bytes));

                // A close racing a blocked request must stop admission and retain the native peer until completion.
                var request = CompletableFuture.supplyAsync(() -> reader.call(destination, new byte[]{4}));
                check(entered.await(3, TimeUnit.SECONDS));
                var closing = CompletableFuture.runAsync(reader::close);
                try {
                    var incoming = writer.ingress();
                    check(incoming.connections() >= 1 && incoming.active() >= 1);
                    check(incoming.peak() >= incoming.active() && incoming.peak() <= incoming.limit());
                    check(incoming.callbackThreads() >= 1 && incoming.callbackThreads() <= incoming.limit());
                    check(incoming.dispatched() > 0 && incoming.rejected() == 0);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    for (;;) {
                        try { reader.info(); }
                        catch (BlobException e) {
                            check(e.status().code() == BlobStatus.CLOSED);
                            break;
                        }
                        check(System.nanoTime() < deadline);
                        Thread.sleep(5);
                    }
                    check(!closing.isDone());
                    fails(BlobStatus.BUSY, other::close);
                } finally { resume.countDown(); }
                check(Arrays.equals(request.get(3, TimeUnit.SECONDS), new byte[]{4}));
                closing.get(3, TimeUnit.SECONDS);
            }
            fails(BlobStatus.CLOSED, reader::info);
            fails(BlobStatus.CLOSED, reader::ingress);
            fails(BlobStatus.CLOSED, () -> reader.callAsync(destination, new byte[0]));
            writer.stopHeartbeat();
            writer.stopHeartbeat();
            fails(BlobStatus.CLOSED, () -> writer.call(destination, new byte[0]));
        }
        check(topology.list().members().isEmpty());
    }

    static void checkCacheAndPeers(String endpoints, BlobClient client, int ns, BlobId id) throws Exception {
        Path root = Files.createTempDirectory("sdk-cache-");
        var cache = new BlobClient.ChunkCache(root, 1 << 20, 8192, BlobClient.ChunkCache.Policy.LRU);
        try (var other = BlobClient.connect(endpoints, BlobClient.Options.DEFAULT.withChunkCache(cache))) {
            check(other.metrics().contains("kytestore_sdk_chunk_cache_used_bytes"));
            check(!client.metrics().contains("kytestore_sdk_chunk_cache_used_bytes"));
            try (var reader = other.open(id, BlobClient.Mode.READ_ONLY)) {
                check(Arrays.equals(reader.pread(0, 3, 5000), new byte[]{1, 2, 3}));
            }
            peers(client, other, ns);
        } finally {
            try (var paths = Files.walk(root)) {
                for (Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) Files.delete(path);
            }
        }
    }

    static void live(String endpoints, boolean installed) throws Exception {
        var source = BlobName.of("release/java-🪁");
        var binary = BlobName.ofBytes(new byte[]{'j','/',(byte)0xff});
        var renamed = BlobName.of("release/java-renamed");
        var options = BlobClient.CreateOptions.replicated(1 << 20, 1);
        try (var client = BlobClient.connect(endpoints)) {
            int ns = 321;
            fails(BlobStatus.NAMESPACE_NOT_FOUND, () -> client.create(source, options, ns));
            fails(BlobStatus.NAMESPACE_NOT_FOUND, () -> client.getNamespaceUsage(ns));
            client.createNamespace(ns, "java-orders", "订单🪁");
            var opaque = BlobName.ofBytes(new byte[]{'n', (byte)0xfe});
            client.createNamespace(ns + 1, opaque, binary);
            client.renameNamespace(ns + 1, binary);
            check(client.listNamespaceBytes(ns, 1).entries().equals(
                List.of(new BlobClient.NamespaceBytes(ns + 1, binary, binary, false))));
            var scoped = client.create(source, options, ns);
            var id = client.create(source, options, 0);
            check(client.lookup(source, 0).equals(id));
            check(client.getNamespaceUsage(0).equals(client.getNamespaceUsage()));
            check(scoped.namespaceId() == ns && client.lookup(source, ns).equals(scoped));
            var tenantPage = client.list(BlobName.EMPTY, BlobName.EMPTY, 1, ns);
            var defaultPage = client.list(source, BlobName.EMPTY, 1, 0);
            check(!tenantPage.hasMore() && tenantPage.entries().equals(List.of(new BlobClient.Binding(source, scoped))));
            check(!defaultPage.hasMore() && defaultPage.entries().equals(List.of(new BlobClient.Binding(source, id))));

            client.hardLink(id, binary);
            client.hardLink(scoped, binary);
            try (var handle = client.open(scoped, BlobClient.Mode.APPEND)) {
                handle.append(new byte[]{1, 2, 3}, 5000);
            }
            var estimate = BlobClient.estimateBlobUsage(client.stat(scoped));
            check(estimate.logicalBytes() == 3 && client.getNamespaceUsage(ns).equals(estimate));
            leases(client, ns, scoped);
            assignments(client, ns);
            topology(client, ns);
            checkCacheAndPeers(endpoints, client, ns, scoped);
            var sibling = BlobName.ofBytes(new byte[]{'j','/',(byte)0xff,'x'});
            client.hardLink(scoped, sibling);
            var prefix = BlobName.of("j/");
            var guard = new AtomicInteger();
            var stop = new BlobStatus(BlobStatus.CONFLICT, BlobStatus.IO_TIMEOUT);
            var partial = client.unlinkByPrefix(ns, prefix, new BlobClient.UnlinkOptions(1, 1, 0, BlobName.EMPTY),
                () -> guard.incrementAndGet() == 1 ? new BlobStatus(BlobStatus.OK, 0) : stop);
            check(partial.status().equals(stop) && partial.unlinked() == 1 && partial.hasMore());
            check(partial.nextAfter().equals(binary) && client.lookup(sibling, ns).equals(scoped));
            client.hardLink(scoped, binary);
            var blocked = client.unlinkByPrefix(ns, prefix, BlobClient.UnlinkOptions.DEFAULT, () -> {
                fails(BlobStatus.BUSY, client::close);
                throw new BlobException(BlobStatus.BUSY, 0);
            });
            check(blocked.status().code() == BlobStatus.BUSY && blocked.unlinked() == 0);
            var firstUnlink = client.unlinkByPrefix(ns, prefix, new BlobClient.UnlinkOptions(1, 1, 1, BlobName.EMPTY));
            check(firstUnlink.status().code() == BlobStatus.OK && firstUnlink.unlinked() == 1 && firstUnlink.hasMore());
            check(firstUnlink.nextAfter().equals(binary) && client.lookup(binary).equals(id));
            fails(BlobStatus.NOT_FOUND, () -> client.lookup(binary, ns));
            // Rebinding the cursor name must leave it outside the resumed scan.
            client.hardLink(scoped, binary);
            var tail = client.unlinkByPrefix(ns, prefix, new BlobClient.UnlinkOptions(0, 0, 0, firstUnlink.nextAfter()));
            check(tail.status().code() == BlobStatus.OK && tail.unlinked() == 1 && !tail.hasMore());
            check(tail.nextAfter().equals(BlobName.EMPTY));
            check(client.lookup(binary, ns).equals(scoped) && client.lookup(source, ns).equals(scoped));
            fails(BlobStatus.NOT_FOUND, () -> client.lookup(sibling, ns));
            client.unlink(scoped, binary);

            client.renameNamespace(ns, "java-sales");
            client.softDeleteNamespace(ns);
            var registry = client.listNamespaces(ns - 1, 1);
            check(registry.entries().equals(List.of(new BlobClient.Namespace(ns, "java-sales", "订单🪁", true))));
            var late = client.create(BlobName.of("late"), options, ns);
            client.delete(late);
            client.delete(scoped);
            check(id.namespaceId() == BlobClient.DEFAULT_NAMESPACE_ID);
            check(client.lookup(source).equals(id));
            fails(BlobStatus.ALREADY_EXISTS, () -> client.create(source, options));
            var page = client.listNames(id, BlobName.EMPTY, 1);
            check(page.hasMore() && page.entries().equals(List.of(binary)));
            check(client.listNames(id, binary, 1).entries().equals(List.of(source)));
            check(client.list(BlobName.of("j/"), BlobName.EMPTY, 1).entries().equals(List.of(new BlobClient.Binding(binary, id))));
            client.rename(id, source, renamed, BlobClient.RenameMode.NO_REPLACE);
            check(client.stat(id).linkCount() == 2);
            client.unlink(id, binary);

            byte[] first = {0, (byte)255, 2, 3};
            try (var writer = client.open(id, BlobClient.Mode.APPEND)) {
                fails(BlobStatus.BUSY, client::close);
                check(writer.append(first, 5000).equals(new BlobHandle.AppendResult(0, 4)));
                byte[] next = {4, 5};
                var second = writer.appendAsync(next, 5000);
                next[0] = 88;
                var publication = writer.syncBlobMetaAsync();
                var third = writer.appendAsync(new byte[]{6}, 5000);
                check(writer.syncBlobMeta() == 7 && third.join().offset() == 6);
                check(publication.isDone() && second.isDone() && second.join().offset() == 4);
                check(publication.get(10, TimeUnit.SECONDS) == 6);
                var again = writer.syncBlobMetaAsync();
                var closing = writer.closeAsync();
                fails(BlobStatus.CLOSED, () -> writer.appendAsync(first));
                fails(BlobStatus.CLOSED, writer::syncBlobMetaAsync);
                closing.cancel(false);
                // The native close and its internal release survive cancellation of the first observer.
                writer.closeAsync().get(10, TimeUnit.SECONDS);
                check(again.get(10, TimeUnit.SECONDS) == 7);
            }
            check(client.stat(id).publishedEnd() == 7 && client.ftruncate(id, 0) == 0);
            byte[] expected = {0, (byte)255, 2, 3, 4, 5, 6};
            try (var ordered = client.open(id, BlobClient.Mode.READ_ONLY_ORDERED)) {
                var left = ordered.preadAsync(0, 4, 5000);
                ordered.multiPreadAsync(List.of(new BlobHandle.ReadRange(2, 1)), 5000).cancel(false);
                var failed = ordered.preadAsync(9, 1, 5000);
                var right = ordered.preadAsync(4, 3, 5000);
                check(Arrays.equals(right.join(), new byte[]{4, 5, 6}) && left.isDone());
                check(failed.isCompletedExceptionally());
                fails(BlobStatus.OUT_OF_RANGE, failed::join);
                check(Arrays.equals(left.join(), new byte[]{0, (byte)255, 2, 3}));
            }
            var reader = client.open(id, BlobClient.Mode.READ_ONLY);
            try (reader) {
                fails(BlobStatus.INVALID_ARGUMENT, reader::syncBlobMeta);
                fails(BlobStatus.INVALID_ARGUMENT, () -> reader.syncBlobMetaAsync().join());
                check(Arrays.equals(reader.pread(0, 100, 5000), expected));
                check(reader.preadAsync(7, 5).join().length == 0);
                fails(BlobStatus.OUT_OF_RANGE, () -> reader.preadAsync(8, 0).join());
                check(reader.multiPread(List.of()).ranges().isEmpty());
                var ranges = List.of(new BlobHandle.ReadRange(4, 20), new BlobHandle.ReadRange(8, 1),
                                     new BlobHandle.ReadRange(0, 2));
                var batch = reader.multiPreadAsync(ranges, 5000).join();
                check(batch.status().code() == BlobStatus.OUT_OF_RANGE);
                check(Arrays.equals(batch.ranges().get(0).bytes(), new byte[]{4,5,6}));
                check(batch.ranges().get(1).status().code() == BlobStatus.OUT_OF_RANGE && batch.ranges().get(1).bytes().length == 0);
                check(Arrays.equals(batch.ranges().get(2).bytes(), new byte[]{0,(byte)255}));
                fails(BlobStatus.REQUEST_TOO_LARGE, () -> reader.pread(0, (64 << 20) + 1));

                // Cancellation affects the Java observer. Other operations and close still drain in native order.
                reader.preadAsync(0, 4).cancel(false);
                var pending = reader.preadAsync(0, 7, 5000);
                var closed = pending.thenRun(reader::close);
                check(Arrays.equals(pending.get(10, TimeUnit.SECONDS), expected));
                closed.get(10, TimeUnit.SECONDS);
            }
            fails(BlobStatus.CLOSED, () -> reader.pread(0, 1));
            var detached = client.open(id, BlobClient.Mode.READ_ONLY);
            var reads = new ArrayList<CompletableFuture<byte[]>>();
            for (int i = 0; i < 16; i++) reads.add(detached.preadAsync(0, expected.length, 5000));
            detached.release();
            detached.release();
            for (var read : reads) check(Arrays.equals(read.get(10, TimeUnit.SECONDS), expected));
            var draining = client.open(id, BlobClient.Mode.READ_ONLY);
            var lastRead = draining.preadAsync(0, expected.length);
            var finalClose = draining.closeAsync();
            draining.close();
            finalClose.get(10, TimeUnit.SECONDS);
            check(Arrays.equals(lastRead.get(10, TimeUnit.SECONDS), expected));
            var cancelled = client.open(id, BlobClient.Mode.READ_ONLY);
            var inFlight = cancelled.preadAsync(0, expected.length);
            cancelled.closeAsync().cancel(false);
            cancelled.release();
            check(Arrays.equals(inFlight.get(10, TimeUnit.SECONDS), expected));
            client.truncate(id, 4);
            check(client.stat(id).publishedEnd() == 4);
            client.discard(id, List.of(new BlobClient.BlobRange(2, 1), new BlobClient.BlobRange(1, 1)));
            client.discard(id, 1, 1);
            try (var fresh = client.open(id, BlobClient.Mode.READ_ONLY)) {
                check(fresh.pread(0, 1)[0] == 0 && fresh.pread(3, 1)[0] == 3);
                fails(BlobStatus.RANGE_DISCARDED, () -> fresh.pread(0, 2));
            }
            client.discard(id, 0, 4);
            check(client.stat(id).publishedEnd() == 4);
            try (var fresh = client.open(id, BlobClient.Mode.READ_ONLY)) {
                fails(BlobStatus.RANGE_DISCARDED, () -> fresh.pread(0, 1));
            }
            client.delete(id);
            fails(BlobStatus.NOT_FOUND, () -> client.lookup(renamed));

            if (!installed) return;
            // The installed C++ sample produced this Blob through the same C ABI.
            var cpp = client.lookup(BlobName.of("release/blob_cpp-async"));
            try (var handle = client.open(cpp, BlobClient.Mode.READ_ONLY)) {
                check(Arrays.equals(handle.pread(0, 128), "hello from C++".getBytes(StandardCharsets.UTF_8)));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        local();
        if (args.length != 0) live(args[0], args.length == 1);
        System.out.println("PASS Java Blob contract");
    }
}
