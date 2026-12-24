package io.kytestore.neofs;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LeaseRecoverable;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.fs.permission.FsCreateModes;
import org.apache.hadoop.fs.permission.FsPermission;

/** Invoked by CTest and the plugin's isolated PostgreSQL and SPDK AIO fixture. */
public final class Contract {
    private static final URI ROOT = URI.create("neofs:///");
    private static final Path BASE = new Path("/java-contract");
    private static final Path COMMITTED = new Path(BASE, "published");
    private static final int SIZE = (2 << 20) + 139;

    private Contract() {}

    @FunctionalInterface interface Action { void run() throws Exception; }

    static <T extends Throwable> T expect(Class<T> type, Action action) throws Exception {
        try {
            action.run();
        } catch (Throwable error) {
            if (type.isInstance(error)) return type.cast(error);
            throw new AssertionError("Expected " + type.getName(), error);
        }
        throw new AssertionError("Missing " + type.getName());
    }

    private static byte[] payload() {
        byte[] bytes = new byte[SIZE];
        new Random(4917).nextBytes(bytes);
        return bytes;
    }

    private static void units(Configuration conf) throws Exception {
        assert FileSystem.getFileSystemClass("neofs", conf) == NeoFileSystem.class;
        expect(IllegalArgumentException.class, () -> NeoFileSystem.connect(ROOT, conf));
        Configuration invalid = config("127.0.0.1:1");
        invalid.setInt("fs.neofs.write.buffer.bytes", 4097);
        assert expect(NeoIOException.class, () -> NeoFileSystem.connect(ROOT, invalid)).getMessage().contains("unaligned");
        invalid.unset("fs.neofs.write.buffer.bytes");
        invalid.setLong("fs.neofs.read.ahead.budget.bytes", -1);
        expect(IllegalArgumentException.class, () -> NeoFileSystem.connect(ROOT, invalid));
        invalid.unset("fs.neofs.read.ahead.budget.bytes");
        invalid.setInt("fs.neofs.connections.per.peer", -1);
        expect(IllegalArgumentException.class, () -> NeoFileSystem.connect(ROOT, invalid));
        invalid.setInt("fs.neofs.connections.per.peer", 12);
        invalid.setInt("fs.neofs.peer.max.outbound", 11);
        assert expect(NeoIOException.class, () -> NeoFileSystem.connect(ROOT, invalid)).getMessage().contains("per_peer");
        assert Arrays.equals(Native.blocks(130, 64, 66, 64), new long[]{64, 2});
        assert Arrays.equals(Native.blocks(130, 64, 0, 1), new long[]{0, 1});
        expect(IllegalArgumentException.class, () -> Native.blocks(1, 0, 0, 1));
        FsPermission file = FsPermission.getFileDefault();
        NeoFileSystem.checkMode(FsCreateModes.applyUMask(file, FsPermission.getUMask(conf)), file, conf);
        expect(UnsupportedOperationException.class,
                () -> NeoFileSystem.checkMode(new FsPermission((short) 0600), file, conf));
        VectorContract.run();
        System.out.println("Java unit tests passed");
    }

    private static void directory(NeoFileSystem fs, NeoFileSystem reader, Configuration conf) throws Exception {
        Path root = new Path(BASE, "events");
        assert fs.mkdirs(root) && fs.mkdirs(root);
        Path local = new Path(root, "explicit");
        expect(IllegalArgumentException.class, () -> fs.mkdirs(local, 0));
        assert fs.mkdirs(local, 1);
        assert reader.mkdirs(local, 2) && fs.delete(local, false);
        fs.setWorkingDirectory(root);
        Path special = new Path("城市=北京%2F北 #🚀");
        assert fs.createNewFile(special) && !reader.createNewFile(fs.makeQualified(special));
        Path qualified = fs.getFileStatus(special).getPath();
        assert qualified.equals(fs.makeQualified(special)) && reader.exists(qualified);
        assert reader.resolvePath(qualified).equals(qualified) && qualified.getName().equals(special.getName());
        assert fs.listStatus(root)[0].getPath().equals(qualified);
        assert fs.getFileStatuses(new Path[0]).length == 0;
        var rows = fs.getFileStatuses(new Path[]{special, root, qualified, new Path("/")});
        assert rows[0].getPath().equals(qualified) && rows[1].isDirectory();
        assert rows[2].getPath().equals(qualified) && rows[3].isDirectory();
        expect(FileNotFoundException.class, () -> fs.getFileStatuses(new Path[]{special, new Path("missing")}));
        expect(IllegalArgumentException.class, () -> fs.getFileStatuses(new Path[]{new Path("hdfs://another/file")}));
        expect(IllegalArgumentException.class, () -> fs.exists(new Path("neofs://foreign/data")));
        expect(IllegalArgumentException.class, () -> fs.exists(new Path("hdfs://cluster/data")));
        expect(IllegalArgumentException.class, () -> NeoFileSystem.connect(URI.create("neofs://foreign"), conf));
        assert !fs.exists(new Path("missing"));
        expect(FileNotFoundException.class, () -> fs.open(new Path("missing")));
        assert fs.globStatus(new Path("missing")) == null;
        assert fs.globStatus(new Path("missing-*")).length == 0;
        assert fs.createNewFile(new Path("nested/a"));
        for (int i = 0; i < 130; ++i) assert fs.createNewFile(new Path("part-" + i));
        Path[] siblings = new Path[270];
        for (int i = 0; i < siblings.length; ++i) siblings[i] = new Path("part-" + i % 130);
        var batch = fs.getFileStatuses(siblings);
        for (int i = 0; i < siblings.length; ++i) {
            assert batch[i].getPath().equals(fs.makeQualified(siblings[i]));
            assert batch[i].isFile() && batch[i].getReplication() == fs.getDefaultReplication(siblings[i]);
        }
        assert fs.globStatus(new Path("part-*")).length == 130;
        assert fs.listStatus(root, p -> p.getName().startsWith("part")).length == 130;
        RemoteIterator<FileStatus> it = reader.listStatusIterator(root);
        int count = 0;
        while (it.hasNext()) {
            assert it.hasNext();
            it.next();
            count++;
        }
        assert count == 132 : count;
        expect(NoSuchElementException.class, it::next);
        assert count(reader.listLocatedStatus(root)) == 132;
        assert count(reader.listFiles(root, false)) == 131;
        assert count(reader.listFiles(root, true)) == 132;
        var summary = reader.getContentSummary(root);
        assert summary.getFileCount() == 132;
        assert reader.getUsed(root) == summary.getLength();
        assert summary.getSpaceConsumed() == summary.getLength() * reader.getDefaultReplication();
        var usage = reader.getSpaceUsage(0);
        assert usage.complete() && usage.totalShards() > 0 && usage.metaPhysicalBytes() >= usage.metaBytes();
        assert reader.getStatus(root).getUsed() == usage.userBytes();
        assert reader.getStatus().getCapacity() == (usage.capacityBytes() == 0 ? Long.MAX_VALUE : usage.capacityBytes());
        assert reader.getUsed() == usage.userBytes();
        if (!reader.getConfigJson().contains("async-read-depth")) throw new AssertionError("missing SDK configuration");
        String metrics = reader.getMetricsText();
        assert metrics.contains("kytestore_neofs_sdk_space_cache_hits_total{") && metrics.endsWith("# EOF\n");
        expect(IllegalArgumentException.class, () -> reader.getSpaceUsage(-1));
        assert !reader.delete(new Path(root, "unknown"), false);
        expect(IOException.class, () -> reader.delete(root, false));
        fs.setWorkingDirectory(fs.getHomeDirectory());
        Path renamed = new Path(BASE, "finished");
        assert fs.rename(root, renamed) && !reader.exists(root);
        assert reader.delete(renamed, true);
        Path reused = new Path(renamed, "new");
        FSDataOutputStream old = fs.create(reused, false);
        old.writeInt(42);
        old.hsync();
        try (FSDataInputStream pin = reader.open(reused)) {
            assert reader.delete(renamed, true);
            try (FSDataOutputStream replacement = reader.create(reused, false)) {
                replacement.writeInt(7);
            }
            old.writeInt(99);
            expect(IOException.class, old::hsync);
            expect(IOException.class, old::close);
            assert pin.readInt() == 42 && pin.read() == -1;
            try (FSDataInputStream current = fs.open(reused)) {
                assert current.readInt() == 7 && current.read() == -1;
            }
        }
        assert reader.delete(renamed, true);
    }

    private static int count(RemoteIterator<LocatedFileStatus> iterator) throws IOException {
        int count = 0;
        while (iterator.hasNext()) {
            iterator.next();
            count++;
        }
        return count;
    }

    private static void races(NeoFileSystem a, NeoFileSystem b) throws Exception {
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 6; i++) {
                Path target = new Path(BASE, "race-" + i);
                CountDownLatch start = new CountDownLatch(1);
                Future<Boolean> left = workers.submit(() -> { start.await(); return a.createNewFile(target); });
                Future<Boolean> right = workers.submit(() -> { start.await(); return b.createNewFile(target); });
                start.countDown();
                assert left.get() ^ right.get();
                expect(FileAlreadyExistsException.class, () -> a.create(target, false));
                assert a.delete(target, false);
                Path one = new Path(BASE, "a-" + i);
                Path two = new Path(BASE, "b-" + i);
                try (FSDataOutputStream out = a.create(one, false)) { out.writeInt(1); }
                try (FSDataOutputStream out = b.create(two, false)) { out.writeInt(2); }
                CountDownLatch commit = new CountDownLatch(1);
                left = workers.submit(() -> { commit.await(); return a.rename(one, target); });
                right = workers.submit(() -> { commit.await(); return b.rename(two, target); });
                commit.countDown();
                boolean first = left.get();
                assert first ^ right.get();
                Path other = first ? two : one;
                expect(FileAlreadyExistsException.class, () -> a.rename(other, target, Options.Rename.NONE));
                try (FSDataInputStream original = b.open(target)) {
                    expect(FileNotFoundException.class, () -> a.rename(new Path(BASE, "absent"), target,
                            Options.Rename.OVERWRITE));
                    assert b.exists(target);
                    a.rename(other, target, Options.Rename.OVERWRITE);
                    assert original.readInt() == (first ? 1 : 2);
                    try (FSDataInputStream replaced = b.open(target)) {
                        assert replaced.readInt() == (first ? 2 : 1);
                    }
                }
            }
        } finally {
            workers.shutdownNow();
        }
    }

    private static void lease(NeoFileSystem a, NeoFileSystem b) throws Exception {
        Path file = new Path(BASE, "checkpoint");
        assert b instanceof LeaseRecoverable && b.hasPathCapability(file, "fs.capability.lease.recoverable");
        FSDataOutputStream old = a.create(file, false);
        old.writeInt(23);
        assert old.getPos() == 4;
        old.hflush();
        assert !b.isFileClosed(file);
        byte[] token = b.getExclusiveWriterLeaseId(file);
        assert token != null && token.length > 0;
        expect(IllegalArgumentException.class, () -> b.recoverLease(file, new byte[1]));
        var identity = b.getFileIdentity(file);
        assert !identity.directory() && identity.length() == 4;
        try (FSDataInputStream in = b.open(file)) { assert in.readInt() == 23; }
        old.writeInt(31);
        old.hsync();
        expect(NeoIOException.class, () -> b.append(file));
        b.recoverLease(file, token);
        b.recoverLease(file, token);
        assert b.isFileClosed(file) && b.getExclusiveWriterLeaseId(file) == null;
        assert b.truncate(file, 4);
        try (FSDataOutputStream resumed = b.append(file)) {
            assert resumed.getPos() == 4;
            assert b.getFileIdentity(file).inode() == identity.inode();
            expect(NeoIOException.class, () -> a.recoverLease(file, token));
            assert !a.isFileClosed(file);
            old.writeInt(59);
            expect(IOException.class, old::hsync);
            expect(IOException.class, old::close);
            old.close();
            resumed.writeInt(37);
            resumed.hsync();
            assert resumed.getPos() == 8;
        }
        try (FSDataInputStream in = a.open(file)) {
            assert in.readInt() == 23 && in.readInt() == 37 && in.read() == -1;
        }
        expect(IOException.class, () -> b.truncate(file, 10));
        expect(UnsupportedOperationException.class, () -> b.append(file, true));
        expect(UnsupportedOperationException.class, () -> b.create(file, true, 4096, (short) 2, 128L << 20));
        assert b.getFileStatus(file).getLen() == 8;
        b.setTimes(file, 13000, -1);
        expect(UnsupportedOperationException.class, () -> a.setTimes(file, 14000, 15));
        assert b.getFileStatus(file).getModificationTime() == 13000;
    }

    private static void blockSizeHints(NeoFileSystem fs, NeoFileSystem reader) throws Exception {
        Path file = new Path(BASE, "block-size");
        short copies = fs.getDefaultReplication(file);
        long defaultSize = fs.getDefaultBlockSize(file);
        assert defaultSize == (128L << 20);
        // ORC requests 256 MiB. Even a one-byte hint must leave the logical split layout unchanged.
        for (long hint : new long[]{256L << 20, 1, Long.MAX_VALUE}) {
            try (FSDataOutputStream out = fs.create(file, true, 4096, copies, hint)) {
                out.writeLong(hint);
            }
            FileStatus status = reader.getFileStatus(file);
            assert status.getBlockSize() == defaultSize;
            BlockLocation[] blocks = reader.getFileBlockLocations(status, 0, status.getLen());
            assert blocks.length == 1 && blocks[0].getLength() == Long.BYTES;
            try (FSDataInputStream in = reader.open(file)) {
                assert in.readLong() == hint;
            }
        }
        for (long invalid : new long[]{0, -1}) {
            expect(IllegalArgumentException.class, () -> fs.create(file, true, 4096, copies, invalid));
        }
        assert reader.getFileStatus(file).getLen() == Long.BYTES;
    }

    private static long metric(NeoFileSystem fs, String field) throws IOException {
        String prefix = "kytestore_neofs_sdk_" + field + "_total{";
        String line = fs.getMetricsText().lines().filter(s -> s.startsWith(prefix)).findFirst().orElseThrow();
        return Long.parseLong(line.substring(line.lastIndexOf(' ') + 1));
    }

    private static void bufferedIo(NeoFileSystem fs, NeoFileSystem reader) throws Exception {
        Path dir = new Path(BASE, "ingest/year/month");
        Path file = new Path(dir, "file");
        byte[] data = payload();
        long before = metric(fs, "direct_appends");
        try (var out = fs.create(file, false, 4096)) {
            out.write(data, 0, 7);
            out.flush();
            out.write(data, 7, 12);
            out.hflush();
            assert out.getPos() == 19;
            try (var in = reader.open(file)) {
                assert Arrays.equals(in.readAllBytes(), Arrays.copyOf(data, 19));
            }
        }
        try (var out = fs.append(file, 4096)) {
            assert out.getPos() == 19;
            for (int i = 19; i < SIZE; i += 4093) out.write(data, i, Math.min(4093, SIZE - i));
            assert out.getPos() == SIZE;
            out.hsync();
        }
        // The exact count depends on partial blocks and publish timing. Regressing to one
        // append per fragment would issue more than 500 requests for this stream.
        long appends = metric(fs, "direct_appends") - before;
        assert appends > 0 && appends < 32 : appends;
        long reads = metric(reader, "blob_reads");
        try (var in = reader.open(file, 4096)) {
            byte[] copy = new byte[SIZE];
            for (int i = 0; i < SIZE; i += 4096) in.readFully(copy, i, Math.min(4096, SIZE - i));
            assert Arrays.equals(data, copy);
            assert in.getPos() == SIZE && in.read() == -1;
            assert metric(reader, "blob_reads") - reads < 128;
            in.seek(17);
            var dst = ByteBuffer.allocateDirect(4096);
            for (int i = 0; i < 4; ++i) {
                dst.clear();
                assert in.read(dst) == 4096;
                assert dst.flip().equals(ByteBuffer.wrap(data, 17 + i * 4096, 4096));
            }
            in.seek(SIZE - 2);
            assert in.read() == (data[SIZE - 2] & 255);
            assert in.getPos() == SIZE - 1 && in.available() == 1;
        }
        assert reader.getFileStatuses(new Path[]{file, file})[0].getLen() == SIZE;
        Path moved = new Path(BASE, "previous");
        assert fs.rename(dir, moved);
        assert !reader.exists(file);
        assert fs.createNewFile(file);
        var rows = reader.getFileStatuses(new Path[]{file, new Path(moved, "file"), file});
        assert rows[0].getLen() == 0 && rows[1].getLen() == SIZE && rows[2].getLen() == 0;
        assert fs.delete(dir, true) && fs.createNewFile(file);
        assert reader.getFileStatuses(new Path[]{file})[0].getLen() == 0;
    }

    private static void publish(NeoFileSystem fs, NeoFileSystem reader) throws Exception {
        Path tmp = new Path(BASE, "_temporary/upload");
        try (FSDataOutputStream stream = fs.create(tmp, false)) {
            stream.write(payload());
            assert stream.getPos() == SIZE;
            stream.hsync();
        }
        try (NeoFSDataInputStream open = reader.open(tmp)) {
            assert fs.rename(tmp, COMMITTED);
            assert open.getVisibleLength() == SIZE;
        }
        assert !reader.exists(tmp);
        assert !fs.rename(tmp, COMMITTED);
    }

    private static void read(NeoFileSystem reader) throws Exception {
        byte[] data = payload();
        FileStatus status = reader.getFileStatus(COMMITTED);
        BlockLocation[] blocks = reader.getFileBlockLocations(status, 17, 1);
        assert blocks.length == 1 && blocks[0].getLength() == SIZE && blocks[0].getHosts().length == 0;
        try (FSDataInputStream in = reader.open(COMMITTED, 4096)) {
            assert in.read() == (data[0] & 255);
            assert in.getPos() == 1 && in.available() == SIZE - 1;
            assert in.skip(8) == 8 && in.getPos() == 9;
            assert in.read() == (data[9] & 255);
            int cursor = 10;
            byte[] full = new byte[SIZE];
            in.readFully(0, full);
            assert Arrays.equals(data, full);
            assert in.getPos() == cursor;
            expect(EOFException.class, () -> in.readFully(SIZE - 1, new byte[2]));
            expect(EOFException.class, () -> in.read(-1, full, 0, 1));
            expect(EOFException.class, () -> in.readFully(Long.MAX_VALUE, full, 0, 1));
            expect(IndexOutOfBoundsException.class, () -> in.read(1, full, -1, 2));
            expect(ReadOnlyBufferException.class, () -> in.read(1, ByteBuffer.allocate(4).asReadOnlyBuffer()));
            for (ByteBuffer b : List.of(ByteBuffer.allocate(211), ByteBuffer.allocateDirect(211))) {
                ByteBuffer slice = b.position(7).slice().position(9).limit(108);
                in.readFully(10, slice);
                assert slice.position() == 108 && b.get(15) == 0 && b.get(115) == 0;
                for (int i = 0; i < 99; i++) assert b.get(16 + i) == data[10 + i];
                assert in.getPos() == cursor;
            }
            parallel(in, data);
            vectors(in, data);
            assert in.getPos() == cursor;
            assert in.skip(4100) == 4100 && in.getPos() == cursor + 4100;
            assert in.read() == (data[cursor + 4100] & 255);
            in.seek(SIZE - 2);
            ByteBuffer tail = ByteBuffer.allocateDirect(8);
            assert in.read(tail) == 2 && tail.position() == 2 && tail.get(0) == data[SIZE - 2];
            assert in.read() == -1 && in.read(tail) == -1 && in.read(new byte[0]) == 0;
            assert in.read(SIZE, tail) == -1;
            in.seek(0);
            in.readFully(full);
            assert in.getPos() == SIZE && Arrays.equals(data, full);
        }
        FSDataInputStream closed = reader.open(COMMITTED);
        closed.close();
        closed.close();
        expect(IOException.class, closed::read);
    }

    private static void parallel(FSDataInputStream in, byte[] data) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(6);
        List<Future<?>> jobs = new ArrayList<>();
        try {
            for (int worker = 0; worker < 6; worker++) {
                int seed = worker;
                jobs.add(pool.submit(() -> {
                    Random random = new Random(seed);
                    byte[] bytes = new byte[4096];
                    for (int i = 0; i < 40; i++) {
                        int start = random.nextInt(SIZE - bytes.length);
                        in.readFully(start, bytes);
                        assert Arrays.equals(bytes, 0, bytes.length, data, start, start + bytes.length);
                    }
                    return null;
                }));
            }
            for (Future<?> future : jobs) future.get(20, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
    }

    private static void vectors(FSDataInputStream in, byte[] data) throws Exception {
        for (boolean direct : List.of(true, false)) {
            ArrayList<FileRange> ranges = new ArrayList<>();
            for (int i = 299; i >= 0; i--) ranges.add(FileRange.createFileRange(i * 6000L, 4096));
            in.readVectored(ranges, size -> direct ? ByteBuffer.allocateDirect(size)
                    : ByteBuffer.allocate(size + 4).position(4).slice());
            for (FileRange range : ranges) {
                ByteBuffer buf = range.getData().get(10, TimeUnit.SECONDS);
                assert buf.equals(ByteBuffer.wrap(data, (int) range.getOffset(), range.getLength()));
            }
        }
        FileRange first = FileRange.createFileRange(8, 40);
        FileRange invalid = FileRange.createFileRange(SIZE, 1);
        AtomicInteger freed = new AtomicInteger();
        ((NeoInput) in.getWrappedStream()).readVectored(List.of(first, invalid),
                ByteBuffer::allocateDirect, b -> freed.incrementAndGet());
        assert first.getData().get().get(0) == data[8];
        assert expect(ExecutionException.class, () -> invalid.getData().get()).getCause() instanceof EOFException;
        assert freed.get() == 1;
    }

    private static void lifetime(Configuration conf) throws Exception {
        NeoFileSystem fs = NeoFileSystem.connect(ROOT, conf);
        FSDataInputStream stream = fs.open(COMMITTED);
        fs.close();
        fs.close();
        expect(IOException.class, () -> fs.open(COMMITTED));
        // The native stream retains its own client. Closing the factory does not destroy existing handles.
        assert stream.read() == (payload()[0] & 255);
        stream.close();

        try (NeoFileSystem owner = NeoFileSystem.connect(ROOT, conf)) {
            FSDataInputStream pending = owner.open(COMMITTED);
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch proceed = new CountDownLatch(1);
            AtomicInteger released = new AtomicInteger();
            List<FileRange> ranges = List.of(FileRange.createFileRange(0, 64), FileRange.createFileRange(128, 64));
            ((NeoInput) pending.getWrappedStream()).readVectored(ranges, size -> {
                started.countDown();
                try {
                    if (!proceed.await(5, TimeUnit.SECONDS)) throw new AssertionError("close timed out");
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
                return ByteBuffer.allocateDirect(size);
            }, ignored -> released.incrementAndGet());
            assert started.await(5, TimeUnit.SECONDS);
            pending.close();
            proceed.countDown();
            for (FileRange range : ranges) {
                assert expect(ExecutionException.class, () -> range.getData().get(5, TimeUnit.SECONDS))
                        .getCause() instanceof IOException;
            }
            assert released.get() == 2;
        }
    }

    private static void crashWriter(NeoFileSystem fs, Path path) throws Exception {
        FSDataOutputStream writer = fs.create(path, false);
        writer.writeInt(43);
        writer.hsync();
        writer.writeInt(71);
        writer.hsync();
        // Leave an acknowledged tail after the checkpoint. Deliberately skip close and every JVM shutdown hook.
        System.out.println("NeoFS Java writer exiting without close");
        Runtime.getRuntime().halt(0);
    }

    private static void resume(NeoFileSystem fs, Path path) throws Exception {
        assert fs.recoverLease(path) && fs.isFileClosed(path);
        assert fs.truncate(path, 4);
        try (FSDataOutputStream out = fs.append(path)) {
            assert out.getPos() == 4;
            out.writeInt(53);
            out.hsync();
        }
    }

    private static Configuration config(String seeds) {
        Configuration conf = new Configuration(false);
        conf.set("fs.neofs.coordinator", seeds);
        conf.setInt("fs.neofs.cpu.cores", 2);
        conf.setInt("fs.neofs.memory.mib", 512);
        return conf;
    }

    private static Configuration readerConfig(Configuration source) {
        Configuration conf = new Configuration(source);
        conf.setInt("fs.neofs.peer.workers", 1);
        conf.setInt("fs.neofs.connections.per.peer", 9);
        conf.setInt("fs.neofs.peer.max.outbound", 31);
        conf.setInt("fs.neofs.peer.max.inbound", 17);
        conf.setInt("fs.neofs.blob.io.threads", 1);
        conf.setInt("fs.neofs.blob.max.inflight.rpcs", 37);
        conf.setInt("fs.neofs.blob.connections.per.disk", 3);
        return conf;
    }

    public static void main(String[] args) throws Exception {
        if (!Contract.class.desiredAssertionStatus()) throw new AssertionError("Run with -ea");
        if (args[0].equals("unit")) {
            units(new Configuration(false));
            return;
        }
        Configuration conf = config(args[1]);
        try (NeoFileSystem fs = (NeoFileSystem) FileSystem.newInstance(ROOT, conf);
             NeoFileSystem reader = NeoFileSystem.connect(fs.getUri(), readerConfig(conf))) {
            assert fs.getConnectionSettings().perPeer() > 1;
            assert reader.getConnectionSettings().equals(new NeoFileSystem.ConnectionSettings(1, 9, 31, 17, 1, 37, 3));
            Path abandoned = new Path(BASE, "crash");
            if (args[0].equals("abandon")) crashWriter(fs, abandoned);
            if (args[0].equals("resume")) resume(fs, abandoned);
            if (args[0].equals("exercise")) {
                fs.delete(BASE, true);
                assert fs.mkdirs(BASE);
                directory(fs, reader, conf);
                races(fs, reader);
                lease(fs, reader);
                blockSizeHints(fs, reader);
                bufferedIo(fs, reader);
                publish(fs, reader);
                lifetime(conf);
            }
            if (args[0].equals("resume") || args[0].equals("restart")) {
                try (FSDataInputStream in = reader.open(abandoned)) {
                    assert in.readInt() == 43 && in.readInt() == 53 && in.read() == -1;
                }
            }
            if (!args[0].equals("resume")) read(reader);
            if (args[0].equals("restart")) {
                assert fs.delete(BASE, true);
            }
            System.out.println("NeoFS Java " + args[0] + " passed");
        }
    }
}
