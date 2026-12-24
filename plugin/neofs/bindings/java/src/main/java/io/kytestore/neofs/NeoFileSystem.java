package io.kytestore.neofs;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.concurrent.ThreadPoolExecutor;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.ContentSummary;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FsStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LeaseRecoverable;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathFilter;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.util.Progressable;

/**
 * Hadoop file access over one formatted NeoFS namespace. Register as fs.neofs.impl or use connect.
 * A qualified authority identifies a specific filesystem, including its format ID.
 * Publish closed files by rename. Reads concurrent with mutation do not provide snapshot isolation.
 */
public final class NeoFileSystem extends FileSystem implements LeaseRecoverable {
    private static final String SCHEME = "neofs";
    private volatile NativeHandle client;
    private URI uri;
    private volatile Path working;
    private long blockSize;
    private short replication;
    private ThreadPoolExecutor reads;
    private ConnectionSettings connections;

    /** Effective limits for this native client after applying the host budget and configuration. */
    public record ConnectionSettings(int peerWorkers, int perPeer, int maxOutbound, int maxInbound,
            int blobIoThreads, int blobMaxInflightRpcs, int blobConnectionsPerDisk) {}

    public ConnectionSettings getConnectionSettings() {
        return connections;
    }
    private boolean closed;

    private static long streamOption(Configuration conf, String key) {
        if (conf.get(key) == null) return -1;
        long value = conf.getLong(key, 0);
        if (value < 0) throw new IllegalArgumentException("Negative " + key);
        return value;
    }

    /** Create an independent instance. The caller owns close, even when Hadoop caching is enabled. */
    public static NeoFileSystem connect(URI uri, Configuration conf) throws IOException {
        NeoFileSystem fs = new NeoFileSystem();
        fs.initialize(uri, conf);
        return fs;
    }

    @Override
    public synchronized void initialize(URI name, Configuration conf) throws IOException {
        if (closed || client != null) throw new IOException("NeoFS client already initialized or closed");
        if (!SCHEME.equalsIgnoreCase(name.getScheme())) throw new IllegalArgumentException("Expected neofs URI");
        super.initialize(name, conf);
        setConf(conf);
        String seeds = conf.getTrimmed("fs.neofs.coordinator", "");
        int cpus = conf.getInt("fs.neofs.cpu.cores", 0);
        long mib = conf.getLong("fs.neofs.memory.mib", 0);
        int namespace = conf.getInt("fs.neofs.namespace.id", 1);
        int port = conf.getInt("fs.neofs.bind.port", 0);
        if (seeds.isEmpty() || cpus <= 0 || mib <= 0 || mib > (Long.MAX_VALUE >> 20)) {
            throw new IllegalArgumentException("Set fs.neofs.coordinator, fs.neofs.cpu.cores and fs.neofs.memory.mib");
        }
        byte[] ip = InetAddress.getByName(conf.getTrimmed("fs.neofs.bind.address", "127.0.0.1")).getAddress();
        if (ip.length != 4) throw new IllegalArgumentException("NeoFS requires an IPv4 bind address");
        NativeHandle opened = new NativeHandle(Native.connectWithStreams(utf8(seeds), namespace, cpus, mib << 20,
                ByteBuffer.wrap(ip).getInt(), port, conf.getInt("fs.neofs.peer.workers", 0),
                conf.getInt("fs.neofs.connections.per.peer", 0), conf.getInt("fs.neofs.peer.max.outbound", 0),
                conf.getInt("fs.neofs.peer.max.inbound", 0), conf.getInt("fs.neofs.blob.io.threads", 0),
                conf.getInt("fs.neofs.blob.max.inflight.rpcs", 0),
                conf.getInt("fs.neofs.blob.connections.per.disk", 0),
                Math.toIntExact(streamOption(conf, "fs.neofs.read.ahead.bytes")),
                Math.toIntExact(streamOption(conf, "fs.neofs.write.buffer.bytes")),
                streamOption(conf, "fs.neofs.read.ahead.budget.bytes"),
                streamOption(conf, "fs.neofs.write.buffer.budget.bytes")), Native.CLIENT);
        try {
            uri = URI.create(decode(opened.use(Native::uri)));
            validate(name);
            working = getHomeDirectory();
            long[] defaults = opened.use(Native::defaults);
            blockSize = defaults[0];
            replication = (short) defaults[1];
            connections = new ConnectionSettings((int) defaults[3], (int) defaults[4], (int) defaults[5],
                    (int) defaults[6], (int) defaults[7], (int) defaults[8], (int) defaults[9]);
            // The native client accounts for cgroups and inherited limits.
            reads = VectorReads.executor((int) defaults[2]);
            client = opened;
        } catch (IOException | RuntimeException | Error e) {
            opened.close();
            throw e;
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        if (client == null) return;
        // Hadoop may delete registered paths during close. Keep the native client live until it finishes.
        try {
            super.close();
        } finally {
            reads.shutdown();
            client.close();
        }
    }

    @Override public String getScheme() { return SCHEME; }
    @Override public URI getUri() { return uri; }
    @Override public Path getHomeDirectory() { return new Path(SCHEME, uri.getAuthority(), "/"); }
    @Override public Path getWorkingDirectory() { return working; }
    @Override public void setWorkingDirectory(Path path) { working = makeQualified(path); }
    @SuppressWarnings("deprecation")
    @Override public long getDefaultBlockSize() { return blockSize; }
    @SuppressWarnings("deprecation")
    @Override public short getDefaultReplication() { return replication; }

    private void validate(URI value) {
        if ((value.getScheme() != null && !SCHEME.equalsIgnoreCase(value.getScheme()))
                || (value.getRawAuthority() != null && !value.getRawAuthority().equals(uri.getRawAuthority()))
                || value.getRawQuery() != null || value.getRawFragment() != null || value.isOpaque()) {
            throw new IllegalArgumentException("Unexpected filesystem or URI components for " + uri);
        }
    }

    @Override protected void checkPath(Path path) { validate(path.toUri()); }

    @Override
    public Path makeQualified(Path path) {
        checkPath(path);
        return path.makeQualified(uri, working);
    }

    private static byte[] utf8(String text) {
        if (text.indexOf('\0') >= 0 || !StandardCharsets.UTF_8.newEncoder().canEncode(text)) {
            throw new IllegalArgumentException("Expected UTF-8 without NUL");
        }
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static String decode(byte[] bytes) throws IOException {
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
    }

    // Hadoop Path has already decoded URI escapes. Send raw absolute paths, including literal '%' characters.
    private byte[] path(Path path, Path cwd) {
        checkPath(path);
        return utf8(path.makeQualified(uri, cwd).toUri().getPath());
    }

    private byte[] path(Path path) { return path(path, working); }

    @Override
    public Path resolvePath(Path path) throws IOException {
        // Reconstruct the decoded path exactly as in status(). URI.equals compares the raw escape spelling.
        URI resolved = URI.create(decode(client.use(h -> Native.resolve(h, path(path)))));
        return new Path(SCHEME, uri.getAuthority(), resolved.getPath());
    }

    @Override
    public boolean hasPathCapability(Path path, String capability) throws IOException {
        return client.use(h -> Native.capability(h, path(path), utf8(capability)));
    }

    FileStatus status(Native.Entry entry) throws IOException {
        Path path = new Path(SCHEME, uri.getAuthority(), decode(entry.path()));
        return new FileStatus(entry.length(), entry.directory(), entry.copies(), entry.blockSize(), entry.mtime(),
                entry.atime(), null, "", "", path);
    }

    @Override public FileStatus getFileStatus(Path path) throws IOException {
        return status(client.use(h -> Native.stat(h, path(path))));
    }

    /** Inodes survive rename and are scoped to the formatted filesystem in getUri(). */
    public record FileIdentity(long inode, long length, boolean directory) {}

    /** Look up identity and length in one native stat, including after an uncertain rename. */
    public FileIdentity getFileIdentity(Path file) throws IOException {
        long[] row = client.use(h -> Native.identity(h, path(file)));
        return new FileIdentity(row[0], row[1], row[2] != 0);
    }

    /**
     * Resolve sibling names in bounded batches. Results keep input order and duplicates. Directories
     * return their own attributes. There is no cross-call cache or snapshot across owners.
     */
    public FileStatus[] getFileStatuses(Path[] paths) throws IOException {
        Path cwd = working;
        FileStatus[] result = new FileStatus[paths.length];
        // Bound transient UTF-8 storage and JNI references. The SDK groups and resolves the paths.
        for (int first = 0; first < paths.length;) {
            byte[][] encoded = new byte[Math.min(4096, paths.length - first)][];
            for (int i = 0; i < encoded.length; ++i) encoded[i] = path(paths[first + i], cwd);
            Native.Entry[] rows = client.use(h -> Native.statPaths(h, encoded));
            for (int i = 0; i < rows.length; ++i) result[first + i] = status(rows[i]);
            first += encoded.length;
        }
        return result;
    }

    @SuppressWarnings("deprecation")
    @Override public boolean isDirectory(Path path) throws IOException {
        return client.use(h -> Native.hasType(h, path(path), true));
    }

    @SuppressWarnings("deprecation")
    @Override public boolean isFile(Path path) throws IOException {
        return client.use(h -> Native.hasType(h, path(path), false));
    }

    @Override public boolean exists(Path path) throws IOException {
        return client.use(h -> Native.exists(h, path(path)));
    }

    @Override public void setTimes(Path path, long mtime, long atime) throws IOException {
        if (atime != -1) throw new UnsupportedOperationException("NeoFS does not maintain atime");
        client.use(h -> { Native.setTimes(h, path(path), mtime, atime); return null; });
    }

    /** Shard reports, including last-known values from stale shards. Zero capacity means unbounded. */
    public record SpaceUsage(long capacityBytes, long userBytes, long fileCount, long directoryCount,
                             long metaBytes, long dataBytes, long metaPhysicalBytes, long dataPhysicalBytes,
                             long obsoleteDataBytes, long pendingGcBytes, long oldestReportMs, long staleAfterMs,
                             int totalShards, int reportedShards, int staleShards) {
        public boolean complete() {
            return reportedShards == totalShards && staleShards == 0 && oldestReportMs < staleAfterMs;
        }
    }

    /** Startup settings and effective resource limits for this SDK. */
    public String getConfigJson() throws IOException { return decode(client.use(Native::configJson)); }

    /** Local SDK counters in OpenMetrics format. No listener or metadata RPC. */
    public String getMetricsText() throws IOException { return decode(client.use(Native::metrics)); }

    public SpaceUsage getSpaceUsage() throws IOException { return getSpaceUsage(30_000); }

    /** Pass zero to refresh from the owner of shard zero without walking the namespace. */
    public SpaceUsage getSpaceUsage(int maxAgeMs) throws IOException {
        if (maxAgeMs < 0) throw new IllegalArgumentException("Negative report cache age");
        long[] s = client.use(h -> Native.space(h, maxAgeMs));
        return new SpaceUsage(s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7], s[8], s[9], s[10], s[11],
                (int) s[12], (int) s[13], (int) s[14]);
    }

    @Override public FsStatus getStatus() throws IOException { return getStatus(null); }

    @Override public FsStatus getStatus(Path file) throws IOException {
        if (file != null) path(file);
        long[] status = client.use(Native::fsStatus);
        return new FsStatus(status[0], status[1], status[2]);
    }

    @Override public long getUsed() throws IOException { return getStatus().getUsed(); }

    @Override public long getUsed(Path file) throws IOException { return getContentSummary(file).getLength(); }

    @Override public ContentSummary getContentSummary(Path path) throws IOException {
        byte[] absolute = path(path);
        long[] stats = client.use(h -> Native.summary(h, absolute));
        return new ContentSummary.Builder().length(stats[0]).fileCount(stats[1]).directoryCount(stats[2])
                .spaceConsumed(stats[3]).build();
    }

    @Override public BlockLocation[] getFileBlockLocations(FileStatus file, long start, long length)
            throws IOException {
        if (file == null) return null;
        checkPath(file.getPath());
        if (start < 0 || length < 0) throw new IllegalArgumentException("Negative block range");
        if (file.isDirectory() || length == 0 || start >= file.getLen()) return new BlockLocation[0];
        // Reuse the status obtained by the directory walk. This native calculation makes no metadata RPC.
        long size = file.getBlockSize();
        long[] layout = Native.blocks(file.getLen(), size, start, length);
        if (layout[1] > Integer.MAX_VALUE) throw new IOException("Too many logical blocks for one array");
        BlockLocation[] locations = new BlockLocation[(int) layout[1]];
        for (int i = 0; i < locations.length; i++) {
            long offset = layout[0] + i * size;
            locations[i] = new BlockLocation(null, null, offset, Math.min(size, file.getLen() - offset));
        }
        return locations;
    }

    private <S extends FileStatus> NeoListing<S> list(Path path, boolean files, boolean recursive,
                                                      PathFilter filter, NeoListing.MapStatus<S> mapper)
            throws IOException {
        long pointer = client.use(h -> Native.list(h, path(path), files, recursive));
        return new NeoListing<>(pointer, this, filter, mapper);
    }

    @Override public FileStatus[] listStatus(Path path) throws IOException {
        return listStatus(path, p -> true);
    }

    @Override public FileStatus[] listStatus(Path path, PathFilter filter) throws IOException {
        ArrayList<FileStatus> result = new ArrayList<>();
        try (NeoListing<FileStatus> rows = list(path, false, false, filter, s -> s)) {
            while (rows.hasNext()) result.add(rows.next());
        }
        return result.toArray(FileStatus[]::new);
    }

    @Override public RemoteIterator<FileStatus> listStatusIterator(Path path) throws IOException {
        return list(path, false, false, p -> true, s -> s);
    }

    private LocatedFileStatus located(FileStatus file) throws IOException {
        return new LocatedFileStatus(file, getFileBlockLocations(file, 0, file.getLen()));
    }

    @Override protected RemoteIterator<LocatedFileStatus> listLocatedStatus(Path path, PathFilter filter)
            throws IOException {
        return list(path, false, false, filter, this::located);
    }

    @Override public RemoteIterator<LocatedFileStatus> listFiles(Path path, boolean recursive) throws IOException {
        return list(path, true, recursive, p -> true, this::located);
    }

    static void checkMode(FsPermission permission, FsPermission defaultMode, Configuration conf) {
        if (permission != null && permission.toShort() != defaultMode.toShort()
                && permission.toShort() != defaultMode.applyUMask(FsPermission.getUMask(conf)).toShort()) {
            throw new UnsupportedOperationException("NeoFS does not enforce custom HDFS permissions");
        }
    }

    @Override public boolean mkdirs(Path path, FsPermission permission) throws IOException {
        checkMode(permission, FsPermission.getDirDefault(), getConf());
        client.use(h -> { Native.mkdirs(h, path(path)); return null; });
        return true;
    }

    /** Create the last directory with a fixed width. Missing parents use the current NM count. */
    public boolean mkdirs(Path path, int stripeCount) throws IOException {
        if (stripeCount < 1 || stripeCount > 65535) throw new IllegalArgumentException("invalid directory width");
        client.use(h -> { Native.mkdirsWithStripes(h, path(path), stripeCount); return null; });
        return true;
    }

    @Override public boolean delete(Path path, boolean recursive) throws IOException {
        return client.use(h -> Native.delete(h, path(path), recursive));
    }

    @Override public boolean rename(Path source, Path target) throws IOException {
        Path cwd = working;
        return client.use(h -> Native.rename(h, path(source, cwd), path(target, cwd)));
    }

    /** Exact target with a single native publication. Never unlink a previous target as a preparatory step. */
    @SuppressWarnings("deprecation")
    @Override public void rename(Path source, Path target, Options.Rename... options) throws IOException {
        boolean replace = false;
        for (Options.Rename option : options) {
            if (option == Options.Rename.OVERWRITE) replace = true;
            else if (option != Options.Rename.NONE) {
                throw new UnsupportedOperationException("Unsupported rename option");
            }
        }
        Path cwd = working;
        boolean overwrite = replace;
        client.use(h -> { Native.renameExact(h, path(source, cwd), path(target, cwd), overwrite); return null; });
    }

    @Override public boolean createNewFile(Path path) throws IOException {
        return client.use(h -> Native.createNewFile(h, path(path)));
    }

    @Override public boolean truncate(Path path, long length) throws IOException {
        client.use(h -> { Native.truncate(h, path(path), length); return null; });
        return true;
    }

    @Override public boolean isFileClosed(Path path) throws IOException {
        return client.use(h -> Native.closed(h, path(path)));
    }

    /** Explicitly revoke the observed exclusive writer. This can fence a healthy process. */
    @Override public boolean recoverLease(Path path) throws IOException {
        return client.use(h -> Native.recover(h, path(path)));
    }

    /** An opaque token for the current exclusive writer, or null if absent. Keep it intact for recovery. */
    public byte[] getExclusiveWriterLeaseId(Path file) throws IOException {
        return client.use(h -> Native.exclusiveLease(h, path(file)));
    }

    /** Revoke only the observed grant. A replacement inode or a new active writer causes a conflict. */
    public void recoverLease(Path file, byte[] expected) throws IOException {
        client.use(h -> { Native.recoverObserved(h, path(file), expected); return null; });
    }

    @Override public NeoFSDataInputStream open(Path file, int bufferSize) throws IOException {
        int capacity = bufferSize(bufferSize);
        long pointer = client.use(h -> Native.openWithHint(h, path(file), capacity));
        return new NeoFSDataInputStream(new NeoInput(pointer, statistics, reads));
    }

    @Override public NeoFSDataInputStream open(Path file) throws IOException {
        return open(file, getConf().getInt("io.file.buffer.size", 4096));
    }

    private static int bufferSize(int size) {
        if (size <= 0) throw new IllegalArgumentException("Expected positive buffer size");
        return size;
    }

    private FSDataOutputStream createStream(Path file, FsPermission mode, boolean overwrite, int bufferSize,
            short copies, long blockSizeHint, Progressable progress, boolean recursive) throws IOException {
        bufferSize(bufferSize);
        checkMode(mode, FsPermission.getFileDefault(), getConf());
        // Writers such as ORC choose their own block size. NeoFS reports the filesystem's logical split size.
        if (blockSizeHint <= 0) throw new IllegalArgumentException("Expected positive block size");
        if (copies != replication) {
            throw new UnsupportedOperationException("NeoFS requires the filesystem's default replication");
        }
        long pointer = client.use(h -> Native.create(h, path(file), overwrite, recursive));
        return NeoOutput.wrap(pointer, statistics, progress);
    }

    @Override public FSDataOutputStream create(Path file, FsPermission mode, boolean overwrite, int bufferSize,
            short copies, long size, Progressable progress) throws IOException {
        return createStream(file, mode, overwrite, bufferSize, copies, size, progress, true);
    }

    private static boolean overwrite(EnumSet<CreateFlag> flags) {
        if (!flags.contains(CreateFlag.CREATE)
                || !EnumSet.of(CreateFlag.CREATE, CreateFlag.OVERWRITE).containsAll(flags)) {
            throw new UnsupportedOperationException("Only CREATE and optional OVERWRITE are supported");
        }
        return flags.contains(CreateFlag.OVERWRITE);
    }

    @Override public FSDataOutputStream create(Path file, FsPermission mode, EnumSet<CreateFlag> flags, int bufferSize,
            short copies, long size, Progressable progress, Options.ChecksumOpt checksum) throws IOException {
        if (checksum != null) throw new UnsupportedOperationException("Custom checksums are unsupported");
        return createStream(file, mode, overwrite(flags), bufferSize, copies, size, progress, true);
    }

    @Override public FSDataOutputStream createNonRecursive(Path file, FsPermission mode, EnumSet<CreateFlag> flags,
            int bufferSize, short copies, long size, Progressable progress) throws IOException {
        return createStream(file, mode, overwrite(flags), bufferSize, copies, size, progress, false);
    }

    @Override public FSDataOutputStream createNonRecursive(Path file, FsPermission mode, boolean overwrite,
            int bufferSize, short copies, long size, Progressable progress) throws IOException {
        return createStream(file, mode, overwrite, bufferSize, copies, size, progress, false);
    }

    @Override public FSDataOutputStream append(Path file, int bufferSize, Progressable progress) throws IOException {
        bufferSize(bufferSize);
        long pointer = client.use(h -> Native.append(h, path(file)));
        return NeoOutput.wrap(pointer, statistics, progress);
    }

    @Override public FSDataOutputStream append(Path file, int bufferSize, Progressable progress, boolean newBlock)
            throws IOException {
        if (newBlock) throw new UnsupportedOperationException("Cannot force a new HDFS block");
        return append(file, bufferSize, progress);
    }

    @Override public boolean setReplication(Path path, short replication) {
        throw new UnsupportedOperationException("Per-file replication is unavailable");
    }

    @Override public void setPermission(Path path, FsPermission permission) {
        throw new UnsupportedOperationException("NeoFS does not implement HDFS permissions");
    }

    @Override public void setOwner(Path path, String owner, String group) {
        throw new UnsupportedOperationException("NeoFS does not implement HDFS ownership");
    }
}
