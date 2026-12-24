import io.kytestore.neofs.NeoFileSystem;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.Path;

/**
 * Test-only Hadoop wrapper. Only the publishing JVM installs it. Readers and recovery
 * jobs use the production filesystem. The parent kills the JVM outside Java shutdown.
 */
public final class CommitProbe extends FilterFileSystem {
    static final List<String> CUTS = List.of("before", "after", "live", "lost");
    private static final AtomicBoolean armed = new AtomicBoolean();
    private static volatile Path liveTarget;
    private static String scenario;
    private static String targetPattern;

    public CommitProbe() { super(new NeoFileSystem()); }
    @Override public String getScheme() { return fs.getScheme(); }

    static void arm(String cut, String pattern) {
        scenario = cut;
        targetPattern = pattern;
        armed.set(true);
    }

    static java.nio.file.Path marker(String cut) { return java.nio.file.Path.of(cut + ".cut"); }

    @Override public boolean rename(Path src, Path dst) throws IOException {
        if (dst.equals(liveTarget)) {
            return publishLive(src, dst, ((NeoFileSystem) fs).getFileIdentity(src).inode());
        }
        if (!armed.get() || !dst.toUri().getPath().matches(targetPattern) || !armed.compareAndSet(true, false)) {
            return super.rename(src, dst);
        }
        // The immutable inode encodes its home shard in the low 16 bits. The target
        // directory entry can be on another shard after a cross-shard rename.
        long inode = ((NeoFileSystem) fs).getFileIdentity(src).inode();
        boolean published = scenario.equals("after") || scenario.equals("lost");
        if (published && !super.rename(src, dst)) throw new IOException("publication rejected " + dst);
        var path = marker(scenario);
        var tmp = java.nio.file.Path.of(scenario + ".tmp");
        Files.write(tmp, List.of(Long.toString(inode), makeQualified(src).toString(), makeQualified(dst).toString()));
        Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE);
        if (scenario.equals("lost")) {
            // Simulate a caller that is still alive but cannot tell whether
            // publication happened. All subsequent operations go to NeoFS.
            System.out.println("Injected lost publication reply inode=" + inode + " target=" + dst.getName());
            throw new IOException("simulated lost successful rename response");
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(80);
        while (!Files.exists(java.nio.file.Path.of(scenario + ".resume"))) {
            if (System.nanoTime() > deadline) throw new IOException("no takeover confirmation");
            try { Thread.sleep(25); }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted during publication", e);
            }
        }
        Harness.check(!published && scenario.equals("live"), "invalid publication resume");
        liveTarget = dst;
        return publishLive(src, dst, inode);
    }

    // A framework can replace its temporary file after an unsuccessful attempt.
    // Record the successful source, not the first attempted inode. CREATE_NEW rejects
    // a second successful publication to the same version.
    private boolean publishLive(Path src, Path dst, long inode) throws IOException {
        boolean success = super.rename(src, dst);
        if (success) {
            Files.write(java.nio.file.Path.of("live.ack"),
                    List.of(Long.toString(inode), makeQualified(src).toString(), makeQualified(dst).toString()),
                    StandardOpenOption.CREATE_NEW);
            System.out.println("Acknowledged publication inode=" + inode + " target=" + dst.getName());
        }
        return success;
    }

    /** Inspect the original names before doing any repair or replay with a fresh client. */
    static Path publication(String cut, Configuration conf, boolean visible) throws IOException {
        var fields = Files.readAllLines(cut.equals("live") ? java.nio.file.Path.of("live.ack") : marker(cut));
        var src = new Path(fields.get(1));
        var dst = new Path(fields.get(2));
        try (var fs = NeoFileSystem.connect(dst.toUri(), conf)) {
            Harness.check(fs.exists(src) != visible && fs.exists(dst) == visible, "partial publication " + dst);
            Path actual = visible ? dst : src;
            Harness.check(fs.getFileIdentity(actual).inode() == Long.parseLong(fields.get(0)),
                    "publication changed inode");
            System.out.println("Verified " + cut + " publication visible=" + visible + " target=" + dst.getName());
            return actual;
        }
    }

    static Path root(String suite, String[] args, Configuration conf) throws Exception {
        Harness.check(args.length == 3 && args[0].equals(conf.get("fs.neofs.coordinator")), "wrong cluster");
        boolean writer = args[1].equals("start");
        Class<?> impl = FileSystem.getFileSystemClass("neofs", conf);
        Harness.check(impl == (writer ? CommitProbe.class : NeoFileSystem.class), "wrong filesystem " + impl);
        try (var admin = NeoFileSystem.connect(URI.create("neofs:///"), conf)) {
            var root = admin.makeQualified(new Path("/" + suite));
            if (writer) {
                Path work = new Path(root, args[2]);
                Harness.check(!admin.exists(work) && admin.mkdirs(work), "expected empty warehouse");
            }
            return root;
        }
    }
}
