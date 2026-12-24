import io.kytestore.neofs.NeoFileSystem;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

/** A separate JVM owns its Hadoop caches and can only use the private cluster created by run.py. */
abstract class Harness {
    final Configuration conf = new Configuration();
    Path root;

    static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    /** Share the isolated classpath, configuration and native libraries, never JVM-local clients or locks. */
    final ProcessBuilder peer(Class<?> entry, String... args) {
        var command = new ArrayList<>(List.of(System.getProperty("java.home") + "/bin/java",
                "-ea", "-Xmx512m", "-XX:ActiveProcessorCount=2", "-Djava.net.preferIPv4Stack=true",
                "-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir"),
                "-Djava.library.path=" + System.getProperty("java.library.path"),
                "-cp", System.getProperty("java.class.path"), entry.getName(), conf.get("fs.neofs.coordinator")));
        command.addAll(List.of(args));
        return new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT);
    }

    abstract void exercise() throws Exception;

    final void run(String name, String[] args) throws Exception {
        check(args.length == 1 && args[0].equals(conf.get("fs.neofs.coordinator")), "wrong test configuration");
        check(FileSystem.getFileSystemClass("neofs", new Configuration(false)) == NeoFileSystem.class,
              "missing Hadoop FileSystem service provider");
        try (var admin = NeoFileSystem.connect(URI.create("neofs:///"), conf)) {
            root = admin.makeQualified(new Path("/" + name));
            check(root.getFileSystem(conf) instanceof NeoFileSystem, "framework paths must use NeoFS");
            check(!admin.exists(root) && admin.mkdirs(root), "expected an empty test filesystem");
            exercise();
            // An independent JNI client must see real files, including after the framework has closed its writers.
            var summary = admin.getContentSummary(root);
            check(summary.getFileCount() > 0 && summary.getLength() > 0, "no output visible through NeoFS");
            System.out.printf("Verified %s files=%d bytes=%d%n", root, summary.getFileCount(), summary.getLength());
            check(admin.delete(root, true) && !admin.exists(root), "recursive cleanup failed");
        } finally {
            FileSystem.closeAll();
        }
        System.out.println("PASS " + name);
    }
}
