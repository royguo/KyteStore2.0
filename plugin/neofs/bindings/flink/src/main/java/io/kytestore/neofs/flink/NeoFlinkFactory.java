package io.kytestore.neofs.flink;

import io.kytestore.neofs.NeoFileSystem;
import java.io.IOException;
import java.net.URI;
import java.util.Map;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.FileSystemFactory;
import org.apache.flink.core.fs.RecoverableWriter;
import org.apache.flink.runtime.fs.hdfs.HadoopFileSystem;
import org.apache.flink.runtime.util.HadoopUtils;

/** Optional Flink service provider. Delegate normal IO and all storage semantics to NeoFileSystem. */
public final class NeoFlinkFactory implements FileSystemFactory {
    private Configuration config = new Configuration();

    @Override public String getScheme() { return "neofs"; }

    @Override public void configure(Configuration config) { this.config = config; }

    @Override public FileSystem create(URI uri) throws IOException {
        var fs = NeoFileSystem.connect(uri, HadoopUtils.getHadoopConfiguration(config));
        long budget = MkdirRetry.budgetMillis(config.get(CheckpointingOptions.CHECKPOINTING_TIMEOUT));
        return new HadoopFileSystem(fs) {
            @Override public boolean mkdirs(Path path) throws IOException {
                return MkdirRetry.run(() -> super.mkdirs(path), budget);
            }

            @Override public RecoverableWriter createRecoverableWriter() {
                return new NeoRecoverableWriter(fs);
            }

            @Override public RecoverableWriter createRecoverableWriter(Map<String, String> options) {
                return createRecoverableWriter();
            }
        };
    }
}
