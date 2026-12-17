package io.kytestore.neofs;

import java.io.IOException;
import org.apache.hadoop.fs.FSDataInputStream;

/** Standard Hadoop input with a length query tied to the open inode, even after a rename. */
public final class NeoFSDataInputStream extends FSDataInputStream {
    NeoFSDataInputStream(NeoInput stream) {
        super(stream);
    }

    public long getVisibleLength() throws IOException {
        return ((NeoInput) getWrappedStream()).visibleLength();
    }
}
