package io.kytestore.neofs.flink;

import io.kytestore.neofs.NeoFileSystem;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.UUID;
import org.apache.flink.core.fs.RecoverableFsDataOutputStream;
import org.apache.flink.core.fs.RecoverableFsDataOutputStream.Committer;
import org.apache.flink.core.fs.RecoverableWriter;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.fs.hdfs.HadoopFileSystem;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;

/** One private sibling per Flink part. Only a successful exact rename publishes the file. */
final class NeoRecoverableWriter implements RecoverableWriter {
    private final NeoFileSystem fs;

    NeoRecoverableWriter(NeoFileSystem fs) { this.fs = fs; }

    @Override public boolean supportsResume() { return true; }
    @Override public boolean requiresCleanupOfRecoverableState() { return false; }
    @Override public boolean cleanupRecoverableState(ResumeRecoverable state) { return false; }

    @Override public SimpleVersionedSerializer<CommitRecoverable> getCommitRecoverableSerializer() {
        return new Part.Codec<>(CommitRecoverable.class);
    }

    @Override public SimpleVersionedSerializer<ResumeRecoverable> getResumeRecoverableSerializer() {
        return new Part.Codec<>(ResumeRecoverable.class);
    }

    @Override public RecoverableFsDataOutputStream open(org.apache.flink.core.fs.Path file) throws IOException {
        Path target = fs.makeQualified(HadoopFileSystem.toHadoopPath(file));
        if (target.getParent() == null) throw new IOException("Expected a file path");
        UUID id = UUID.randomUUID();
        return stream(target, id, fs.create(Part.staging(target, id), false), null);
    }

    private Stream stream(Path target, UUID id, FSDataOutputStream out, Part expected) throws IOException {
        try {
            Path staging = Part.staging(target, id);
            var file = fs.getFileIdentity(staging);
            byte[] lease = fs.getExclusiveWriterLeaseId(staging);
            if (lease == null || file.directory() || file.length() != out.getPos()
                    || (expected != null && (file.inode() != expected.inode() || file.length() != expected.offset()))) {
                throw new IOException("NeoFS part changed while opening " + staging);
            }
            return new Stream(out, new Part(target, id, file.inode(), file.length(), lease), expected != null);
        } catch (IOException | RuntimeException e) {
            try { out.close(); } catch (IOException close) { e.addSuppressed(close); }
            throw e;
        }
    }

    private Part checked(CommitRecoverable state) throws IOException {
        Part part = Part.require(state);
        if (!fs.getUri().getAuthority().equals(part.target().toUri().getAuthority())) {
            throw new IOException("Checkpoint belongs to a different NeoFS filesystem");
        }
        return part;
    }

    private static void verify(Part part, NeoFileSystem.FileIdentity file, boolean allowTail) throws IOException {
        if (file.directory() || part.inode() != file.inode() || file.length() < part.offset()
                || (!allowTail && file.length() != part.offset())) {
            throw new IOException("NeoFS checkpoint inode or length mismatch for " + part.target());
        }
    }

    // A crash can leave a live exclusive writer and bytes beyond the durable prefix.
    // Replay only the grant from this checkpoint. A later writer must win a conflict.
    private void restore(Part part) throws IOException {
        Path stage = part.staging();
        if (part.lease().length == 0) throw new IOException("Cannot resume a closed NeoFS part");
        fs.recoverLease(stage, part.lease());
        var file = fs.getFileIdentity(stage);
        verify(part, file, true);
        if (file.length() > part.offset() && !fs.truncate(stage, part.offset())) {
            throw new IOException("Incomplete NeoFS part truncation");
        }
    }

    @Override public RecoverableFsDataOutputStream recover(ResumeRecoverable state) throws IOException {
        Part part = checked(state);
        restore(part);
        return stream(part.target(), part.id(), fs.append(part.staging()), part);
    }

    @Override public Committer recoverForCommit(CommitRecoverable state) throws IOException {
        return new Publisher(checked(state));
    }

    private final class Publisher implements Committer {
        private final Part part;

        Publisher(Part part) { this.part = part; }

        @Override public CommitRecoverable getRecoverable() { return part; }
        @Override public void commit() throws IOException { publish(false); }
        @Override public void commitAfterRecovery() throws IOException { publish(true); }

        private void publish(boolean replay) throws IOException {
            Path stage = part.staging();
            try {
                if (part.lease().length != 0) restore(part);
                verify(part, fs.getFileIdentity(stage), false);
                if (!fs.isFileClosed(stage)) throw new IOException("NeoFS part still open: " + stage);
                fs.rename(stage, part.target(), Options.Rename.NONE);
            } catch (FileNotFoundException missing) {
                if (!replay) throw missing;
                // A lost reply is safe to acknowledge only for the same published inode.
                verify(part, fs.getFileIdentity(part.target()), false);
            }
        }
    }

    private final class Stream extends RecoverableFsDataOutputStream {
        private final FSDataOutputStream out;
        private final Part part;
        private boolean closed;
        private boolean retained;

        Stream(FSDataOutputStream out, Part part, boolean restored) {
            this.retained = restored;
            this.out = out;
            this.part = part;
        }

        @Override public void write(int value) throws IOException { out.write(value); }
        @Override public void write(byte[] data, int off, int len) throws IOException { out.write(data, off, len); }
        @Override public long getPos() { return out.getPos(); }
        @Override public void flush() throws IOException { out.flush(); }
        @Override public void sync() throws IOException { out.hsync(); }

        @Override public ResumeRecoverable persist() throws IOException {
            sync();
            retained = true;
            return new Part(part.target(), part.id(), part.inode(), getPos(), part.lease());
        }

        @Override public Committer closeForCommit() throws IOException {
            if (closed) throw new IOException("NeoFS part already closed");
            long end = getPos();
            retained = true;
            close();
            return new Publisher(new Part(part.target(), part.id(), part.inode(), end, new byte[0]));
        }

        @Override public void close() throws IOException {
            if (closed) return;
            closed = true;
            out.close();
            // Only a disposable, never-checkpointed private part can be removed.
            // Recovery may still need a previous checkpoint after this attempt exits.
            if (!retained && fs.getFileIdentity(part.staging()).inode() == part.inode()) {
                fs.delete(part.staging(), false);
            }
        }
    }
}
