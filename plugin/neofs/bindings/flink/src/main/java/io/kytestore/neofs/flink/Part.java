package io.kytestore.neofs.flink;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.util.UUID;
import org.apache.flink.core.fs.RecoverableWriter.CommitRecoverable;
import org.apache.flink.core.fs.RecoverableWriter.ResumeRecoverable;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.hadoop.fs.Path;

/** A checkpoint names a private inode, a durable byte prefix and the grant that wrote it. */
record Part(Path target, UUID id, long inode, long offset, byte[] lease) implements ResumeRecoverable {
    static Path staging(Path target, UUID id) {
        return new Path(target.getParent(), ".neofs-" + id + ".inprogress");
    }

    Path staging() { return staging(target, id); }

    static Part require(CommitRecoverable value) throws IOException {
        if (value instanceof Part part) return part;
        throw new IOException("Not a NeoFS part");
    }

    // Flink can promote a resume handle directly to a pending commit. Both serializers
    // use the same versioned format. A closed part has no remaining writer grant.
    static final class Codec<T extends CommitRecoverable> implements SimpleVersionedSerializer<T> {
        private static final int LEASE_BYTES = 4 * Long.BYTES; // Version 1 carries neofs_writer_lease_id_t.
        private final Class<T> type;

        Codec(Class<T> type) { this.type = type; }

        @Override public int getVersion() { return 1; }

        @Override public byte[] serialize(T value) throws IOException {
            var part = require(value);
            var bytes = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(bytes)) {
                // URI.toASCIIString() normalizes decomposed Unicode names to NFC.
                // The stored filename must retain the original sequence of code points.
                out.writeUTF(part.target.toUri().toString());
                out.writeLong(part.id.getMostSignificantBits());
                out.writeLong(part.id.getLeastSignificantBits());
                out.writeLong(part.inode);
                out.writeLong(part.offset);
                out.writeByte(part.lease.length);
                out.write(part.lease);
            }
            return bytes.toByteArray();
        }

        @Override public T deserialize(int version, byte[] bytes) throws IOException {
            if (version != getVersion()) throw new IOException("Unsupported NeoFS part version " + version);
            try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
                URI uri = URI.create(in.readUTF());
                var target = new Path(uri);
                var id = new UUID(in.readLong(), in.readLong());
                long inode = in.readLong(), offset = in.readLong();
                int size = in.readUnsignedByte();
                if (!"neofs".equals(uri.getScheme()) || uri.getAuthority() == null || !target.isAbsolute()
                        || target.getParent() == null || uri.getQuery() != null || uri.getFragment() != null
                        || inode == 0 || offset < 0 || in.available() != size || (size != 0 && size != LEASE_BYTES)) {
                    throw new IOException("Invalid NeoFS part");
                }
                return type.cast(new Part(target, id, inode, offset, in.readAllBytes()));
            } catch (IllegalArgumentException e) {
                throw new IOException("Invalid NeoFS part URI", e);
            }
        }
    }
}
