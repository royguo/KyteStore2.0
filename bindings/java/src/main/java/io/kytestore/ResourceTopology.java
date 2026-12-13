package io.kytestore;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Atomic Coordinator resource assignments within one namespace and directory. */
public final class ResourceTopology {
    /** Empty fromGroup claims an unassigned ID. Empty toGroup releases it. All 64 resource bits are significant. */
    public record Change(long resourceId, BlobName fromGroup, BlobName toGroup) {}

    // JNI only populates this private copy. A failed or incomplete snapshot is never published.
    static final class Groups {
        final Map<BlobName, List<Long>> entries = new LinkedHashMap<>();
        private void add(byte[] name, long[] ids) {
            entries.put(BlobName.ofBytes(name), Arrays.stream(ids).boxed().toList());
        }
    }

    public static final class Snapshot {
        private final long revision;
        private final Map<BlobName, List<Long>> groups;
        private final Map<Long, BlobName> owners = new HashMap<>();

        private Snapshot(long revision, Groups groups) {
            this.revision = revision;
            this.groups = Collections.unmodifiableMap(groups.entries);
            this.groups.forEach((name, ids) -> ids.forEach(id -> owners.put(id, name)));
        }
        public long revision() { return revision; }
        public Map<BlobName, List<Long>> ownerGroups() { return groups; }
        /** An unknown group is absent. A known group may hold an empty list. */
        public Optional<List<Long>> resourcesOf(BlobName group) { return Optional.ofNullable(groups.get(group)); }
        public Optional<BlobName> ownerOf(long resource) { return Optional.ofNullable(owners.get(resource)); }
    }

    private final BlobClient client;
    private final int namespaceId;
    private final BlobName directory;

    ResourceTopology(BlobClient client, int namespaceId, BlobName directory) {
        this.client = client;
        this.namespaceId = namespaceId;
        this.directory = directory;
    }

    public Snapshot readAssignments() {
        var groups = new Groups();
        long revision = client.use(p -> Native.readAssignments(p, namespaceId, directory.nativeBytes(), groups));
        return new Snapshot(revision, groups);
    }

    /** Move a batch from a single owner to another in one revision. */
    public long transferResources(long revision, BlobName requestId, BlobName from, BlobName to, long... resources) {
        checkCount(resources.length);
        var changes = new ArrayList<Change>(resources.length);
        for (long id : resources) changes.add(new Change(id, from, to));
        return applyAssignments(revision, requestId, changes);
    }

    /** Retry an uncertain commit with exactly the same request ID, revision and changes. */
    public long applyAssignments(long revision, BlobName requestId, List<Change> changes) {
        int count = changes.size();
        checkCount(count);
        long[] resources = new long[count];
        byte[][] from = new byte[count][], to = new byte[count][];
        for (int i = 0; i < count; ++i) {
            var change = changes.get(i);
            resources[i] = change.resourceId;
            from[i] = change.fromGroup.nativeBytes();
            to[i] = change.toGroup.nativeBytes();
        }
        return client.use(p -> Native.applyAssignments(p, namespaceId, directory.nativeBytes(), revision,
                                                       requestId.nativeBytes(), resources, from, to));
    }
    private static void checkCount(int count) {
        if (count < 1 || count > 1024) throw new IllegalArgumentException("Expected 1..1024 changes");
    }
}
