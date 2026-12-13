package io.kytestore;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Fenced MetaServer leases in one namespace. Serialize renewals of each grant through the acquiring client. */
public final class LeaseClient {
    /** Owner zero denotes a free resource. Expiry is absolute microseconds on the metastore clock. */
    public record State(long owner, long fence, long expiresUs, Optional<BlobId> head) {
        public State { Objects.requireNonNull(head); }
    }
    public record Renewal(BlobName resource, State grant) {}
    /** A conflict affects only this entry. The state is present on success. */
    public record RenewalResult(BlobStatus status, Optional<State> state) {}

    private static final int INSPECT = 0, ACQUIRE = 1, RENEW = 2, RELEASE = 3, PUBLISH = 4;
    private static final int STATE_WORDS = 5;
    private final BlobClient client;
    private final int namespaceId;

    LeaseClient(BlobClient client, int namespaceId) {
        this.client = client;
        this.namespaceId = namespaceId;
    }

    private static Optional<BlobId> head(long[] values, int i) {
        return values[i] == 0 && values[i + 1] == 0
            ? Optional.empty() : Optional.of(new BlobId(values[i], values[i + 1]));
    }
    private static State state(long[] values, int i) {
        return new State(values[i], values[i + 1], values[i + 2], head(values, i + 3));
    }
    private State change(BlobName resource, int action, long owner, long fence, int ttlMs, BlobId next) {
        long[] result = new long[STATE_WORDS];
        client.use(p -> {
            Native.changeLease(p, namespaceId, resource.nativeBytes(), action, owner, fence, ttlMs,
                               next == null ? 0 : next.high(), next == null ? 0 : next.low(), result);
            return null;
        });
        return state(result, 0);
    }

    public State acquire(BlobName resource, long owner, int ttlMs) {
        return change(resource, ACQUIRE, owner, 0, ttlMs, null);
    }
    public State inspect(BlobName resource) { return change(resource, INSPECT, 0, 0, 0, null); }
    public State renew(BlobName resource, State grant, int ttlMs) {
        return change(resource, RENEW, grant.owner, grant.fence, ttlMs, null);
    }
    public void release(BlobName resource, State grant) {
        change(resource, RELEASE, grant.owner, grant.fence, 0, null);
    }
    public void publishHead(BlobName resource, State grant, BlobId head) {
        change(resource, PUBLISH, grant.owner, grant.fence, 0, Objects.requireNonNull(head));
    }

    /** Renew up to 256 distinct grants in order. An RPC failure throws and leaves prior deadlines unchanged. */
    public List<RenewalResult> batchRenew(List<Renewal> requests, int ttlMs, int timeoutMs) {
        int count = requests.size();
        if (count < 1 || count > 256 || timeoutMs <= 0)
            throw new IllegalArgumentException("Expected 1..256 renewals and a positive timeout");
        byte[][] resources = new byte[count][];
        long[] grants = new long[2 * count];
        for (int i = 0; i < count; ++i) {
            var request = requests.get(i);
            resources[i] = request.resource.nativeBytes();
            grants[2 * i] = request.grant.owner;
            grants[2 * i + 1] = request.grant.fence;
        }
        long[] result = new long[(STATE_WORDS + 1) * count];
        client.use(p -> {
            Native.batchRenewLeases(p, namespaceId, resources, grants, ttlMs, timeoutMs, result);
            return null;
        });
        var entries = new ArrayList<RenewalResult>(count);
        for (int i = 0; i < result.length; i += STATE_WORDS + 1) {
            var status = new BlobStatus((int)result[i], BlobStatus.OK);
            entries.add(new RenewalResult(status, status.code() == BlobStatus.OK
                ? Optional.of(state(result, i + 1)) : Optional.empty()));
        }
        return List.copyOf(entries);
    }

    /** Read one snapshot. IDs must increase in unsigned order. An unpublished slot is empty. */
    public List<Optional<BlobId>> inspectHeads(BlobName directory, long... ids) {
        return heads(null, null, directory, ids, null);
    }
    /** Bind all slots or none to this live grant, retaining previously published pointers. */
    public List<Optional<BlobId>> bindHeads(BlobName resource, State grant, BlobName directory, long... ids) {
        return heads(Objects.requireNonNull(resource), Objects.requireNonNull(grant), directory, ids, null);
    }
    public void publishBoundHead(BlobName resource, State grant, BlobName directory, long id, BlobId head) {
        heads(Objects.requireNonNull(resource), Objects.requireNonNull(grant), directory,
              new long[]{id}, Objects.requireNonNull(head));
    }
    private List<Optional<BlobId>> heads(BlobName resource, State grant, BlobName directory, long[] ids, BlobId next) {
        if (ids.length < 1 || ids.length > 1024) throw new IllegalArgumentException("Expected 1..1024 head IDs");
        long[] result = new long[2 * ids.length];
        client.use(p -> {
            Native.leaseHeads(p, namespaceId, resource == null ? null : resource.nativeBytes(),
                              grant == null ? 0 : grant.owner, grant == null ? 0 : grant.fence,
                              directory.nativeBytes(), ids, next == null ? 0 : next.high(),
                              next == null ? 0 : next.low(), result);
            return null;
        });
        var entries = new ArrayList<Optional<BlobId>>(ids.length);
        for (int i = 0; i < result.length; i += 2) entries.add(head(result, i));
        return List.copyOf(entries);
    }
}
