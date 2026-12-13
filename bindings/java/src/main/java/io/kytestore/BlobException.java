package io.kytestore;

/** An SDK failure. An OUTCOME_UNKNOWN mutation may have committed. */
public final class BlobException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final BlobStatus status;

    public BlobException(int code, int causeCode) { this(new BlobStatus(code, causeCode)); }

    private BlobException(BlobStatus status) {
        super(status.toString());
        this.status = status;
    }

    public BlobStatus status() { return status; }
}
