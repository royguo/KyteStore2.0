package io.kytestore.neofs;

import java.io.IOException;

/** A native failure. An unknown outcome requires reconciliation before retrying a mutation. */
public final class NeoIOException extends IOException {
    private static final long serialVersionUID = 1L;
    private final String status;
    private final String nativeCause;

    NeoIOException(String status, String cause, String detail) {
        super(status + " (" + cause + "): " + detail);
        this.status = status;
        this.nativeCause = cause;
    }

    public String getStatus() { return status; }
    public String getNativeCause() { return nativeCause; }
    public boolean isOutcomeUnknown() { return "outcome_unknown".equals(status); }
}
