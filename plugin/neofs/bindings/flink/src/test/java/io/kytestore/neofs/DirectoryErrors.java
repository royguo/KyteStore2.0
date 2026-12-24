package io.kytestore.neofs;

/** Use the same typed error as JNI without a live cluster or a public exception factory. */
public final class DirectoryErrors {
    private DirectoryErrors() {}
    public static NeoIOException error(String status) { return new NeoIOException(status, "ok", "mkdirs"); }
}
