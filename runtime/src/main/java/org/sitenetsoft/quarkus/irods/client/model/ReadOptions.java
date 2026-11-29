package org.sitenetsoft.quarkus.irods.client.model;

/**
 * @param offset the first byte to read, 0 or more
 * @param length how many bytes to read at most, or -1 for everything up to the end
 * @param replicaNumber the replica to read, or null for the server's choice
 * @param resource the root resource holding the replica to read, or null for the server's choice
 */
public record ReadOptions(long offset, long length, Integer replicaNumber, String resource) {

    /** Length meaning "up to the end of the object". */
    public static final long TO_END = -1;

    public static ReadOptions defaults() {
        return new ReadOptions(0, TO_END, null, null);
    }
}
