package org.sitenetsoft.quarkus.irods.client.model;

/**
 * @param append write after the end of an existing object instead of replacing its content
 * @param resource the resource to create the object on, or null for the server's default
 * @param computeChecksum have the server compute the checksum when the write is closed; it is
 *            returned in {@link WriteResult#checksum()}
 */
public record WriteOptions(boolean append, String resource, boolean computeChecksum) {

    public static WriteOptions defaults() {
        return new WriteOptions(false, null, false);
    }
}
