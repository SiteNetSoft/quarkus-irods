package org.sitenetsoft.quarkus.irods.client.model;

/**
 * @param destResource resource that receives the copy, or null for the server's default
 * @param overwrite replace the destination if it exists; otherwise that is an error
 */
public record CopyOptions(String destResource, boolean overwrite) {

    public static CopyOptions defaults() {
        return new CopyOptions(null, false);
    }
}
