package org.sitenetsoft.quarkus.irods.client.model;

/**
 * @param force compute the checksum again even if the catalog already has one
 * @param verify compare with the stored checksum and fail if they differ
 * @param replicaNumber the replica to checksum, or null for the server's choice
 */
public record ChecksumOptions(boolean force, boolean verify, Integer replicaNumber) {

    public static ChecksumOptions defaults() {
        return new ChecksumOptions(false, false, null);
    }
}
