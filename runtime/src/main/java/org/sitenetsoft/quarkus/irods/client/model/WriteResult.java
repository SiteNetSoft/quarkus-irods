package org.sitenetsoft.quarkus.irods.client.model;

/**
 * @param path the logical path written
 * @param bytesWritten how many bytes the server accepted
 * @param replicaNumber the replica that was written
 * @param checksum the checksum the server computed ("sha2:..."), or null if none was requested
 */
public record WriteResult(String path, long bytesWritten, int replicaNumber, String checksum) {
}
