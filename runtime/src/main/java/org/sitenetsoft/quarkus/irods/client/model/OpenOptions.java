package org.sitenetsoft.quarkus.irods.client.model;

/**
 * @param resource the root resource of the replica to open, or null for the server's choice
 * @param replicaNumber the replica to open, or null for the server's choice
 * @param replicaToken the token of a replica another stream already holds open for writing, to
 *            write to it in parallel; null otherwise
 */
public record OpenOptions(String resource, Integer replicaNumber, String replicaToken) {

    public static OpenOptions defaults() {
        return new OpenOptions(null, null, null);
    }
}
