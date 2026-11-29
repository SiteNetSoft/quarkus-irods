package org.sitenetsoft.quarkus.irods.client.model;

import java.time.Instant;

/**
 * One item of a listing.
 *
 * @param path the full logical path
 * @param type data object or collection
 * @param size size in bytes (0 for a collection); for a data object with several replicas, the
 *        size of its first replica
 * @param modified last modification time, or null if the catalog holds none
 */
public record IrodsEntry(String path, IrodsObjectType type, long size, Instant modified) {
}
