package org.sitenetsoft.quarkus.irods.client.model;

/**
 * A contiguous byte range of a data object: {@code length} bytes starting at {@code offset}.
 * {@code IrodsClient.writeParallel} asks its source for one Range per stream.
 */
public record Range(long offset, long length) {
}
