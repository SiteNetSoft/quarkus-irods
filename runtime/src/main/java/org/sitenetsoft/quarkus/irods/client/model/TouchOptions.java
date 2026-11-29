package org.sitenetsoft.quarkus.irods.client.model;

import java.time.Instant;

/**
 * @param mtime modification time to set, or null for "now"
 * @param noCreate do not create a missing data object (the server then does nothing, it does not report an error)
 */
public record TouchOptions(Instant mtime, boolean noCreate) {

    public static TouchOptions defaults() {
        return new TouchOptions(null, false);
    }
}
