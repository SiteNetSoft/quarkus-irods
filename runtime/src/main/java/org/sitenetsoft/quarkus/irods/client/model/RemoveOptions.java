package org.sitenetsoft.quarkus.irods.client.model;

/**
 * @param force delete for good instead of moving to the trash
 * @param recursive remove a collection with everything in it; ignored for a data object
 */
public record RemoveOptions(boolean force, boolean recursive) {

    public static RemoveOptions defaults() {
        return new RemoveOptions(false, false);
    }
}
