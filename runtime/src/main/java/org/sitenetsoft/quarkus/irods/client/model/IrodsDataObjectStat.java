package org.sitenetsoft.quarkus.irods.client.model;

import java.time.Instant;

/**
 * What rcObjStat tells about a data object or collection.
 *
 * @param path the logical path that was asked for
 * @param type data object, collection or other
 * @param size size in bytes (0 for collections)
 * @param owner the owner's user name
 * @param ownerZone the owner's zone
 * @param created creation time
 * @param modified last modification time
 * @param checksum the checksum the server reports in the stat, or null if it reports none
 */
public record IrodsDataObjectStat(
        String path,
        IrodsObjectType type,
        long size,
        String owner,
        String ownerZone,
        Instant created,
        Instant modified,
        String checksum) {
}
