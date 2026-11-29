package org.sitenetsoft.quarkus.irods.client.model;

/**
 * How {@code IrodsClient.open} opens a data object. Each mode is a POSIX open(2) flag set, which
 * the server reads in DataObjInp_PI.openFlags. The octal values are the Linux ones iRODS uses.
 */
public enum OpenMode {

    /** O_RDONLY: read an existing object. */
    READ(0),
    /** O_WRONLY | O_CREAT | O_TRUNC: create the object, or empty an existing one, and write. */
    WRITE_TRUNCATE(1 | 0100 | 01000),
    /** O_WRONLY | O_CREAT | O_APPEND: create the object if missing and write after its end. */
    WRITE_APPEND(1 | 0100 | 02000),
    /** O_RDWR: read and write an existing object (used to join a parallel write). */
    READ_WRITE(2);

    private final int flags;

    OpenMode(int flags) {
        this.flags = flags;
    }

    /** The value for DataObjInp_PI.openFlags. */
    public int flags() {
        return flags;
    }
}
