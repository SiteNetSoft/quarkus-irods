package org.sitenetsoft.quarkus.irods.client;

import java.util.List;

/**
 * Base class for all iRODS client failures. Carries the iRODS error code (for example -4000),
 * its symbolic name and any extra messages the server sent in the RError section of a reply.
 */
public class IrodsException extends RuntimeException {

    private final int code;
    private final String codeName;
    private final List<String> serverMessages;

    public IrodsException(int code, String codeName, String message, List<String> serverMessages) {
        super(message);
        this.code = code;
        this.codeName = codeName;
        this.serverMessages = serverMessages == null ? List.of() : List.copyOf(serverMessages);
    }

    public int code() {
        return code;
    }

    public String codeName() {
        return codeName;
    }

    /** Never null. */
    public List<String> serverMessages() {
        return serverMessages;
    }
}
