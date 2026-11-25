package org.sitenetsoft.quarkus.irods.client;

import java.util.List;

/** Object not found. */
public class IrodsNotFoundException extends IrodsException {

    public IrodsNotFoundException(int code, String codeName, String message, List<String> serverMessages) {
        super(code, codeName, message, serverMessages);
    }
}
