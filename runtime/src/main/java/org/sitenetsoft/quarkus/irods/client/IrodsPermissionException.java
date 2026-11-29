package org.sitenetsoft.quarkus.irods.client;

import java.util.List;

/** Permission denied. */
public class IrodsPermissionException extends IrodsException {

    public IrodsPermissionException(int code, String codeName, String message, List<String> serverMessages) {
        super(code, codeName, message, serverMessages);
    }
}
