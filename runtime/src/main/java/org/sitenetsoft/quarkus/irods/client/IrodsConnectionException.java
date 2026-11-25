package org.sitenetsoft.quarkus.irods.client;

import java.util.List;

/** Connection or protocol failure. */
public class IrodsConnectionException extends IrodsException {

    public IrodsConnectionException(int code, String codeName, String message, List<String> serverMessages) {
        super(code, codeName, message, serverMessages);
    }
}
