package org.sitenetsoft.quarkus.irods.client;

import java.util.List;

/** No connection became available in time. */
public class IrodsPoolExhaustedException extends IrodsException {

    public IrodsPoolExhaustedException(int code, String codeName, String message, List<String> serverMessages) {
        super(code, codeName, message, serverMessages);
    }
}
