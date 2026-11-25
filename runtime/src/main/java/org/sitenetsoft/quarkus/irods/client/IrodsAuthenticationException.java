package org.sitenetsoft.quarkus.irods.client;

import java.util.List;

/** Authentication failed. */
public class IrodsAuthenticationException extends IrodsException {

    public IrodsAuthenticationException(int code, String codeName, String message, List<String> serverMessages) {
        super(code, codeName, message, serverMessages);
    }
}
