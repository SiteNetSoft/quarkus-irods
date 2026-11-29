package org.sitenetsoft.quarkus.irods.client.model;

/** The access levels of rcModAccessControl and of the atomic ACL JSON. NULL removes the grant. */
public enum Permission {
    NULL("null"),
    READ("read"),
    WRITE("write"),
    OWN("own");

    private final String wire;

    Permission(String wire) {
        this.wire = wire;
    }

    /** The access level string the server expects. */
    public String wire() {
        return wire;
    }
}
