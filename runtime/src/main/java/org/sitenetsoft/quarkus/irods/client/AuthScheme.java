package org.sitenetsoft.quarkus.irods.client;

/** iRODS authentication schemes, with the name the server's auth plugin framework uses. */
public enum AuthScheme {
    NATIVE("native"),
    PAM_PASSWORD("pam_password"),
    IRODS("irods");

    private final String wireName;

    AuthScheme(String wireName) {
        this.wireName = wireName;
    }

    public String wireName() {
        return wireName;
    }
}
