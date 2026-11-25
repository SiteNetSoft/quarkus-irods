package org.sitenetsoft.quarkus.irods.client.auth;

import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;

/** A credential the server handed out during login (e.g. a time-limited password) that later logins can use instead of the original. */
public record DerivedCredential(AuthScheme scheme, IrodsCredentials credentials) {
}
