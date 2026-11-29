package org.sitenetsoft.quarkus.irods.client.auth;

import java.util.List;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticationException;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.internal.ErrorMapping;

import io.smallrye.mutiny.Uni;

/** Entry point of authentication: picks the flow for a scheme and logs a connection in. */
public final class AuthFlow {

    private AuthFlow() {
    }

    /**
     * Logs {@code c} in. On success {@code c.info().loggedIn()} is true. Fails with
     * {@link IrodsAuthenticationException} on wrong credentials, wrong credential type or a
     * secret that would be sent over a connection that is not TLS without the matching allow option.
     */
    public static Uni<AuthResult> authenticate(IrodsConnection c, AuthScheme scheme, IrodsCredentials creds,
            IrodsClientOptions o) {
        return switch (scheme) {
            case NATIVE -> NativeAuth.authenticate(c, creds, o);
            case PAM_PASSWORD -> PamPasswordAuth.authenticate(c, creds, o);
            case IRODS -> IrodsSchemeAuth.authenticate(c, creds, o);
        };
    }

    /**
     * Logs {@code c} in again with a credential an earlier login produced (used on reconnect).
     * A native derived credential is already the time-limited password, so no ttl is requested
     * with it: trading it for yet another limited password would keep extending its lifetime.
     */
    public static Uni<AuthResult> authenticate(IrodsConnection c, DerivedCredential derived, IrodsClientOptions o) {
        if (derived.scheme() == AuthScheme.NATIVE) {
            return NativeAuth.authenticate(c, derived.credentials(), o, 0);
        }
        return authenticate(c, derived.scheme(), derived.credentials(), o);
    }

    /** CAT_INVALID_AUTHENTICATION as an authentication exception. */
    static IrodsAuthenticationException failure(String message) {
        int code = IRODSErrorCodes.CAT_INVALID_AUTHENTICATION;
        return new IrodsAuthenticationException(code, ErrorMapping.codeName(code), message, List.of());
    }
}
