package org.sitenetsoft.quarkus.irods.client.auth;

// Adapted from irods4j IRODSAuthPlugin.java (BSD-3-Clause)

import java.util.Optional;

import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.SessionToken;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;

import com.fasterxml.jackson.databind.node.ObjectNode;

import io.smallrye.mutiny.Uni;

/**
 * The {@code irods} scheme of iRODS 5.1 and later. Every request names the operation the server
 * should run in {@code next_operation}:
 * <pre>
 * server_prepare_auth_check       the server sets up its side (no secret sent)
 * server_auth_with_password       password in, session_token out   (password credential only)
 * server_auth_with_session_token  session_token in, logged in
 * </pre>
 * A {@link SessionToken} credential skips the password step. Either way the token the server
 * accepted is the derived credential. The password or token goes over the wire, so the
 * connection must be TLS unless {@code allowInsecureIrodsScheme} is set; the check happens
 * before anything is sent.
 */
final class IrodsSchemeAuth {

    private static final String PREPARE = "server_prepare_auth_check";
    private static final String WITH_PASSWORD = "server_auth_with_password";
    private static final String WITH_SESSION_TOKEN = "server_auth_with_session_token";

    private IrodsSchemeAuth() {
    }

    static Uni<AuthResult> authenticate(IrodsConnection conn, IrodsCredentials creds, IrodsClientOptions options) {
        if (!conn.info().secure() && !options.allowInsecureIrodsScheme()) {
            return Uni.createFrom().failure(AuthFlow.failure(
                    "irods authentication needs TLS; set allowInsecureIrodsScheme to send the credential without it"));
        }
        ObjectNode context = AuthWire.JSON.createObjectNode();
        context.put("scheme", AuthScheme.IRODS.wireName());
        // The proxy user authenticates; that covers proxied and non-proxied connections alike.
        context.put("user_name", options.proxyUsername());
        context.put("zone_name", options.proxyZone());

        // The secret is held back from the first request: the server needs none to prepare.
        ObjectNode prepare = context.deepCopy().put("next_operation", PREPARE);
        return AuthWire.send(conn, prepare).flatMap(ignored -> switch (creds) {
            case Password password -> {
                ObjectNode request = context.deepCopy();
                request.put("password", password.value());
                request.put("next_operation", WITH_PASSWORD);
                yield AuthWire.send(conn, request).flatMap(reply -> {
                    String token = reply.path("session_token").asText("");
                    if (token.isEmpty()) {
                        return Uni.createFrom().failure(AuthFlow.failure("Server reply is missing session_token"));
                    }
                    return withSessionToken(conn, context, token);
                });
            }
            case SessionToken token -> withSessionToken(conn, context, token.value());
        });
    }

    /** The last step of both paths: the server checks the token and the connection is logged in. */
    private static Uni<AuthResult> withSessionToken(IrodsConnection conn, ObjectNode context, String token) {
        ObjectNode request = context.deepCopy();
        request.put("session_token", token);
        request.put("next_operation", WITH_SESSION_TOKEN);
        return AuthWire.send(conn, request).map(reply -> {
            // This scheme has no challenge, so there is no session signature to record.
            conn.markAuthenticated(null);
            return new AuthResult(Optional.of(new DerivedCredential(AuthScheme.IRODS, new SessionToken(token))));
        });
    }
}
