package org.sitenetsoft.quarkus.irods.client.auth;

// Adapted from irods4j PamPasswordAuthPlugin.java (BSD-3-Clause)

import java.util.Optional;

import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;

import com.fasterxml.jackson.databind.node.ObjectNode;

import io.smallrye.mutiny.Uni;

/**
 * PAM authentication, in two steps:
 * <ol>
 * <li>One {@code auth_agent_auth_request} with the PAM password ({@code a_pw}) and, if wanted,
 * a ttl ({@code a_ttl}). The agent checks the password with PAM and answers with a
 * time-limited iRODS password in {@code request_result}.</li>
 * <li>The native flow, with that time-limited password. It is also what the caller keeps as the
 * derived credential: later logins use it with the {@code native} scheme and the PAM password
 * is not sent again.</li>
 * </ol>
 * The PAM password is the only secret that goes over the wire, in step 1 only, so the connection
 * must be TLS unless {@code allowInsecurePam} is set. The check happens before anything is sent.
 */
final class PamPasswordAuth {

    private PamPasswordAuth() {
    }

    static Uni<AuthResult> authenticate(IrodsConnection conn, IrodsCredentials creds, IrodsClientOptions options) {
        // Fail closed: only a password can be checked by PAM, never a token.
        if (!(creds instanceof Password password)) {
            return Uni.createFrom().failure(AuthFlow.failure("pam_password authentication needs a Password credential"));
        }
        if (!conn.info().secure() && !options.allowInsecurePam()) {
            return Uni.createFrom().failure(AuthFlow.failure(
                    "pam_password authentication needs TLS; set allowInsecurePam to send the password without it"));
        }
        ObjectNode request = AuthWire.JSON.createObjectNode();
        request.put("scheme", AuthScheme.PAM_PASSWORD.wireName());
        // The proxy user authenticates; that covers proxied and non-proxied connections alike.
        request.put("user_name", options.proxyUsername());
        request.put("zone_name", options.proxyZone());
        request.put("a_pw", password.value());
        if (options.authTtlHours() != 0) {
            request.put("a_ttl", String.valueOf(options.authTtlHours()));
        }
        request.put("next_operation", "auth_agent_auth_request");

        return AuthWire.send(conn, request).flatMap(reply -> {
            String timeLimited = reply.path("request_result").asText("");
            if (timeLimited.isEmpty()) {
                return Uni.createFrom().failure(AuthFlow.failure("Server reply is missing request_result"));
            }
            // Step 2: native login with the time-limited password; ttl 0, it already is one.
            return NativeAuth.authenticate(conn, new Password(timeLimited), options, 0)
                    .map(ignored -> new AuthResult(Optional.of(
                            new DerivedCredential(AuthScheme.NATIVE, new Password(timeLimited)))));
        });
    }
}
