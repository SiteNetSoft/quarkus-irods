package org.sitenetsoft.quarkus.irods.client.auth;

// Adapted from irods4j NativeAuthPlugin.java and AuthManager.java (BSD-3-Clause)

import java.nio.charset.StandardCharsets;
import java.util.Optional;

import org.irods.irods4j.common.Obfuscation;
import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.GetLimitedPasswordInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.GetLimitedPasswordOut_PI;
import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsReply;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;

/**
 * Native (password) authentication over the iRODS 4.3+ authentication plugin framework
 * (API 110000). It is a small state machine: every state is one "operation" name, and each
 * operation turns the JSON context into the next context, which names the next operation.
 * <pre>
 * auth_client_start          add user and zone
 * auth_client_auth_request   ask the agent for a challenge (server round trip)
 * auth_establish_context     compute the digest of challenge + password (local)
 * auth_client_auth_response  send the digest (server round trip)
 * store_time_limited_password   if a ttl was requested: fetch a limited password and start over with it
 * complete_authentication    mark the connection logged in
 * </pre>
 * The password lives in the context under {@code a_pw} but is removed from every message sent.
 */
final class NativeAuth {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final String CLIENT_START = "auth_client_start";
    private static final String CLIENT_AUTH_REQUEST = "auth_client_auth_request";
    private static final String AGENT_AUTH_REQUEST = "auth_agent_auth_request";
    private static final String ESTABLISH_CONTEXT = "auth_establish_context";
    private static final String CLIENT_AUTH_RESPONSE = "auth_client_auth_response";
    private static final String AGENT_AUTH_RESPONSE = "auth_agent_auth_response";
    private static final String STORE_TIME_LIMITED_PASSWORD = "store_time_limited_password";
    private static final String COMPLETE_AUTHENTICATION = "complete_authentication";
    private static final String FLOW_COMPLETE = "authentication_flow_complete";

    private static final String NEXT = "next_operation";
    private static final String PASSWORD = "a_pw";
    private static final String TTL = "a_ttl";

    private final IrodsConnection conn;
    private final IrodsClientOptions options;
    /** The session signature of the latest challenge; applied to the connection on completion. */
    private String sessionSignature;
    /** The time-limited password, once the server issued one. */
    private String derivedPassword;

    private NativeAuth(IrodsConnection conn, IrodsClientOptions options) {
        this.conn = conn;
        this.options = options;
    }

    static Uni<AuthResult> authenticate(IrodsConnection conn, IrodsCredentials creds, IrodsClientOptions options) {
        // Fail closed: a token is not a password, and guessing would send the wrong secret.
        if (!(creds instanceof Password password)) {
            return Uni.createFrom().failure(AuthFlow.failure("Native authentication needs a Password credential"));
        }
        ObjectNode context = JSON.createObjectNode();
        context.put(PASSWORD, password.value());
        if (options.authTtlHours() != 0) {
            context.put(TTL, String.valueOf(options.authTtlHours()));
        }
        context.put("scheme", AuthScheme.NATIVE.wireName());
        return new NativeAuth(conn, options).run(CLIENT_START, context);
    }

    /** Runs one operation, then the one it names, until the connection is logged in. */
    private Uni<AuthResult> run(String operation, ObjectNode context) {
        return execute(operation, context).flatMap(next -> {
            if (conn.info().loggedIn()) {
                return Uni.createFrom().item(new AuthResult(Optional.ofNullable(derivedPassword)
                        .map(p -> new DerivedCredential(AuthScheme.NATIVE, new Password(p)))));
            }
            String nextOperation = next.path(NEXT).asText("");
            if (nextOperation.isEmpty() || FLOW_COMPLETE.equals(nextOperation)) {
                return Uni.createFrom().failure(AuthFlow.failure("Authentication flow completed without success"));
            }
            return run(nextOperation, next);
        });
    }

    private Uni<ObjectNode> execute(String operation, ObjectNode context) {
        return switch (operation) {
            case CLIENT_START -> Uni.createFrom().item(clientStart(context));
            case CLIENT_AUTH_REQUEST -> clientAuthRequest(context);
            case ESTABLISH_CONTEXT -> Uni.createFrom().item(() -> establishContext(context));
            case CLIENT_AUTH_RESPONSE -> clientAuthResponse(context);
            case STORE_TIME_LIMITED_PASSWORD -> storeTimeLimitedPassword(context);
            case COMPLETE_AUTHENTICATION -> Uni.createFrom().item(() -> completeAuthentication());
            default -> Uni.createFrom().failure(AuthFlow.failure("Unknown authentication operation: " + operation));
        };
    }

    private ObjectNode clientStart(ObjectNode context) {
        ObjectNode resp = context.deepCopy();
        resp.put(NEXT, CLIENT_AUTH_REQUEST);
        // The proxy user authenticates; that covers proxied and non-proxied connections alike.
        resp.put("user_name", options.proxyUsername());
        resp.put("zone_name", options.proxyZone());
        return resp;
    }

    private Uni<ObjectNode> clientAuthRequest(ObjectNode context) {
        ObjectNode req = context.deepCopy();
        req.put(NEXT, AGENT_AUTH_REQUEST);
        return send(req).map(resp -> {
            restorePassword(context, resp);
            resp.put(NEXT, ESTABLISH_CONTEXT);
            return resp;
        });
    }

    private ObjectNode establishContext(ObjectNode context) {
        if (!context.hasNonNull("user_name") || !context.hasNonNull("request_result")) {
            throw AuthFlow.failure("Server reply is missing user_name and/or request_result");
        }
        String challenge = context.get("request_result").asText();
        sessionSignature = NativeDigest.sessionSignature(challenge);
        // A context without a password can only come from a bug; refuse rather than hash "".
        if (!context.hasNonNull(PASSWORD) && !"anonymous".equals(context.get("user_name").asText())) {
            throw AuthFlow.failure("No password in the authentication context");
        }
        String password = context.path(PASSWORD).asText("");
        ObjectNode resp = context.deepCopy();
        resp.put("digest", NativeDigest.digest(challenge, context.get("user_name").asText(), password));
        resp.put(NEXT, CLIENT_AUTH_RESPONSE);
        return resp;
    }

    private Uni<ObjectNode> clientAuthResponse(ObjectNode context) {
        if (!context.hasNonNull("digest") || !context.hasNonNull("user_name") || !context.hasNonNull("zone_name")) {
            return Uni.createFrom().failure(AuthFlow.failure("Missing digest, user_name and/or zone_name"));
        }
        ObjectNode req = context.deepCopy();
        req.put(NEXT, AGENT_AUTH_RESPONSE);
        // A wrong digest makes the server reply with a negative status, which fails the Uni
        // with IrodsAuthenticationException (see ErrorMapping).
        return send(req).map(resp -> {
            restorePassword(context, resp);
            resp.put(NEXT, STORE_TIME_LIMITED_PASSWORD);
            return resp;
        });
    }

    /**
     * If a time-limited password was requested, asks the server for one and restarts the flow
     * with it; the new context has no ttl, so the second round ends in login.
     */
    private Uni<ObjectNode> storeTimeLimitedPassword(ObjectNode context) {
        String password = context.path(PASSWORD).asText("");
        int ttl = context.has(TTL) ? Integer.parseInt(context.get(TTL).asText()) : 0;
        if (password.isEmpty() || ttl == 0) {
            return Uni.createFrom().item(JSON.createObjectNode().put(NEXT, COMPLETE_AUTHENTICATION));
        }
        var input = new GetLimitedPasswordInp_PI();
        input.ttl = ttl;
        return conn.request(ApiNumbers.GET_LIMITED_PASSWORD, input, Buffer.buffer()).map(reply -> {
            String limited = limitedPassword(reply.body(GetLimitedPasswordOut_PI.class).stringToHashWith, password);
            derivedPassword = limited;
            return JSON.createObjectNode()
                    .put("scheme", AuthScheme.NATIVE.wireName())
                    .put(NEXT, CLIENT_START)
                    .put(PASSWORD, limited);
        });
    }

    /** md5 of (stringToHashWith + password), zero padded or cut to 100 bytes, as lower-case hex. */
    private static String limitedPassword(String stringToHashWith, String password) {
        final int hashLength = 100;
        byte[] bytes = (stringToHashWith + password).getBytes(StandardCharsets.UTF_8);
        int[] buffer = new int[hashLength]; // zero padded
        for (int i = 0; i < Math.min(hashLength, bytes.length); i++) {
            buffer[i] = bytes[i] & 0xff;
        }
        try {
            byte[] digest = Obfuscation.obfMakeOneWayHash("MD5", buffer, hashLength);
            StringBuilder hex = new StringBuilder();
            for (int i = 0; i < 16; i++) {
                hex.append(String.format("%02x", digest[i]));
            }
            return hex.toString();
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 is required by the iRODS protocol", e);
        }
    }

    private ObjectNode completeAuthentication() {
        conn.markAuthenticated(sessionSignature);
        return JSON.createObjectNode().put(NEXT, FLOW_COMPLETE);
    }

    // ------------------------------------------------------------ wire

    /**
     * Sends the context as BinBytesBuf_PI (buflen + base64 of the JSON) to API 110000 and parses
     * the reply the same way. The password is removed from what is sent.
     */
    private Uni<ObjectNode> send(ObjectNode context) {
        ObjectNode message = context.deepCopy();
        message.remove(PASSWORD);
        String json = message.toString();
        var body = new BinBytesBuf_PI();
        body.buf = json;
        body.buflen = json.getBytes(StandardCharsets.UTF_8).length;
        return conn.request(ApiNumbers.AUTHENTICATION, body, Buffer.buffer()).map(NativeAuth::parseReply);
    }

    private static ObjectNode parseReply(IrodsReply reply) {
        try {
            JsonNode node = JSON.readTree(reply.body(BinBytesBuf_PI.class).buf);
            if (node instanceof ObjectNode object) {
                return object;
            }
        } catch (Exception e) {
            throw AuthFlow.failure("Unreadable authentication reply: " + e.getMessage());
        }
        throw AuthFlow.failure("Authentication reply is not a JSON object");
    }

    /** The server's reply never contains the password, so carry it over from the request context. */
    private static void restorePassword(ObjectNode request, ObjectNode reply) {
        if (request.has(PASSWORD)) {
            reply.put(PASSWORD, request.get(PASSWORD).asText());
        }
        // The ttl travels the same way: the server does not echo what it does not know.
        if (request.has(TTL) && !reply.has(TTL)) {
            reply.put(TTL, request.get(TTL).asText());
        }
    }
}
