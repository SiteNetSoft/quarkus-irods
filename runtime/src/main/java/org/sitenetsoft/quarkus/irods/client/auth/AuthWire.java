package org.sitenetsoft.quarkus.irods.client.auth;

// Adapted from irods4j AuthPlugin.java request() (BSD-3-Clause)

import java.nio.charset.StandardCharsets;

import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;

/**
 * The one round trip every authentication scheme shares: a JSON context goes to API 110000 as
 * BinBytesBuf_PI (length + the JSON text) and the server answers with a JSON context the same way.
 * It sends exactly what it is given, so callers remove secrets they do not want on the wire.
 */
final class AuthWire {

    static final ObjectMapper JSON = new ObjectMapper();

    private AuthWire() {
    }

    /**
     * A negative server status fails the Uni with the mapped exception (see ErrorMapping), so a
     * wrong password never turns into a reply.
     */
    static Uni<ObjectNode> send(IrodsConnection conn, ObjectNode context) {
        String json = context.toString();
        var body = new BinBytesBuf_PI();
        body.buf = json;
        body.buflen = json.getBytes(StandardCharsets.UTF_8).length;
        return conn.request(ApiNumbers.AUTHENTICATION, body, Buffer.buffer()).map(reply -> {
            try {
                JsonNode node = JSON.readTree(reply.body(BinBytesBuf_PI.class).buf);
                if (node instanceof ObjectNode object) {
                    return object;
                }
            } catch (Exception e) {
                // The message names the parse problem, not the reply, which may hold a token.
                throw AuthFlow.failure("Unreadable authentication reply");
            }
            throw AuthFlow.failure("Authentication reply is not a JSON object");
        });
    }
}
