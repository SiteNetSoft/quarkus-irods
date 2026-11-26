package org.sitenetsoft.quarkus.irods.client.pool;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.CS_NEG_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.Version_PI;
import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.Negotiation;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.testing.FakeIrodsServer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * A {@link FakeIrodsServer} scripted for whole logins: plain-TCP handshake (both sides refuse
 * TLS), then the {@code irods} scheme. Every password login hands out a new session token
 * ({@code tok-1}, {@code tok-2}, ...), which later logins may use until the test "expires" it.
 * Any other API request gets an empty success reply.
 */
final class FakeLoginServer {

    static final String PASSWORD = "irods-secret";

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final PiCodec CODEC = new PiCodec();

    final FakeIrodsServer server;
    /** Session tokens the fake currently accepts. */
    final Set<String> validTokens = ConcurrentHashMap.newKeySet();
    /** "password" or "token:&lt;value&gt;" for every successful login, in order. */
    final List<String> logins = new CopyOnWriteArrayList<>();
    /** The status a refused session token gets; iRODS 5.1 answers AUTHENTICATION_ERROR (-178000). */
    volatile int tokenRefusedStatus = -826000; // CAT_INVALID_AUTHENTICATION
    private final AtomicInteger tokens = new AtomicInteger();
    /** The previous auth operation; frames arrive one at a time, on the server's event loop. */
    private volatile String lastOperation = "";

    FakeLoginServer(Vertx vertx) {
        server = FakeIrodsServer.start(vertx);
        server.onFrame(this::respond);
    }

    /** While true, authentication requests get no answer at all (a hung agent or catalog). */
    volatile boolean authHangs;

    IrodsClientOptions options() {
        return optionsBuilder().build();
    }

    IrodsClientOptions.Builder optionsBuilder() {
        return IrodsClientOptions.builder().host("localhost").port(server.port())
                .zone("tempZone").username("rods").negotiation(Negotiation.REFUSE)
                .authScheme(AuthScheme.IRODS).allowInsecureIrodsScheme(true);
    }

    void close() {
        server.close();
    }

    private List<Buffer> respond(IrodsFrame f) {
        try {
            return switch (f.header().type) {
                case "RODS_CONNECT" -> {
                    var neg = new CS_NEG_PI();
                    neg.status = 1;
                    neg.result = "CS_NEG_REFUSE";
                    yield List.of(server.message("RODS_CS_NEG_T", 0, neg));
                }
                case "RODS_CS_NEG_T" -> {
                    var version = new Version_PI();
                    version.relVersion = "rods5.1.0";
                    version.apiVersion = "d";
                    yield List.of(server.message("RODS_VERSION", 0, version));
                }
                case "RODS_API_REQ" -> f.header().intInfo == ApiNumbers.AUTHENTICATION
                        ? authenticate(f)
                        : List.of(server.reply(0, null));
                default -> List.of(); // RODS_DISCONNECT has no reply
            };
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private List<Buffer> authenticate(IrodsFrame f) throws Exception {
        if (authHangs) {
            return List.of();
        }
        ObjectNode ctx = (ObjectNode) JSON.readTree(CODEC.fromXml(f.body(), BinBytesBuf_PI.class).buf);
        String operation = ctx.get("next_operation").asText();
        boolean afterPassword = "server_auth_with_password".equals(lastOperation);
        lastOperation = operation;
        switch (operation) {
            case "server_prepare_auth_check" -> {
                return List.of(server.reply(0, bbb(ctx)));
            }
            case "server_auth_with_password" -> {
                if (!PASSWORD.equals(ctx.path("password").asText())) {
                    return List.of(server.reply(-826000, null)); // CAT_INVALID_AUTHENTICATION
                }
                String token = "tok-" + tokens.incrementAndGet();
                validTokens.add(token);
                logins.add("password");
                ctx.remove("password");
                ctx.put("session_token", token);
                return List.of(server.reply(0, bbb(ctx)));
            }
            case "server_auth_with_session_token" -> {
                String token = ctx.path("session_token").asText();
                if (!validTokens.contains(token)) {
                    return List.of(server.reply(tokenRefusedStatus, null));
                }
                if (!afterPassword) {
                    logins.add("token:" + token); // a login with a cached token, not the end of a password login
                }
                return List.of(server.reply(0, bbb(ctx)));
            }
            default -> {
                return List.of(server.reply(-1, null));
            }
        }
    }

    private static BinBytesBuf_PI bbb(ObjectNode ctx) throws Exception {
        String json = JSON.writeValueAsString(ctx);
        var b = new BinBytesBuf_PI();
        b.buf = json;
        b.buflen = json.getBytes(StandardCharsets.UTF_8).length;
        return b;
    }
}
