package org.sitenetsoft.quarkus.irods.client.auth;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.AuthScheme;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticationException;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.SessionToken;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.testing.FakeIrodsServer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * The fake plays an iRODS 5.1 server of the "irods" scheme: server_prepare_auth_check echoes the
 * context, server_auth_with_password checks "password" and adds session_token "tok", and
 * server_auth_with_session_token accepts only "tok".
 */
class IrodsSchemeAuthTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final PiCodec CODEC = new PiCodec();

    private static Vertx vertx;
    private FakeIrodsServer server;
    private IrodsConnection conn;
    /** next_operation of every request the fake received, in order. */
    private final List<String> operations = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void startVertx() {
        vertx = Vertx.vertx();
    }

    @AfterAll
    static void stopVertx() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @BeforeEach
    void startServer() {
        server = FakeIrodsServer.start(vertx);
        server.onFrame(this::serverSide);
        conn = server.connectRaw();
    }

    @AfterEach
    void stopServer() {
        server.close();
    }

    private static BinBytesBuf_PI bbb(String json) {
        var b = new BinBytesBuf_PI();
        b.buf = json;
        b.buflen = json.getBytes(StandardCharsets.UTF_8).length;
        return b;
    }

    private static String bodyJson(IrodsFrame f) {
        return CODEC.fromXml(f.body(), BinBytesBuf_PI.class).buf;
    }

    private List<Buffer> serverSide(IrodsFrame f) {
        try {
            ObjectNode ctx = (ObjectNode) JSON.readTree(bodyJson(f));
            String op = ctx.get("next_operation").asText();
            operations.add(op);
            switch (op) {
                case "server_prepare_auth_check" -> {
                    return List.of(server.reply(0, bbb(JSON.writeValueAsString(ctx))));
                }
                case "server_auth_with_password" -> {
                    if (!"irods-secret".equals(ctx.path("password").asText())) {
                        return List.of(server.reply(-826000, null));
                    }
                    ctx.remove("password");
                    ctx.put("session_token", "tok");
                    return List.of(server.reply(0, bbb(JSON.writeValueAsString(ctx))));
                }
                case "server_auth_with_session_token" -> {
                    if (!"tok".equals(ctx.path("session_token").asText())) {
                        return List.of(server.reply(-826000, null));
                    }
                    return List.of(server.reply(0, bbb(JSON.writeValueAsString(ctx))));
                }
                default -> {
                    return List.of(server.reply(-1, null));
                }
            }
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static IrodsClientOptions options(boolean allowInsecureIrodsScheme) {
        return IrodsClientOptions.builder().zone("tempZone").username("rods")
                .allowInsecureIrodsScheme(allowInsecureIrodsScheme).build();
    }

    private AuthResult authenticate(IrodsCredentials creds, IrodsClientOptions o) throws Exception {
        return AuthFlow.authenticate(conn, AuthScheme.IRODS, creds, o)
                .subscribeAsCompletionStage().get(5, TimeUnit.SECONDS);
    }

    private Throwable failure(IrodsCredentials creds, IrodsClientOptions o) {
        try {
            authenticate(creds, o);
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        throw new AssertionError("expected authentication to fail");
    }

    @Test
    void passwordYieldsSessionToken() throws Exception {
        AuthResult result = authenticate(new Password("irods-secret"), options(true));

        assertThat(conn.info().loggedIn()).isTrue();
        assertThat(result.derived()).contains(new DerivedCredential(AuthScheme.IRODS, new SessionToken("tok")));
        assertThat(operations).containsExactly("server_prepare_auth_check", "server_auth_with_password",
                "server_auth_with_session_token");
        // The password is sent once, only in the message that needs it.
        assertThat(server.received().stream().map(IrodsSchemeAuthTest::bodyJson)
                .filter(s -> s.contains("irods-secret"))).hasSize(1);
    }

    @Test
    void sessionTokenSkipsPassword() throws Exception {
        AuthResult result = authenticate(new SessionToken("tok"), options(true));

        assertThat(conn.info().loggedIn()).isTrue();
        assertThat(result.derived()).contains(new DerivedCredential(AuthScheme.IRODS, new SessionToken("tok")));
        assertThat(operations).containsExactly("server_prepare_auth_check", "server_auth_with_session_token");
        for (IrodsFrame f : server.received()) {
            assertThat(bodyJson(f)).doesNotContain("a_pw").doesNotContain("password");
        }
    }

    @Test
    void requiresSecureConnection() {
        Throwable t = failure(new Password("irods-secret"), options(false));

        assertThat(t).isInstanceOf(IrodsAuthenticationException.class);
        assertThat(t.getMessage()).doesNotContain("irods-secret");
        assertThat(conn.info().loggedIn()).isFalse();
        assertThat(server.received()).isEmpty();
    }

    @Test
    void wrongPasswordFails() {
        Throwable t = failure(new Password("nope"), options(true));

        assertThat(t).isInstanceOf(IrodsAuthenticationException.class);
        assertThat(((IrodsAuthenticationException) t).code()).isEqualTo(-826000);
        assertThat(conn.info().loggedIn()).isFalse();
    }

    @Test
    void expiredSessionTokenFails() {
        Throwable t = failure(new SessionToken("stale"), options(true));

        assertThat(t).isInstanceOf(IrodsAuthenticationException.class);
        assertThat(conn.info().loggedIn()).isFalse();
    }
}
