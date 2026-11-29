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
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.testing.FakeIrodsServer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * The fake plays a PAM-enabled server: a pam_password auth_agent_auth_request with the right
 * password returns the time-limited password "tlp123"; the native exchange that follows must
 * use that, and only that, as the password.
 */
class PamPasswordAuthTest {

    private static final String CHALLENGE = "0123456789abcdef".repeat(4);
    private static final String TLP = "tlp123";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final PiCodec CODEC = new PiCodec();

    private static Vertx vertx;
    private FakeIrodsServer server;
    private IrodsConnection conn;
    /** Passwords the fake verified in native digests, in order. */
    private final List<String> verified = new CopyOnWriteArrayList<>();
    /** a_ttl values the fake saw on the PAM request. */
    private final List<String> ttls = new CopyOnWriteArrayList<>();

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
        conn = server.connectRaw(); // plain TCP: conn.info().secure() is false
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
            boolean pam = "pam_password".equals(ctx.path("scheme").asText());
            switch (ctx.get("next_operation").asText()) {
                case "auth_agent_auth_request" -> {
                    if (pam) {
                        if (!"pam-secret".equals(ctx.path("a_pw").asText())) {
                            return List.of(server.reply(-826000, null));
                        }
                        ttls.add(ctx.path("a_ttl").asText("none"));
                        ctx.remove("a_pw"); // the real server never echoes the password
                        ctx.put("request_result", TLP);
                    } else {
                        ctx.put("request_result", CHALLENGE);
                    }
                    return List.of(server.reply(0, bbb(JSON.writeValueAsString(ctx))));
                }
                case "auth_agent_auth_response" -> {
                    String expected = NativeDigest.digest(CHALLENGE, ctx.get("user_name").asText(), TLP);
                    verified.add(TLP);
                    if (!expected.equals(ctx.get("digest").asText())) {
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

    private static IrodsClientOptions options(boolean allowInsecurePam, int ttlHours) {
        return IrodsClientOptions.builder().zone("tempZone").username("rods")
                .allowInsecurePam(allowInsecurePam).authTtlHours(ttlHours).build();
    }

    private AuthResult authenticate(IrodsCredentials creds, IrodsClientOptions o) throws Exception {
        return AuthFlow.authenticate(conn, AuthScheme.PAM_PASSWORD, creds, o)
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
    void requiresSecureConnection() {
        Throwable t = failure(new Password("pam-secret"), options(false, 0));

        assertThat(t).isInstanceOf(IrodsAuthenticationException.class);
        assertThat(t.getMessage()).doesNotContain("pam-secret");
        assertThat(conn.info().loggedIn()).isFalse();
        assertThat(server.received()).isEmpty(); // the password never left the client
    }

    @Test
    void exchangesForTimeLimitedPasswordThenNative() throws Exception {
        AuthResult result = authenticate(new Password("pam-secret"), options(true, 0));

        assertThat(conn.info().loggedIn()).isTrue();
        // The native digest was computed over the time-limited password.
        assertThat(verified).containsExactly(TLP);
        assertThat(result.derived()).contains(new DerivedCredential(AuthScheme.NATIVE, new Password(TLP)));
        // No a_ttl is requested when authTtlHours is 0.
        assertThat(ttls).containsExactly("none");
        // The PAM password goes out exactly once (the PAM request); the native rounds never carry it.
        assertThat(server.received().stream().map(PamPasswordAuthTest::bodyJson)
                .filter(s -> s.contains("pam-secret"))).hasSize(1);
        assertThat(server.received()).hasSize(3);
    }

    @Test
    void ttlIsSentAsATtlOnThePamRequest() throws Exception {
        authenticate(new Password("pam-secret"), options(true, 12));

        assertThat(ttls).containsExactly("12");
        // The native step must not ask for a second limited password (no API 726).
        assertThat(server.received().stream().filter(f -> f.header().intInfo == ApiNumbers.GET_LIMITED_PASSWORD))
                .isEmpty();
    }

    @Test
    void wrongPasswordFails() {
        Throwable t = failure(new Password("nope"), options(true, 0));

        assertThat(t).isInstanceOf(IrodsAuthenticationException.class);
        assertThat(((IrodsAuthenticationException) t).code()).isEqualTo(-826000);
        assertThat(conn.info().loggedIn()).isFalse();
    }

    @Test
    void sessionTokenIsRejectedForPam() {
        Throwable t = failure(new SessionToken("tok"), options(true, 0));

        assertThat(t).isInstanceOf(IrodsAuthenticationException.class);
        assertThat(server.received()).isEmpty();
    }
}
