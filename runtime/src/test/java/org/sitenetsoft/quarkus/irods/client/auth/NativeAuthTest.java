package org.sitenetsoft.quarkus.irods.client.auth;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.GetLimitedPasswordOut_PI;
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
 * The fake plays the server's side of the 110000 exchange: it answers auth_agent_auth_request
 * with a challenge, and checks the digest of auth_agent_auth_response against NativeDigest.
 */
class NativeAuthTest {

    private static final String CHALLENGE = "0123456789abcdef".repeat(4);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final PiCodec CODEC = new PiCodec();

    private static Vertx vertx;
    private FakeIrodsServer server;
    private IrodsConnection conn;
    /** The password the fake expects in the digest of the next auth_agent_auth_response. */
    private volatile String expectedPassword = "rods";
    /** Passwords the fake expected, in order, for every digest it verified. */
    private final List<String> verified = new java.util.concurrent.CopyOnWriteArrayList<>();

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

    // ------------------------------------------------------------ fake server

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
            if (f.header().intInfo == ApiNumbers.GET_LIMITED_PASSWORD) {
                var out = new GetLimitedPasswordOut_PI();
                out.stringToHashWith = "abc";
                return List.of(server.reply(0, out));
            }
            assertThat(f.header().intInfo).isEqualTo(ApiNumbers.AUTHENTICATION);
            ObjectNode ctx = (ObjectNode) JSON.readTree(bodyJson(f));
            switch (ctx.get("next_operation").asText()) {
                case "auth_agent_auth_request" -> {
                    ctx.put("request_result", CHALLENGE);
                    return List.of(server.reply(0, bbb(JSON.writeValueAsString(ctx))));
                }
                case "auth_agent_auth_response" -> {
                    String expected = NativeDigest.digest(CHALLENGE, ctx.get("user_name").asText(), expectedPassword);
                    verified.add(expectedPassword);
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

    // ------------------------------------------------------------ helpers

    private static IrodsClientOptions options(int ttlHours) {
        return IrodsClientOptions.builder().zone("tempZone").username("rods").authTtlHours(ttlHours).build();
    }

    private AuthResult authenticate(IrodsCredentials creds, int ttlHours) throws Exception {
        return AuthFlow.authenticate(conn, AuthScheme.NATIVE, creds, options(ttlHours))
                .subscribeAsCompletionStage().get(5, TimeUnit.SECONDS);
    }

    private Throwable failure(IrodsCredentials creds, int ttlHours) {
        try {
            authenticate(creds, ttlHours);
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        throw new AssertionError("expected authentication to fail");
    }

    // ------------------------------------------------------------ tests

    @Test
    void happyPath() throws Exception {
        expectedPassword = "s3cret-pw"; // distinct from the user name, so the "never sent" check means something
        AuthResult result = authenticate(new Password("s3cret-pw"), 0);

        assertThat(conn.info().loggedIn()).isTrue();
        assertThat(conn.info().sessionSignature()).isEqualTo(NativeDigest.sessionSignature(CHALLENGE));
        assertThat(result.derived()).isEmpty();
        // The fake verified the digest against the right password (a wrong digest would give -826000).
        assertThat(verified).containsExactly("s3cret-pw");

        // Raw bytes the fake received: the password never goes over the wire, in any message.
        List<IrodsFrame> frames = server.received();
        assertThat(frames).hasSize(2);
        for (IrodsFrame f : frames) {
            String raw = f.body().toString(StandardCharsets.UTF_8);
            String json = bodyJson(f);
            assertThat(json).doesNotContain("a_pw").doesNotContain("s3cret-pw");
            assertThat(raw).doesNotContain("a_pw").doesNotContain("s3cret-pw");
            assertThat(JSON.readTree(json).get("scheme").asText()).isEqualTo("native");
            assertThat(JSON.readTree(json).get("user_name").asText()).isEqualTo("rods");
            assertThat(JSON.readTree(json).get("zone_name").asText()).isEqualTo("tempZone");
        }
    }

    @Test
    void wrongPasswordFails() {
        Throwable t = failure(new Password("not-rods"), 0);

        assertThat(t).isInstanceOf(IrodsAuthenticationException.class);
        assertThat(((IrodsAuthenticationException) t).code()).isEqualTo(-826000);
        assertThat(conn.info().loggedIn()).isFalse();
    }

    @Test
    void ttlRequestsLimitedPassword() throws Exception {
        // The server will want the derived password in the second round: md5("abc" + "rods", NUL-padded to 100).
        byte[] hashInput = new byte[100];
        byte[] raw = "abcrods".getBytes(StandardCharsets.UTF_8);
        System.arraycopy(raw, 0, hashInput, 0, raw.length);
        String derived = HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(hashInput));
        var phase = new AtomicReference<>("first");
        server.onFrame(f -> {
            if (f.header().intInfo == ApiNumbers.GET_LIMITED_PASSWORD) {
                phase.set("second");
                expectedPassword = derived;
            }
            return serverSide(f);
        });

        AuthResult result = authenticate(new Password("rods"), 8);

        assertThat(conn.info().loggedIn()).isTrue();
        assertThat(verified).containsExactly("rods", derived);
        Optional<DerivedCredential> d = result.derived();
        assertThat(d).isPresent();
        assertThat(d.get().scheme()).isEqualTo(AuthScheme.NATIVE);
        assertThat(d.get().credentials()).isInstanceOf(Password.class);
        String value = ((Password) d.get().credentials()).value();
        assertThat(value).isEqualTo(derived).isNotEqualTo("rods");
        // The ttl was sent to API 726, and no message carried the password.
        assertThat(server.received().stream().filter(f -> f.header().intInfo == ApiNumbers.GET_LIMITED_PASSWORD))
                .hasSize(1);
        assertThat(server.received().stream().filter(f -> f.header().intInfo == ApiNumbers.AUTHENTICATION)
                .map(NativeAuthTest::bodyJson)).noneMatch(j -> j.contains("a_pw"));
    }

    @Test
    void derivedPasswordLoginDoesNotAskForAnotherLimitedPassword() throws Exception {
        // A reconnect logs in with the time-limited password it already has. Even with a ttl
        // configured, it must not trade that password for yet another one.
        expectedPassword = "limited-pw";
        var derived = new DerivedCredential(AuthScheme.NATIVE, new Password("limited-pw"));

        AuthResult result = AuthFlow.authenticate(conn, derived, options(8))
                .subscribeAsCompletionStage().get(5, TimeUnit.SECONDS);

        assertThat(conn.info().loggedIn()).isTrue();
        assertThat(verified).containsExactly("limited-pw");
        assertThat(result.derived()).isEmpty();
        assertThat(server.received().stream().filter(f -> f.header().intInfo == ApiNumbers.GET_LIMITED_PASSWORD))
                .isEmpty();
    }

    @Test
    void sessionTokenIsRejectedForNative() {
        Throwable t = failure(new SessionToken("token"), 0);

        assertThat(t).isInstanceOf(IrodsAuthenticationException.class);
        assertThat(conn.info().loggedIn()).isFalse();
        assertThat(server.received()).isEmpty(); // failed closed before sending anything
    }

    @Test
    void credentialsToStringNeverRevealsValue() {
        assertThat(new Password("s3cret").toString()).doesNotContain("s3cret");
        assertThat(new SessionToken("t0ken").toString()).doesNotContain("t0ken");
    }
}
