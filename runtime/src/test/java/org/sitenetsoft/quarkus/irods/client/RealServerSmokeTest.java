package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password;
import org.sitenetsoft.quarkus.irods.client.auth.AuthFlow;
import org.sitenetsoft.quarkus.irods.client.auth.AuthResult;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.Handshake;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.testing.IrodsServerFixture;
import org.sitenetsoft.quarkus.irods.client.testing.RealServer;

import io.vertx.core.Vertx;

/** First contact with a real iRODS server: plain-TCP handshake and native login. */
@RealServer
class RealServerSmokeTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private static Vertx vertx;

    @BeforeAll
    static void startVertx() {
        vertx = Vertx.vertx();
    }

    @AfterAll
    static void stopVertx() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @Test
    void connectsAndAuthenticatesNative() {
        IrodsClientOptions o = IrodsServerFixture.options().build();
        IrodsConnection conn = Handshake.connect(vertx, o, new PiCodec()).await().atMost(TIMEOUT);
        try {
            AuthFlow.authenticate(conn, AuthScheme.NATIVE, new Password("rods"), o).await().atMost(TIMEOUT);

            assertThat(conn.info().loggedIn()).isTrue();
            // e.g. "rods5.1.0" for the 5.1.0 image, "rods4.3.5" for the 4.3.5 one.
            assertThat(conn.info().relVersion()).startsWith(IrodsServerFixture.releasePrefix());
        } finally {
            conn.disconnect().await().atMost(TIMEOUT);
        }
    }

    @Test
    void wrongPasswordIsAuthenticationException() {
        IrodsClientOptions o = IrodsServerFixture.options().build();
        IrodsConnection conn = Handshake.connect(vertx, o, new PiCodec()).await().atMost(TIMEOUT);
        try {
            assertThatThrownBy(() -> AuthFlow.authenticate(conn, AuthScheme.NATIVE, new Password("not-the-password"), o)
                    .await().atMost(TIMEOUT))
                    .isInstanceOf(IrodsAuthenticationException.class);
            assertThat(conn.info().loggedIn()).isFalse();
        } finally {
            conn.disconnect().await().atMost(TIMEOUT);
        }
    }

    /** The TLS variant of the dev image: the handshake negotiates TLS and a native login works over it. */
    @Test
    void nativeLoginOverTls() {
        IrodsClientOptions o = IrodsServerFixture.tlsOptions().build();
        IrodsConnection conn = Handshake.connect(vertx, o, new PiCodec()).await().atMost(TIMEOUT);
        try {
            AuthFlow.authenticate(conn, AuthScheme.NATIVE, new Password("rods"), o).await().atMost(TIMEOUT);

            assertThat(conn.info().secure()).isTrue();
            assertThat(conn.info().loggedIn()).isTrue();
        } finally {
            conn.disconnect().await().atMost(TIMEOUT);
        }
    }

    /**
     * The irods scheme exists from iRODS 5.1. Over plain TCP the 5.1.0 server refuses it with
     * SYS_NOT_ALLOWED (-169000). Over TLS (the TLS variant of the dev image) the refusal is gone, but
     * the login still fails with AUTHENTICATION_ERROR (-178000) "Authentication failed for user
     * [rods#tempZone]", and so does the server's own iinit with irods_authentication_scheme=irods
     * (same error, same log line), while native works. So the dev image's rods account, set up with
     * a native password, does not authenticate through the irods scheme: not a client problem. Enable
     * the test once the image provisions an irods-scheme password.
     */
    @Test
    @Disabled("5.1.0 dev image: rods does not authenticate with the irods scheme even over TLS and even with"
            + " the official iinit (AUTHENTICATION_ERROR -178000), see Task 21 report")
    @EnabledIf("irods51")
    void irodsSchemeOn51() {
        IrodsClientOptions o = IrodsServerFixture.tlsOptions().build();
        IrodsConnection conn = Handshake.connect(vertx, o, new PiCodec()).await().atMost(TIMEOUT);
        try {
            AuthResult result = AuthFlow.authenticate(conn, AuthScheme.IRODS, new Password("rods"), o).await()
                    .atMost(TIMEOUT);

            assertThat(conn.info().loggedIn()).isTrue();
            assertThat(result.derived()).isPresent();
            assertThat(result.derived().get().scheme()).isEqualTo(AuthScheme.IRODS);
        } finally {
            conn.disconnect().await().atMost(TIMEOUT);
        }
    }

    static boolean irods51() {
        return IrodsServerFixture.releasePrefix().equals("rods5.1");
    }
}
