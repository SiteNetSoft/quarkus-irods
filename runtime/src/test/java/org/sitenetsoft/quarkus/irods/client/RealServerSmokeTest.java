package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password;
import org.sitenetsoft.quarkus.irods.client.auth.AuthFlow;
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
}
