package org.sitenetsoft.quarkus.irods.client.pool;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticationException;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticator;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;

/** The connector against the fake: handshake, irods-scheme login and the session-token cache. */
class IrodsConnectorTest {

    private static Vertx vertx;
    private FakeLoginServer fake;
    private IrodsConnector connector;
    private final AtomicInteger authenticatorCalls = new AtomicInteger();
    /** What the authenticator hands out; tests may replace it. */
    private volatile Uni<IrodsCredentials> credentials = Uni.createFrom().item(new Password(FakeLoginServer.PASSWORD));

    @BeforeAll
    static void startVertx() {
        vertx = Vertx.vertx();
    }

    @AfterAll
    static void stopVertx() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @BeforeEach
    void start() {
        fake = new FakeLoginServer(vertx);
        IrodsAuthenticator authenticator = () -> Uni.createFrom().deferred(() -> {
            authenticatorCalls.incrementAndGet();
            return credentials;
        });
        connector = new IrodsConnector(vertx, fake.options(), new PiCodec(), authenticator);
    }

    @AfterEach
    void stop() throws Exception {
        connector.close().subscribeAsCompletionStage().get(5, TimeUnit.SECONDS);
        fake.close();
    }

    private IrodsConnection connect() throws Exception {
        IrodsConnection conn = connector.connect().subscribeAsCompletionStage().get(5, TimeUnit.SECONDS);
        assertThat(conn.info().loggedIn()).isTrue();
        return conn;
    }

    private Throwable connectFailure() {
        try {
            connector.connect().subscribeAsCompletionStage().get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        throw new AssertionError("expected connect to fail");
    }

    @Test
    void cachedDerivedCredentialUsedFirst() throws Exception {
        connect().disconnect().await().indefinitely();
        connect().disconnect().await().indefinitely();

        // The first login used the password and got tok-1; the second reused tok-1.
        assertThat(fake.logins).containsExactly("password", "token:tok-1");
        assertThat(authenticatorCalls).hasValue(1);
    }

    @Test
    void expiredDerivedFallsBackToAuthenticator() throws Exception {
        connect().disconnect().await().indefinitely();
        fake.validTokens.clear(); // tok-1 expires on the server

        IrodsConnection conn = connect(); // the reconnect

        // tok-1 was tried and refused; then a password login on a fresh connection got tok-2.
        assertThat(fake.logins).containsExactly("password", "password");
        assertThat(authenticatorCalls).hasValue(2);
        conn.disconnect().await().indefinitely();

        // tok-2 is now cached and used.
        connect().disconnect().await().indefinitely();
        assertThat(fake.logins).containsExactly("password", "password", "token:tok-2");
        assertThat(authenticatorCalls).hasValue(2);
    }

    @Test
    void authenticatorFailurePropagates() throws Exception {
        var boom = new IllegalStateException("vault unreachable");
        credentials = Uni.createFrom().failure(boom);

        assertThat(connectFailure()).isSameAs(boom);
        // The connection opened for the login is not left behind.
        assertThat(fake.server.awaitClientClosed()).isTrue();
    }

    @Test
    void secondAuthenticationFailurePropagates() throws Exception {
        connect().disconnect().await().indefinitely();
        fake.validTokens.clear();
        credentials = Uni.createFrom().item(new Password("wrong"));

        Throwable t = connectFailure();

        assertThat(t).isInstanceOf(IrodsAuthenticationException.class);
        assertThat(((IrodsAuthenticationException) t).code()).isEqualTo(-826000);
        assertThat(authenticatorCalls).hasValue(2);
    }
}
