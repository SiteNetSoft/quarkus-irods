package org.sitenetsoft.quarkus.irods.client.pool;

import java.util.function.Function;

import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticationException;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticator;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.auth.AuthFlow;
import org.sitenetsoft.quarkus.irods.client.auth.AuthResult;
import org.sitenetsoft.quarkus.irods.client.auth.DerivedCredential;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.Handshake;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.net.NetClient;

/**
 * Opens logged-in connections for the pool: handshake, then authentication.
 * <p>
 * Credential cache: when a login produces a derived credential (a time-limited password, a
 * session token), later logins try it first, so the authenticator is asked only for the first
 * login and after the derived credential stopped working. If the derived credential is refused
 * ({@link IrodsAuthenticationException}), the cache is cleared and the login is repeated on a
 * fresh connection with credentials from the authenticator; a failure then propagates.
 * <p>
 * TLS: the one NetClient shared by all connections is built here from
 * {@link Handshake#netClientOptions}, never passed in, so the pool cannot be handed a client with
 * weaker TLS settings than the options say. {@link #close()} closes it.
 */
public final class IrodsConnector {

    private final Vertx vertx;
    private final IrodsClientOptions options;
    private final PiCodec codec;
    private final IrodsAuthenticator authenticator;
    private final NetClient netClient;

    /** The derived credential of the latest login, or null. Written from any connection's thread. */
    private volatile DerivedCredential derived;

    public IrodsConnector(Vertx vertx, IrodsClientOptions options, PiCodec codec, IrodsAuthenticator authenticator) {
        this.vertx = vertx;
        this.options = options;
        this.codec = codec;
        this.authenticator = authenticator;
        this.netClient = vertx.createNetClient(Handshake.netClientOptions(options));
    }

    /** A new, logged-in connection. Lazy: nothing happens until subscription. */
    public Uni<IrodsConnection> connect() {
        return Uni.createFrom().deferred(() -> {
            DerivedCredential cached = derived;
            if (cached == null) {
                return connectWithAuthenticator();
            }
            return open(conn -> AuthFlow.authenticate(conn, cached, options))
                    .onFailure(IrodsAuthenticationException.class).recoverWithUni(refused -> {
                        // Expired or revoked. Only forget it if no other login replaced it meanwhile.
                        if (derived == cached) {
                            derived = null;
                        }
                        return connectWithAuthenticator();
                    });
        });
    }

    /**
     * Closes the shared NetClient. Vert.x then also closes every socket the client opened, so
     * close the pool first and the connector last.
     */
    public Uni<Void> close() {
        return Uni.createFrom().completionStage(() -> netClient.close().toCompletionStage());
    }

    private Uni<IrodsConnection> connectWithAuthenticator() {
        return open(conn -> authenticator.credentials()
                .flatMap(creds -> AuthFlow.authenticate(conn, options.authScheme(), creds, options)));
    }

    /**
     * Handshake, then {@code login}; keeps any new derived credential. If the login fails, the
     * connection is disconnected before the failure is passed on, so it is never left open.
     */
    private Uni<IrodsConnection> open(Function<IrodsConnection, Uni<AuthResult>> login) {
        return Handshake.connect(netClient, options, codec, newEventLoopContext())
                .flatMap(conn -> Uni.createFrom().deferred(() -> login.apply(conn))
                        .invoke(result -> result.derived().ifPresent(d -> derived = d))
                        .replaceWith(conn)
                        .onFailure().call(error -> conn.disconnect())
                        // Cancelled during login (e.g. the pool closed): nobody gets this connection.
                        .onCancellation().invoke(conn::markBroken));
    }

    /**
     * A fresh event-loop context per connection, so connections spread over Vert.x's event
     * loops (parallel transfers use several at once) instead of all landing on the caller's
     * context. Vert.x 4 has no public API for this; {@code getOrCreateContext()} would return the
     * caller's context when called from an event loop.
     */
    private Context newEventLoopContext() {
        return ((VertxInternal) vertx).createEventLoopContext();
    }
}
