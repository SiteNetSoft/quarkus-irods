package org.sitenetsoft.quarkus.irods.client.pool;

import java.util.function.Function;

import java.util.List;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticationException;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticator;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;
import org.sitenetsoft.quarkus.irods.client.auth.AuthFlow;
import org.sitenetsoft.quarkus.irods.client.auth.AuthResult;
import org.sitenetsoft.quarkus.irods.client.auth.DerivedCredential;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.Handshake;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;
import org.sitenetsoft.quarkus.irods.client.internal.ErrorMapping;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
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
 * Time limits: the handshake is bounded by {@code connectTimeout} (in {@link Handshake}), and
 * so is the login after it, separately: the authenticator's {@code credentials()} call plus the
 * authentication round trips. A server that accepts the TCP connection but never answers the
 * login, or an authenticator that never answers, then fails the connect with
 * {@link IrodsConnectionException} instead of keeping a pool slot reserved forever.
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
        // A fresh event-loop context per connection, so connections spread over the event loops
        // (parallel transfers use several at once).
        return Handshake.connect(netClient, options, codec, EventLoops.newContext(vertx))
                .flatMap(conn -> Uni.createFrom().deferred(() -> login.apply(conn))
                        // The timeout cancels the login; onFailure below then disconnects, which
                        // also fails any authentication request still waiting for its reply.
                        .ifNoItem().after(options.connectTimeout()).failWith(this::loginTimedOut)
                        .invoke(result -> result.derived().ifPresent(d -> derived = d))
                        .replaceWith(conn)
                        .onFailure().call(error -> conn.disconnect())
                        // Cancelled during login (e.g. the pool closed): nobody gets this connection.
                        .onCancellation().invoke(conn::markBroken));
    }

    private IrodsConnectionException loginTimedOut() {
        int code = IRODSErrorCodes.SYS_SOCK_READ_TIMEDOUT;
        return new IrodsConnectionException(code, ErrorMapping.codeName(code), "Login to " + options.host() + ":"
                + options.port() + " timed out after " + options.connectTimeout(), List.of());
    }
}
