// Adapted from irods4j IRODSApi.java (BSD-3-Clause): the connect sequence of rcConnect
// (StartupPack_PI, client-server negotiation, Version_PI) and the post-TLS messages of enableTLS.
package org.sitenetsoft.quarkus.irods.client.connection;

import java.security.SecureRandom;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.irods.irods4j.low_level.protocol.packing_instructions.CS_NEG_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.MsgHeader_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.RError_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.StartupPack_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.Version_PI;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.Negotiation;
import org.sitenetsoft.quarkus.irods.client.codec.FrameEncoder;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.internal.ErrorMapping;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetClientOptions;
import io.vertx.core.net.NetSocket;

/**
 * Opens an iRODS connection: TCP connect, startup pack, client-server negotiation, server
 * version and, if negotiated, the TLS upgrade. The result is connected but not authenticated.
 * <p>
 * Message sequence (client -> server, server -> client):
 * <ol>
 * <li>-> RODS_CONNECT with StartupPack_PI; its option asks the server to negotiate TLS.</li>
 * <li>&lt;- RODS_CS_NEG_T with CS_NEG_PI: the server's policy (CS_NEG_REQUIRE / DONT_CARE / REFUSE).</li>
 * <li>-> RODS_CS_NEG_T with CS_NEG_PI: our result (USE_SSL / USE_TCP / FAILURE).</li>
 * <li>&lt;- RODS_VERSION with Version_PI.</li>
 * <li>If USE_SSL: TLS handshake on the same socket, then (encrypted) the encryption-settings
 * header and the SHARED_SECRET message. Neither has a reply.</li>
 * </ol>
 * On any failure the socket is closed before the returned Uni fails.
 */
public final class Handshake {

    private static final String CONNECT = "RODS_CONNECT";
    private static final String CS_NEG = "RODS_CS_NEG_T";
    private static final String VERSION = "RODS_VERSION";
    private static final String SHARED_SECRET = "SHARED_SECRET";

    /** CS_NEG_PI.status values (irods_client_server_negotiation.hpp). */
    private static final int CS_NEG_STATUS_SUCCESS = 1;
    private static final int CS_NEG_STATUS_FAILURE = 0;

    private static final SecureRandom RANDOM = new SecureRandom();

    private Handshake() {
    }

    /**
     * Opens one connection with its own NetClient, which is closed when the connection's socket
     * closes. Lazy: nothing happens until subscription.
     */
    public static Uni<IrodsConnection> connect(Vertx vertx, IrodsClientOptions o, PiCodec codec) {
        return Uni.createFrom().deferred(() -> {
            NetClient client = vertx.createNetClient(netClientOptions(o));
            return connect(client, o, codec, vertx.getOrCreateContext(), true);
        });
    }

    /**
     * Opens one connection with a NetClient shared by the caller (a pool), who also closes it.
     * The client must have been created with {@link #netClientOptions(IrodsClientOptions)} for
     * the same options: with Vert.x 4 the TLS settings used by the upgrade live on the NetClient.
     * The connection's socket handlers run on {@code context}.
     */
    public static Uni<IrodsConnection> connect(NetClient client, IrodsClientOptions o, PiCodec codec, Context context) {
        return connect(client, o, codec, context, false);
    }

    /**
     * NetClient settings for these options. The socket starts as plain TCP (iRODS always does);
     * the trust, key and hostname settings are used later by {@code upgradeToSsl} if TLS is
     * negotiated.
     */
    public static NetClientOptions netClientOptions(IrodsClientOptions o) {
        var n = new NetClientOptions()
                .setConnectTimeout((int) o.connectTimeout().toMillis())
                .setTcpKeepAlive(true)
                .setTcpNoDelay(o.tcpNoDelay())
                .setSsl(false)
                // "HTTPS" = check the certificate's names against the host we connected to;
                // "" turns the check off (Vert.x requires one of the two before upgradeToSsl).
                .setHostnameVerificationAlgorithm(o.verifyHostname() ? "HTTPS" : "");
        if (o.trustOptions() != null) {
            n.setTrustOptions(o.trustOptions()); // otherwise the JVM's default trust store
        }
        if (o.keyCertOptions() != null) {
            n.setKeyCertOptions(o.keyCertOptions());
        }
        return n;
    }

    /** A connected socket and the connection wrapping it. */
    private record Opened(NetSocket socket, IrodsConnection conn) {
    }

    private static Uni<IrodsConnection> connect(NetClient client, IrodsClientOptions o, PiCodec codec,
            Context context, boolean ownsClient) {
        return openSocket(client, o, codec, context, ownsClient)
                .onItem().transformToUni(opened -> handshake(opened, o, codec)
                        .ifNoItem().after(o.connectTimeout()).failWith(() -> connectionError(
                                IRODSErrorCodes.SYS_SOCK_READ_TIMEDOUT,
                                "Handshake with " + o.host() + ":" + o.port() + " timed out after " + o.connectTimeout(),
                                null))
                        .onFailure().recoverWithUni(error -> closeThenFail(opened, error))
                        // The caller gave up (e.g. its own timeout): nobody will ever get this
                        // half-open connection, so close it.
                        .onCancellation().invoke(() -> {
                            opened.conn().markBroken();
                            opened.socket().close();
                        }));
    }

    /** Step 0: TCP connect, from inside {@code context} so the socket's handlers run there. */
    private static Uni<Opened> openSocket(NetClient client, IrodsClientOptions o, PiCodec codec, Context context,
            boolean ownsClient) {
        return Uni.createFrom().emitter(emitter -> {
            // Mutiny runs this on cancellation and also after complete/fail; only a run before
            // the connect finished can be a cancellation, and that is all we check it for.
            var gone = new AtomicBoolean();
            emitter.onTermination(() -> gone.set(true));
            context.runOnContext(v -> client.connect(o.port(), o.host()).onComplete(ar -> {
                if (ar.succeeded() && gone.get()) {
                    // Cancelled while connecting: close the socket nobody will use.
                    ar.result().close();
                    if (ownsClient) {
                        client.close();
                    }
                    return;
                }
                if (ar.failed()) {
                    if (ownsClient) {
                        client.close();
                    }
                    emitter.fail(connectionError(IRODSErrorCodes.USER_SOCK_CONNECT_ERR,
                            "Cannot connect to " + o.host() + ":" + o.port() + ": " + ar.cause().getMessage(),
                            ar.cause()));
                    return;
                }
                NetSocket socket = ar.result();
                var conn = new IrodsConnection(socket, context, codec);
                if (ownsClient) {
                    conn.whenSocketClosed(client::close);
                }
                emitter.complete(new Opened(socket, conn));
            }));
        });
    }

    /** Steps 1 to 5 on an open socket. */
    private static Uni<IrodsConnection> handshake(Opened opened, IrodsClientOptions o, PiCodec codec) {
        IrodsConnection conn = opened.conn();
        ConnectionInfo info = conn.info();
        info.setClientUser(o.username());
        info.setClientZone(o.zone());
        info.setProxyUser(o.proxyUsername());
        info.setProxyZone(o.proxyZone());

        return conn.exchange(message(CONNECT, startupPack(o), codec))
                .onItem().transformToUni(reply -> negotiate(conn, reply, o, codec))
                .onItem().transformToUni(useTls -> useTls ? upgradeToTls(opened, o, codec) : Uni.createFrom().voidItem())
                .replaceWith(conn);
    }

    /** Step 1: who we are, and the request to negotiate TLS. */
    private static StartupPack_PI startupPack(IrodsClientOptions o) {
        var sp = new StartupPack_PI();
        sp.irodsProt = 1; // XML packing instructions
        sp.reconnFlag = 0;
        sp.connectCnt = 0;
        sp.proxyUser = o.proxyUsername();
        sp.proxyRcatZone = o.proxyZone();
        sp.clientUser = o.username();
        sp.clientRcatZone = o.zone();
        sp.relVersion = "rods4.3.2"; // the protocol level this client speaks
        sp.apiVersion = "d";
        // The server only negotiates if the option ends with this keyword.
        sp.option = o.appName() + "request_server_negotiation";
        return sp;
    }

    /**
     * Steps 2 to 4. {@code reply} is the server's answer to RODS_CONNECT. Completes with true if
     * TLS must now be started, after Version_PI was received and recorded.
     */
    private static Uni<Boolean> negotiate(IrodsConnection conn, IrodsFrame reply, IrodsClientOptions o, PiCodec codec) {
        checkStatus(reply, codec);
        String type = reply.header().type;
        if (VERSION.equals(type)) {
            // The server skipped negotiation and went straight to its version (servers that do
            // not negotiate). That is plain TCP, which REQUIRE must not accept.
            if (o.negotiation() == Negotiation.REQUIRE) {
                throw negotiationError("Server did not negotiate TLS, but negotiation=REQUIRE");
            }
            recordVersion(conn, reply, codec);
            return Uni.createFrom().item(false);
        }
        if (!CS_NEG.equals(type)) {
            throw connectionError(IRODSErrorCodes.SYS_HEADER_TYPE_LEN_ERR,
                    "Expected " + CS_NEG + " or " + VERSION + " but got " + type, null);
        }
        CS_NEG_PI server = codec.fromXml(reply.body(), CS_NEG_PI.class);
        if (server.status != CS_NEG_STATUS_SUCCESS) {
            throw negotiationError("Server reported a negotiation error (status " + server.status + ")");
        }

        String result = Negotiation.result(o.negotiation(), server.result);
        var ours = new CS_NEG_PI();
        ours.result = result;
        if (Negotiation.FAILURE.equals(result)) {
            // Tell the server, as iRODS clients do, then give up. The server sends no reply.
            ours.status = CS_NEG_STATUS_FAILURE;
            return conn.send(new FrameEncoder(codec).encode(message(CS_NEG, ours, codec)))
                    .onItem().transformToUni(v -> Uni.createFrom().failure(negotiationError("Client policy "
                            + o.negotiation() + " and server policy " + server.result + " are incompatible")));
        }
        ours.status = CS_NEG_STATUS_SUCCESS;
        return conn.exchange(message(CS_NEG, ours, codec)).map(versionReply -> {
            checkStatus(versionReply, codec);
            if (!VERSION.equals(versionReply.header().type)) {
                throw connectionError(IRODSErrorCodes.SYS_HEADER_TYPE_LEN_ERR,
                        "Expected " + VERSION + " but got " + versionReply.header().type, null);
            }
            recordVersion(conn, versionReply, codec);
            return Negotiation.USE_SSL.equals(result);
        });
    }

    private static void recordVersion(IrodsConnection conn, IrodsFrame frame, PiCodec codec) {
        Version_PI version = codec.fromXml(frame.body(), Version_PI.class);
        if (version.status < 0) {
            throw ErrorMapping.toException(version.status, null);
        }
        conn.info().setRelVersion(version.relVersion);
        conn.info().setApiVersion(version.apiVersion);
    }

    /**
     * Step 5: TLS handshake on the existing socket, then the two messages iRODS expects right
     * after it (see ssl_client_start in iRODS). They configure the encryption of parallel
     * transfers; the server does not answer them.
     */
    private static Uni<Void> upgradeToTls(Opened opened, IrodsClientOptions o, PiCodec codec) {
        IrodsConnection conn = opened.conn();
        var encoder = new FrameEncoder(codec);

        // A pseudo-header: the length fields carry the encryption parameters, and no payload follows.
        var settings = new MsgHeader_PI();
        settings.type = o.encryptionAlgorithm();
        settings.msgLen = o.encryptionKeySize();
        settings.errorLen = o.encryptionSaltSize();
        settings.bsLen = o.encryptionHashRounds();
        settings.intInfo = 0;

        byte[] secret = new byte[o.encryptionKeySize()];
        RANDOM.nextBytes(secret);
        Buffer empty = Buffer.buffer();
        IrodsFrame sharedSecret = IrodsFrame.of(SHARED_SECRET, 0, Buffer.buffer(secret), empty, empty);

        return tlsHandshake(opened.socket(), o)
                .onItem().transformToUni(v -> conn.send(encoder.encodeHeaderOnly(settings)))
                .onItem().transformToUni(v -> conn.send(encoder.encode(sharedSecret)))
                .invoke(() -> conn.info().setSecure(true));
    }

    private static Uni<Void> tlsHandshake(NetSocket socket, IrodsClientOptions o) {
        // The socket's handlers (installed by IrodsConnection) stay; after this they see decrypted data.
        return Uni.createFrom().emitter(emitter -> socket.upgradeToSsl(o.host()).onComplete(ar -> {
            if (ar.succeeded()) {
                emitter.complete(null);
            } else {
                emitter.fail(connectionError(IRODSErrorCodes.SSL_HANDSHAKE_ERROR,
                        "TLS handshake with " + o.host() + " failed: " + ar.cause().getMessage(), ar.cause()));
            }
        }));
    }

    /** A negative intInfo in a handshake reply is the server refusing; RError_PI says why. */
    private static void checkStatus(IrodsFrame frame, PiCodec codec) {
        int status = frame.header().intInfo;
        if (status < 0) {
            RError_PI error = frame.error().length() == 0 ? null : codec.fromXml(frame.error(), RError_PI.class);
            throw ErrorMapping.toException(status, error);
        }
    }

    /** Closes the socket, waits for it, then fails with {@code error} as an IrodsException. */
    private static Uni<IrodsConnection> closeThenFail(Opened opened, Throwable error) {
        opened.conn().markBroken(); // isUsable() is false from now on, from any thread
        Throwable failure = error instanceof IrodsException ? error
                : connectionError(IRODSErrorCodes.SYS_HEADER_READ_LEN_ERR, "Handshake failed: " + error.getMessage(), error);
        return Uni.createFrom().completionStage(() -> opened.socket().close().toCompletionStage())
                .onItemOrFailure().transformToUni((ignored, closeError) -> Uni.createFrom().failure(failure));
    }

    private static IrodsFrame message(String type, Object bodyPi, PiCodec codec) {
        Buffer empty = Buffer.buffer();
        return IrodsFrame.of(type, 0, codec.toXml(bodyPi), empty, empty);
    }

    private static IrodsConnectionException negotiationError(String message) {
        return connectionError(IRODSErrorCodes.CLIENT_NEGOTIATION_ERROR, message, null);
    }

    private static IrodsConnectionException connectionError(int code, String message, Throwable cause) {
        var e = new IrodsConnectionException(code, ErrorMapping.codeName(code), message, List.of());
        if (cause != null) {
            e.initCause(cause);
        }
        return e;
    }
}
