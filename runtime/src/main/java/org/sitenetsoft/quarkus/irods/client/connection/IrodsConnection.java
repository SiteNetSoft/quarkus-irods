package org.sitenetsoft.quarkus.irods.client.connection;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.irods.irods4j.low_level.protocol.packing_instructions.RError_PI;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;
import org.sitenetsoft.quarkus.irods.client.codec.FrameDecoder;
import org.sitenetsoft.quarkus.irods.client.codec.FrameEncoder;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.internal.ErrorMapping;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.UniEmitter;
import io.vertx.core.Context;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetSocket;

/**
 * One iRODS agent connection over one Vert.x {@link NetSocket}.
 * <p>
 * The iRODS protocol has no message ids and no pipelining: the client sends a request and the
 * next message from the server is its reply. So at most one request is "in flight"; later
 * requests wait in a FIFO queue and are written only after the previous reply arrived.
 * <p>
 * Threading: the in-flight slot, the queue and {@code failure} are touched only on
 * {@code context} (the event loop the socket belongs to). Public methods hop there with
 * {@code context.runOnContext}. Only {@code broken} is read from other threads.
 * <p>
 * Failure: a socket close, socket error, decoder error, unsolicited message or connection-fatal
 * status fails the in-flight and every queued request with {@link IrodsConnectionException},
 * closes the socket and makes the connection permanently unusable (fail closed).
 */
public final class IrodsConnection {

    private static final String API_REQUEST = "RODS_API_REQ";
    private static final String API_REPLY = "RODS_API_REPLY";
    private static final String DISCONNECT = "RODS_DISCONNECT";

    /** A frame to send and the caller waiting for its reply. */
    private static final class Pending {
        final IrodsFrame frame;
        final UniEmitter<? super IrodsFrame> emitter;
        /** The reply type this request must get (RODS_API_REPLY), or null to accept any (raw exchange). */
        final String expectedReplyType;
        /**
         * Set by Mutiny when the subscriber goes away. While the request is still queued that can
         * only mean it was cancelled; volatile because cancellation may come from any thread.
         */
        volatile boolean terminated;

        Pending(IrodsFrame frame, UniEmitter<? super IrodsFrame> emitter, String expectedReplyType) {
            this.frame = frame;
            this.emitter = emitter;
            this.expectedReplyType = expectedReplyType;
            emitter.onTermination(() -> terminated = true);
        }
    }

    private final NetSocket socket;
    private final Context context;
    private final PiCodec codec;
    private final FrameEncoder encoder;
    private final ConnectionInfo info = new ConnectionInfo();

    // --- touched only on context ---
    /** The request whose reply is awaited; null if none. */
    private Pending inFlight;
    private final ArrayDeque<Pending> queue = new ArrayDeque<>();
    /** Why the connection stopped working; null while it works. Set once, socket closed then. */
    private IrodsConnectionException failure;

    /** Readable from any thread; true as soon as anyone knows the connection must not be used. */
    private volatile boolean broken;

    /** Run once when the socket has closed, for whatever reason (see {@link #whenSocketClosed}). */
    private volatile Runnable onSocketClosed = () -> {
    };

    /**
     * Wraps an already connected socket. Must be called on {@code context}, the context the
     * socket was connected from, so its handlers run there.
     */
    IrodsConnection(NetSocket socket, Context context, PiCodec codec) {
        this.socket = socket;
        this.context = context;
        this.codec = codec;
        this.encoder = new FrameEncoder(codec);
        // These handlers stay in place for the socket's whole life. When the handshake later
        // calls socket.upgradeToSsl(...), Vert.x keeps them and simply hands them decrypted
        // bytes, so nothing here needs to change for TLS.
        socket.handler(new FrameDecoder(codec, this::onFrame, t -> fail(asConnectionError(t))));
        socket.exceptionHandler(t -> fail(asConnectionError(t)));
        socket.closeHandler(v -> {
            fail(connectionError(IRODSErrorCodes.SYS_SOCK_READ_ERR, "Connection closed by peer", null));
            onSocketClosed.run();
        });
    }

    /**
     * Registers an action to run when the socket closes (peer close, failure or disconnect).
     * Used by the handshake to close a NetClient that was created for this one connection.
     * Must be called on {@code context} right after construction, before the socket can close.
     */
    void whenSocketClosed(Runnable action) {
        this.onSocketClosed = action;
    }

    /**
     * Sends a RODS_API_REQ for {@code apiNumber} and returns the reply. {@code bodyPi} is the
     * packing-instruction object to send as XML, or null for an empty body; {@code bytes} is the
     * binary payload ({@code Buffer.buffer()} for none). A negative status in the reply fails the
     * Uni with the matching {@code IrodsException}. Lazy: nothing is sent until subscription.
     */
    public Uni<IrodsReply> request(int apiNumber, Object bodyPi, Buffer bytes) {
        Objects.requireNonNull(bytes, "bytes");
        return Uni.createFrom().deferred(() -> {
            Buffer body = bodyPi == null ? Buffer.buffer() : codec.toXml(bodyPi);
            return exchange(IrodsFrame.of(API_REQUEST, apiNumber, body, Buffer.buffer(), bytes), API_REPLY);
        }).map(this::toReply);
    }

    /** Runs in the caller's chain; the reply type was already checked in onFrame. */
    private IrodsReply toReply(IrodsFrame frame) {
        RError_PI error = frame.error().length() == 0 ? null : codec.fromXml(frame.error(), RError_PI.class);
        int status = frame.header().intInfo;
        if (status < 0) {
            // Connection-fatal codes have already broken the connection in onFrame.
            throw ErrorMapping.toException(status, error);
        }
        return new IrodsReply(status, frame.body(), error, frame.bytes(), codec);
    }

    /**
     * Sends any frame and returns the next frame from the server, unmapped. Used by the
     * handshake (RODS_CONNECT, negotiation) and by {@link #request}.
     * <p>
     * Why a Mutiny emitter: it is lazy (the frame is queued only on subscription), and when the
     * subscriber cancels (a timeout, for instance) Mutiny just ignores our later
     * {@code complete()}. We deliberately do NOT react to cancellation: the request may already
     * be on the wire, so its slot must stay occupied until the server's reply arrives; that reply
     * is then dropped and the next queued request is sent. Popping the slot on cancel would hand
     * the late reply to the next caller (Review Focus 1).
     */
    Uni<IrodsFrame> exchange(IrodsFrame frame) {
        return exchange(frame, null);
    }

    /** As {@link #exchange(IrodsFrame)}; a reply of another type than {@code expectedReplyType} breaks the connection. */
    private Uni<IrodsFrame> exchange(IrodsFrame frame, String expectedReplyType) {
        return Uni.createFrom().emitter(emitter -> context.runOnContext(
                v -> enqueue(new Pending(frame, emitter, expectedReplyType))));
    }

    /**
     * Writes raw bytes that expect no reply (the TLS encryption-settings header and the shared
     * secret). Only valid while no request is pending, otherwise the bytes would land between a
     * request and its reply.
     */
    Uni<Void> send(Buffer raw) {
        return Uni.createFrom().emitter(emitter -> context.runOnContext(v -> {
            if (broken || failure != null) {
                emitter.fail(notUsable());
                return;
            }
            if (inFlight != null || !queue.isEmpty()) {
                emitter.fail(new IllegalStateException("send() called while a request is pending"));
                return;
            }
            socket.write(raw).onComplete(ar -> {
                if (ar.succeeded()) {
                    emitter.complete(null);
                } else {
                    var e = connectionError(IRODSErrorCodes.SYS_SOCK_WRITE_ERR, "Write failed", ar.cause());
                    fail(e);
                    emitter.fail(e);
                }
            });
        }));
    }

    /**
     * Sends RODS_DISCONNECT and closes the socket. Pending requests fail with
     * {@link IrodsConnectionException}. Completes once the socket is closed, also when the
     * disconnect message could not be written (the server sees the close either way) and when
     * the connection was already dead.
     */
    public Uni<Void> disconnect() {
        return Uni.createFrom().emitter(emitter -> context.runOnContext(v -> {
            if (failure != null) {
                emitter.complete(null); // already closed
                return;
            }
            broken = true;
            failure = connectionError(IRODSErrorCodes.SYS_SOCK_READ_ERR, "Connection disconnected", null);
            failPending(failure);
            Buffer empty = Buffer.buffer();
            socket.write(encoder.encode(IrodsFrame.of(DISCONNECT, 0, empty, empty, empty)))
                    .onComplete(written -> socket.close().onComplete(closed -> emitter.complete(null)));
        }));
    }

    public ConnectionInfo info() {
        return info;
    }

    /**
     * Records a completed login. Internal: called by the authentication flow, not user API.
     */
    public void markAuthenticated(String sessionSignature) {
        info.setSessionSignature(sessionSignature);
        info.setLoggedIn(true);
    }

    /** False once the connection failed, was marked broken or was disconnected. */
    public boolean isUsable() {
        return !broken;
    }

    /**
     * Marks the connection as unusable, from any thread. Fail closed: it also fails anything
     * pending and closes the socket, so a broken connection is never left half-open.
     */
    public void markBroken() {
        broken = true;
        context.runOnContext(v -> fail(connectionError(IRODSErrorCodes.SYS_SOCK_READ_ERR,
                "Connection marked broken", null)));
    }

    // ---------------------------------------------------------------- event loop only

    private void enqueue(Pending p) {
        if (broken || failure != null) {
            p.emitter.fail(notUsable());
            return;
        }
        queue.add(p);
        sendNext();
    }

    /** If nothing is in flight, writes the next queued request. */
    private void sendNext() {
        if (broken) {
            // Condemned (maybe by markBroken() on another thread, whose fail() is still on its
            // way): never write another request; fail what is queued now.
            fail(notUsable());
            return;
        }
        while (inFlight == null && !queue.isEmpty()) {
            Pending next = queue.poll();
            if (next.terminated) {
                continue; // cancelled before it was written: nothing on the wire, nothing to drain
            }
            inFlight = next;
            socket.write(encoder.encode(next.frame)).onFailure(t -> fail(
                    connectionError(IRODSErrorCodes.SYS_SOCK_WRITE_ERR, "Write failed", t)));
        }
    }

    /** Called by the decoder for every complete frame from the server. */
    private void onFrame(IrodsFrame frame) {
        if (inFlight == null) {
            // The server spoke without being asked. We cannot know what it means or whether
            // more is coming, so fail closed.
            fail(connectionError(IRODSErrorCodes.SYS_HEADER_READ_LEN_ERR,
                    "Unsolicited message from server: " + frame.header().type, null));
            return;
        }
        String type = frame.header().type;
        if (inFlight.expectedReplyType != null && !inFlight.expectedReplyType.equals(type)) {
            // The server answered with some other message kind: we no longer understand the
            // conversation. Checked here, not in the caller's chain, so it also applies when
            // the caller has cancelled, and so nothing more is sent: fail() fails the in-flight
            // and queued requests and closes the socket.
            fail(connectionError(IRODSErrorCodes.SYS_HEADER_TYPE_LEN_ERR,
                    "Expected " + inFlight.expectedReplyType + " but got " + type, null));
            return;
        }
        Pending answered = inFlight;
        inFlight = null;
        int status = frame.header().intInfo;
        boolean fatal = status < 0 && ErrorMapping.isConnectionFatal(status);
        if (fatal) {
            broken = true; // set before completing, so the caller already sees isUsable() == false
        }
        // Ignored by Mutiny if that caller cancelled: the reply is consumed and dropped here.
        answered.emitter.complete(frame);
        if (fatal) {
            fail(connectionError(status, "Server reported " + ErrorMapping.codeName(status), null));
        } else {
            sendNext();
        }
    }

    private void fail(IrodsConnectionException error) {
        broken = true;
        if (failure == null) {
            failure = error;
            socket.close();
        }
        failPending(error);
    }

    private void failPending(IrodsConnectionException error) {
        if (inFlight != null) {
            inFlight.emitter.fail(error);
            inFlight = null;
        }
        Pending p;
        while ((p = queue.poll()) != null) {
            p.emitter.fail(error);
        }
    }

    private IrodsConnectionException notUsable() {
        if (failure == null) {
            return connectionError(IRODSErrorCodes.SYS_SOCK_READ_ERR, "Connection is not usable", null);
        }
        return connectionError(failure.code(), "Connection is not usable: " + failure.getMessage(), failure);
    }

    private static IrodsConnectionException asConnectionError(Throwable t) {
        if (t instanceof IrodsConnectionException e) {
            return e;
        }
        return connectionError(IRODSErrorCodes.SYS_SOCK_READ_ERR, "Socket error: " + t.getMessage(), t);
    }

    private static IrodsConnectionException connectionError(int code, String message, Throwable cause) {
        var e = new IrodsConnectionException(code, ErrorMapping.codeName(code), message, List.of());
        if (cause != null) {
            e.initCause(cause);
        }
        return e;
    }
}
