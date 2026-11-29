package org.sitenetsoft.quarkus.irods.client.testing;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.IntFunction;

import org.irods.irods4j.low_level.protocol.packing_instructions.MsgHeader_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.RError_PI;
import org.sitenetsoft.quarkus.irods.client.codec.FrameDecoder;
import org.sitenetsoft.quarkus.irods.client.codec.FrameEncoder;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.ConnectionTestAccess;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;

import io.vertx.core.Context;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetServerOptions;
import io.vertx.core.net.SelfSignedCertificate;
import io.vertx.core.net.NetSocket;

/**
 * Scripted in-process iRODS server for tests. Listens on a random port, decodes every client
 * frame with the real codec, records it and writes back whatever the responder returns.
 * One client at a time.
 */
public final class FakeIrodsServer {

    /**
     * Marker a responder can return among its buffers: after writing the buffers before it, the
     * server switches the socket to TLS (as an iRODS agent does after sending Version_PI when
     * TLS was negotiated). The first message after the switch is read as a bare header (the
     * encryption-settings pseudo-header carries no payload) and recorded with empty sections.
     */
    public static final Buffer UPGRADE_TO_TLS = Buffer.buffer("upgrade-to-tls");

    private final Vertx vertx;
    private final PiCodec codec = new PiCodec();
    private final FrameEncoder encoder = new FrameEncoder(codec);
    private final List<IrodsFrame> received = new CopyOnWriteArrayList<>();
    private volatile Function<IrodsFrame, List<Buffer>> responder = f -> List.of();
    /** Bare 4-byte ints received from the client (the collection-progress ack), in order. */
    private final List<Integer> rawInts = new CopyOnWriteArrayList<>();
    /** How many bare 4-byte ints the client is expected to send before its next frame. */
    private volatile int rawIntsExpected;
    private volatile IntFunction<List<Buffer>> rawIntResponder = i -> List.of();
    private volatile NetSocket client;
    private volatile Promise<Void> accepted = Promise.promise();
    private volatile Promise<Void> clientClosed = Promise.promise();
    private NetServer server;

    private FakeIrodsServer(Vertx vertx) {
        this.vertx = vertx;
    }

    public static FakeIrodsServer start(Vertx v) {
        return start(v, new NetServerOptions());
    }

    /** Starts a server that can switch to TLS (see {@link #UPGRADE_TO_TLS}) with this certificate. */
    public static FakeIrodsServer startTls(Vertx v, SelfSignedCertificate cert) {
        return start(v, new NetServerOptions().setKeyCertOptions(cert.keyCertOptions()));
    }

    private static FakeIrodsServer start(Vertx v, NetServerOptions options) {
        var fake = new FakeIrodsServer(v);
        fake.server = v.createNetServer(options).connectHandler(fake::accept);
        await(fake.server.listen(0));
        return fake;
    }

    private void accept(NetSocket socket) {
        client = socket;
        Promise<Void> closed = clientClosed;
        socket.closeHandler(v -> closed.tryComplete());
        accepted.tryComplete();
        socket.handler(new RawIntsThenFrames(socket, frameDecoder(socket)));
    }

    /**
     * Normally passes every byte to the frame decoder. While {@link #expectRawInt()} was called,
     * it first reads bare 4-byte big-endian ints (how a client acknowledges an iRODS
     * collection-progress reply) and answers each with {@link #onRawInt}.
     */
    private final class RawIntsThenFrames implements Handler<Buffer> {
        private final NetSocket socket;
        private final FrameDecoder frames;
        private Buffer pending = Buffer.buffer();

        RawIntsThenFrames(NetSocket socket, FrameDecoder frames) {
            this.socket = socket;
            this.frames = frames;
        }

        @Override
        public void handle(Buffer chunk) {
            pending.appendBuffer(chunk);
            while (rawIntsExpected > 0 && pending.length() >= 4) {
                int value = pending.getInt(0);
                pending = pending.getBuffer(4, pending.length());
                rawIntsExpected--;
                rawInts.add(value);
                for (Buffer out : rawIntResponder.apply(value)) {
                    socket.write(out);
                }
            }
            if (rawIntsExpected > 0 || pending.length() == 0) {
                return;
            }
            Buffer rest = pending;
            pending = Buffer.buffer();
            frames.handle(rest);
        }
    }

    private FrameDecoder frameDecoder(NetSocket socket) {
        return new FrameDecoder(codec, frame -> onClientFrame(socket, frame), error -> socket.close());
    }

    private void onClientFrame(NetSocket socket, IrodsFrame frame) {
        received.add(frame);
        for (Buffer out : responder.apply(frame)) {
            if (out == UPGRADE_TO_TLS) {
                // upgradeToSsl first flushes what was written above, then installs TLS, so the
                // client's TLS hello (sent only after it read those bytes) meets the TLS handler.
                socket.upgradeToSsl();
                socket.handler(new HeaderOnlyThenFrames(socket));
            } else {
                socket.write(out);
            }
        }
    }

    /**
     * Reads one length-prefixed MsgHeader_PI without its announced sections (the TLS
     * encryption-settings message), then hands everything after it to a normal frame decoder.
     */
    private final class HeaderOnlyThenFrames implements Handler<Buffer> {
        private final NetSocket socket;
        private Buffer pending = Buffer.buffer();

        HeaderOnlyThenFrames(NetSocket socket) {
            this.socket = socket;
        }

        @Override
        public void handle(Buffer chunk) {
            pending.appendBuffer(chunk);
            if (pending.length() < 4 || pending.length() < 4 + pending.getInt(0)) {
                return;
            }
            int headerLen = pending.getInt(0);
            MsgHeader_PI header = codec.fromXml(pending.getBuffer(4, 4 + headerLen), MsgHeader_PI.class);
            Buffer empty = Buffer.buffer();
            received.add(new IrodsFrame(header, empty, empty, empty));
            FrameDecoder next = frameDecoder(socket);
            socket.handler(next);
            next.handle(pending.getBuffer(4 + headerLen, pending.length()));
        }
    }

    public int port() {
        return server.actualPort();
    }

    /** Sets the script: for each received frame, the buffers to write back (possibly none). */
    public FakeIrodsServer onFrame(Function<IrodsFrame, List<Buffer>> responder) {
        this.responder = responder;
        return this;
    }

    /** Makes the server read the client's next 4 bytes as a bare int instead of a frame. */
    public void expectRawInt() {
        rawIntsExpected++;
    }

    /** Sets what to write back after each bare int (see {@link #expectRawInt()}). */
    public FakeIrodsServer onRawInt(IntFunction<List<Buffer>> responder) {
        this.rawIntResponder = responder;
        return this;
    }

    /** The bare ints received so far. */
    public List<Integer> rawInts() {
        return rawInts;
    }

    /** Writes raw bytes to the connected client at any time (for delayed replies). */
    public void push(Buffer raw) {
        client.write(raw);
    }

    public void closeClientSocket() {
        client.close();
    }

    public List<IrodsFrame> received() {
        return received;
    }

    /** An encoded RODS_API_REPLY frame; {@code bodyPi} and {@code error} may be null. */
    public Buffer reply(int intInfo, Object bodyPi, RError_PI error) {
        Buffer body = bodyPi == null ? Buffer.buffer() : codec.toXml(bodyPi);
        Buffer err = error == null ? Buffer.buffer() : codec.toXml(error);
        return encoder.encode(IrodsFrame.of("RODS_API_REPLY", intInfo, body, err, Buffer.buffer()));
    }

    /** An encoded RODS_API_REPLY frame with no body and {@code bytes} as its binary section (a read reply). */
    public Buffer replyWithBytes(int intInfo, Buffer bytes) {
        Buffer empty = Buffer.buffer();
        return encoder.encode(IrodsFrame.of("RODS_API_REPLY", intInfo, empty, empty, bytes));
    }

    /** An encoded RODS_API_REPLY frame whose body is {@code rawBody} as is (e.g. malformed XML). */
    public Buffer replyWithRawBody(int intInfo, Buffer rawBody) {
        Buffer empty = Buffer.buffer();
        return encoder.encode(IrodsFrame.of("RODS_API_REPLY", intInfo, rawBody, empty, empty));
    }

    /** An encoded header-only frame of any type (e.g. a wrong reply type). */
    public Buffer frame(String type, int intInfo) {
        Buffer empty = Buffer.buffer();
        return encoder.encode(IrodsFrame.of(type, intInfo, empty, empty, empty));
    }

    public Buffer reply(int intInfo, Object bodyPi) {
        return reply(intInfo, bodyPi, null);
    }

    /** An encoded frame of any type with {@code bodyPi} as XML body (e.g. CS_NEG_PI, Version_PI). */
    public Buffer message(String type, int intInfo, Object bodyPi) {
        Buffer empty = Buffer.buffer();
        return encoder.encode(IrodsFrame.of(type, intInfo, codec.toXml(bodyPi), empty, empty));
    }

    /** Waits until at least {@code n} client frames were received; returns them. */
    public List<IrodsFrame> awaitReceived(int n) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (received.size() < n) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("expected " + n + " frames, got " + received.size() + ": " + received);
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        return received;
    }

    /** True if the client's socket was closed within 5 seconds. */
    public boolean awaitClientClosed() {
        try {
            clientClosed.future().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /** Opens a TCP connection to this server and wraps it without any handshake. */
    public IrodsConnection connectRaw() {
        accepted = Promise.promise();
        Context context = vertx.getOrCreateContext();
        Promise<IrodsConnection> result = Promise.promise();
        // Connect from inside the context so the socket's handlers run on that same context.
        context.runOnContext(v -> vertx.createNetClient().connect(port(), "localhost")
                .onSuccess(socket -> result.complete(ConnectionTestAccess.newConnection(socket, context, new PiCodec())))
                .onFailure(result::fail));
        IrodsConnection conn = await(result.future());
        // Also wait for the server side, so push() and closeClientSocket() have a socket.
        await(accepted.future());
        return conn;
    }

    public void close() {
        await(server.close());
    }

    private static <T> T await(io.vertx.core.Future<T> future) {
        try {
            return future.toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
