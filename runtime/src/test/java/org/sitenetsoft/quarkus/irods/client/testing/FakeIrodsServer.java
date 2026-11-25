package org.sitenetsoft.quarkus.irods.client.testing;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.irods.irods4j.low_level.protocol.packing_instructions.RError_PI;
import org.sitenetsoft.quarkus.irods.client.codec.FrameDecoder;
import org.sitenetsoft.quarkus.irods.client.codec.FrameEncoder;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.ConnectionTestAccess;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;

import io.vertx.core.Context;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;

/**
 * Scripted in-process iRODS server for tests. Listens on a random port, decodes every client
 * frame with the real codec, records it and writes back whatever the responder returns.
 * One client at a time.
 */
public final class FakeIrodsServer {

    private final Vertx vertx;
    private final PiCodec codec = new PiCodec();
    private final FrameEncoder encoder = new FrameEncoder(codec);
    private final List<IrodsFrame> received = new CopyOnWriteArrayList<>();
    private volatile Function<IrodsFrame, List<Buffer>> responder = f -> List.of();
    private volatile NetSocket client;
    private volatile Promise<Void> accepted = Promise.promise();
    private NetServer server;

    private FakeIrodsServer(Vertx vertx) {
        this.vertx = vertx;
    }

    public static FakeIrodsServer start(Vertx v) {
        var fake = new FakeIrodsServer(v);
        fake.server = v.createNetServer().connectHandler(fake::accept);
        await(fake.server.listen(0));
        return fake;
    }

    private void accept(NetSocket socket) {
        client = socket;
        accepted.tryComplete();
        socket.handler(new FrameDecoder(codec, frame -> {
            received.add(frame);
            for (Buffer out : responder.apply(frame)) {
                socket.write(out);
            }
        }, error -> socket.close()));
    }

    public int port() {
        return server.actualPort();
    }

    /** Sets the script: for each received frame, the buffers to write back (possibly none). */
    public FakeIrodsServer onFrame(Function<IrodsFrame, List<Buffer>> responder) {
        this.responder = responder;
        return this;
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

    /** An encoded header-only frame of any type (e.g. a wrong reply type). */
    public Buffer frame(String type, int intInfo) {
        Buffer empty = Buffer.buffer();
        return encoder.encode(IrodsFrame.of(type, intInfo, empty, empty, empty));
    }

    public Buffer reply(int intInfo, Object bodyPi) {
        return reply(intInfo, bodyPi, null);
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
