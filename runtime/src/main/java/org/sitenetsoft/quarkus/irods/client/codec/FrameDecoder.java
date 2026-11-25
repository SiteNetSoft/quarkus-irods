package org.sitenetsoft.quarkus.irods.client.codec;

import java.util.List;
import java.util.function.Consumer;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.irods.irods4j.low_level.protocol.packing_instructions.MsgHeader_PI;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;

import io.vertx.core.Handler;
import io.vertx.core.buffer.Buffer;

/**
 * Reassembles frames from arbitrary chunks of the TCP stream. Feed every received chunk to
 * {@link #handle}. State machine: LENGTH (4-byte prefix) -> HEADER -> BODY -> ERROR -> BYTES,
 * after which the frame is emitted and the machine returns to LENGTH. Zero-length sections
 * are consumed (as no bytes) like any other. After the first protocol error the decoder
 * reports it once, then ignores all further input; the caller closes the connection.
 */
public final class FrameDecoder implements Handler<Buffer> {

    public static final int MAX_HEADER = 64 * 1024;
    public static final int MAX_BODY = 16 * 1024 * 1024; // applies to body and error
    public static final int MAX_BYTES = 64 * 1024 * 1024;

    private enum State { LENGTH, HEADER, BODY, ERROR, BYTES }

    private final PiCodec codec;
    private final Consumer<IrodsFrame> onFrame;
    private final Consumer<Throwable> onError;

    private Buffer pending = Buffer.buffer();
    private State state = State.LENGTH;
    private boolean failed;

    private int headerLen;
    private MsgHeader_PI header;
    private Buffer body;
    private Buffer error;

    public FrameDecoder(PiCodec codec, Consumer<IrodsFrame> onFrame, Consumer<Throwable> onError) {
        this.codec = codec;
        this.onFrame = onFrame;
        this.onError = onError;
    }

    @Override
    public void handle(Buffer chunk) {
        if (failed) {
            return;
        }
        pending.appendBuffer(chunk);
        // Keep consuming while a complete section is available.
        while (!failed && step()) {
            // each step() consumes one section
        }
    }

    /** Tries to consume one section from {@code pending}. Returns false if more input is needed. */
    private boolean step() {
        switch (state) {
            case LENGTH -> {
                if (pending.length() < 4) {
                    return false;
                }
                headerLen = pending.getInt(0);
                if (headerLen < 0 || headerLen > MAX_HEADER) {
                    fail("Header length out of range: " + headerLen);
                    return false;
                }
                consume(4);
                state = State.HEADER;
            }
            case HEADER -> {
                if (pending.length() < headerLen) {
                    return false;
                }
                Buffer xml = take(headerLen);
                try {
                    header = codec.fromXml(xml, MsgHeader_PI.class);
                } catch (RuntimeException e) {
                    fail("Unparseable MsgHeader_PI: " + e.getMessage());
                    return false;
                }
                if (header.msgLen < 0 || header.msgLen > MAX_BODY
                        || header.errorLen < 0 || header.errorLen > MAX_BODY
                        || header.bsLen < 0 || header.bsLen > MAX_BYTES) {
                    fail("Section length out of range: msgLen=" + header.msgLen
                            + " errorLen=" + header.errorLen + " bsLen=" + header.bsLen);
                    return false;
                }
                state = State.BODY;
            }
            case BODY -> {
                if (pending.length() < header.msgLen) {
                    return false;
                }
                body = take(header.msgLen);
                state = State.ERROR;
            }
            case ERROR -> {
                if (pending.length() < header.errorLen) {
                    return false;
                }
                error = take(header.errorLen);
                state = State.BYTES;
            }
            case BYTES -> {
                if (pending.length() < header.bsLen) {
                    return false;
                }
                Buffer bytes = take(header.bsLen);
                var frame = new IrodsFrame(header, body, error, bytes);
                state = State.LENGTH;
                header = null;
                body = null;
                error = null;
                onFrame.accept(frame);
            }
        }
        return true;
    }

    /** Removes and returns the first n bytes of the pending input (a copy). */
    private Buffer take(int n) {
        Buffer out = pending.getBuffer(0, n);
        consume(n);
        return out;
    }

    private void consume(int n) {
        pending = pending.getBuffer(n, pending.length());
    }

    private void fail(String message) {
        failed = true;
        pending = Buffer.buffer();
        onError.accept(new IrodsConnectionException(IRODSErrorCodes.SYS_HEADER_READ_LEN_ERR,
                "SYS_HEADER_READ_LEN_ERR", message, List.of()));
    }
}
