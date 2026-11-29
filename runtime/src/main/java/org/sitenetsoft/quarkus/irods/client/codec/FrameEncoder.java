package org.sitenetsoft.quarkus.irods.client.codec;

import org.irods.irods4j.low_level.protocol.packing_instructions.MsgHeader_PI;

import io.vertx.core.buffer.Buffer;

/**
 * Wire layout of an iRODS message:
 * <pre>
 *   [4 bytes big-endian: length of header XML][MsgHeader_PI XML][body][error][bytes]
 * </pre>
 * The header's msgLen, errorLen and bsLen say how long body, error and bytes are.
 */
public final class FrameEncoder {

    private final PiCodec codec;

    public FrameEncoder(PiCodec codec) {
        this.codec = codec;
    }

    public Buffer encode(IrodsFrame f) {
        return encodeHeaderOnly(f.header())
                .appendBuffer(f.body())
                .appendBuffer(f.error())
                .appendBuffer(f.bytes());
    }

    /**
     * Writes only the length prefix and the header, leaving the length fields exactly as given
     * (the TLS encryption-settings message announces payload sizes it sends separately).
     */
    public Buffer encodeHeaderOnly(MsgHeader_PI h) {
        Buffer headerXml = codec.toXml(h);
        return Buffer.buffer(4 + headerXml.length()).appendInt(headerXml.length()).appendBuffer(headerXml);
    }
}
