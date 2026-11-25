package org.sitenetsoft.quarkus.irods.client.connection;

import org.irods.irods4j.low_level.protocol.packing_instructions.RError_PI;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;

import io.vertx.core.buffer.Buffer;

/**
 * A successful RODS_API_REPLY. {@code intInfo} is the API's status, which some APIs use as a
 * result (an fd, a byte count). {@code body} is the raw body XML, possibly empty; {@code error}
 * is the parsed RError_PI section or null if the server sent none; {@code bytes} is the binary
 * payload, possibly empty.
 */
public record IrodsReply(int intInfo, Buffer body, RError_PI error, Buffer bytes, PiCodec codec) {

    /** Parses the body as the given packing-instruction class. Throws if the reply had no body. */
    public <T> T body(Class<T> type) {
        if (body.length() == 0) {
            throw new IllegalStateException("Reply has no body to parse as " + type.getSimpleName());
        }
        return codec.fromXml(body, type);
    }
}
