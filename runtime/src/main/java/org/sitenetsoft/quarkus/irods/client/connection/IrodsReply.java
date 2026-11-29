package org.sitenetsoft.quarkus.irods.client.connection;

import java.util.List;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.irods.irods4j.low_level.protocol.packing_instructions.RError_PI;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.internal.ErrorMapping;

import io.vertx.core.buffer.Buffer;

/**
 * A successful RODS_API_REPLY. {@code intInfo} is the API's status, which some APIs use as a
 * result (an fd, a byte count). {@code body} is the raw body XML, possibly empty; {@code error}
 * is the parsed RError_PI section or null if the server sent none; {@code bytes} is the binary
 * payload, possibly empty.
 */
public record IrodsReply(int intInfo, Buffer body, RError_PI error, Buffer bytes, PiCodec codec) {

    /**
     * Parses the body as the given packing-instruction class. A reply with no body, or a body
     * that is not that class's XML, fails with an {@link IrodsException} (SYS_INTERNAL_ERR), so
     * callers that catch IrodsException also see a reply they cannot use.
     */
    public <T> T body(Class<T> type) {
        if (body.length() == 0) {
            throw internalError("Reply has no body to parse as " + type.getSimpleName(), null);
        }
        try {
            return codec.fromXml(body, type);
        } catch (RuntimeException e) {
            throw internalError("Cannot parse the reply body as " + type.getSimpleName(), e);
        }
    }

    private static IrodsException internalError(String message, Throwable cause) {
        int code = IRODSErrorCodes.SYS_INTERNAL_ERR;
        var e = new IrodsException(code, ErrorMapping.codeName(code), message, List.of());
        if (cause != null) {
            e.initCause(cause);
        }
        return e;
    }
}
