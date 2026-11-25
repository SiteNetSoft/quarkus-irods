package org.sitenetsoft.quarkus.irods.client.codec;

import org.irods.irods4j.low_level.protocol.packing_instructions.MsgHeader_PI;

import io.vertx.core.buffer.Buffer;

/**
 * One iRODS message: the header plus its three payload sections. Sections that are empty are
 * {@code Buffer.buffer()}, never null.
 */
public record IrodsFrame(MsgHeader_PI header, Buffer body, Buffer error, Buffer bytes) {

    /** Builds a frame and fills the header's length fields from the section sizes. */
    public static IrodsFrame of(String type, int intInfo, Buffer body, Buffer error, Buffer bytes) {
        var h = new MsgHeader_PI();
        h.type = type;
        h.intInfo = intInfo;
        h.msgLen = body.length();
        h.errorLen = error.length();
        h.bsLen = bytes.length();
        return new IrodsFrame(h, body, error, bytes);
    }
}
