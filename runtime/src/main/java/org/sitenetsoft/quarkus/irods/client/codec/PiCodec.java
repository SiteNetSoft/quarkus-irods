package org.sitenetsoft.quarkus.irods.client.codec;

import java.io.IOException;

import org.irods.irods4j.common.JsonUtil;
import org.irods.irods4j.common.XmlUtil;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.xml.XmlMapper;

import io.vertx.core.buffer.Buffer;

/**
 * Converts irods4j packing-instruction objects ("..._PI" classes) to and from XML, and owns
 * private copies of irods4j's Jackson mappers so that this client never touches (or is
 * affected by) irods4j's static, process-wide mappers after construction.
 */
public final class PiCodec {

    private final XmlMapper xml = XmlUtil.getXmlMapper().copy();
    private final ObjectMapper json = JsonUtil.getJsonMapper().copy();

    public Buffer toXml(Object pi) {
        try {
            return Buffer.buffer(xml.writeValueAsBytes(pi));
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot serialise " + pi.getClass().getSimpleName(), e);
        }
    }

    public <T> T fromXml(Buffer data, Class<T> type) {
        try {
            return xml.readValue(data.getBytes(), type);
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot parse " + type.getSimpleName(), e);
        }
    }

    public ObjectMapper json() {
        return json;
    }
}
