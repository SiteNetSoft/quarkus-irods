package org.sitenetsoft.quarkus.irods.client.codec;

import static org.assertj.core.api.Assertions.assertThat;

import org.irods.irods4j.low_level.protocol.packing_instructions.MsgHeader_PI;
import org.junit.jupiter.api.Test;

import io.vertx.core.buffer.Buffer;

class FrameEncoderTest {

    private final PiCodec codec = new PiCodec();
    private final FrameEncoder encoder = new FrameEncoder(codec);

    @Test
    void lengthPrefixIsBigEndianHeaderLength() {
        var frame = IrodsFrame.of("RODS_API_REQ", 633, Buffer.buffer("body"), Buffer.buffer("err"),
                Buffer.buffer("bytes"));
        Buffer out = encoder.encode(frame);

        Buffer headerXml = codec.toXml(frame.header());
        assertThat(out.getInt(0)).isEqualTo(headerXml.length());
        assertThat(out.getBuffer(4, 4 + headerXml.length())).isEqualTo(headerXml);
        assertThat(out.getBuffer(4 + headerXml.length(), out.length()).toString()).isEqualTo("bodyerrbytes");
    }

    @Test
    void headerOnlyKeepsGivenLengths() {
        var h = new MsgHeader_PI();
        h.type = "AES-256-CBC";
        h.msgLen = 32;
        h.errorLen = 8;
        h.bsLen = 16;
        Buffer out = encoder.encodeHeaderOnly(h);

        String xml = codec.toXml(h).toString();
        assertThat(out.length()).isEqualTo(4 + xml.length());
        assertThat(out.getBuffer(4, out.length()).toString())
                .contains("<msgLen>32</msgLen>", "<errorLen>8</errorLen>", "<bsLen>16</bsLen>");
    }
}
