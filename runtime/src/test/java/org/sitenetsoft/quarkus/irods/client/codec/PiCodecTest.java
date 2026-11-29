package org.sitenetsoft.quarkus.irods.client.codec;

import static org.assertj.core.api.Assertions.assertThat;

import org.irods.irods4j.low_level.protocol.packing_instructions.MsgHeader_PI;
import org.junit.jupiter.api.Test;

class PiCodecTest {

    @Test
    void msgHeaderRoundTrip() {
        var h = new MsgHeader_PI();
        h.type = "RODS_API_REQ";
        h.msgLen = 10;
        h.errorLen = 0;
        h.bsLen = 5;
        h.intInfo = 633;

        var codec = new PiCodec();
        String xml = codec.toXml(h).toString();
        assertThat(xml).startsWith("<MsgHeader_PI>").contains("<intInfo>633</intInfo>");

        MsgHeader_PI back = codec.fromXml(codec.toXml(h), MsgHeader_PI.class);
        assertThat(back).usingRecursiveComparison().isEqualTo(h);
    }
}
