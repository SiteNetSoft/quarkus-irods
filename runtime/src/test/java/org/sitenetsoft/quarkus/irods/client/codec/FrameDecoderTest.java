package org.sitenetsoft.quarkus.irods.client.codec;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.irods.irods4j.low_level.protocol.packing_instructions.MsgHeader_PI;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;

import io.vertx.core.buffer.Buffer;

class FrameDecoderTest {

    private final PiCodec codec = new PiCodec();
    private final FrameEncoder encoder = new FrameEncoder(codec);
    private final List<IrodsFrame> frames = new ArrayList<>();
    private final List<Throwable> errors = new ArrayList<>();
    private final FrameDecoder decoder = new FrameDecoder(codec, frames::add, errors::add);

    private static IrodsFrame frame(String body, String err, String bytes) {
        return IrodsFrame.of("RODS_API_REPLY", 7, Buffer.buffer(body), Buffer.buffer(err), Buffer.buffer(bytes));
    }

    private void assertSame(IrodsFrame actual, IrodsFrame expected) {
        assertThat(actual.header()).usingRecursiveComparison().isEqualTo(expected.header());
        assertThat(actual.body()).isEqualTo(expected.body());
        assertThat(actual.error()).isEqualTo(expected.error());
        assertThat(actual.bytes()).isEqualTo(expected.bytes());
    }

    @Test
    void decodesWhenFedOneByteAtATime() {
        var f = frame("<x/>", "err", "payload");
        Buffer wire = encoder.encode(f);
        for (int i = 0; i < wire.length(); i++) {
            decoder.handle(wire.getBuffer(i, i + 1));
        }
        assertThat(errors).isEmpty();
        assertThat(frames).hasSize(1);
        assertSame(frames.get(0), f);
    }

    @Test
    void decodesTwoFramesCoalescedInOneBuffer() {
        var a = frame("one", "", "aaa");
        var b = frame("two", "e", "");
        decoder.handle(encoder.encode(a).appendBuffer(encoder.encode(b)));
        assertThat(frames).hasSize(2);
        assertSame(frames.get(0), a);
        assertSame(frames.get(1), b);
    }

    @Test
    void decodesZeroLengthSections() {
        var f = frame("", "", "");
        decoder.handle(encoder.encode(f));
        assertThat(frames).hasSize(1);
        assertSame(frames.get(0), f);
        assertThat(frames.get(0).body().length()).isZero();
    }

    @Test
    void rejectsHeaderLengthAboveCap() {
        decoder.handle(Buffer.buffer().appendInt(FrameDecoder.MAX_HEADER + 1));
        assertCodecError();
        assertThat(frames).isEmpty();
    }

    @Test
    void rejectsNegativeSectionLength() {
        var h = new MsgHeader_PI();
        h.bsLen = -1;
        decoder.handle(encoder.encodeHeaderOnly(h));
        assertCodecError();
        assertThat(frames).isEmpty();
    }

    @Test
    void ignoresInputAfterError() {
        decoder.handle(Buffer.buffer().appendInt(-1));
        decoder.handle(encoder.encode(frame("ok", "", "")));
        assertThat(errors).hasSize(1);
        assertThat(frames).isEmpty();
    }

    private void assertCodecError() {
        assertThat(errors).hasSize(1);
        assertThat(errors.get(0)).isInstanceOfSatisfying(IrodsConnectionException.class,
                e -> assertThat(e.code()).isEqualTo(IRODSErrorCodes.SYS_HEADER_READ_LEN_ERR));
    }
}
