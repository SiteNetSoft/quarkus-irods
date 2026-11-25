package org.sitenetsoft.quarkus.irods.client.io;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.model.Range;

import io.smallrye.mutiny.Multi;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/** {@link FileRangeSource} reads exactly the asked range of a local file. */
class FileRangeSourceTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private static Vertx vertx;
    private Path file;

    @BeforeAll
    static void start() {
        vertx = Vertx.vertx();
    }

    @AfterAll
    static void stop() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @BeforeEach
    void makeFile() throws Exception {
        // Scratch files live under build/ (never /tmp); the test's working directory is runtime/.
        Path dir = Files.createDirectories(Path.of("build", "test-scratch"));
        file = dir.resolve("range-" + UUID.randomUUID() + ".bin");
        byte[] data = new byte[300_000];
        new Random(7).nextBytes(data);
        Files.write(file, data);
    }

    @AfterEach
    void deleteFile() throws Exception {
        Files.deleteIfExists(file);
    }

    private static byte[] collect(Multi<Buffer> multi) {
        List<Buffer> pieces = multi.collect().asList().await().atMost(TIMEOUT);
        Buffer all = Buffer.buffer();
        pieces.forEach(all::appendBuffer);
        return all.getBytes();
    }

    @Test
    void readsExactRange() throws Exception {
        byte[] expected = Files.readAllBytes(file);
        Function<Range, Multi<Buffer>> source = FileRangeSource.of(vertx, file);

        // A range in the middle, crossing several read buffers.
        assertThat(collect(source.apply(new Range(12_345, 100_000))))
                .isEqualTo(Arrays.copyOfRange(expected, 12_345, 112_345));
        // The first byte only, and the tail up to the end of the file.
        assertThat(collect(source.apply(new Range(0, 1)))).isEqualTo(Arrays.copyOfRange(expected, 0, 1));
        assertThat(collect(source.apply(new Range(250_000, 50_000))))
                .isEqualTo(Arrays.copyOfRange(expected, 250_000, 300_000));
        // The whole file.
        assertThat(collect(source.apply(new Range(0, expected.length)))).isEqualTo(expected);
    }

    @Test
    void eachSubscriptionReadsAgain() throws Exception {
        byte[] expected = Arrays.copyOfRange(Files.readAllBytes(file), 1000, 2000);
        Multi<Buffer> range = FileRangeSource.of(vertx, file).apply(new Range(1000, 1000));

        assertThat(collect(range)).isEqualTo(expected);
        assertThat(collect(range)).isEqualTo(expected);
    }

    @Test
    void cancellingStopsTheRead() {
        // Take one buffer of a long range and cancel; the Multi must end without error and the
        // file must be closed (the delete in @AfterEach then succeeds on every OS).
        List<Buffer> first = FileRangeSource.of(vertx, file).apply(new Range(0, 300_000))
                .select().first(1).collect().asList().await().atMost(TIMEOUT);

        assertThat(first).hasSize(1);
    }

    @Test
    void missingFileFails() {
        Multi<Buffer> range = FileRangeSource.of(vertx, file.resolveSibling("missing.bin")).apply(new Range(0, 10));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> range.collect().asList().await().atMost(TIMEOUT))
                .hasMessageContaining("missing.bin");
    }
}
