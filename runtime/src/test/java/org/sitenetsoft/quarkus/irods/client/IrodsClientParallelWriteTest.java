package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.irods.irods4j.low_level.protocol.packing_instructions.Genquery2Input_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.STR_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.io.FileRangeSource;
import org.sitenetsoft.quarkus.irods.client.model.Range;
import org.sitenetsoft.quarkus.irods.client.model.ReadOptions;
import org.sitenetsoft.quarkus.irods.client.model.RemoveOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteResult;
import org.sitenetsoft.quarkus.irods.client.pool.PoolOptions;
import org.sitenetsoft.quarkus.irods.client.testing.IrodsServerFixture;
import org.sitenetsoft.quarkus.irods.client.testing.RealServer;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.Cancellable;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/** {@link IrodsClient#writeParallel} against a real iRODS server. */
@RealServer
class IrodsClientParallelWriteTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(120);
    private static final int MIB = 1024 * 1024;

    private static Vertx vertx;
    private static IrodsClient client;

    private String base;
    private final List<Path> scratchFiles = new ArrayList<>();

    @BeforeAll
    static void start() {
        vertx = Vertx.vertx();
        // Default pool (8 connections, so at most 7 streams) and chunk size (4 MiB).
        client = IrodsClient.create(vertx, IrodsServerFixture.options().build(),
                () -> Uni.createFrom().item(IrodsServerFixture.credentials()));
    }

    @AfterAll
    static void stop() throws Exception {
        client.closeAsync().await().atMost(TIMEOUT);
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @BeforeEach
    void makeBase() {
        base = "/tempZone/home/rods/p-" + UUID.randomUUID();
        client.createCollection(base, true).await().atMost(TIMEOUT);
    }

    @AfterEach
    void cleanUp() throws Exception {
        client.removeCollection(base, new RemoveOptions(true, true)).await().atMost(TIMEOUT);
        for (Path file : scratchFiles) {
            Files.deleteIfExists(file);
        }
    }

    /** A file of {@code size} seeded random bytes under build/ (never /tmp), deleted after the test. */
    private Path scratchFile(long size) throws Exception {
        Path dir = Files.createDirectories(Path.of("build", "test-scratch"));
        Path file = dir.resolve("parallel-" + UUID.randomUUID() + ".bin");
        scratchFiles.add(file);
        Random random = new Random(42);
        byte[] block = new byte[MIB];
        try (OutputStream out = Files.newOutputStream(file)) {
            for (long written = 0; written < size; written += block.length) {
                random.nextBytes(block);
                out.write(block, 0, (int) Math.min(block.length, size - written));
            }
        }
        return file;
    }

    private static byte[] randomBytes(int n) {
        byte[] data = new byte[n];
        new Random(42).nextBytes(data);
        return data;
    }

    /** A source serving ranges of an in-memory array, in 1 MiB buffers. */
    private static Multi<Buffer> slice(byte[] data, Range range) {
        int from = (int) range.offset();
        int to = (int) (range.offset() + range.length());
        int pieces = (to - from + MIB - 1) / MIB;
        return Multi.createFrom().range(0, pieces)
                .map(i -> Buffer.buffer(Arrays.copyOfRange(data, from + i * MIB, Math.min(to, from + (i + 1) * MIB))));
    }

    private static byte[] readAll(String path) {
        List<Buffer> chunks = client.read(path, ReadOptions.defaults()).collect().asList().await().atMost(TIMEOUT);
        Buffer all = Buffer.buffer();
        chunks.forEach(all::appendBuffer);
        return all.getBytes();
    }

    private static byte[] sha256(byte[] data) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(data);
    }

    /** The pool counts a release on its own event loop, so it may lag the result by a moment. */
    private static void awaitNoActiveConnection() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (client.poolStats().active() != 0 && System.nanoTime() < deadline) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        assertThat(client.poolStats().active()).isZero();
    }

    /**
     * A collection for objects of failed writes, which is never removed. A failed write closes
     * every stream with update_size, update_status and compute_checksum false (as ruled), which
     * leaves the replica intermediate and locked on the server (status 2): it can be neither
     * overwritten (HIERARCHY_ERROR) nor removed (LOCKED_DATA_OBJECT_ACCESS) without an admin. The
     * container is thrown away after the run, so these objects do no harm.
     */
    private static String failedBase() {
        String failed = "/tempZone/home/rods/failed-" + UUID.randomUUID();
        client.createCollection(failed, true).await().atMost(TIMEOUT);
        return failed;
    }

    /** DATA_REPL_STATUS of every replica of {@code base/name}, as GenQuery2 JSON rows. */
    private String replicaStatus(String name) {
        return replicaStatus(base, name);
    }

    private static String replicaStatus(String collection, String name) {
        String query = "SELECT DATA_REPL_STATUS WHERE COLL_NAME = '" + collection + "' AND DATA_NAME = '" + name
                + "'";
        return client.withConnection(conn -> {
            Genquery2Input_PI input = new Genquery2Input_PI();
            input.query_string = query;
            return conn.request(ApiNumbers.GENQUERY2, input, Buffer.buffer())
                    .map(reply -> reply.body(STR_PI.class).myStr);
        }).await().atMost(TIMEOUT);
    }

    @Test
    void parallelWrite4Streams64MiB() throws Exception {
        long size = 64L * MIB;
        Path file = scratchFile(size);
        String path = base + "/big.bin";

        WriteResult result = client.writeParallel(path, size, FileRangeSource.of(vertx, file), 4,
                WriteOptions.defaults()).await().atMost(TIMEOUT);

        assertThat(result.path()).isEqualTo(path);
        assertThat(result.bytesWritten()).isEqualTo(size);
        assertThat(result.replicaNumber()).isZero();
        assertThat(client.stat(path).await().atMost(TIMEOUT).size()).isEqualTo(size);
        assertThat(sha256(readAll(path))).isEqualTo(sha256(Files.readAllBytes(file)));
        // The replica is good ("1") once the primary closed with update_status.
        assertThat(replicaStatus("big.bin")).isEqualTo("[[\"1\"]]");
        awaitNoActiveConnection();
    }

    @Test
    void rangesAreContiguousAndTheLastTakesTheRemainder() throws Exception {
        byte[] data = randomBytes(10 * MIB + 3);
        List<Range> asked = new ArrayList<>();
        Function<Range, Multi<Buffer>> recording = range -> {
            synchronized (asked) {
                asked.add(range);
            }
            return slice(data, range);
        };
        String path = base + "/ranges.bin";

        client.writeParallel(path, data.length, recording, 4, WriteOptions.defaults()).await().atMost(TIMEOUT);

        List<Range> sorted = new ArrayList<>(asked);
        sorted.sort(Comparator.comparingLong(Range::offset));
        long quarter = data.length / 4;
        assertThat(sorted).containsExactly(
                new Range(0, quarter),
                new Range(quarter, quarter),
                new Range(2 * quarter, quarter),
                new Range(3 * quarter, data.length - 3 * quarter));
        assertThat(readAll(path)).isEqualTo(data);
        awaitNoActiveConnection();
    }

    @Test
    void fewerStreamsWhenRangesWouldBeEmpty() {
        byte[] data = { 1, 2, 3 };
        List<Range> asked = new ArrayList<>();
        Function<Range, Multi<Buffer>> recording = range -> {
            synchronized (asked) {
                asked.add(range);
            }
            return slice(data, range);
        };
        String path = base + "/tiny.bin";

        client.writeParallel(path, data.length, recording, 4, WriteOptions.defaults()).await().atMost(TIMEOUT);

        // 3 bytes in 4 streams would leave one range empty: 3 streams of 1 byte instead.
        assertThat(asked).hasSize(3).allMatch(range -> range.length() == 1);
        assertThat(readAll(path)).isEqualTo(data);
        awaitNoActiveConnection();
    }

    @Test
    void zeroSizeCreatesAnEmptyObjectWithoutAskingTheSource() {
        String path = base + "/empty.bin";

        WriteResult result = client.writeParallel(path, 0, range -> {
            throw new AssertionError("no range to ask for: " + range);
        }, 4, WriteOptions.defaults()).await().atMost(TIMEOUT);

        assertThat(result.bytesWritten()).isZero();
        assertThat(client.stat(path).await().atMost(TIMEOUT).size()).isZero();
        awaitNoActiveConnection();
    }

    @Test
    void computeChecksumOnParallelWrite() {
        byte[] data = randomBytes(5 * MIB);
        String path = base + "/sum.bin";

        WriteResult result = client.writeParallel(path, data.length, range -> slice(data, range), 3,
                new WriteOptions(false, null, true)).await().atMost(TIMEOUT);

        assertThat(result.checksum()).startsWith("sha2:");
        assertThat(client.stat(path).await().atMost(TIMEOUT).checksum()).isEqualTo(result.checksum());
    }

    @Test
    void streamsAbovePoolCapIsTypedError() {
        IrodsClient small = IrodsClient.create(vertx,
                IrodsServerFixture.options()
                        .pool(new PoolOptions(4, Duration.ofSeconds(30), Duration.ofMinutes(5), Duration.ofMinutes(30),
                                Duration.ofSeconds(60)))
                        .build(),
                () -> Uni.createFrom().item(IrodsServerFixture.credentials()));
        try {
            String path = base + "/capped.bin";
            Function<Range, Multi<Buffer>> never = range -> {
                throw new AssertionError("no I/O expected");
            };

            // maxSize 4 leaves one connection for other work, so at most 3 streams.
            assertThatThrownBy(() -> small.writeParallel(path, 100, never, 4, WriteOptions.defaults())
                    .await().atMost(TIMEOUT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("parallelStreams");
            assertThatThrownBy(() -> small.writeParallel(path, 100, never, 0, WriteOptions.defaults())
                    .await().atMost(TIMEOUT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("parallelStreams");
            assertThatThrownBy(() -> small.writeParallel(path, -1, never, 2, WriteOptions.defaults())
                    .await().atMost(TIMEOUT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("size");
            // Nothing was sent: the pool never opened a connection.
            assertThat(small.poolStats().acquisitions()).isZero();
        } finally {
            small.closeAsync().await().atMost(TIMEOUT);
        }
    }

    @Test
    void oneStreamFailureFailsWholeWriteAndClosesAll() {
        byte[] data = randomBytes(8 * MIB);
        long quarter = data.length / 4;
        IllegalStateException boom = new IllegalStateException("range 2 broke");
        Function<Range, Multi<Buffer>> failing = range -> range.offset() == 2 * quarter
                // Some bytes first, so the failure comes mid-range.
                ? Multi.createBy().concatenating().streams(
                        Multi.createFrom().item(Buffer.buffer(new byte[1000])),
                        Multi.createFrom().failure(boom))
                : slice(data, range);
        String failed = failedBase();
        String path = failed + "/failing.bin";

        assertThatThrownBy(() -> client.writeParallel(path, data.length, failing, 4, WriteOptions.defaults())
                .await().atMost(TIMEOUT)).isSameAs(boom);

        awaitNoActiveConnection();
        // Never marked good: every stream, the primary included, closed without update_status.
        assertThat(replicaStatus(failed, "failing.bin")).doesNotContain("\"1\"");
    }

    @Test
    void rangeSourceWithWrongLengthFailsClosed() {
        byte[] data = randomBytes(MIB);
        long half = data.length / 2;
        String failed = failedBase();

        // One byte short in the first range.
        Function<Range, Multi<Buffer>> tooFew = range -> range.offset() == 0
                ? slice(data, new Range(0, range.length() - 1))
                : slice(data, range);
        assertThatThrownBy(() -> client.writeParallel(failed + "/few.bin", data.length, tooFew, 2,
                WriteOptions.defaults())
                .await().atMost(TIMEOUT))
                .isInstanceOf(IrodsException.class)
                .hasMessageContaining("range");
        awaitNoActiveConnection();

        // One byte too many in the second range.
        Function<Range, Multi<Buffer>> tooMany = range -> range.offset() == half
                ? Multi.createBy().concatenating().streams(slice(data, range),
                        Multi.createFrom().item(Buffer.buffer(new byte[1])))
                : slice(data, range);
        assertThatThrownBy(() -> client.writeParallel(failed + "/many.bin", data.length, tooMany, 2,
                WriteOptions.defaults())
                .await().atMost(TIMEOUT))
                .isInstanceOf(IrodsException.class)
                .hasMessageContaining("range");
        awaitNoActiveConnection();
        assertThat(replicaStatus(failed, "few.bin")).doesNotContain("\"1\"");
        assertThat(replicaStatus(failed, "many.bin")).doesNotContain("\"1\"");
    }

    @Test
    void cancelMidWriteClosesAllStreamsAndReleases() throws Exception {
        String failed = failedBase();
        String path = failed + "/cancelled.bin";
        // Every range sends one buffer, then waits forever, so the write is mid-way when cancelled.
        CountDownLatch sent = new CountDownLatch(3);
        Function<Range, Multi<Buffer>> stalling = range -> Multi.createBy().concatenating().streams(
                Multi.createFrom().item(Buffer.buffer(new byte[1000])).onCompletion().invoke(sent::countDown),
                Multi.createFrom().nothing());

        Cancellable running = client
                .writeParallel(path, 3 * MIB, stalling, 3, WriteOptions.defaults())
                .subscribe().with(item -> {
                }, failure -> {
                });
        assertThat(sent.await(30, TimeUnit.SECONDS)).isTrue();
        running.cancel();

        // The streams are closed and the connections released in the background.
        awaitNoActiveConnection();
        assertThat(replicaStatus(failed, "cancelled.bin")).doesNotContain("\"1\"");
    }

    @Test
    void appendIsRejected() {
        assertThatThrownBy(() -> client.writeParallel(base + "/a.bin", 10, range -> Multi.createFrom().empty(), 2,
                new WriteOptions(true, null, false)).await().atMost(TIMEOUT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("append");
    }
}
