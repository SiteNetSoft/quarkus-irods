package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.irods.irods4j.low_level.protocol.packing_instructions.Genquery2Input_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.STR_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.model.ReadOptions;
import org.sitenetsoft.quarkus.irods.client.model.RemoveOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteResult;
import org.sitenetsoft.quarkus.irods.client.testing.IrodsServerFixture;
import org.sitenetsoft.quarkus.irods.client.testing.RealServer;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/** Streaming read and write of {@link IrodsClient} against a real iRODS server. */
@RealServer
class IrodsClientStreamingTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final int MIB = 1024 * 1024;

    private static Vertx vertx;
    private static IrodsClient client;

    private String base;

    @BeforeAll
    static void start() {
        vertx = Vertx.vertx();
        // Default chunk size: 4 MiB per read and write request.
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
        base = "/tempZone/home/rods/s-" + UUID.randomUUID();
        client.createCollection(base, true).await().atMost(TIMEOUT);
    }

    @AfterEach
    void removeBase() {
        client.removeCollection(base, new RemoveOptions(true, true)).await().atMost(TIMEOUT);
    }

    private static byte[] randomBytes(int n) {
        byte[] data = new byte[n];
        new Random(42).nextBytes(data);
        return data;
    }

    /** The bytes as a stream of 1 MiB buffers, as an HTTP upload might arrive. */
    private static Multi<Buffer> inPieces(byte[] data) {
        int piece = MIB;
        int pieces = (data.length + piece - 1) / piece;
        return Multi.createFrom().range(0, pieces)
                .map(i -> Buffer.buffer(Arrays.copyOfRange(data, i * piece, Math.min(data.length, (i + 1) * piece))));
    }

    private static WriteResult write(String path, byte[] data, WriteOptions opts) {
        return client.write(path, inPieces(data), opts).await().atMost(TIMEOUT);
    }

    private static byte[] readAll(String path, ReadOptions opts) {
        List<Buffer> chunks = client.read(path, opts).collect().asList().await().atMost(TIMEOUT);
        Buffer all = Buffer.buffer();
        chunks.forEach(all::appendBuffer);
        return all.getBytes();
    }

    /** The pool counts a release on its own event loop, so it may lag the result by a moment. */
    private static void awaitNoActiveConnection() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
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

    private static byte[] sha256(byte[] data) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(data);
    }

    /** DATA_REPL_STATUS of every replica of {@code base/name}, as GenQuery2 JSON rows. */
    private String replicaStatus(String name) {
        String query = "SELECT DATA_REPL_STATUS WHERE COLL_NAME = '" + base + "' AND DATA_NAME = '" + name + "'";
        return client.withConnection(conn -> {
            Genquery2Input_PI input = new Genquery2Input_PI();
            input.query_string = query;
            return conn.request(ApiNumbers.GENQUERY2, input, Buffer.buffer())
                    .map(reply -> reply.body(STR_PI.class).myStr);
        }).await().atMost(TIMEOUT);
    }

    /**
     * Ruling R10: after an aborted write the object is not good, and the same user can overwrite
     * it with a normal write and remove it. The write's connection was dropped without a close;
     * the server agent finalizes the replica as stale ("0") and unlocks it when it sees the socket
     * close, a moment after the write failed, so the status is polled while it is still
     * intermediate ("2").
     */
    private void assertRecoverable(String name) throws Exception {
        String path = base + "/" + name;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        String status = replicaStatus(name);
        while (status.contains("\"2\"") && System.nanoTime() < deadline) {
            Thread.sleep(50);
            status = replicaStatus(name);
        }
        assertThat(status).isEqualTo("[[\"0\"]]");

        byte[] again = randomBytes(3 * MIB);
        write(path, again, WriteOptions.defaults());
        assertThat(readAll(path, ReadOptions.defaults())).isEqualTo(again);
        assertThat(replicaStatus(name)).isEqualTo("[[\"1\"]]");
        client.remove(path, new RemoveOptions(true, false)).await().atMost(TIMEOUT);
        assertThat(client.exists(path).await().atMost(TIMEOUT)).isFalse();
    }

    @Test
    void failedWriteLeavesAnObjectTheUserCanOverwriteAndRemove() throws Exception {
        String path = base + "/failed.bin";
        IllegalStateException boom = new IllegalStateException("upstream broke");
        Multi<Buffer> failing = Multi.createBy().concatenating().streams(inPieces(randomBytes(5 * MIB)),
                Multi.createFrom().failure(boom));

        assertThatThrownBy(() -> client.write(path, failing, WriteOptions.defaults()).await().atMost(TIMEOUT))
                .isSameAs(boom);

        awaitNoActiveConnection();
        assertRecoverable("failed.bin");
    }

    @Test
    void cancelledWriteLeavesAnObjectTheUserCanOverwriteAndRemove() throws Exception {
        String path = base + "/cancelled.bin";
        CompletableFuture<Void> sent = new CompletableFuture<>();
        // 5 MiB (one 4 MiB chunk goes out), then the upstream goes quiet.
        Multi<Buffer> stalling = Multi.createBy().concatenating().streams(inPieces(randomBytes(5 * MIB)),
                Multi.createFrom().<Buffer>nothing().onSubscription().invoke(() -> sent.complete(null)));

        var running = client.write(path, stalling, WriteOptions.defaults()).subscribe().with(r -> {
        }, t -> {
        });
        sent.get(30, TimeUnit.SECONDS);
        running.cancel();

        awaitNoActiveConnection();
        assertRecoverable("cancelled.bin");
    }

    @Test
    void writeThenReadRoundTrip10MiB() throws Exception {
        String path = base + "/big.bin";
        byte[] data = randomBytes(10 * MIB);

        WriteResult result = write(path, data, WriteOptions.defaults());

        assertThat(result.path()).isEqualTo(path);
        assertThat(result.bytesWritten()).isEqualTo(data.length);
        assertThat(result.replicaNumber()).isZero();
        assertThat(result.checksum()).isNull();
        assertThat(client.stat(path).await().atMost(TIMEOUT).size()).isEqualTo(data.length);
        assertThat(sha256(readAll(path, ReadOptions.defaults()))).isEqualTo(sha256(data));
        awaitNoActiveConnection();
    }

    @Test
    void emptyWriteCreatesEmptyObjectAndEmptyRead() {
        String path = base + "/empty.bin";

        WriteResult result = client.write(path, Multi.createFrom().empty(), WriteOptions.defaults())
                .await().atMost(TIMEOUT);

        assertThat(result.bytesWritten()).isZero();
        assertThat(client.stat(path).await().atMost(TIMEOUT).size()).isZero();
        // Review Focus 4: the read completes with no items at all, not with one empty buffer.
        List<Buffer> items = client.read(path, ReadOptions.defaults()).collect().asList().await().atMost(TIMEOUT);
        assertThat(items).isEmpty();
    }

    @Test
    void rangedRead() {
        String path = base + "/ranged.bin";
        byte[] data = randomBytes(10 * MIB);
        write(path, data, WriteOptions.defaults());

        byte[] range = readAll(path, new ReadOptions(1000, 5000, null, null));
        assertThat(range).isEqualTo(Arrays.copyOfRange(data, 1000, 6000));

        // A range crossing a chunk boundary and one running past the end of the object.
        byte[] across = readAll(path, new ReadOptions(4 * MIB - 10, 20, null, null));
        assertThat(across).isEqualTo(Arrays.copyOfRange(data, 4 * MIB - 10, 4 * MIB + 10));
        byte[] tail = readAll(path, new ReadOptions(data.length - 7, 1000, null, null));
        assertThat(tail).isEqualTo(Arrays.copyOfRange(data, data.length - 7, data.length));
    }

    @Test
    void appendMode() {
        String path = base + "/log.txt";
        write(path, "hello".getBytes(StandardCharsets.UTF_8), WriteOptions.defaults());

        WriteResult appended = write(path, " world".getBytes(StandardCharsets.UTF_8), new WriteOptions(true, null, false));

        assertThat(appended.bytesWritten()).isEqualTo(6);
        assertThat(client.stat(path).await().atMost(TIMEOUT).size()).isEqualTo(11);
        assertThat(new String(readAll(path, ReadOptions.defaults()), StandardCharsets.UTF_8)).isEqualTo("hello world");
    }

    @Test
    void overwriteTruncates() {
        String path = base + "/over.txt";
        write(path, "a long first text".getBytes(StandardCharsets.UTF_8), WriteOptions.defaults());
        write(path, "short".getBytes(StandardCharsets.UTF_8), WriteOptions.defaults());
        assertThat(new String(readAll(path, ReadOptions.defaults()), StandardCharsets.UTF_8)).isEqualTo("short");
    }

    @Test
    void readMissingIsNotFound() {
        assertThatThrownBy(() -> client.read(base + "/missing", ReadOptions.defaults()).collect().asList()
                .await().atMost(TIMEOUT))
                .isInstanceOf(IrodsNotFoundException.class);
        awaitNoActiveConnection();
    }

    @Test
    void cancelMidReadClosesDescriptorAndReleases() throws Exception {
        String path = base + "/cancel.bin";
        byte[] data = randomBytes(10 * MIB);
        write(path, data, WriteOptions.defaults());

        // Take two of the three 4 MiB chunks; select().first(2) then cancels the read.
        List<Buffer> firstTwo = client.read(path, ReadOptions.defaults()).select().first(2).collect().asList()
                .await().atMost(TIMEOUT);
        assertThat(firstTwo).hasSize(2);

        awaitNoActiveConnection();

        // No replica stays locked: a new write to the same path succeeds.
        byte[] other = randomBytes(1000);
        write(path, other, WriteOptions.defaults());
        assertThat(readAll(path, ReadOptions.defaults())).isEqualTo(other);
    }

    @Test
    void computeChecksumOnWrite() {
        String path = base + "/sum.bin";
        WriteResult result = write(path, randomBytes(MIB + 3), new WriteOptions(false, null, true));

        assertThat(result.checksum()).startsWith("sha2:");
        assertThat(client.stat(path).await().atMost(TIMEOUT).checksum()).isEqualTo(result.checksum());
    }

    @Test
    void writeToAnotherResource() {
        String path = base + "/alt.bin";
        write(path, "on altResc".getBytes(StandardCharsets.UTF_8), new WriteOptions(false, "altResc", false));

        byte[] back = readAll(path, new ReadOptions(0, -1, null, "altResc"));
        assertThat(new String(back, StandardCharsets.UTF_8)).isEqualTo("on altResc");
        // Where the one replica lives, asked of GenQuery2 (10221) directly; typed queries come in
        // Task 12. (A read naming a resource without a replica is no check: 4.3.5 then reads
        // another replica instead of failing.)
        String query = "SELECT RESC_NAME WHERE COLL_NAME = '" + base + "' AND DATA_NAME = 'alt.bin'";
        String rows = client.withConnection(conn -> {
            Genquery2Input_PI input = new Genquery2Input_PI();
            input.query_string = query;
            return conn.request(ApiNumbers.GENQUERY2, input, Buffer.buffer())
                    .map(reply -> reply.body(STR_PI.class).myStr);
        }).await().atMost(TIMEOUT);
        assertThat(rows).isEqualTo("[[\"altResc\"]]");
    }

    @Test
    void readItemsAndCompletionArriveOnTheCallersContext() throws Exception {
        String path = base + "/ctx.bin";
        write(path, randomBytes(9 * MIB), WriteOptions.defaults());

        CompletableFuture<Boolean> allOnCaller = new CompletableFuture<>();
        Context ctx = vertx.getOrCreateContext();
        ctx.runOnContext(v -> {
            Context caller = Vertx.currentContext();
            boolean[] ok = { true };
            client.read(path, ReadOptions.defaults()).subscribe().with(
                    item -> ok[0] &= Vertx.currentContext() == caller,
                    allOnCaller::completeExceptionally,
                    () -> allOnCaller.complete(ok[0] && Vertx.currentContext() == caller));
        });
        assertThat(allOnCaller.get(60, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void invalidReadOptionsAreRejected() {
        assertThatThrownBy(() -> client.read(base + "/x", new ReadOptions(-1, -1, null, null)).collect().asList()
                .await().atMost(TIMEOUT)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.read("relative", ReadOptions.defaults()).collect().asList()
                .await().atMost(TIMEOUT)).isInstanceOf(IllegalArgumentException.class);
    }
}
