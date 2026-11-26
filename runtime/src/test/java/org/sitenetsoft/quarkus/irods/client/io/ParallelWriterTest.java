package org.sitenetsoft.quarkus.irods.client.io;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.DataObjInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.FileLseekOut_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.OpenedDataObjInp_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.internal.Keywords;
import org.sitenetsoft.quarkus.irods.client.model.OpenMode;
import org.sitenetsoft.quarkus.irods.client.model.Range;
import org.sitenetsoft.quarkus.irods.client.model.WriteResult;
import org.sitenetsoft.quarkus.irods.client.pool.IrodsPool;
import org.sitenetsoft.quarkus.irods.client.pool.PoolOptions;
import org.sitenetsoft.quarkus.irods.client.testing.FakeIrodsServer;

import com.fasterxml.jackson.databind.JsonNode;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * The request sequence of {@link ParallelWriter} against a scripted server: which opens, seeks and
 * closes go out, with which flags, and in which order. (The real server tests prove the data.)
 */
class ParallelWriterTest {

    private static final String PATH = "/tempZone/home/rods/p.bin";
    private static final int CHUNK = 64 * 1024;

    private static Vertx vertx;
    private final PiCodec codec = new PiCodec();
    private final ExecutorService connectThread = Executors.newSingleThreadExecutor();
    private FakeIrodsServer server;
    private IrodsPool pool;
    /** The fake fails the n-th REPLICA_OPEN (1-based) when set; 0 = never. */
    private volatile int failOpenNumber;
    private final AtomicInteger opens = new AtomicInteger();
    private final AtomicInteger connects = new AtomicInteger();
    /** When set, the fake keeps the first REPLICA_CLOSE reply (never sent) and completes closeHeld. */
    private volatile boolean holdFirstClose;
    private final CompletableFuture<Void> closeHeld = new CompletableFuture<>();

    @BeforeAll
    static void startVertx() {
        vertx = Vertx.vertx();
    }

    @AfterAll
    static void stopVertx() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @BeforeEach
    void start() {
        server = FakeIrodsServer.start(vertx).onFrame(this::answer);
        pool = new IrodsPool(vertx, PoolOptions.defaults(),
                () -> Uni.createFrom().item(() -> {
                    connects.incrementAndGet();
                    return server.connectRaw();
                }).runSubscriptionOn(connectThread),
                conn -> Uni.createFrom().voidItem());
    }

    @AfterEach
    void stop() throws Exception {
        pool.close().await().atMost(Duration.ofSeconds(5));
        server.close();
        connectThread.shutdownNow();
    }

    private List<Buffer> answer(IrodsFrame frame) {
        if (!"RODS_API_REQ".equals(frame.header().type)) {
            return List.of(); // RODS_DISCONNECT
        }
        return switch (frame.header().intInfo) {
            case ApiNumbers.REPLICA_OPEN -> {
                if (opens.incrementAndGet() == failOpenNumber) {
                    yield List.of(server.reply(-1803000, null)); // HIERARCHY_ERROR
                }
                BinBytesBuf_PI info = new BinBytesBuf_PI();
                info.buf = "{\"replica_token\":\"tok\",\"data_object_info\":{\"replica_number\":0}}";
                info.buflen = info.buf.length();
                yield List.of(server.reply(3, info));
            }
            case ApiNumbers.DATA_OBJ_LSEEK -> {
                FileLseekOut_PI out = new FileLseekOut_PI();
                out.offset = codec.fromXml(frame.body(), OpenedDataObjInp_PI.class).offset;
                yield List.of(server.reply(0, out));
            }
            case ApiNumbers.DATA_OBJ_WRITE -> List.of(server.reply(frame.bytes().length(), null));
            case ApiNumbers.REPLICA_CLOSE -> {
                if (holdFirstClose && closeHeld.complete(null)) {
                    yield List.of(); // this close stays in flight
                }
                yield List.of(server.reply(0, null));
            }
            default -> List.of(server.reply(0, null)); // REPLICA_CLOSE and anything else
        };
    }

    private List<IrodsFrame> requests(int api) {
        return server.received().stream()
                .filter(f -> "RODS_API_REQ".equals(f.header().type) && f.header().intInfo == api)
                .toList();
    }

    private JsonNode closeJson(IrodsFrame close) throws Exception {
        return codec.json().readTree(codec.fromXml(close.body(), BinBytesBuf_PI.class).buf);
    }

    private static boolean closedWithoutUpdates(JsonNode close) {
        return !close.get("update_size").asBoolean() && !close.get("update_status").asBoolean()
                && !close.get("compute_checksum").asBoolean();
    }

    private Uni<WriteResult> write(long size, Function<Range, Multi<Buffer>> source, int streams) {
        return ParallelWriter.write(pool, codec.json(), PATH, size, source, streams, CHUNK, null, null, false);
    }

    private static Multi<Buffer> zeros(Range range) {
        return Multi.createFrom().item(Buffer.buffer(new byte[(int) range.length()]));
    }

    /** The pool counts a release on its own event loop, so it may lag the result by a moment. */
    private void awaitNoActiveConnection() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (pool.stats().active() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(pool.stats().active()).isZero();
    }

    @Test
    void rangesAreContiguousNeverEmptyAndTheLastTakesTheRemainder() {
        assertThat(ParallelWriter.ranges(10, 4)).containsExactly(
                new Range(0, 2), new Range(2, 2), new Range(4, 2), new Range(6, 4));
        assertThat(ParallelWriter.ranges(3, 4)).containsExactly(new Range(0, 1), new Range(1, 1), new Range(2, 1));
        assertThat(ParallelWriter.ranges(0, 4)).containsExactly(new Range(0, 0));
        assertThat(ParallelWriter.ranges(5, 1)).containsExactly(new Range(0, 5));
    }

    @Test
    void primaryThenSecondariesWithTokenAndThePrimaryClosesLast() throws Exception {
        WriteResult result = write(301, ParallelWriterTest::zeros, 3).await().atMost(Duration.ofSeconds(10));

        assertThat(result.bytesWritten()).isEqualTo(301);
        List<DataObjInp_PI> openInputs = requests(ApiNumbers.REPLICA_OPEN).stream()
                .map(f -> codec.fromXml(f.body(), DataObjInp_PI.class)).toList();
        assertThat(openInputs).hasSize(3);
        // The primary goes first (the secondaries need its token): create and truncate, no token.
        assertThat(openInputs.get(0).openFlags).isEqualTo(OpenMode.WRITE_TRUNCATE.flags());
        assertThat(keywords(openInputs.get(0))).doesNotContain(Keywords.REPLICA_TOKEN);
        // The secondaries join it: no O_CREAT/O_TRUNC, its token and replica number.
        for (DataObjInp_PI secondary : openInputs.subList(1, 3)) {
            assertThat(secondary.openFlags).isEqualTo(OpenMode.READ_WRITE.flags());
            assertThat(keywords(secondary)).containsExactlyInAnyOrder(
                    Keywords.REPLICA_TOKEN + "=tok", Keywords.REPL_NUM + "=0");
        }
        // Ranges of 100, 100 and 101 bytes; the primary needs no seek.
        assertThat(requests(ApiNumbers.DATA_OBJ_LSEEK).stream()
                .map(f -> codec.fromXml(f.body(), OpenedDataObjInp_PI.class).offset)).containsExactlyInAnyOrder(100L,
                        200L);
        assertThat(requests(ApiNumbers.DATA_OBJ_WRITE).stream().map(f -> f.bytes().length()))
                .containsExactlyInAnyOrder(100, 100, 101);
        // Two secondaries close without updates, then the primary closes last with them.
        List<IrodsFrame> closes = requests(ApiNumbers.REPLICA_CLOSE);
        assertThat(closes).hasSize(3);
        assertThat(closedWithoutUpdates(closeJson(closes.get(0)))).isTrue();
        assertThat(closedWithoutUpdates(closeJson(closes.get(1)))).isTrue();
        JsonNode last = closeJson(closes.get(2));
        assertThat(last.get("update_size").asBoolean()).isTrue();
        assertThat(last.get("update_status").asBoolean()).isTrue();
        awaitNoActiveConnection();
    }

    @Test
    void aRangeFailureAbandonsEveryStream() throws Exception {
        IllegalStateException boom = new IllegalStateException("boom");
        // The other ranges never finish, so no secondary gets to its own close.
        Function<Range, Multi<Buffer>> failing = range -> range.offset() == 100
                ? Multi.createFrom().failure(boom)
                : Multi.createFrom().nothing();

        assertThatThrownBy(() -> write(301, failing, 3).await().atMost(Duration.ofSeconds(10))).isSameAs(boom);

        // Ruling R10: no stream is closed (a close without update_status would leave the replica
        // locked); all three connections are dropped and evicted instead.
        awaitNoActiveConnection();
        Thread.sleep(200);
        assertThat(requests(ApiNumbers.REPLICA_CLOSE)).isEmpty();
        assertThat(pool.stats().idle()).isZero();
    }

    @Test
    void aSecondaryOpenFailureAbandonsTheOthersWithoutWriting() throws Exception {
        failOpenNumber = 2;

        assertThatThrownBy(() -> write(301, ParallelWriterTest::zeros, 3).await().atMost(Duration.ofSeconds(10)))
                .isInstanceOf(IrodsException.class);

        assertThat(requests(ApiNumbers.DATA_OBJ_WRITE)).isEmpty();
        // The primary and the secondary that did open are dropped (evicted) without a close; the
        // connection whose open failed holds no replica and goes back to the pool.
        awaitNoActiveConnection();
        Thread.sleep(200);
        assertThat(requests(ApiNumbers.REPLICA_CLOSE)).isEmpty();
        assertThat(pool.stats().idle()).isEqualTo(1);
    }

    /**
     * A secondary finished its range and its close is still in flight when another range fails.
     * Its connection must not go back to the pool with that close pending: it is dropped
     * (evicted) like the others, so the next call opens a fresh connection.
     */
    @Test
    void aCloseStillInFlightAtAbortDropsItsConnection() throws Exception {
        holdFirstClose = true;
        IllegalStateException boom = new IllegalStateException("boom");
        Function<Range, Multi<Buffer>> source = range -> {
            if (range.offset() == 0) {
                return Multi.createFrom().nothing(); // the primary's range never ends
            }
            if (range.offset() == 100) {
                // Fails only once the other secondary's close is on the wire and held.
                return Uni.createFrom().completionStage(closeHeld)
                        .onItem().transformToMulti(ignored -> Multi.createFrom().<Buffer>failure(boom));
            }
            return zeros(range); // offset 200: finishes and sends its close
        };

        assertThatThrownBy(() -> write(301, source, 3).await().atMost(Duration.ofSeconds(10))).isSameAs(boom);

        awaitNoActiveConnection();
        Thread.sleep(200);
        assertThat(requests(ApiNumbers.REPLICA_CLOSE)).hasSize(1);
        assertThat(pool.stats().idle()).isZero();
        // The next call cannot get the held connection back: it connects anew and gets its own reply.
        int status = pool.withConnection(conn -> conn.request(ApiNumbers.OBJ_STAT, null, Buffer.buffer()))
                .await().atMost(Duration.ofSeconds(5)).intInfo();
        assertThat(status).isZero();
        assertThat(connects).hasValue(4);
    }

    private static List<String> keywords(DataObjInp_PI input) {
        List<String> pairs = new ArrayList<>();
        if (input.KeyValPair_PI.keyWord != null) {
            for (int i = 0; i < input.KeyValPair_PI.keyWord.size(); i++) {
                pairs.add(input.KeyValPair_PI.keyWord.get(i) + "=" + input.KeyValPair_PI.svalue.get(i));
            }
        }
        return pairs;
    }
}
