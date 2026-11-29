package org.sitenetsoft.quarkus.irods.client.io;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.OpenedDataObjInp_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.internal.Kvp;
import org.sitenetsoft.quarkus.irods.client.model.OpenMode;
import org.sitenetsoft.quarkus.irods.client.pool.IrodsPool;
import org.sitenetsoft.quarkus.irods.client.pool.PoolOptions;
import org.sitenetsoft.quarkus.irods.client.testing.FakeIrodsServer;

import com.fasterxml.jackson.databind.JsonNode;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.AssertSubscriber;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * Demand handling of {@link DataObjectReader} against a scripted server holding a 300 KiB object
 * (open answers fd 3, reads return up to the requested length from the current position).
 */
class DataObjectReaderTest {

    private static final int KIB = 1024;
    private static final int SIZE = 300 * KIB;
    private static final String PATH = "/tempZone/home/rods/r.bin";

    private static Vertx vertx;
    private final PiCodec codec = new PiCodec();
    private final ExecutorService connectThread = Executors.newSingleThreadExecutor();
    private FakeIrodsServer server;
    private IrodsPool pool;
    /** The fake's read position; touched only by the fake server's event loop. */
    private long position;
    private final AtomicInteger connects = new AtomicInteger();

    /** When set, the fake keeps the read reply in heldReply instead of sending it. */
    private volatile boolean holdReadReply;
    private final AtomicReference<Buffer> heldReply = new AtomicReference<>();
    private volatile boolean heldReplySent;
    private volatile boolean closeCameAfterHeldReply;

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
            return List.of();
        }
        return switch (frame.header().intInfo) {
            case ApiNumbers.REPLICA_OPEN -> {
                BinBytesBuf_PI info = new BinBytesBuf_PI();
                info.buf = "{\"replica_token\":\"tok\",\"data_object_info\":{\"replica_number\":0}}";
                info.buflen = info.buf.length();
                yield List.of(server.reply(3, info));
            }
            case ApiNumbers.DATA_OBJ_READ -> {
                OpenedDataObjInp_PI in = codec.fromXml(frame.body(), OpenedDataObjInp_PI.class);
                int n = (int) Math.min(in.len, SIZE - position);
                position += n;
                Buffer reply = server.replyWithBytes(n, Buffer.buffer(new byte[n]));
                if (holdReadReply) {
                    heldReply.set(reply); // the test sends it later
                    yield List.of();
                }
                yield List.of(reply);
            }
            case ApiNumbers.REPLICA_CLOSE -> {
                closeCameAfterHeldReply = heldReplySent;
                yield List.of(server.reply(0, null));
            }
            case ApiNumbers.OBJ_STAT -> List.of(server.reply(77, null)); // a reply recognisable as its own
            default -> List.of(server.reply(0, null));
        };
    }

    private long count(int api) {
        return server.received().stream()
                .filter(f -> "RODS_API_REQ".equals(f.header().type) && f.header().intInfo == api)
                .count();
    }

    private AssertSubscriber<Buffer> subscribe() {
        Uni<IrodsDataObjectStream> opening = IrodsDataObjectStream.open(pool.acquire(), codec.json(), PATH,
                OpenMode.READ, new Kvp().build(), null);
        return DataObjectReader.read(opening, 0, -1, 64 * KIB).subscribe().withSubscriber(AssertSubscriber.create(0));
    }

    @Test
    void readsOnlyWhenDownstreamAsks() throws Exception {
        AssertSubscriber<Buffer> sub = subscribe();
        Thread.sleep(200);
        // Subscribed without demand: the object may be opened, but nothing is read.
        assertThat(count(ApiNumbers.DATA_OBJ_READ)).isZero();

        sub.awaitNextItems(1); // requests 1 and waits for it
        Thread.sleep(200);
        assertThat(count(ApiNumbers.DATA_OBJ_READ)).isEqualTo(1);

        sub.awaitNextItems(2); // requests 2 and waits for them
        Thread.sleep(200);
        assertThat(count(ApiNumbers.DATA_OBJ_READ)).isEqualTo(3);
    }

    @Test
    void cancelClosesWithoutUpdatesAndReleases() throws Exception {
        AssertSubscriber<Buffer> sub = subscribe();
        sub.awaitNextItems(2); // requests 2 and waits for them
        sub.cancel();

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while ((count(ApiNumbers.REPLICA_CLOSE) == 0 || pool.stats().active() != 0) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(count(ApiNumbers.REPLICA_CLOSE)).isEqualTo(1);
        IrodsFrame close = server.received().stream().filter(f -> f.header().intInfo == ApiNumbers.REPLICA_CLOSE)
                .findFirst().orElseThrow();
        JsonNode json = codec.json().readTree(codec.fromXml(close.body(), BinBytesBuf_PI.class).buf);
        assertThat(json.get("update_size").asBoolean()).isFalse();
        assertThat(json.get("update_status").asBoolean()).isFalse();
        assertThat(json.get("compute_checksum").asBoolean()).isFalse();
        assertThat(pool.stats().active()).isZero();
    }

    private static void awaitTrue(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }

    @Test
    void cancelDuringAnInFlightReadClosesAfterItsReply() throws Exception {
        holdReadReply = true;
        AssertSubscriber<Buffer> sub = subscribe();
        sub.request(1);
        awaitTrue(() -> heldReply.get() != null, "the read to be held");

        sub.cancel();
        Thread.sleep(300);
        // The close must not overtake the reply the server still owes.
        assertThat(count(ApiNumbers.REPLICA_CLOSE)).isZero();

        heldReplySent = true;
        server.push(heldReply.get());
        awaitTrue(() -> count(ApiNumbers.REPLICA_CLOSE) == 1, "the close");

        assertThat(closeCameAfterHeldReply).isTrue();
        IrodsFrame close = server.received().stream().filter(f -> f.header().intInfo == ApiNumbers.REPLICA_CLOSE)
                .findFirst().orElseThrow();
        JsonNode json = codec.json().readTree(codec.fromXml(close.body(), BinBytesBuf_PI.class).buf);
        assertThat(json.get("update_size").asBoolean()).isFalse();
        assertThat(json.get("update_status").asBoolean()).isFalse();
        assertThat(json.get("compute_checksum").asBoolean()).isFalse();
        awaitTrue(() -> pool.stats().active() == 0, "the release");
        assertThat(sub.getItems()).isEmpty(); // the late chunk was discarded

        // The connection goes back to the pool and the next request gets its own reply (77).
        assertThat(pool.stats().idle()).isEqualTo(1);
        int status = pool.withConnection(conn -> conn.request(ApiNumbers.OBJ_STAT, null, Buffer.buffer()))
                .await().atMost(Duration.ofSeconds(5)).intInfo();
        assertThat(status).isEqualTo(77);
        assertThat(connects).hasValue(1);
    }

    @Test
    void completesAtEndOfObject() {
        AssertSubscriber<Buffer> sub = subscribe();
        sub.request(Long.MAX_VALUE).awaitCompletion(Duration.ofSeconds(10));
        // 300 KiB in 64 KiB chunks: 4 full and one of 44 KiB, then the empty read that ends it.
        assertThat(sub.getItems()).extracting(Buffer::length).containsExactly(
                64 * KIB, 64 * KIB, 64 * KIB, 64 * KIB, 44 * KIB);
        assertThat(count(ApiNumbers.DATA_OBJ_READ)).isEqualTo(6);
        assertThat(count(ApiNumbers.REPLICA_CLOSE)).isEqualTo(1);
    }
}
