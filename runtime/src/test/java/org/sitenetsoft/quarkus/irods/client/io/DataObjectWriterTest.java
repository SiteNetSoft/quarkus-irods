package org.sitenetsoft.quarkus.irods.client.io;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.irods.irods4j.low_level.protocol.packing_instructions.BinBytesBuf_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.codec.IrodsFrame;
import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.internal.Kvp;
import org.sitenetsoft.quarkus.irods.client.model.OpenMode;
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
 * {@link DataObjectWriter} against a scripted server: open answers fd 3, every write is answered
 * with the number of bytes it carried, close succeeds.
 */
class DataObjectWriterTest {

    private static final int KIB = 1024;
    private static final int MIB = 1024 * KIB;
    private static final String PATH = "/tempZone/home/rods/w.bin";

    private static Vertx vertx;
    private final PiCodec codec = new PiCodec();
    private final ExecutorService connectThread = Executors.newSingleThreadExecutor();
    private FakeIrodsServer server;
    private IrodsPool pool;
    private final AtomicInteger connects = new AtomicInteger();

    /** When set, the fake keeps the write reply in heldReply instead of sending it. */
    private volatile boolean holdWriteReply;
    private final AtomicReference<Buffer> heldReply = new AtomicReference<>();
    private volatile boolean heldReplySent;
    private volatile boolean closeCameAfterHeldReply;
    /** The fake reports this many bytes fewer than each write carried. */
    private volatile int shortBy;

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
        // connectRaw blocks, so it runs on its own thread, not on an event loop.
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
                BinBytesBuf_PI info = new BinBytesBuf_PI();
                info.buf = "{\"replica_token\":\"tok\",\"data_object_info\":{\"replica_number\":0}}";
                info.buflen = info.buf.length();
                yield List.of(server.reply(3, info));
            }
            case ApiNumbers.DATA_OBJ_WRITE -> {
                Buffer reply = server.reply(frame.bytes().length() - shortBy, null);
                if (holdWriteReply) {
                    heldReply.set(reply); // the test sends it later with sendHeldReply()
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

    private Uni<WriteResult> write(Multi<Buffer> data, int chunkSize) {
        Uni<IrodsDataObjectStream> opening = IrodsDataObjectStream.open(pool.acquire(), codec.json(), PATH,
                OpenMode.WRITE_TRUNCATE, new Kvp().build(), null);
        return DataObjectWriter.write(opening, PATH, data, chunkSize, false);
    }

    private List<IrodsFrame> requests(int api) {
        return server.received().stream()
                .filter(f -> "RODS_API_REQ".equals(f.header().type) && f.header().intInfo == api)
                .toList();
    }

    private JsonNode closeJson() throws Exception {
        List<IrodsFrame> closes = requests(ApiNumbers.REPLICA_CLOSE);
        assertThat(closes).hasSize(1);
        BinBytesBuf_PI pi = codec.fromXml(closes.get(0).body(), BinBytesBuf_PI.class);
        return codec.json().readTree(pi.buf);
    }

    private void awaitNoActiveConnection() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (pool.stats().active() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(pool.stats().active()).isZero();
    }

    @Test
    void coalescesSmallBuffersToChunkSize() throws Exception {
        Multi<Buffer> data = Multi.createFrom().range(0, 10_000).map(i -> Buffer.buffer(new byte[] { i.byteValue() }));

        WriteResult result = write(data, 64 * KIB).await().atMost(Duration.ofSeconds(10));

        // ceil(10000 / 65536) = 1 write carrying all the bytes.
        assertThat(requests(ApiNumbers.DATA_OBJ_WRITE)).hasSize(1)
                .allSatisfy(f -> assertThat(f.bytes().length()).isEqualTo(10_000));
        assertThat(result).isEqualTo(new WriteResult(PATH, 10_000, 0, null));
        JsonNode close = closeJson();
        assertThat(close.get("fd").asInt()).isEqualTo(3);
        assertThat(close.get("update_size").asBoolean()).isTrue();
        assertThat(close.get("update_status").asBoolean()).isTrue();
        assertThat(close.get("compute_checksum").asBoolean()).isFalse();
        awaitNoActiveConnection();
    }

    @Test
    void splitsLargeBufferIntoChunks() throws Exception {
        Multi<Buffer> data = Multi.createFrom().item(Buffer.buffer(new byte[10 * MIB]));

        WriteResult result = write(data, 4 * MIB).await().atMost(Duration.ofSeconds(10));

        List<Integer> sizes = new ArrayList<>();
        requests(ApiNumbers.DATA_OBJ_WRITE).forEach(f -> sizes.add(f.bytes().length()));
        assertThat(sizes).containsExactly(4 * MIB, 4 * MIB, 2 * MIB);
        assertThat(result.bytesWritten()).isEqualTo(10L * MIB);
        awaitNoActiveConnection();
    }

    @Test
    void upstreamFailureClosesWithoutUpdatingSize() throws Exception {
        RuntimeException boom = new RuntimeException("upstream broke");
        Multi<Buffer> data = Multi.createBy().concatenating().streams(
                Multi.createFrom().item(Buffer.buffer(new byte[64 * KIB])),
                Multi.createFrom().failure(boom));

        assertThatThrownBy(() -> write(data, 64 * KIB).subscribeAsCompletionStage().join())
                .isInstanceOf(CompletionException.class)
                .cause().isSameAs(boom);

        assertThat(requests(ApiNumbers.DATA_OBJ_WRITE)).hasSize(1);
        JsonNode close = closeJson();
        assertThat(close.get("update_size").asBoolean()).isFalse();
        assertThat(close.get("update_status").asBoolean()).isFalse();
        awaitNoActiveConnection();
    }

    @Test
    void emptyUpstreamStillOpensAndClosesWithUpdateSize() throws Exception {
        WriteResult result = write(Multi.createFrom().empty(), 64 * KIB).await().atMost(Duration.ofSeconds(10));

        assertThat(result.bytesWritten()).isZero();
        assertThat(requests(ApiNumbers.REPLICA_OPEN)).hasSize(1);
        assertThat(requests(ApiNumbers.DATA_OBJ_WRITE)).isEmpty();
        assertThat(closeJson().get("update_size").asBoolean()).isTrue();
        awaitNoActiveConnection();
    }

    @Test
    void pullsTheNextUpstreamItemOnlyAfterTheWriteCompletes() throws Exception {
        // Each upstream item is exactly one chunk. Record how many writes the server had seen
        // when each item was requested: item n may only be requested after write n-1 finished.
        List<Integer> writesSeenAtRequest = new ArrayList<>();
        Multi<Buffer> data = Multi.createFrom().range(0, 4)
                .onRequest().invoke(n -> writesSeenAtRequest.add(requests(ApiNumbers.DATA_OBJ_WRITE).size()))
                .map(i -> Buffer.buffer(new byte[64 * KIB]));

        write(data, 64 * KIB).await().atMost(Duration.ofSeconds(10));

        // Item i is requested when exactly i writes went out (a last request may follow the fourth write).
        assertThat(writesSeenAtRequest).hasSizeBetween(4, 5);
        for (int i = 0; i < writesSeenAtRequest.size(); i++) {
            assertThat(writesSeenAtRequest.get(i)).as("writes seen when item %d was requested", i).isEqualTo(i);
        }
    }

    @Test
    void cancellationClosesWithoutUpdatingSizeAndReleases() throws Exception {
        // One chunk, then the upstream goes quiet forever.
        Multi<Buffer> data = Multi.createBy().concatenating().streams(
                Multi.createFrom().item(Buffer.buffer(new byte[64 * KIB])),
                Multi.createFrom().nothing());
        var subscription = write(data, 64 * KIB).subscribe().with(r -> {
        }, t -> {
        });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (requests(ApiNumbers.DATA_OBJ_WRITE).isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }

        subscription.cancel();

        deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (requests(ApiNumbers.REPLICA_CLOSE).isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        JsonNode close = closeJson();
        assertThat(close.get("update_size").asBoolean()).isFalse();
        assertThat(close.get("update_status").asBoolean()).isFalse();
        awaitNoActiveConnection();
    }

    private void awaitTrue(java.util.function.BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }

    @Test
    void cancelDuringAnInFlightWriteClosesAfterItsReply() throws Exception {
        holdWriteReply = true;
        Multi<Buffer> data = Multi.createBy().concatenating().streams(
                Multi.createFrom().item(Buffer.buffer(new byte[64 * KIB])),
                Multi.createFrom().nothing());
        var subscription = write(data, 64 * KIB).subscribe().with(r -> {
        }, t -> {
        });
        awaitTrue(() -> heldReply.get() != null, "the write to be held");

        subscription.cancel();
        Thread.sleep(300);
        // The close must not overtake the reply the server still owes.
        assertThat(requests(ApiNumbers.REPLICA_CLOSE)).isEmpty();

        heldReplySent = true;
        server.push(heldReply.get());
        awaitTrue(() -> !requests(ApiNumbers.REPLICA_CLOSE).isEmpty(), "the close");

        assertThat(closeCameAfterHeldReply).isTrue();
        JsonNode close = closeJson();
        assertThat(close.get("update_size").asBoolean()).isFalse();
        assertThat(close.get("update_status").asBoolean()).isFalse();
        assertThat(close.get("compute_checksum").asBoolean()).isFalse();
        awaitNoActiveConnection();

        // The connection goes back to the pool and the next request gets its own reply (77).
        assertThat(pool.stats().idle()).isEqualTo(1);
        int status = pool.withConnection(conn -> conn.request(ApiNumbers.OBJ_STAT, null, Buffer.buffer()))
                .await().atMost(Duration.ofSeconds(5)).intInfo();
        assertThat(status).isEqualTo(77);
        assertThat(connects).hasValue(1);
    }

    @Test
    void shortWriteFailsAndClosesWithoutUpdates() throws Exception {
        shortBy = 1;
        Multi<Buffer> data = Multi.createFrom().item(Buffer.buffer(new byte[1000]));

        assertThatThrownBy(() -> write(data, 64 * KIB).await().atMost(Duration.ofSeconds(10)))
                .isInstanceOf(IrodsException.class)
                .hasMessageContaining("999 of 1000")
                .satisfies(e -> assertThat(((IrodsException) e).codeName()).isEqualTo("SYS_COPY_LEN_ERR"));

        JsonNode close = closeJson();
        assertThat(close.get("update_size").asBoolean()).isFalse();
        assertThat(close.get("update_status").asBoolean()).isFalse();
        assertThat(close.get("compute_checksum").asBoolean()).isFalse();
        awaitNoActiveConnection();
    }

    @Test
    void closeJsonHasAllFields() throws Exception {
        write(Multi.createFrom().item(Buffer.buffer("x".getBytes(StandardCharsets.UTF_8))), 64 * KIB)
                .await().atMost(Duration.ofSeconds(10));
        JsonNode close = closeJson();
        assertThat(close.get("send_notifications").asBoolean()).isTrue();
        assertThat(close.get("preserve_replica_state_table").asBoolean()).isFalse();
    }
}
